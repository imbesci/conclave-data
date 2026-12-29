"""Store 3 MCP server: the client-relationship system, supporting per-user ACLs and desk/group-shared notes.

For personal and private rooms, this server queries the CRM in parallel for every participant (paginating past
the old 100-row cap before intersecting so shared notes are never silently dropped), interns each note's ACL as
``any_of: [user:<id>, ...]`` (or ``all_of: groups`` for desk-shared notes), and returns only notes whose label is
in the epoch's permitted set.

In division spaces, the audience is declared by policy rather than by individuals: per-user ACL-only notes NEVER
qualify there, while explicitly desk/group-shared notes (carrying non-empty ``groups``) are interned as
``all_of: groups`` and strictly filtered against the division epoch's ``permitted_label_ids``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re

import httpx
from conclave_contracts import SpaceKind
from conclave_mcp_kit import CoreClient, Guard, build_server, labeled_result, refused, serve, text_result
from mcp.types import CallToolResult

SERVER = "crm"
MAX_SCAN_PER_PARTICIPANT = 2000
PAGE_SIZE = 500
_GROUP_ID_RE = re.compile(r"^[A-Za-z0-9_.:/@-]{1,120}$")
log = logging.getLogger("conclave.crm")


def _clean_group_list(raw: object) -> list[str] | None:
    """Parse a group list strictly; returns None if malformed so callers fail closed."""
    if raw is None:
        return []
    if not isinstance(raw, list):
        return None
    out: list[str] = []
    for item in raw:
        if not isinstance(item, str):
            return None
        s = item.strip()
        if not s or not _GROUP_ID_RE.fullmatch(s):
            return None
        out.append(s)
    return sorted(set(out))


def _clean_user_acl(raw: object) -> list[str] | None:
    if raw is None:
        return []
    if not isinstance(raw, list):
        return None
    out: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip():
            return None
        out.append(item.strip())
    return sorted(set(out))


def _shared_query_params(q: str, users: list[str], *, limit: int | None = None, offset: int | None = None) -> list[tuple[str, str]]:
    params: list[tuple[str, str]] = [
        ("scope", "shared"),
        ("participants_encoding", "repeated"),
    ]
    if q or limit is not None:
        params.append(("q", q))
    for u in users:
        params.append(("participants", u))
    if limit is not None:
        params.append(("limit", str(limit)))
    if offset is not None:
        params.append(("offset", str(offset)))
    return params


class CrmClient:
    def __init__(self, base: str | None = None, key: str | None = None, transport: httpx.AsyncBaseTransport | None = None):
        self.base = (base or os.environ.get("CRM_URL", "http://localhost:8290")).rstrip("/")
        self.key = key or os.environ.get("CRM_API_KEY", "dev-crm-key")
        self.transport = transport

    def _client(self) -> httpx.AsyncClient:
        from urllib.parse import urlsplit

        from conclave_telemetry import inject_trace_headers

        host = (urlsplit(self.base).hostname or "").lower()
        internal = host in ("localhost", "127.0.0.1", "::1") or host.endswith((".internal", ".local", ".svc", ".cluster.local")) or "." not in host
        base_headers = {"Authorization": f"Bearer {self.key}"}
        return httpx.AsyncClient(
            timeout=10,
            transport=self.transport,
            headers=inject_trace_headers(base_headers) if internal else base_headers,
        )

    async def _search_paginated(
        self, client: httpx.AsyncClient, params: dict, headers: dict
    ) -> tuple[list[dict], bool]:
        collected: list[dict] = []
        offset = 0
        truncated = False
        while len(collected) < MAX_SCAN_PER_PARTICIPANT:
            r = await client.get(
                f"{self.base}/api/notes",
                params={**params, "limit": PAGE_SIZE, "offset": offset},
                headers=headers,
            )
            r.raise_for_status()
            data = r.json()
            batch = data.get("notes") or []
            collected.extend(batch)
            if not batch or not data.get("has_more"):
                break
            offset += len(batch)
            if len(collected) >= MAX_SCAN_PER_PARTICIPANT and data.get("has_more"):
                truncated = True
                break
        return collected, truncated

    async def search_as(self, user: str, q: str, limit: int = PAGE_SIZE) -> list[dict]:
        async with self._client() as c:
            notes, _trunc = await self._search_paginated(c, {"q": q}, {"X-On-Behalf-Of": user})
            return notes

    async def search_many(self, users: list[str], q: str) -> list[list[dict]]:
        if not users:
            return []
        async with self._client() as c:
            pairs = await asyncio.gather(
                *(self._search_paginated(c, {"q": q}, {"X-On-Behalf-Of": u}) for u in users)
            )
            return [notes for notes, _trunc in pairs]

    async def search_shared(self, users: list[str], q: str) -> tuple[list[dict], bool]:
        """Search CRM notes visible to EVERY participant, using server-side intersection pushdown when supported.

        Falls back to per-participant OBO intersection if the upstream CRM does not confirm
        ``intersection_pushdown=true``, returning ``truncated=True`` whenever a fallback scan hits
        ``MAX_SCAN_PER_PARTICIPANT`` so callers never silently drop shared notes.
        """
        clean_users = sorted({u.strip() for u in users if u and u.strip()})
        if not clean_users:
            return [], False
        async with self._client() as c:
            r = await c.get(
                f"{self.base}/api/notes",
                params=_shared_query_params(q, clean_users, limit=PAGE_SIZE, offset=0),
            )
            if r.status_code == 200:
                data = r.json()
                if data.get("intersection_pushdown") is True:
                    collected = list(data.get("notes") or [])
                    offset = len(collected)
                    truncated = False
                    while data.get("has_more") and len(collected) < MAX_SCAN_PER_PARTICIPANT:
                        r2 = await c.get(
                            f"{self.base}/api/notes",
                            params=_shared_query_params(q, clean_users, limit=PAGE_SIZE, offset=offset),
                        )
                        r2.raise_for_status()
                        data = r2.json()
                        batch = data.get("notes") or []
                        collected.extend(batch)
                        if not batch:
                            break
                        offset += len(batch)
                    if data.get("has_more"):
                        truncated = True
                    # Defense-in-depth (M13): fail closed — require an explicit ACL covering every participant
                    # (or explicit non-empty desk groups); never accept un-ACL'd notes as public.
                    verified: list[dict] = []
                    for n in collected:
                        acl = _clean_user_acl(n.get("acl"))
                        groups = _clean_group_list(n.get("groups"))
                        if acl and all(u in acl for u in clean_users):
                            verified.append(n)
                        elif groups:
                            verified.append(n)
                    return verified, truncated
            elif r.status_code not in (400, 404, 405, 422):
                r.raise_for_status()

            pairs = await asyncio.gather(
                *(self._search_paginated(c, {"q": q}, {"X-On-Behalf-Of": u}) for u in clean_users)
            )
            notes_by_user = [notes for notes, _t in pairs]
            any_truncated = any(t for _notes, t in pairs)
            if not notes_by_user:
                return [], any_truncated
            common = set.intersection(*({n["id"] for n in notes} for notes in notes_by_user))
            return [
                n for n in notes_by_user[0]
                if n["id"] in common and (
                    (_clean_user_acl(n.get("acl")) and all(u in _clean_user_acl(n.get("acl")) for u in clean_users))
                    or bool(_clean_group_list(n.get("groups")))
                )
            ], any_truncated

    async def search_desk(self, q: str) -> list[dict]:
        async with self._client() as c:
            notes, _trunc = await self._search_paginated(c, {"q": q, "scope": "desk"}, {})
            return notes

    async def get_as(self, user: str, note_id: str) -> dict | None:
        async with self._client() as c:
            r = await c.get(f"{self.base}/api/notes/{note_id}", headers={"X-On-Behalf-Of": user})
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.json()

    async def get_shared(self, users: list[str], note_id: str) -> dict | None:
        """Fetch one note iff visible to EVERY participant, using server-side pushdown with OBO fallback."""
        clean_users = sorted({u.strip() for u in users if u and u.strip()})
        if not clean_users:
            return None
        async with self._client() as c:
            r = await c.get(
                f"{self.base}/api/notes/{note_id}",
                params=_shared_query_params("", clean_users),
            )
            if r.status_code == 404:
                return None
            if r.status_code == 200:
                note = r.json()
                acl = _clean_user_acl(note.get("acl"))
                groups = _clean_group_list(note.get("groups"))
                if acl and all(u in acl for u in clean_users):
                    return note
                if groups:
                    return note
                return None
            if r.status_code not in (400, 405, 422):
                r.raise_for_status()
        per_user = await self.get_many(clean_users, note_id)
        if not (per_user and all(per_user)):
            return None
        note = per_user[0][0]
        acl = _clean_user_acl(note.get("acl"))
        groups = _clean_group_list(note.get("groups"))
        if (acl and all(u in acl for u in clean_users)) or groups:
            return note
        return None

    async def get_many(self, users: list[str], note_id: str) -> list[list[dict]]:
        if not users:
            return []
        async with self._client() as c:

            async def _one(u: str) -> list[dict]:
                r = await c.get(f"{self.base}/api/notes/{note_id}", headers={"X-On-Behalf-Of": u})
                if r.status_code == 404:
                    return []
                r.raise_for_status()
                return [r.json()]

            return list(await asyncio.gather(*(_one(u) for u in users)))

    async def get_desk(self, note_id: str) -> dict | None:
        async with self._client() as c:
            r = await c.get(f"{self.base}/api/notes/{note_id}", params={"scope": "desk"})
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.json()

    async def list_changes(self) -> list[dict]:
        async with self._client() as c:
            r = await c.get(f"{self.base}/api/changes")
            r.raise_for_status()
            return list(r.json().get("notes") or [])


def _format_note(n: dict, lid: int) -> dict:
    return {
        "id": n["id"],
        "label_id": lid,
        "title": n["title"],
        "client": n.get("client"),
        "date": n.get("date"),
        "text": n["body"],
        "_evidence": {
            "kind": "crm_note",
            "note_id": n["id"],
            "title": n["title"],
            "client": n.get("client"),
            "date": n.get("date"),
            "text": n["body"],
        },
    }


def create(core: CoreClient | None = None, crm: CrmClient | None = None, jwks: dict | None = None):
    core = core or CoreClient(SERVER)
    crm = crm or CrmClient()
    guard = Guard(SERVER, core)
    user_label_cache: dict[tuple[tuple[str, ...], tuple[str, ...]], int] = {}
    group_label_cache: dict[tuple[tuple[str, ...], tuple[str, ...]], int] = {}
    server = build_server(
        SERVER,
        "Client relationship notes (calls, meetings). Only notes every participant (or division policy for desk-shared notes) can see are returned.",
        jwks=jwks,
    )

    async def label_for_users(acl: list[str], excluded_groups: list[str] | None = None) -> int:
        u_key = tuple(sorted(set(acl)))
        n_key = tuple(sorted({g.strip() for g in (excluded_groups or []) if g and g.strip()}))
        key = (u_key, n_key)
        if key not in user_label_cache:
            user_label_cache[key] = await core.intern_label(
                any_of=[f"user:{u}" for u in u_key], none_of=list(n_key)
            )
        return user_label_cache[key]

    async def label_for_groups(groups: list[str], excluded_groups: list[str] | None = None) -> int:
        g_key = tuple(sorted({g.strip() for g in groups if g and g.strip()}))
        n_key = tuple(sorted({g.strip() for g in (excluded_groups or []) if g and g.strip()}))
        key = (g_key, n_key)
        if key not in group_label_cache:
            group_label_cache[key] = await core.intern_label(all_of=list(g_key), none_of=list(n_key))
        return group_label_cache[key]

    async def _label_one(n: dict) -> int | None:
        excluded = _clean_group_list(n.get("excluded_groups"))
        if excluded is None:
            log.warning("crm-mcp: dropping note %r with malformed excluded_groups", n.get("id"))
            return None
        groups = _clean_group_list(n.get("groups"))
        acl = _clean_user_acl(n.get("acl"))
        if groups is None or acl is None:
            log.warning("crm-mcp: dropping note %r with malformed groups/acl", n.get("id"))
            return None
        if not groups and not acl:
            log.warning("crm-mcp: dropping note %r missing both groups and acl (fail-closed)", n.get("id"))
            return None
        try:
            if groups:
                return await label_for_groups(groups, excluded)
            return await label_for_users(acl, excluded)
        except httpx.HTTPStatusError as exc:
            # Fail closed if policy-svc rejects unknown/invalid excluded_groups (or any group id).
            if exc.response.status_code in (400, 422):
                log.warning("crm-mcp: dropping note %r after policy-svc rejected label (%s)", n.get("id"), exc.response.status_code)
                return None
            raise

    async def _label_and_filter(notes: list[dict], call) -> list[dict]:
        if not notes:
            return []
        labeled: list[tuple[dict, int]] = []
        for n in notes:
            lid = await _label_one(n)
            if lid is not None:
                labeled.append((n, lid))
        if not labeled:
            return []
        # Interning may have just added labels to this epoch, so read its permitted set fresh.
        permitted = set((await core.epoch(call.claims.space, call.claims.epoch, max_age=0)).permitted_label_ids)
        return [_format_note(n, lid) for n, lid in labeled if lid in permitted]

    async def shared_desk(notes: list[dict], call) -> list[dict]:
        desk_notes = [n for n in notes if _clean_group_list(n.get("groups"))]
        if not desk_notes:
            return []
        labeled: list[tuple[dict, int]] = []
        for n in desk_notes:
            excluded = _clean_group_list(n.get("excluded_groups"))
            groups = _clean_group_list(n.get("groups"))
            if excluded is None or not groups:
                continue
            try:
                lid = await label_for_groups(groups, excluded)
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code in (400, 422):
                    log.warning("crm-mcp: dropping desk note %r after policy-svc rejected label", n.get("id"))
                    continue
                raise
            labeled.append((n, lid))
        if not labeled:
            return []
        permitted = set((await core.epoch(call.claims.space, call.claims.epoch, max_age=0)).permitted_label_ids)
        return [_format_note(n, lid) for n, lid in labeled if lid in permitted]

    @server.tool(
        name="search",
        description="Search notes of client calls and meetings: what a client or investor said, asked for or was told, and "
        "the history of the relationship. Returns whole notes. Use it to prepare for a call.",
    )
    async def search(query: str = "", limit: int = 10) -> CallToolResult:
        try:
            call = await guard.check("search")
        except PermissionError as exc:
            return refused(exc)
        limit = max(1, min(limit, 50))
        if call.epoch.kind == SpaceKind.DIVISION:
            desk_notes = await crm.search_desk(query)
            items = (await shared_desk(desk_notes, call))[:limit]
            return await labeled_result(call, core, SERVER, items)
        notes, truncated = await crm.search_shared(call.epoch.participants, query)
        items = (await _label_and_filter(notes, call))[:limit]
        res = await labeled_result(call, core, SERVER, items)
        if truncated and res.content:
            # Return truncation as structured JSON fields so callers/tools never encounter broken JSON (M13).
            first = res.content[0]
            if hasattr(first, "text") and isinstance(first.text, str):
                try:
                    payload = json.loads(first.text)
                except ValueError:
                    payload = None
                if isinstance(payload, dict):
                    payload["truncated"] = True
                    payload["truncation_note"] = (
                        f"CRM search reached the scan limit ({MAX_SCAN_PER_PARTICIPANT} notes); "
                        "narrow your query to ensure all shared notes are included."
                    )
                    first.text = json.dumps(payload, default=str)
        return res

    @server.tool(name="get", description="Read one client call or meeting note by its id, such as one that is cited. Search returns whole notes already.")
    async def get(note_id: str) -> CallToolResult:
        try:
            call = await guard.check("get")
        except PermissionError as exc:
            return refused(exc)
        if call.epoch.kind == SpaceKind.DIVISION:
            note = await crm.get_desk(note_id)
            items = await shared_desk([note] if note else [], call)
            if not items:
                return text_result("no such note", is_error=True)
            return await labeled_result(call, core, SERVER, items)
        note = await crm.get_shared(call.epoch.participants, note_id)
        items = await _label_and_filter([note] if note else [], call)
        if not items:
            return text_result("no such note", is_error=True)
        return await labeled_result(call, core, SERVER, items)

    return server


def main() -> None:
    from .changes import start_change_watcher

    core = CoreClient(SERVER)
    crm = CrmClient()
    stop = start_change_watcher(core, crm)
    try:
        serve(create(core=core, crm=crm), 8203)
    finally:
        stop.set()
