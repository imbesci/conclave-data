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
import base64
import json
import logging
import os
import re
import time
import weakref
from urllib.parse import urlsplit

import httpx
from conclave_contracts import CONCLAVE_META_KEY, SpaceKind, ToolResultMeta
from conclave_mcp_kit import CoreClient, Guard, build_server, labeled_result, refused, serve, text_result
from mcp.types import CallToolResult, TextContent

SERVER = "crm"
MAX_SCAN_PER_PARTICIPANT = 2000
PAGE_SIZE = 500
_LABEL_INTERN_CONCURRENCY = 16
_GROUP_ID_RE = re.compile(r"^[A-Za-z0-9_.:/@-]{1,120}$")
_AWS_KEY_RE = re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")
_PEM_KEY_RE = re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")
_JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\b")
log = logging.getLogger("conclave.crm")


def _scan_write_dlp(text: str, deny_regex: str = "") -> str | None:
    if not text:
        return None
    if _AWS_KEY_RE.search(text):
        return "blocked by DLP: contains AWS access key"
    if _PEM_KEY_RE.search(text):
        return "blocked by DLP: contains private key material"
    for m in _JWT_RE.finditer(text):
        hdr = m.group(0).split(".", 1)[0]
        try:
            pad = "=" * ((4 - len(hdr) % 4) % 4)
            decoded = json.loads(base64.urlsafe_b64decode(hdr + pad))
            if isinstance(decoded, dict) and ("alg" in decoded or "typ" in decoded):
                return "blocked by DLP: contains bearer token / JWT"
        except ValueError:
            continue
    extra = (deny_regex or "").strip() or os.environ.get("CONCLAVE_EXPORT_DENY_REGEX", "").strip()
    if extra:
        try:
            if re.search(extra, text, re.IGNORECASE):
                return "blocked by platform DLP policy"
        except re.error:
            return "blocked: invalid platform export_deny_regex"
    return None


def _meta_result(
    call,
    payload: dict,
    *,
    status: str = "ok",
    approval_id: str | None = None,
    label_ids: list[int] | None = None,
    is_error: bool = False,
) -> CallToolResult:
    meta = ToolResultMeta(
        label_ids=label_ids or [],
        server=SERVER,
        epoch=call.claims.epoch,
        task_id=call.claims.task_id,
        status=status,
        approval_id=approval_id,
    )
    return CallToolResult(
        content=[TextContent(type="text", text=json.dumps(payload, default=str))],
        isError=is_error,
        _meta={CONCLAVE_META_KEY: meta.model_dump()},
    )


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


def _shared_query_params(
    q: str, users: list[str], *, limit: int | None = None, offset: int | None = None
) -> list[tuple[str, str]]:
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
    def __init__(
        self,
        base: str | None = None,
        key: str | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        self.base = (base or os.environ.get("CRM_URL", "http://localhost:8290")).rstrip("/")
        self.key = key or os.environ.get("CRM_API_KEY", "dev-crm-key")
        self.transport = transport
        host = (urlsplit(self.base).hostname or "").lower()
        self._internal = (
            host in ("localhost", "127.0.0.1", "::1")
            or host.endswith((".internal", ".local", ".svc", ".cluster.local"))
            or "." not in host
        )
        self._clients: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, httpx.AsyncClient] = (
            weakref.WeakKeyDictionary()
        )

    def _headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        base_headers = {"Authorization": f"Bearer {self.key}"}
        if extra:
            base_headers.update(extra)
        if self._internal:
            from conclave_telemetry import inject_trace_headers

            return inject_trace_headers(base_headers)
        return base_headers

    def _client(self) -> httpx.AsyncClient:
        loop = asyncio.get_running_loop()
        client = self._clients.get(loop)
        if client is not None and not client.is_closed:
            return client
        if self.transport is not None:
            client = httpx.AsyncClient(timeout=10, transport=self.transport)
        else:
            limits = httpx.Limits(max_connections=32, max_keepalive_connections=16, keepalive_expiry=4.0)
            client = httpx.AsyncClient(timeout=10, limits=limits)
        self._clients[loop] = client
        return client

    async def aclose(self) -> None:
        loop = asyncio.get_running_loop()
        client = self._clients.pop(loop, None)
        if client is not None and not client.is_closed:
            await client.aclose()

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
                headers=self._headers(headers),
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
        c = self._client()
        notes, _trunc = await self._search_paginated(c, {"q": q}, {"X-On-Behalf-Of": user})
        return notes

    async def search_many(self, users: list[str], q: str) -> list[list[dict]]:
        if not users:
            return []
        c = self._client()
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
        c = self._client()
        r = await c.get(
            f"{self.base}/api/notes",
            params=_shared_query_params(q, clean_users, limit=PAGE_SIZE, offset=0),
            headers=self._headers(),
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
                        headers=self._headers(),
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
                verified: list[dict] = []
                for n in collected:
                    acl = _clean_user_acl(n.get("acl"))
                    groups = _clean_group_list(n.get("groups"))
                    if (acl and all(u in acl for u in clean_users)) or groups:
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
            n
            for n in notes_by_user[0]
            if n["id"] in common
            and (
                (
                    _clean_user_acl(n.get("acl"))
                    and all(u in _clean_user_acl(n.get("acl")) for u in clean_users)
                )
                or bool(_clean_group_list(n.get("groups")))
            )
        ], any_truncated

    async def search_desk(self, q: str) -> list[dict]:
        c = self._client()
        notes, _trunc = await self._search_paginated(c, {"q": q, "scope": "desk"}, {})
        return notes

    async def get_as(self, user: str, note_id: str) -> dict | None:
        c = self._client()
        r = await c.get(f"{self.base}/api/notes/{note_id}", headers=self._headers({"X-On-Behalf-Of": user}))
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()

    async def get_shared(self, users: list[str], note_id: str) -> dict | None:
        """Fetch one note iff visible to EVERY participant, using server-side pushdown with OBO fallback."""
        clean_users = sorted({u.strip() for u in users if u and u.strip()})
        if not clean_users:
            return None
        c = self._client()
        r = await c.get(
            f"{self.base}/api/notes/{note_id}",
            params=_shared_query_params("", clean_users),
            headers=self._headers(),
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
        c = self._client()

        async def _one(u: str) -> list[dict]:
            r = await c.get(f"{self.base}/api/notes/{note_id}", headers=self._headers({"X-On-Behalf-Of": u}))
            if r.status_code == 404:
                return []
            r.raise_for_status()
            return [r.json()]

        return list(await asyncio.gather(*(_one(u) for u in users)))

    async def get_desk(self, note_id: str) -> dict | None:
        c = self._client()
        r = await c.get(f"{self.base}/api/notes/{note_id}", params={"scope": "desk"}, headers=self._headers())
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()

    async def create_note(self, payload: dict) -> dict:
        c = self._client()
        r = await c.post(f"{self.base}/api/notes", json=payload, headers=self._headers())
        r.raise_for_status()
        return r.json()

    async def list_changes(self) -> list[dict]:
        c = self._client()
        r = await c.get(f"{self.base}/api/changes", headers=self._headers())
        r.raise_for_status()
        return list(r.json().get("notes") or [])


def _format_note(n: dict, lid: int) -> dict:
    return {
        "id": n["id"],
        "note_id": n["id"],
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
    user_label_cache: dict[tuple[tuple[str, ...], tuple[str, ...]], tuple[int, float]] = {}
    group_label_cache: dict[tuple[tuple[str, ...], tuple[str, ...]], tuple[int, float]] = {}
    server = build_server(
        SERVER,
        "Client relationship notes (calls, meetings). Only notes every participant (or division policy for desk-shared notes) can see are returned.",
        jwks=jwks,
    )

    async def _intern_and_filter(
        notes: list[dict],
        call,
        *,
        desk_only: bool,
        guard_started: float,
    ) -> list[dict]:
        if not notes:
            return []
        parsed: list[tuple[dict, str, tuple[tuple[str, ...], tuple[str, ...]]]] = []
        missing_groups: list[tuple[tuple[str, ...], tuple[str, ...]]] = []
        seen_mg: set[tuple[tuple[str, ...], tuple[str, ...]]] = set()
        missing_users: list[tuple[tuple[str, ...], tuple[str, ...]]] = []
        seen_mu: set[tuple[tuple[str, ...], tuple[str, ...]]] = set()

        for n in notes:
            excluded = _clean_group_list(n.get("excluded_groups"))
            if excluded is None:
                log.warning("crm-mcp: dropping note %r with malformed excluded_groups", n.get("id"))
                continue
            groups = _clean_group_list(n.get("groups"))
            if desk_only:
                if not groups:
                    continue
                key = (tuple(groups), tuple(excluded))
                parsed.append((n, "group", key))
                if key not in group_label_cache and key not in seen_mg:
                    seen_mg.add(key)
                    missing_groups.append(key)
                continue
            acl = _clean_user_acl(n.get("acl"))
            if groups is None or acl is None:
                log.warning("crm-mcp: dropping note %r with malformed groups/acl", n.get("id"))
                continue
            if not groups and not acl:
                log.warning(
                    "crm-mcp: dropping note %r missing both groups and acl (fail-closed)", n.get("id")
                )
                continue
            if groups:
                key = (tuple(groups), tuple(excluded))
                parsed.append((n, "group", key))
                if key not in group_label_cache and key not in seen_mg:
                    seen_mg.add(key)
                    missing_groups.append(key)
            else:
                key = (tuple(acl), tuple(excluded))
                parsed.append((n, "user", key))
                if key not in user_label_cache and key not in seen_mu:
                    seen_mu.add(key)
                    missing_users.append(key)

        if not parsed:
            return []

        interned_any = False
        if missing_groups or missing_users:
            sem = asyncio.Semaphore(_LABEL_INTERN_CONCURRENCY)

            async def _intern_group(key: tuple[tuple[str, ...], tuple[str, ...]]) -> bool:
                g_key, n_key = key
                async with sem:
                    try:
                        lid = await core.intern_label(all_of=list(g_key), none_of=list(n_key))
                    except httpx.HTTPStatusError as exc:
                        if exc.response.status_code in (400, 422):
                            log.warning(
                                "crm-mcp: dropping notes after policy-svc rejected group label (%s)",
                                exc.response.status_code,
                            )
                            return False
                        raise
                    group_label_cache[key] = (lid, time.monotonic())
                    return True

            async def _intern_user(key: tuple[tuple[str, ...], tuple[str, ...]]) -> bool:
                u_key, n_key = key
                async with sem:
                    try:
                        lid = await core.intern_label(
                            any_of=[f"user:{u}" for u in u_key], none_of=list(n_key)
                        )
                    except httpx.HTTPStatusError as exc:
                        if exc.response.status_code in (400, 422):
                            log.warning(
                                "crm-mcp: dropping notes after policy-svc rejected user label (%s)",
                                exc.response.status_code,
                            )
                            return False
                        raise
                    user_label_cache[key] = (lid, time.monotonic())
                    return True

            results = await asyncio.gather(
                *(_intern_group(k) for k in missing_groups),
                *(_intern_user(k) for k in missing_users),
            )
            interned_any = any(results)

        labeled: list[tuple[dict, int, float]] = []
        for n, kind, key in parsed:
            entry = group_label_cache.get(key) if kind == "group" else user_label_cache.get(key)
            if entry is not None:
                labeled.append((n, entry[0], entry[1]))
        if not labeled:
            return []

        if interned_any or any(cached_at >= guard_started for _n, _lid, cached_at in labeled):
            permitted = set(
                (await core.epoch(call.claims.space, call.claims.epoch, max_age=0)).permitted_label_ids
            )
        else:
            permitted = set(call.permitted)
        return [_format_note(n, lid) for n, lid, _ts in labeled if lid in permitted]

    async def _label_and_filter(notes: list[dict], call, *, guard_started: float = 0.0) -> list[dict]:
        return await _intern_and_filter(notes, call, desk_only=False, guard_started=guard_started)

    async def shared_desk(notes: list[dict], call, *, guard_started: float = 0.0) -> list[dict]:
        return await _intern_and_filter(notes, call, desk_only=True, guard_started=guard_started)

    @server.tool(
        name="search",
        description="Search notes of client calls and meetings: what a client or investor said, asked for or was told, and "
        "the history of the relationship. Returns whole notes. Use it to prepare for a call.",
    )
    async def search(query: str = "", limit: int = 10) -> CallToolResult:
        guard_started = time.monotonic()
        try:
            call = await guard.check("search")
        except PermissionError as exc:
            return refused(exc)
        limit = max(1, min(limit, 50))
        if call.epoch.kind == SpaceKind.DIVISION:
            desk_notes = await crm.search_desk(query)
            items = (await shared_desk(desk_notes, call, guard_started=guard_started))[:limit]
            return await labeled_result(call, core, SERVER, items)
        notes, truncated = await crm.search_shared(call.epoch.participants, query)
        items = (await _label_and_filter(notes, call, guard_started=guard_started))[:limit]
        res = await labeled_result(call, core, SERVER, items)
        if truncated and res.content:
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

    @server.tool(
        name="get",
        description="Read one client call or meeting note by its id, such as one that is cited. Search returns whole notes already.",
    )
    async def get(note_id: str) -> CallToolResult:
        guard_started = time.monotonic()
        try:
            call = await guard.check("get")
        except PermissionError as exc:
            return refused(exc)
        if call.epoch.kind == SpaceKind.DIVISION:
            note = await crm.get_desk(note_id)
            items = await shared_desk([note] if note else [], call, guard_started=guard_started)
            if not items:
                return text_result(
                    json.dumps(
                        {
                            "error": "no such note",
                            "lookup_tools": ["crm__search"],
                            "hint": "Call crm__search to find readable CRM note_ids.",
                        }
                    ),
                    is_error=True,
                )
            return await labeled_result(call, core, SERVER, items)
        note = await crm.get_shared(call.epoch.participants, note_id)
        items = await _label_and_filter([note] if note else [], call, guard_started=guard_started)
        if not items:
            return text_result(
                json.dumps(
                    {
                        "error": "no such note",
                        "lookup_tools": ["crm__search"],
                        "hint": "Call crm__search to find readable CRM note_ids.",
                    }
                ),
                is_error=True,
            )
        return await labeled_result(call, core, SERVER, items)

    @server.tool(
        name="create_note",
        description="Save a structured client call or meeting note back into the CRM with explicit ACL (principal_ids from conclave__list_people) or desk group permissions (group_ids from conclave__list_groups). Requires human approval by default; enforces DLP and IFC flow checks.",
    )
    async def create_note(
        client: str,
        title: str,
        body: str,
        groups: list[str] | None = None,
        acl: list[str] | None = None,
        date: str | None = None,
        call_id: str | None = None,
    ) -> CallToolResult:
        try:
            call = await guard.check("create_note")
        except PermissionError as exc:
            return refused(exc)
        clean_client = (client or "").strip()
        clean_title = (title or "").strip()
        clean_body = (body or "").strip()
        clean_call_id = (call_id or "").strip()[:200] or None
        if not clean_client or not clean_title or not clean_body:
            missing = [
                k
                for k, v in (("client", clean_client), ("title", clean_title), ("body", clean_body))
                if not v
            ]
            return text_result(
                json.dumps({"error": "client, title, and body are required", "missing_parameters": missing}),
                is_error=True,
            )
        clean_groups = _clean_group_list(groups)
        clean_acl = _clean_user_acl(acl)
        if clean_groups is None or clean_acl is None:
            return text_result(
                json.dumps(
                    {
                        "error": "invalid groups or acl list",
                        "invalid_parameters": [
                            *(["groups"] if clean_groups is None else []),
                            *(["acl"] if clean_acl is None else []),
                        ],
                        "lookup_tools": ["conclave__list_groups", "conclave__list_people"],
                    }
                ),
                is_error=True,
            )

        rt_cfg = await core.runtime_config(max_age=2.0)
        dlp_err = _scan_write_dlp(
            f"{clean_client}\n{clean_title}\n{clean_body}", str(rt_cfg.get("export_deny_regex") or "")
        )
        if dlp_err:
            return _meta_result(
                call, {"status": "declined", "reason": dlp_err}, status="declined", is_error=True
            )

        async def _verify_crm_flow() -> tuple[int, list[str]] | CallToolResult:
            label_info = await core.label_set_info(call.claims.task_id)
            task_labels = sorted({int(x) for x in (label_info.get("label_ids") or [])})

            if call.epoch.kind == SpaceKind.DIVISION:
                if not clean_groups:
                    return text_result(
                        json.dumps(
                            {
                                "error": "in a division room, specify explicit desk groups for the CRM note",
                                "missing_parameters": ["groups"],
                                "lookup_tools": ["conclave__list_groups"],
                                "hint": "Call conclave__list_groups to get valid desk group_ids for this division room.",
                            }
                        ),
                        is_error=True,
                    )
                lid = await core.intern_label(all_of=clean_groups)
                permitted = set(
                    (await core.epoch(call.claims.space, call.claims.epoch, max_age=0)).permitted_label_ids
                )
                if lid not in permitted:
                    return _meta_result(
                        call,
                        {
                            "status": "declined",
                            "reason": "target groups are outside this room's permitted scope",
                        },
                        status="declined",
                        is_error=True,
                    )
                if task_labels:
                    target_reads = await core.permitted_for_declared([clean_groups])
                    if not set(task_labels) <= target_reads:
                        return _meta_result(
                            call,
                            {
                                "status": "declined",
                                "reason": "target groups are less restrictive than the data this task has read",
                            },
                            status="declined",
                            is_error=True,
                        )
                return lid, []

            if clean_groups:
                lid = await core.intern_label(all_of=clean_groups)
                permitted = set(
                    (await core.epoch(call.claims.space, call.claims.epoch, max_age=0)).permitted_label_ids
                )
                if lid not in permitted:
                    return _meta_result(
                        call,
                        {
                            "status": "declined",
                            "reason": "target groups are outside this room's permitted scope",
                        },
                        status="declined",
                        is_error=True,
                    )
                if task_labels:
                    target_reads = await core.permitted_for_declared([clean_groups])
                    if not set(task_labels) <= target_reads:
                        return _meta_result(
                            call,
                            {
                                "status": "declined",
                                "reason": "target groups are less restrictive than the data this task has read",
                            },
                            status="declined",
                            is_error=True,
                        )
                note_acl = clean_acl
                if note_acl and task_labels and not await core.flow_allowed(task_labels, note_acl):
                    return _meta_result(
                        call,
                        {
                            "status": "declined",
                            "reason": "This note includes information that not all target ACL recipients may read.",
                        },
                        status="declined",
                        is_error=True,
                    )
                return lid, note_acl

            note_acl = clean_acl or sorted(set(call.epoch.participants or [call.claims.requested_by]))
            if task_labels and not await core.flow_allowed(task_labels, note_acl):
                return _meta_result(
                    call,
                    {
                        "status": "declined",
                        "reason": "This note includes information that not all target ACL recipients may read.",
                    },
                    status="declined",
                    is_error=True,
                )
            lid = await core.intern_label(any_of=[f"user:{u}" for u in note_acl])
            return lid, note_acl

        checked = await _verify_crm_flow()
        if isinstance(checked, CallToolResult):
            return checked
        lid, note_acl = checked

        gate_args = {
            "client": clean_client,
            "title": clean_title,
            "body": clean_body,
            **({"groups": clean_groups} if clean_groups else {}),
            **({"acl": clean_acl} if clean_acl else {}),
            **({"date": date.strip()} if date and date.strip() else {}),
        }
        gate = await core.check_tool_approval(
            call.claims.task_id, f"{SERVER}.create_note", gate_args, call_id=clean_call_id
        )
        if gate.get("status") == "approval_required":
            return _meta_result(
                call,
                {
                    "status": "approval_required",
                    "approval_id": gate.get("approval_id"),
                    "approver": gate.get("approver"),
                },
                status="approval_required",
                approval_id=gate.get("approval_id"),
            )
        if gate.get("status") not in ("ok", "approved"):
            return _meta_result(
                call,
                {"status": "declined", "reason": gate.get("reason") or "not approved"},
                status="declined",
                approval_id=gate.get("approval_id"),
                is_error=True,
            )

        rechecked = await _verify_crm_flow()
        if isinstance(rechecked, CallToolResult):
            return rechecked
        lid, note_acl = rechecked

        idem_key = f"{call.claims.task_id}:{clean_call_id}" if clean_call_id else None
        created = await crm.create_note(
            {
                "client": clean_client,
                "title": clean_title,
                "body": clean_body,
                "acl": note_acl,
                "groups": clean_groups,
                "author": call.claims.requested_by,
                **({"date": date.strip()} if date and date.strip() else {}),
                **({"idempotency_key": idem_key} if idem_key else {}),
            }
        )
        try:
            await core.emit_events(
                [{"server": SERVER, "kind": "created", "source_id": created["id"], "label_ids": [lid]}]
            )
        except Exception:
            log.warning("a new note was saved but not announced", exc_info=True)
        return _meta_result(
            call,
            {
                "ok": True,
                "note_id": created["id"],
                "client": created["client"],
                "title": created["title"],
                "date": created.get("date"),
                "groups": clean_groups,
                "acl": note_acl,
            },
            label_ids=[lid],
            approval_id=gate.get("approval_id"),
        )

    return server


def main() -> None:
    from crm_mcp.changes import start_change_watcher

    core = CoreClient(SERVER)
    watcher_core = CoreClient(SERVER)
    crm = CrmClient()
    stop = start_change_watcher(watcher_core, crm)
    try:
        serve(create(core=core, crm=crm), 8203)
    finally:
        stop.set()
