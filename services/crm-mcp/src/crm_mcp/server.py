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
import os

import httpx
from conclave_contracts import SpaceKind
from conclave_mcp_kit import CoreClient, Guard, build_server, labeled_result, refused, serve, text_result
from mcp.types import CallToolResult

SERVER = "crm"
MAX_SCAN_PER_PARTICIPANT = 2000
PAGE_SIZE = 500


class CrmClient:
    def __init__(self, base: str | None = None, key: str | None = None, transport: httpx.AsyncBaseTransport | None = None):
        self.base = (base or os.environ.get("CRM_URL", "http://localhost:8290")).rstrip("/")
        self.key = key or os.environ.get("CRM_API_KEY", "dev-crm-key")
        self.transport = transport

    def _client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            timeout=10,
            transport=self.transport,
            headers={"Authorization": f"Bearer {self.key}"},
        )

    async def _search_paginated(self, client: httpx.AsyncClient, params: dict, headers: dict) -> list[dict]:
        collected: list[dict] = []
        offset = 0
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
        return collected

    async def search_as(self, user: str, q: str, limit: int = PAGE_SIZE) -> list[dict]:
        async with self._client() as c:
            return await self._search_paginated(c, {"q": q}, {"X-On-Behalf-Of": user})

    async def search_many(self, users: list[str], q: str) -> list[list[dict]]:
        if not users:
            return []
        async with self._client() as c:
            return list(
                await asyncio.gather(
                    *(self._search_paginated(c, {"q": q}, {"X-On-Behalf-Of": u}) for u in users)
                )
            )

    async def search_desk(self, q: str) -> list[dict]:
        async with self._client() as c:
            return await self._search_paginated(c, {"q": q, "scope": "desk"}, {})

    async def get_as(self, user: str, note_id: str) -> dict | None:
        async with self._client() as c:
            r = await c.get(f"{self.base}/api/notes/{note_id}", headers={"X-On-Behalf-Of": user})
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.json()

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
    user_label_cache: dict[tuple[str, ...], int] = {}
    group_label_cache: dict[tuple[str, ...], int] = {}
    server = build_server(
        SERVER,
        "Client relationship notes (calls, meetings). Only notes every participant (or division policy for desk-shared notes) can see are returned.",
        jwks=jwks,
    )

    async def label_for_users(acl: list[str]) -> int:
        key = tuple(sorted(set(acl)))
        if key not in user_label_cache:
            user_label_cache[key] = await core.intern_label(any_of=[f"user:{u}" for u in key])
        return user_label_cache[key]

    async def label_for_groups(groups: list[str]) -> int:
        key = tuple(sorted({g.strip() for g in groups if g and g.strip()}))
        if key not in group_label_cache:
            group_label_cache[key] = await core.intern_label(all_of=list(key))
        return group_label_cache[key]

    async def shared_desk(notes: list[dict], call) -> list[dict]:
        desk_notes = [n for n in notes if n.get("groups")]
        if not desk_notes:
            return []
        labeled = [(n, await label_for_groups(n["groups"])) for n in desk_notes]
        permitted = set((await core.epoch(call.claims.space, call.claims.epoch, max_age=0)).permitted_label_ids)
        return [_format_note(n, lid) for n, lid in labeled if lid in permitted]

    async def shared(notes_by_user: list[list[dict]], call) -> list[dict]:
        if not notes_by_user:
            return []
        common = set.intersection(*({n["id"] for n in notes} for notes in notes_by_user))
        notes = [n for n in notes_by_user[0] if n["id"] in common]
        labeled = [
            (
                n,
                await (label_for_groups(n["groups"]) if n.get("groups") else label_for_users(n.get("acl", []))),
            )
            for n in notes
        ]
        # Interning may have just added labels to this epoch, so read its permitted set fresh.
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
        per_user = await crm.search_many(call.epoch.participants, query)
        items = (await shared(per_user, call))[:limit]
        return await labeled_result(call, core, SERVER, items)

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
        per_user = await crm.get_many(call.epoch.participants, note_id)
        items = await shared(per_user, call)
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
