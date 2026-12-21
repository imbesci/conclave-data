"""Store 3 MCP server: the client-relationship system, which only understands per-user ACLs.

The CRM cannot apply our labels, so this server asks it once per participant and keeps only notes every
participant can already see. Each note's ACL becomes a label, ``any_of: [user:<id>, ...]``, interned in the
catalog, and the note is returned only if that label is in the epoch's permitted set. In a division space the
audience is declared by policy rather than by people, so per-user notes never qualify there.
"""

from __future__ import annotations

import os

import httpx
from conclave_contracts import SpaceKind
from conclave_mcp_kit import CoreClient, Guard, build_server, labeled_result, refused, serve, text_result
from mcp.types import CallToolResult

SERVER = "crm"


class CrmClient:
    def __init__(self, base: str | None = None, key: str | None = None, transport: httpx.AsyncBaseTransport | None = None):
        self.base = (base or os.environ.get("CRM_URL", "http://localhost:8290")).rstrip("/")
        self.key = key or os.environ.get("CRM_API_KEY", "dev-crm-key")
        self.transport = transport

    async def search_as(self, user: str, q: str, limit: int) -> list[dict]:
        async with httpx.AsyncClient(timeout=10, transport=self.transport) as c:
            r = await c.get(
                f"{self.base}/api/notes",
                params={"q": q, "limit": limit},
                headers={"Authorization": f"Bearer {self.key}", "X-On-Behalf-Of": user},
            )
            r.raise_for_status()
            return r.json()["notes"]

    async def get_as(self, user: str, note_id: str) -> dict | None:
        async with httpx.AsyncClient(timeout=10, transport=self.transport) as c:
            r = await c.get(
                f"{self.base}/api/notes/{note_id}",
                headers={"Authorization": f"Bearer {self.key}", "X-On-Behalf-Of": user},
            )
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.json()


def create(core: CoreClient | None = None, crm: CrmClient | None = None, jwks: dict | None = None):
    core = core or CoreClient(SERVER)
    crm = crm or CrmClient()
    guard = Guard(SERVER, core)
    label_cache: dict[tuple[str, ...], int] = {}
    server = build_server(
        SERVER,
        "Client relationship notes (calls, meetings). Only notes every participant can already see are returned.",
        jwks=jwks,
    )

    async def label_for(acl: list[str]) -> int:
        key = tuple(sorted(set(acl)))
        if key not in label_cache:
            label_cache[key] = await core.intern_label(any_of=[f"user:{u}" for u in key])
        return label_cache[key]

    async def shared(notes_by_user: list[list[dict]], call, *, query: str = "") -> list[dict]:
        if not notes_by_user:
            return []
        common = set.intersection(*({n["id"] for n in notes} for notes in notes_by_user))
        notes = [n for n in notes_by_user[0] if n["id"] in common]
        labeled = [(n, await label_for(n["acl"])) for n in notes]
        # Interning may have just added labels to this epoch, so read its permitted set fresh.
        permitted = set((await core.epoch(call.claims.space, call.claims.epoch, max_age=0)).permitted_label_ids)
        return [
            {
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
            for n, lid in labeled
            if lid in permitted
        ]

    @server.tool(name="search", description="Search client call and meeting notes.")
    async def search(query: str = "", limit: int = 10) -> CallToolResult:
        try:
            call = await guard.check("search")
        except PermissionError as exc:
            return refused(exc)
        if call.epoch.kind == SpaceKind.DIVISION:
            return await labeled_result(call, core, SERVER, [])
        limit = max(1, min(limit, 50))
        per_user = [await crm.search_as(u, query, 100) for u in call.epoch.participants]
        items = (await shared(per_user, call, query=query.strip()))[:limit]
        return await labeled_result(call, core, SERVER, items)

    @server.tool(name="get", description="Fetch one client note by id.")
    async def get(note_id: str) -> CallToolResult:
        try:
            call = await guard.check("get")
        except PermissionError as exc:
            return refused(exc)
        if call.epoch.kind == SpaceKind.DIVISION:
            return text_result("no such note", is_error=True)
        per_user = []
        for u in call.epoch.participants:
            note = await crm.get_as(u, note_id)
            per_user.append([note] if note else [])
        items = await shared(per_user, call)
        if not items:
            return text_result("no such note", is_error=True)
        return await labeled_result(call, core, SERVER, items)

    return server


def main() -> None:
    serve(create(), 8203)
