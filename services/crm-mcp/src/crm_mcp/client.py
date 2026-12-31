from __future__ import annotations

import asyncio
import os
import weakref
from urllib.parse import urlsplit

import httpx

from crm_mcp.access_lists import _clean_group_list, _clean_user_acl, _shared_query_params
from crm_mcp.settings import MAX_SCAN_PER_PARTICIPANT, PAGE_SIZE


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
