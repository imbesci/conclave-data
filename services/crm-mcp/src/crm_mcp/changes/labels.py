from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx

from crm_mcp.access_lists import _clean_group_list, _clean_user_acl
from crm_mcp.changes.settings import _LABEL_INTERN_CONCURRENCY

log = logging.getLogger("conclave.crm.changes")


class LabelLookup:
    @staticmethod
    def _label_spec(item: dict[str, Any]) -> tuple[str, tuple[tuple[str, ...], tuple[str, ...]]] | None:
        nid = str(item.get("id") or "")
        excluded_list = _clean_group_list(item.get("excluded_groups"))
        groups_list = _clean_group_list(item.get("groups"))
        users_list = _clean_user_acl(item.get("acl"))
        if excluded_list is None or groups_list is None or users_list is None:
            log.warning("skipping CRM change for note %s: malformed groups/excluded_groups/acl", nid)
            return None
        excluded = tuple(excluded_list)
        if groups_list:
            return ("group", (tuple(groups_list), excluded))
        if not users_list:
            return None
        return ("user", (tuple(users_list), excluded))

    async def _intern_spec(
        self, kind: str, key: tuple[tuple[str, ...], tuple[str, ...]], nid: str = ""
    ) -> int | None:
        try:
            if kind == "group":
                if key not in self._group_labels:
                    groups, excluded = key
                    self._group_labels[key] = await self.core.intern_label(
                        all_of=list(groups), none_of=list(excluded)
                    )
                return self._group_labels[key]
            if key not in self._user_labels:
                users, excluded = key
                self._user_labels[key] = await self.core.intern_label(
                    any_of=[f"user:{u}" for u in users], none_of=list(excluded)
                )
            return self._user_labels[key]
        except httpx.HTTPStatusError as exc:
            if exc.response is not None and exc.response.status_code in (400, 422):
                log.warning(
                    "skipping CRM change for note %s: policy-svc rejected label (%s)",
                    nid,
                    exc.response.status_code,
                )
                return None
            raise

    async def _label_for(self, item: dict[str, Any]) -> int | None:
        spec = self._label_spec(item)
        if spec is None:
            return None
        kind, key = spec
        return await self._intern_spec(kind, key, str(item.get("id") or ""))

    async def _resolve_changed_labels(
        self, changed: list[tuple[dict[str, Any], str | None]]
    ) -> list[tuple[dict[str, Any], str | None, int]]:
        """Deduplicate label specs across changed notes and intern uncached labels concurrently."""
        parsed: list[tuple[dict[str, Any], str | None, str, tuple[tuple[str, ...], tuple[str, ...]]]] = []
        missing: list[tuple[str, tuple[tuple[str, ...], tuple[str, ...]], str]] = []
        seen_missing: set[tuple[str, tuple[tuple[str, ...], tuple[str, ...]]]] = set()

        for it, prev in changed:
            spec = self._label_spec(it)
            if spec is None:
                continue
            kind, key = spec
            parsed.append((it, prev, kind, key))
            cache = self._group_labels if kind == "group" else self._user_labels
            if key not in cache and (kind, key) not in seen_missing:
                seen_missing.add((kind, key))
                missing.append((kind, key, str(it.get("id") or "")))

        if missing:
            sem = asyncio.Semaphore(_LABEL_INTERN_CONCURRENCY)

            async def _run(kind: str, key: tuple[tuple[str, ...], tuple[str, ...]], nid: str) -> None:
                async with sem:
                    await self._intern_spec(kind, key, nid)

            await asyncio.gather(*(_run(k, key, nid) for k, key, nid in missing))

        out: list[tuple[dict[str, Any], str | None, int]] = []
        for it, prev, kind, key in parsed:
            lid = self._group_labels.get(key) if kind == "group" else self._user_labels.get(key)
            if lid is not None:
                out.append((it, prev, lid))
        return out
