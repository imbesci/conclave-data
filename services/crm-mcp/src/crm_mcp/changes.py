"""Watch the CRM metadata feed for new or edited client notes and report ``data.changed`` to core."""

from __future__ import annotations

import json
import logging
import os
import threading
from typing import Any

import httpx
from conclave_mcp_kit import CoreClient, start_poll_loop
from conclave_mcp_kit.stores import connect

from .server import _clean_group_list, _clean_user_acl

log = logging.getLogger("conclave.crm.changes")
DEFAULT_POLL_SECONDS = 30.0


def state_url() -> str:
    return (
        os.environ.get("CRM_STATE_URL")
        or os.environ.get("STORE1_URL")
        or "postgresql://conclave_mcp_reader@localhost:5432/conclave_store1"
    )


class CrmChangeWatcher:
    """Polls CRM note ids, digests and ACLs (never note content) and reports additions/changes to core.

    Persists its last-seen digest map in Postgres (``crm_change_cursor``) under ``FOR UPDATE SKIP LOCKED`` so
    restarts never miss edits made during downtime and concurrent replicas never emit duplicate events.
    """

    def __init__(
        self,
        core: CoreClient,
        crm: Any,
        *,
        db_url: str | None = None,
        consumer: str = "crm-mcp",
    ) -> None:
        self.core = core
        self.crm = crm
        self.db_url = db_url
        self.consumer = consumer
        self._user_labels: dict[tuple[tuple[str, ...], tuple[str, ...]], int] = {}
        self._group_labels: dict[tuple[tuple[str, ...], tuple[str, ...]], int] = {}

    async def _label_for(self, item: dict[str, Any]) -> int | None:
        nid = str(item.get("id") or "")
        excluded_list = _clean_group_list(item.get("excluded_groups"))
        groups_list = _clean_group_list(item.get("groups"))
        users_list = _clean_user_acl(item.get("acl"))
        if excluded_list is None or groups_list is None or users_list is None:
            log.warning("skipping CRM change for note %s: malformed groups/excluded_groups/acl", nid)
            return None
        excluded = tuple(excluded_list)
        groups = tuple(groups_list)
        try:
            if groups:
                key = (groups, excluded)
                if key not in self._group_labels:
                    self._group_labels[key] = await self.core.intern_label(all_of=list(groups), none_of=list(excluded))
                return self._group_labels[key]
            users = tuple(users_list)
            if not users:
                return None
            key = (users, excluded)
            if key not in self._user_labels:
                self._user_labels[key] = await self.core.intern_label(
                    any_of=[f"user:{u}" for u in users], none_of=list(excluded)
                )
            return self._user_labels[key]
        except httpx.HTTPStatusError as exc:
            # P2-N13: A single note with unknown/rejected groups must not abort the poll or stall crm_change_cursor.
            if exc.response is not None and exc.response.status_code in (400, 422):
                log.warning(
                    "skipping CRM change for note %s: policy-svc rejected label (%s)",
                    nid,
                    exc.response.status_code,
                )
                return None
            raise

    async def poll(self) -> int:
        """Fetch current note digests and report any added or modified notes.

        The first poll for a consumer establishes the persisted baseline without emitting historic notes.
        If another replica holds the cursor row, this poll returns 0 immediately.
        """
        conn = await connect(self.db_url or state_url(), application_name="crm-change-watcher")
        try:
            async with conn.transaction():
                await conn.execute(
                    """
                    insert into crm_change_cursor (consumer)
                    values (%s)
                    on conflict (consumer) do nothing
                    """,
                    (self.consumer,),
                )
                cur = await (
                    await conn.execute(
                        """
                        select seen, initialized
                        from crm_change_cursor
                        where consumer = %s
                        for update skip locked
                        """,
                        (self.consumer,),
                    )
                ).fetchone()
                if not cur:
                    return 0

                items = await self.crm.list_changes()
                current = {str(it["id"]): str(it["digest"]) for it in items}
                if not cur["initialized"]:
                    await conn.execute(
                        """
                        update crm_change_cursor
                        set seen = %s::jsonb, initialized = true, updated_at = now()
                        where consumer = %s
                        """,
                        (json.dumps(current), self.consumer),
                    )
                    return 0

                seen: dict[str, str] = dict(cur["seen"] or {})
                events: list[dict[str, Any]] = []
                for it in items:
                    nid = str(it["id"])
                    digest = str(it["digest"])
                    prev = seen.get(nid)
                    if prev == digest:
                        continue
                    label_id = await self._label_for(it)
                    if label_id is None:
                        continue
                    events.append(
                        {
                            "kind": "data.changed",
                            "ref_id": nid,
                            "label_ids": [label_id],
                            "payload": {"store": "crm", "kind": "note", "op": "added" if prev is None else "changed"},
                        }
                    )
                recorded = await self.core.emit_events(events) if events else 0
                await conn.execute(
                    """
                    update crm_change_cursor
                    set seen = %s::jsonb, updated_at = now()
                    where consumer = %s
                    """,
                    (json.dumps(current), self.consumer),
                )
                return recorded
        finally:
            await conn.close()


def start_change_watcher(core: CoreClient, crm: Any) -> threading.Event:
    """Run ``CrmChangeWatcher.poll`` on a light background interval while crm-mcp runs."""
    watcher = CrmChangeWatcher(core, crm)
    return start_poll_loop(
        "crm-change-watcher",
        watcher.poll,
        default_interval=DEFAULT_POLL_SECONDS,
        logger=log,
    )
