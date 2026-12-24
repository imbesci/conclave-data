"""Watch the CRM metadata feed for new or edited client notes and report ``data.changed`` to core."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
from typing import Any

from conclave_mcp_kit import CoreClient
from conclave_mcp_kit.stores import connect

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
        self._user_labels: dict[tuple[str, ...], int] = {}
        self._group_labels: dict[tuple[str, ...], int] = {}

    async def _label_for(self, item: dict[str, Any]) -> int:
        groups = tuple(sorted({str(g).strip() for g in item.get("groups") or [] if str(g).strip()}))
        if groups:
            if groups not in self._group_labels:
                self._group_labels[groups] = await self.core.intern_label(all_of=list(groups))
            return self._group_labels[groups]
        users = tuple(sorted({str(u).strip() for u in item.get("acl") or [] if str(u).strip()}))
        if users not in self._user_labels:
            self._user_labels[users] = await self.core.intern_label(any_of=[f"user:{u}" for u in users])
        return self._user_labels[users]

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
    stop = threading.Event()
    interval = float(os.environ.get("CONCLAVE_CHANGE_POLL_SECONDS", str(DEFAULT_POLL_SECONDS)))
    if interval <= 0:
        return stop
    watcher = CrmChangeWatcher(core, crm)

    def _run() -> None:
        async def _loop() -> None:
            while not stop.is_set():
                try:
                    await watcher.poll()
                except Exception as exc:  # noqa: BLE001 - retry on next tick
                    log.warning("crm change poll failed: %s", exc)
                await asyncio.to_thread(stop.wait, interval)

        asyncio.run(_loop())

    threading.Thread(target=_run, name="crm-change-watcher", daemon=True).start()
    return stop
