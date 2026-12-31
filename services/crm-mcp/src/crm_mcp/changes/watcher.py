from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import threading
import uuid
from typing import Any

from conclave_mcp_kit import CoreClient, start_poll_loop
from conclave_mcp_kit.stores import connect

from crm_mcp.changes.labels import LabelLookup
from crm_mcp.changes.settings import DEFAULT_LEASE_SECONDS, DEFAULT_POLL_SECONDS, state_url

log = logging.getLogger("conclave.crm.changes")


class CrmChangeWatcher(LabelLookup):
    """Polls CRM note ids, digests and ACLs (never note content) and reports additions/changes to core.

    Persists its last-seen digest map in Postgres (``crm_change_cursor``) using a short-lived lease and
    cursor-versioned idempotency keys so restarts never miss edits made during downtime, concurrent or crashed
    replicas avoid duplicate events, and Postgres locks/transactions are never held across external HTTP calls.
    """

    def __init__(
        self,
        core: CoreClient,
        crm: Any,
        *,
        db_url: str | None = None,
        consumer: str = "crm-mcp",
        lease_seconds: float = DEFAULT_LEASE_SECONDS,
    ) -> None:
        self.core = core
        self.crm = crm
        self.db_url = db_url
        self.consumer = consumer
        self.lease_seconds = max(5.0, lease_seconds)
        self._user_labels: dict[tuple[tuple[str, ...], tuple[str, ...]], int] = {}
        self._group_labels: dict[tuple[tuple[str, ...], tuple[str, ...]], int] = {}

    async def _renew_lease_loop(self, db_url: str, token: str) -> None:
        interval = max(1.0, self.lease_seconds / 2.0)
        while True:
            await asyncio.sleep(interval)
            try:
                async with (
                    await connect(db_url, application_name="crm-change-watcher") as conn,
                    conn.transaction(),
                ):
                    cur = await conn.execute(
                        """
                        update crm_change_cursor
                        set lease_until = now() + make_interval(secs => %s)
                        where consumer = %s and lease_owner = %s
                        """,
                        (self.lease_seconds, self.consumer, token),
                    )
                    if getattr(cur, "rowcount", None) == 0:
                        log.warning("crm_change_cursor lease lost during renewal for %s", self.consumer)
                        return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("failed to renew crm_change_cursor lease for %s: %s", self.consumer, exc)

    async def _release_lease(self, db_url: str, token: str) -> None:
        try:
            async with (
                await connect(db_url, application_name="crm-change-watcher") as conn,
                conn.transaction(),
            ):
                await conn.execute(
                    """
                    update crm_change_cursor
                    set lease_owner = null, lease_until = null
                    where consumer = %s and lease_owner = %s
                    """,
                    (self.consumer, token),
                )
        except Exception as exc:
            log.warning("failed to release crm_change_cursor lease for %s: %s", self.consumer, exc)

    async def _poll_under_lease(
        self, db_url, token, initialized, seen: dict[str, str], cursor_version
    ) -> int:
        renew_task = asyncio.create_task(self._renew_lease_loop(db_url, token))
        try:
            items = await self.crm.list_changes()
            current = {str(it["id"]): str(it["digest"]) for it in items}
            if not initialized:
                recorded = 0
            else:
                changed: list[tuple[dict[str, Any], str | None]] = []
                for it in items:
                    nid = str(it["id"])
                    digest = str(it["digest"])
                    prev = seen.get(nid)
                    if prev != digest:
                        changed.append((it, prev))
                resolved = await self._resolve_changed_labels(changed) if changed else []
                events = []
                for it, prev, label_id in resolved:
                    raw_key = f"crm:{self.consumer}:{cursor_version}:{it['id']}:{it['digest']}"
                    if len(raw_key) > 200:
                        pair_hash = hashlib.sha256(f"{it['id']}:{it['digest']}".encode()).hexdigest()[:40]
                        idemp_key = f"crm:{self.consumer}:{cursor_version}:h:{pair_hash}"[:200]
                    else:
                        idemp_key = raw_key
                    events.append(
                        {
                            "kind": "data.changed",
                            "ref_id": str(it["id"]),
                            "label_ids": [label_id],
                            "idempotency_key": idemp_key,
                            "payload": {
                                "store": "crm",
                                "kind": "note",
                                "op": "added" if prev is None else "changed",
                            },
                        }
                    )
                recorded = await self.core.emit_events(events) if events else 0
        except BaseException:
            renew_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await renew_task
            await self._release_lease(db_url, token)
            raise
        else:
            renew_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await renew_task

        async with (
            await connect(db_url, application_name="crm-change-watcher") as conn,
            conn.transaction(),
        ):
            if not initialized:
                res = await conn.execute(
                    """
                    update crm_change_cursor
                    set seen = %s::jsonb, initialized = true, cursor_version = cursor_version + 1,
                        updated_at = now(), lease_owner = null, lease_until = null
                    where consumer = %s and lease_owner = %s
                    """,
                    (json.dumps(current), self.consumer, token),
                )
            elif current != seen:
                res = await conn.execute(
                    """
                    update crm_change_cursor
                    set seen = %s::jsonb, cursor_version = cursor_version + 1,
                        updated_at = now(), lease_owner = null, lease_until = null
                    where consumer = %s and lease_owner = %s
                    """,
                    (json.dumps(current), self.consumer, token),
                )
            else:
                res = await conn.execute(
                    """
                    update crm_change_cursor
                    set lease_owner = null, lease_until = null
                    where consumer = %s and lease_owner = %s
                    """,
                    (self.consumer, token),
                )
            if getattr(res, "rowcount", None) == 0:
                log.warning(
                    "crm_change_cursor lease lost before phase 3 commit for consumer %s (token=%s)",
                    self.consumer,
                    token[:8],
                )
        return recorded

    async def poll(self) -> int:
        """Fetch current note digests and report any added or modified notes.

        The first poll for a consumer establishes the persisted baseline without emitting historic notes.
        If another replica holds a live lease on the cursor row, this poll returns 0 immediately.
        External HTTP calls run strictly outside any Postgres transaction or row lock.
        """
        db_url = self.db_url or state_url()
        token = uuid.uuid4().hex

        async with (
            await connect(db_url, application_name="crm-change-watcher") as conn,
            conn.transaction(),
        ):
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
                    update crm_change_cursor
                    set lease_owner = %s,
                        lease_until = now() + make_interval(secs => %s)
                    where consumer = %s
                      and (lease_until is null or lease_until <= now())
                    returning seen, initialized, cursor_version
                    """,
                    (token, self.lease_seconds, self.consumer),
                )
            ).fetchone()
        if not cur:
            return 0

        initialized = bool(cur["initialized"])
        seen: dict[str, str] = dict(cur["seen"] or {})
        cursor_version = int(cur.get("cursor_version") or 0)
        return await self._poll_under_lease(db_url, token, initialized, seen, cursor_version)


def start_change_watcher(core: CoreClient, crm: Any) -> threading.Event:
    """Run ``CrmChangeWatcher.poll`` on a light background interval while crm-mcp runs."""
    watcher = CrmChangeWatcher(core, crm)
    return start_poll_loop(
        "crm-change-watcher",
        watcher.poll,
        default_interval=DEFAULT_POLL_SECONDS,
        logger=log,
    )
