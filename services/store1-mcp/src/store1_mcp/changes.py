"""Report warehouse record changes to core's event stream (ids and labels only)."""

from __future__ import annotations

import asyncio
import logging
import os
import threading
import time
from collections.abc import Callable

from conclave_mcp_kit import CoreClient
from conclave_mcp_kit.stores import connect

log = logging.getLogger("conclave.store1.changes")
DEFAULT_POLL_SECONDS = 15.0
PRUNE_SECONDS = 3600.0


async def poll_changes(
    core: CoreClient,
    url: str,
    *,
    consumer: str = "store1-mcp",
    limit: int = 200,
) -> int:
    """Drain newly inserted/updated record metadata and post ``data.changed`` events to core.

    Starts at the current tail when first initialized so booting does not replay historic seed rows.
    If posting to core fails, the cursor transaction rolls back so the next poll retries without losing changes.
    """
    conn = await connect(url, application_name="store1-change-watcher")
    try:
        total = 0
        while True:  # after a bulk load many batches are waiting
            rows, recorded = await _pass_on(conn, core, consumer, limit)
            total += recorded
            if rows < limit:
                return total
    finally:
        await conn.close()


async def _pass_on(conn, core: CoreClient, consumer: str, limit: int) -> tuple[int, int]:
    """One batch in one transaction: how many log rows it covered and how many events core recorded."""
    async with conn.transaction():
        xmin = (
            await (await conn.execute("select pg_snapshot_xmin(pg_current_snapshot())::text as x")).fetchone()
        )["x"]
        await conn.execute(
            """
            insert into record_change_cursor (consumer, last_txid, last_seq)
            values (%s, %s::xid8, 0)
            on conflict (consumer) do nothing
            """,
            (consumer, xmin),
        )
        cur = await (
            await conn.execute(
                """
                select last_txid::text as last_txid, last_seq
                from record_change_cursor
                where consumer = %s
                for update skip locked
                """,
                (consumer,),
            )
        ).fetchone()
        if not cur:
            return 0, 0
        rows = await (
            await conn.execute(
                """
                select txid::text as txid, seq, record_id, kind, label_id, op
                from record_change_log
                where (txid, seq) > (%s::xid8, %s) and txid < %s::xid8
                order by txid, seq
                limit %s
                """,
                (cur["last_txid"], cur["last_seq"], xmin, limit),
            )
        ).fetchall()
        if not rows:
            return 0, 0

        # Combine multiple edits to the same record within one poll batch, keeping 'added' if it was created here.
        merged: dict[tuple[str, str, int], str] = {}
        for r in rows:
            key = (r["record_id"], r["kind"], int(r["label_id"]))
            if merged.get(key) != "added":
                merged[key] = r["op"]
        events = [
            {
                "kind": "data.changed",
                "ref_id": record_id,
                "label_ids": [label_id],
                "payload": {"store": "store1", "kind": kind, "op": op},
            }
            for (record_id, kind, label_id), op in merged.items()
        ]
        recorded = await core.emit_events(events)
        await conn.execute(
            """
            update record_change_cursor
            set last_txid = %s::xid8, last_seq = %s, updated_at = now()
            where consumer = %s
            """,
            (rows[-1]["txid"], rows[-1]["seq"], consumer),
        )
        return len(rows), recorded


async def prune_changes(url: str) -> int:
    """Remove changes that were passed on more than two weeks ago."""
    conn = await connect(url, application_name="store1-change-watcher")
    try:
        total = 0
        while True:
            async with conn.transaction():
                gone = (await (await conn.execute("select store1_prune_change_log() as n")).fetchone())["n"]
            total += gone
            if gone < 5000:
                return total
    finally:
        await conn.close()


def start_change_watcher(core: CoreClient, url_fn: Callable[[], str]) -> threading.Event:
    """Run ``poll_changes`` on a light background interval while the server runs."""
    stop = threading.Event()
    interval = float(os.environ.get("CONCLAVE_CHANGE_POLL_SECONDS", str(DEFAULT_POLL_SECONDS)))
    if interval <= 0:
        return stop

    def _run() -> None:
        async def _loop() -> None:
            pruned = 0.0
            while not stop.is_set():
                try:
                    await poll_changes(core, url_fn())
                    if time.monotonic() - pruned > PRUNE_SECONDS:
                        pruned = time.monotonic()
                        await prune_changes(url_fn())
                except Exception as exc:  # noqa: BLE001 - transient DB or core hiccups retry next tick
                    log.warning("store1 change poll failed: %s", exc)
                await asyncio.to_thread(stop.wait, interval)

        asyncio.run(_loop())

    threading.Thread(target=_run, name="store1-change-watcher", daemon=True).start()
    return stop
