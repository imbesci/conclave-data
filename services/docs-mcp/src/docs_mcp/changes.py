"""Report research document additions and updates to core's event stream (ids and labels only)."""

from __future__ import annotations

import asyncio
import logging
import os
import threading
from collections.abc import Callable

from conclave_mcp_kit import CoreClient
from conclave_mcp_kit.stores import connect

log = logging.getLogger("conclave.docs.changes")
DEFAULT_POLL_SECONDS = 15.0


async def poll_changes(
    core: CoreClient,
    url: str,
    *,
    consumer: str = "docs-mcp",
    limit: int = 200,
) -> int:
    """Drain newly added or changed document metadata and post ``document.added`` / ``document.changed`` to core."""
    conn = await connect(url, application_name="docs-change-watcher")
    try:
        async with conn.transaction():
            await conn.execute(
                """
                insert into document_change_cursor (consumer, last_seq)
                values (%s, coalesce((select max(seq) from document_change_log), 0))
                on conflict (consumer) do nothing
                """,
                (consumer,),
            )
            cur = await (
                await conn.execute(
                    "select last_seq from document_change_cursor where consumer = %s for update skip locked",
                    (consumer,),
                )
            ).fetchone()
            if not cur:
                return 0
            rows = await (
                await conn.execute(
                    """
                    select seq, doc_id, label_id, kind
                    from document_change_log
                    where seq > %s
                    order by seq
                    limit %s
                    """,
                    (cur["last_seq"], limit),
                )
            ).fetchall()
            if not rows:
                return 0

            # Collapse chunk inserts for a newly added document into one document.added event.
            merged: dict[tuple[str, int], str] = {}
            for r in rows:
                key = (r["doc_id"], int(r["label_id"]))
                if merged.get(key) != "document.added":
                    merged[key] = r["kind"]
            events = [
                {
                    "kind": kind,
                    "ref_id": doc_id,
                    "label_ids": [label_id],
                    "payload": {"store": "docs"},
                }
                for (doc_id, label_id), kind in merged.items()
            ]
            recorded = await core.emit_events(events)
            await conn.execute(
                "update document_change_cursor set last_seq = %s, updated_at = now() where consumer = %s",
                (rows[-1]["seq"], consumer),
            )
            return recorded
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
            while not stop.is_set():
                try:
                    await poll_changes(core, url_fn())
                except Exception as exc:  # noqa: BLE001 - retry on next tick
                    log.warning("docs change poll failed: %s", exc)
                await asyncio.to_thread(stop.wait, interval)

        asyncio.run(_loop())

    threading.Thread(target=_run, name="docs-change-watcher", daemon=True).start()
    return stop
