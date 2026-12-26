"""Report warehouse record changes to core's event stream (ids and labels only)."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from typing import Any

from conclave_mcp_kit import ChangeLogSpec, CoreClient, poll_change_log, prune_change_log, start_poll_loop

log = logging.getLogger("conclave.store1.changes")
DEFAULT_POLL_SECONDS = 15.0
PRUNE_SECONDS = 3600.0


def _build_events(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    merged: dict[tuple[str, str, int], str] = {}
    for r in rows:
        key = (r["record_id"], r["kind"], int(r["label_id"]))
        if merged.get(key) != "added":
            merged[key] = r["op"]
    return [
        {
            "kind": "data.changed",
            "ref_id": record_id,
            "label_ids": [label_id],
            "payload": {"store": "store1", "kind": kind, "op": op},
        }
        for (record_id, kind, label_id), op in merged.items()
    ]


_SPEC = ChangeLogSpec(
    cursor_table="record_change_cursor",
    log_table="record_change_log",
    select_columns=("record_id", "kind", "label_id", "op"),
    prune_fn="store1_prune_change_log",
    app_name="store1-change-watcher",
    default_consumer="store1-mcp",
    build_events=_build_events,
)


async def poll_changes(core: CoreClient, url: str, *, consumer: str = "store1-mcp", limit: int = 200) -> int:
    return await poll_change_log(core, url, _SPEC, consumer=consumer, limit=limit)


async def prune_changes(url: str) -> int:
    return await prune_change_log(url, _SPEC)


def start_change_watcher(core: CoreClient, url_fn: Callable[[], str]) -> threading.Event:
    return start_poll_loop(
        "store1-change-watcher",
        lambda: poll_changes(core, url_fn()),
        default_interval=DEFAULT_POLL_SECONDS,
        prune_fn=lambda: prune_changes(url_fn()),
        prune_seconds=PRUNE_SECONDS,
        logger=log,
    )
