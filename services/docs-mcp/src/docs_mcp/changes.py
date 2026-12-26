"""Report research document additions and updates to core's event stream (ids and labels only)."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from typing import Any

from conclave_mcp_kit import ChangeLogSpec, CoreClient, poll_change_log, prune_change_log, start_poll_loop

log = logging.getLogger("conclave.docs.changes")
DEFAULT_POLL_SECONDS = 15.0
PRUNE_SECONDS = 3600.0


def _build_events(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    merged: dict[tuple[str, int], str] = {}
    for r in rows:
        key = (r["doc_id"], int(r["label_id"]))
        if merged.get(key) != "document.added":
            merged[key] = r["kind"]
    return [
        {"kind": kind, "ref_id": doc_id, "label_ids": [label_id], "payload": {"store": "docs"}}
        for (doc_id, label_id), kind in merged.items()
    ]


_SPEC = ChangeLogSpec(
    cursor_table="document_change_cursor",
    log_table="document_change_log",
    select_columns=("doc_id", "label_id", "kind"),
    prune_fn="docs_prune_change_log",
    app_name="docs-change-watcher",
    default_consumer="docs-mcp",
    build_events=_build_events,
)


async def poll_changes(core: CoreClient, url: str, *, consumer: str = "docs-mcp", limit: int = 200) -> int:
    return await poll_change_log(core, url, _SPEC, consumer=consumer, limit=limit)


async def prune_changes(url: str) -> int:
    return await prune_change_log(url, _SPEC)


def start_change_watcher(core: CoreClient, url_fn: Callable[[], str]) -> threading.Event:
    return start_poll_loop(
        "docs-change-watcher",
        lambda: poll_changes(core, url_fn()),
        default_interval=DEFAULT_POLL_SECONDS,
        prune_fn=lambda: prune_changes(url_fn()),
        prune_seconds=PRUNE_SECONDS,
        logger=log,
    )
