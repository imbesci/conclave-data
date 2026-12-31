from __future__ import annotations

import json
import time

from conclave_contracts import SpaceKind
from conclave_mcp_kit import CoreClient, labeled_result, refused
from mcp.types import CallToolResult

from crm_mcp.client import CrmClient
from crm_mcp.settings import MAX_SCAN_PER_PARTICIPANT, SERVER
from crm_mcp.tools.labels import _label_and_filter, shared_desk


def add_searching_tools(
    server, core: CoreClient | None, crm: CrmClient | None, group_label_cache, guard, user_label_cache
) -> None:
    @server.tool(
        name="search",
        description="Search notes of client calls and meetings: what a client or investor said, asked for or was told, and "
        "the history of the relationship. Returns whole notes. Use it to prepare for a call.",
    )
    async def search(query: str = "", limit: int = 10) -> CallToolResult:
        guard_started = time.monotonic()
        try:
            call = await guard.check("search")
        except PermissionError as exc:
            return refused(exc)
        limit = max(1, min(limit, 50))
        if call.epoch.kind == SpaceKind.DIVISION:
            desk_notes = await crm.search_desk(query)
            items = (
                await shared_desk(
                    core, group_label_cache, user_label_cache, desk_notes, call, guard_started=guard_started
                )
            )[:limit]
            return await labeled_result(call, core, SERVER, items)
        notes, truncated = await crm.search_shared(call.epoch.participants, query)
        items = (
            await _label_and_filter(
                core, group_label_cache, user_label_cache, notes, call, guard_started=guard_started
            )
        )[:limit]
        res = await labeled_result(call, core, SERVER, items)
        if truncated and res.content:
            first = res.content[0]
            if hasattr(first, "text") and isinstance(first.text, str):
                try:
                    payload = json.loads(first.text)
                except ValueError:
                    payload = None
                if isinstance(payload, dict):
                    payload["truncated"] = True
                    payload["truncation_note"] = (
                        f"CRM search reached the scan limit ({MAX_SCAN_PER_PARTICIPANT} notes); "
                        "narrow your query to ensure all shared notes are included."
                    )
                    first.text = json.dumps(payload, default=str)
        return res
