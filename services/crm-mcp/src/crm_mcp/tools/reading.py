from __future__ import annotations

import json
import time

from conclave_contracts import SpaceKind
from conclave_mcp_kit import CoreClient, labeled_result, refused, text_result
from mcp.types import CallToolResult

from crm_mcp.client import CrmClient
from crm_mcp.settings import SERVER
from crm_mcp.tools.labels import _label_and_filter, shared_desk


def add_reading_tools(
    server, core: CoreClient | None, crm: CrmClient | None, group_label_cache, guard, user_label_cache
) -> None:
    @server.tool(
        name="get",
        description="Read one client call or meeting note by its id, such as one that is cited. Search returns whole notes already.",
    )
    async def get(note_id: str) -> CallToolResult:
        guard_started = time.monotonic()
        try:
            call = await guard.check("get")
        except PermissionError as exc:
            return refused(exc)
        if call.epoch.kind == SpaceKind.DIVISION:
            note = await crm.get_desk(note_id)
            items = await shared_desk(
                core,
                group_label_cache,
                user_label_cache,
                [note] if note else [],
                call,
                guard_started=guard_started,
            )
            if not items:
                return text_result(
                    json.dumps(
                        {
                            "error": "no such note",
                            "lookup_tools": ["crm__search"],
                            "hint": "Call crm__search to find readable CRM note_ids.",
                        }
                    ),
                    is_error=True,
                )
            return await labeled_result(call, core, SERVER, items)
        note = await crm.get_shared(call.epoch.participants, note_id)
        items = await _label_and_filter(
            core,
            group_label_cache,
            user_label_cache,
            [note] if note else [],
            call,
            guard_started=guard_started,
        )
        if not items:
            return text_result(
                json.dumps(
                    {
                        "error": "no such note",
                        "lookup_tools": ["crm__search"],
                        "hint": "Call crm__search to find readable CRM note_ids.",
                    }
                ),
                is_error=True,
            )
        return await labeled_result(call, core, SERVER, items)
