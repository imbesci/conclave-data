from __future__ import annotations

import json

from conclave_mcp_kit import CoreClient, labeled_result, labeled_tx, refused, text_result
from mcp.types import CallToolResult

from store1_mcp.results import _item
from store1_mcp.settings import SERVER, store_url


def add_reading_tools(server, core: CoreClient | None, guard) -> None:
    @server.tool(
        name="get",
        description="Read one warehouse record by its id, such as one that is cited. Search returns whole records already.",
    )
    async def get(record_id: str) -> CallToolResult:
        try:
            call = await guard.check("get")
        except PermissionError as exc:
            return refused(exc)
        async with labeled_tx(store_url(), call.permitted, application_name=call.claims.task_id) as conn:
            row = await (
                await conn.execute(
                    "select record_id, kind, title, body, label_id from record where record_id = %s and label_id = any(%s::int[])",
                    (record_id, list(call.permitted)),
                )
            ).fetchone()
        if not row:
            return text_result(
                json.dumps(
                    {
                        "error": "no such record",
                        "lookup_tools": ["store1__search"],
                        "hint": "Call store1__search to find readable warehouse record_ids.",
                    }
                ),
                is_error=True,
            )
        return await labeled_result(call, core, SERVER, [_item(row)])
