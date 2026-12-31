from __future__ import annotations

import json

from conclave_contracts import CONCLAVE_META_KEY, ToolResultMeta
from mcp.types import CallToolResult, TextContent

from crm_mcp.settings import SERVER


def _meta_result(
    call,
    payload: dict,
    *,
    status: str = "ok",
    approval_id: str | None = None,
    label_ids: list[int] | None = None,
    is_error: bool = False,
) -> CallToolResult:
    meta = ToolResultMeta(
        label_ids=label_ids or [],
        server=SERVER,
        epoch=call.claims.epoch,
        task_id=call.claims.task_id,
        status=status,
        approval_id=approval_id,
    )
    return CallToolResult(
        content=[TextContent(type="text", text=json.dumps(payload, default=str))],
        isError=is_error,
        _meta={CONCLAVE_META_KEY: meta.model_dump()},
    )


def _format_note(n: dict, lid: int) -> dict:
    return {
        "id": n["id"],
        "note_id": n["id"],
        "label_id": lid,
        "title": n["title"],
        "client": n.get("client"),
        "date": n.get("date"),
        "text": n["body"],
        "_evidence": {
            "kind": "crm_note",
            "note_id": n["id"],
            "title": n["title"],
            "client": n.get("client"),
            "date": n.get("date"),
            "text": n["body"],
        },
    }
