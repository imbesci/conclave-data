from __future__ import annotations

from conclave_contracts import CONCLAVE_META_KEY, ToolResultMeta
from mcp.types import CallToolResult, TextContent

from actions_mcp.settings import SERVER

_STATE_NOTES = {
    "queued": "Approved and waiting to be sent. It has not been sent yet.",
    "sending": "It is being sent right now.",
    "sent": "It was sent.",
    "failed": "It was not sent.",
    "blocked": "It was not sent.",
    "unconfirmed": "It may or may not have gone out. Do not send it again without asking.",
}


def _result(
    call,
    text: str,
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
        content=[TextContent(type="text", text=text)],
        isError=is_error,
        _meta={CONCLAVE_META_KEY: meta.model_dump()},
    )
