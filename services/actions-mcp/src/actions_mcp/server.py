"""Actions MCP server: anything that leaves Conclave goes through here.

Every write is checked three ways before it is queued:
1. the token names this tool (the broker already ran Cedar, which keeps barrier-bound people from writing out);
2. the flow check: everything the task has read must be readable by every recipient;
3. an approval by the person whose request started the work, keyed by a digest of the exact arguments.

An approved call is written to the outbox once (the approval id is the idempotency key); the relay sends it.
"""

from __future__ import annotations

import hashlib
import json
import os
import uuid

from conclave_contracts import CONCLAVE_META_KEY, ToolResultMeta
from conclave_mcp_kit import CoreClient, Guard, build_server, refused, serve, text_result
from conclave_mcp_kit.stores import connect
from mcp.types import CallToolResult, TextContent

SERVER = "actions"


def outbox_url() -> str:
    return os.environ.get("ACTIONS_URL", "postgresql://conclave_actions_writer@localhost:5432/conclave_actions")


def digest(args: dict) -> str:
    return "sha256:" + hashlib.sha256(json.dumps(args, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _result(call, text: str, *, status: str = "ok", approval_id: str | None = None, label_ids: list[int] | None = None,
            is_error: bool = False) -> CallToolResult:
    meta = ToolResultMeta(
        label_ids=label_ids or [], server=SERVER, epoch=call.claims.epoch, task_id=call.claims.task_id,
        status=status, approval_id=approval_id,
    )
    return CallToolResult(content=[TextContent(type="text", text=text)], isError=is_error, _meta={CONCLAVE_META_KEY: meta.model_dump()})


def create(core: CoreClient | None = None, jwks: dict | None = None):
    core = core or CoreClient(SERVER)
    guard = Guard(SERVER, core)
    server = build_server(
        SERVER,
        "Actions that leave Conclave. Each one needs the requester's approval; if the result says approval_required, "
        "wait for the approval and make the same call again.",
        jwks=jwks,
    )

    async def gated(call, tool: str, kind: str, args: dict, recipients: list[str], summary: dict) -> CallToolResult:
        unknown = [r for r in recipients if await core.principal(r) is None]
        if unknown:
            return text_result(f"unknown recipients: {', '.join(unknown)}", is_error=True)
        label_info = await core.label_set_info(call.claims.task_id)
        label_ids = label_info["label_ids"]
        untrusted = bool(label_info.get("untrusted_data_read", bool(label_ids)))
        if not await core.flow_allowed(label_ids, recipients):
            # Say that it can't go, never which part or why: the reason would describe data someone can't see.
            return _result(call, "This work includes information that can't go to all of these recipients.",
                           status="declined", is_error=True)
        summary = {**summary, "integrity": "untrusted_data_read" if untrusted else "user_only"}
        apr = await core.request_approval(call.claims.task_id, f"{SERVER}.{tool}", digest(args), summary)
        if apr["status"] == "pending":
            return _result(call, json.dumps({"status": "approval_required", "approval_id": apr["approval_id"],
                                             "approver": apr["approver"]}),
                           status="approval_required", approval_id=apr["approval_id"])
        if apr["status"] != "approved":
            return _result(call, json.dumps({"status": "declined", "approval_id": apr["approval_id"]}),
                           status="declined", approval_id=apr["approval_id"], is_error=True)
        async with await connect(outbox_url(), application_name=call.claims.task_id) as conn:
            row = await (
                await conn.execute(
                    """
                    insert into outbox (outbox_id, approval_id, task_id, space_id, requested_by, kind, payload, label_ids)
                    values (%s, %s, %s, %s, %s, %s, %s, %s)
                    on conflict (approval_id) do update set approval_id = excluded.approval_id
                    returning outbox_id, status, (xmax = 0) as inserted
                    """,
                    (f"out_{uuid.uuid4().hex[:16]}", apr["approval_id"], call.claims.task_id, call.claims.space,
                     call.claims.requested_by, kind, json.dumps(args), label_ids),
                )
            ).fetchone()
            await conn.commit()
        state = "queued" if row["inserted"] else f"already {row['status']}"
        return _result(call, json.dumps({"status": state, "outbox_id": row["outbox_id"], "approval_id": apr["approval_id"]}),
                       approval_id=apr["approval_id"])

    @server.tool(
        name="email_send",
        description="Email people in the firm (principal ids). Needs the requester's approval; recipients must be "
        "able to read everything this task has used.",
    )
    async def email_send(to: list[str], subject: str, body: str) -> CallToolResult:
        try:
            call = await guard.check("email_send")
        except PermissionError as exc:
            return refused(exc)
        to = sorted(set(to))
        if not to:
            return text_result("no recipients", is_error=True)
        args = {"to": to, "subject": subject, "body": body}
        # Include the full body so the approver can inspect every line before approving (no truncation blind spot).
        summary = {"action": "Send email", "to": to, "subject": subject, "preview": body[:280], "body": body}
        return await gated(call, "email_send", "email", args, to, summary)

    return server


def main() -> None:
    serve(create(), 8204)
