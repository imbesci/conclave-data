from __future__ import annotations

import json

from conclave_mcp_kit import CoreClient, refused, text_result
from mcp.types import CallToolResult

from actions_mcp.results import _result
from actions_mcp.tools.gating import gated


def add_teams_tools(server, core: CoreClient | None, guard) -> None:
    @server.tool(
        name="teams_send",
        description="Send a message to either a colleague (target principal_id from conclave__list_people) or a linked Microsoft Teams channel (binding_id from conclave__list_channels), never both. Needs approval by default; recipients must be permitted to read everything this task has used.",
    )
    async def teams_send(message: str, target: str = "", binding_id: str | None = None) -> CallToolResult:
        try:
            call = await guard.check("teams_send")
        except PermissionError as exc:
            return refused(exc)
        clean_target = (target or "").strip()
        clean_binding = (binding_id or "").strip()
        if not (message or "").strip():
            return text_result(
                json.dumps({"error": "message cannot be empty", "missing_parameters": ["message"]}),
                is_error=True,
            )
        if clean_target and clean_binding:
            return text_result(
                json.dumps(
                    {
                        "error": "pass either target (a colleague's principal_id) or binding_id (a linked Teams channel), not both",
                        "invalid_parameters": ["target", "binding_id"],
                    }
                ),
                is_error=True,
            )
        if not clean_target and not clean_binding:
            return text_result(
                json.dumps(
                    {
                        "error": "pass either target (principal_id) or binding_id",
                        "missing_parameters": ["target | binding_id"],
                        "lookup_tools": ["conclave__list_people", "conclave__list_channels"],
                        "hint": "Call conclave__list_people for a colleague principal_id or conclave__list_channels for a linked Teams binding_id.",
                    }
                ),
                is_error=True,
            )

        if clean_binding:
            label_info_pre = await core.label_set_info(call.claims.task_id)
            pre_labels = sorted({int(x) for x in (label_info_pre.get("label_ids") or [])})
            binding = await core.verify_channel_binding(
                call.claims.space, clean_binding, provider="teams", label_ids=pre_labels
            )
            if not binding:
                return _result(
                    call,
                    json.dumps(
                        {
                            "status": "declined",
                            "reason": "unknown or disabled Teams channel binding for this room",
                            "invalid_parameters": ["binding_id"],
                            "binding_id": clean_binding,
                            "lookup_tools": ["conclave__list_channels"],
                            "hint": "Call conclave__list_channels to list active Teams binding_ids linked to this room.",
                        }
                    ),
                    status="declined",
                    is_error=True,
                )
            if binding.get("blocked"):
                return _result(
                    call,
                    str(binding["blocked"]),
                    status="declined",
                    is_error=True,
                )
            recipients = sorted(set(call.epoch.participants or [call.claims.requested_by]))
            skip_lookup = True
        else:
            person = await core.principal(clean_target)
            if person is None:
                return text_result(
                    json.dumps(
                        {
                            "error": f"unknown recipient '{clean_target}' (pass a valid principal_id or a Teams binding_id)",
                            "invalid_parameters": ["target"],
                            "target": clean_target,
                            "lookup_tools": ["conclave__list_people", "conclave__list_channels"],
                            "hint": "Call conclave__list_people to find valid colleague principal_ids, or conclave__list_channels for Teams channel binding_ids.",
                        }
                    ),
                    is_error=True,
                )
            recipients = [clean_target]
            skip_lookup = True
        args: dict = {"target": clean_target, "message": message}
        if clean_binding:
            args["binding_id"] = clean_binding
        summary: dict = {
            "action": "Send Teams message",
            "args": args,
            "target": clean_target,
            "preview": message[:280],
            "body": message,
            **({"binding_id": clean_binding} if clean_binding else {}),
        }
        return await gated(
            core, call, "teams_send", "teams", args, recipients, summary, skip_principal_lookup=skip_lookup
        )
