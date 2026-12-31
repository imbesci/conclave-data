from __future__ import annotations

import asyncio
import hashlib
import json

from conclave_mcp_kit import CoreClient, refused, text_result
from mcp.types import CallToolResult

from actions_mcp.attachments import load_artifact_bytes, scan_attachment_bytes_dlp
from actions_mcp.results import _result
from actions_mcp.tools.gating import gated


def add_email_tools(server, core: CoreClient | None, guard) -> None:
    @server.tool(
        name="email_send",
        description="Send an email to people in the firm (principal_ids from conclave__list_people), optionally attaching room artifact_ids (from artifacts__list or room_files__search), to notify a colleague or team or share a result. Needs the requester's approval by default; recipients must be "
        "able to read everything this task has used and every attached file.",
    )
    async def email_send(
        to: list[str], subject: str, body: str, attachments: list[str] | None = None
    ) -> CallToolResult:
        try:
            call = await guard.check("email_send")
        except PermissionError as exc:
            return refused(exc)
        to = sorted(set(to))
        if not to:
            return text_result(
                json.dumps(
                    {
                        "error": "no recipients",
                        "missing_parameters": ["to"],
                        "lookup_tools": ["conclave__list_people"],
                        "hint": "Call conclave__list_people to look up valid colleague principal_ids for 'to'.",
                    }
                ),
                is_error=True,
            )
        if "\r" in subject or "\n" in subject:
            return text_result(
                json.dumps(
                    {
                        "error": "email subject cannot contain newline characters",
                        "invalid_parameters": ["subject"],
                    }
                ),
                is_error=True,
            )
        rt_cfg = await core.runtime_config(max_age=2.0)
        deny_re = str(rt_cfg.get("export_deny_regex") or "")
        clean_attachments = sorted(
            {a.strip() for a in (attachments or []) if isinstance(a, str) and a.strip()}
        )
        att_labels: list[int] = []
        att_meta: list[dict] = []
        for aid in clean_attachments:
            try:
                art = await core.artifact(aid, task_id=call.claims.task_id)
                att_bytes = await asyncio.to_thread(load_artifact_bytes, art)
            except Exception as exc:
                return text_result(
                    json.dumps(
                        {
                            "error": f"cannot attach artifact {aid}: {exc}",
                            "invalid_parameters": ["attachments"],
                            "artifact_id": aid,
                            "lookup_tools": ["artifacts__list", "room_files__search"],
                            "hint": "Pass valid artifact_id values from this room (use artifacts__list or room_files__search).",
                        }
                    ),
                    is_error=True,
                )
            att_name = str(art.get("title") or art.get("name") or aid)
            att_dlp = scan_attachment_bytes_dlp(att_name, att_bytes, deny_re)
            if att_dlp:
                return _result(call, att_dlp, status="declined", is_error=True)
            att_labels.extend(int(x) for x in (art.get("label_ids") or []))
            att_meta.append(
                {
                    "artifact_id": art.get("artifact_id") or aid,
                    "name": att_name,
                    "size_bytes": len(att_bytes),
                    "sha256": hashlib.sha256(att_bytes).hexdigest(),
                }
            )
        args: dict = {"to": to, "subject": subject, "body": body}
        if clean_attachments:
            args["attachments"] = clean_attachments
        summary: dict = {
            "action": "Send email",
            "args": args,
            "to": to,
            "subject": subject,
            "preview": body[:280],
            "body": body,
        }
        if att_meta:
            summary["attachments"] = att_meta
        return await gated(core, call, "email_send", "email", args, to, summary, extra_label_ids=att_labels)
