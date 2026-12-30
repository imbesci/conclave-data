"""Actions MCP server: anything that leaves Conclave goes through here.

Every write is checked three ways before it is queued:
1. the token names this tool (the broker already ran Cedar, which keeps barrier-bound people from writing out);
2. the flow check: everything the task has read must be readable by every recipient;
3. an approval by the person whose request started the work, keyed by a digest of the exact arguments.

An approved call is written to the outbox once (the approval id is the idempotency key); the relay sends it.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import re
import uuid
from pathlib import Path

from conclave_contracts import CONCLAVE_META_KEY, ToolResultMeta
from conclave_contracts.attachment_text import Unreadable, attachment_texts
from conclave_mcp_kit import CoreClient, Guard, build_server, refused, serve, text_result
from conclave_mcp_kit.stores import connect, connect_sync
from mcp.types import CallToolResult, TextContent

SERVER = "actions"

_AWS_KEY_RE = re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")
_PEM_KEY_RE = re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")
_JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\b")


def _has_jwt(text: str) -> bool:
    for m in _JWT_RE.finditer(text):
        hdr = m.group(0).split(".", 1)[0]
        try:
            pad = "=" * ((4 - len(hdr) % 4) % 4)
            decoded = json.loads(base64.urlsafe_b64decode(hdr + pad))
            if isinstance(decoded, dict) and ("alg" in decoded or "typ" in decoded):
                return True
        except ValueError:
            continue  # not base64 JSON, so not a token header
    return False


def scan_outbound_dlp(text: str, deny_regex: str = "") -> str | None:
    """Scan outbound text for embedded credentials/tokens or platform export_deny_regex."""
    if not text:
        return None
    if _AWS_KEY_RE.search(text):
        return "outbound content blocked by DLP: contains AWS access key"
    if _PEM_KEY_RE.search(text):
        return "outbound content blocked by DLP: contains private key material"
    if _has_jwt(text):
        return "outbound content blocked by DLP: contains bearer token / JWT"
    extra = (deny_regex or "").strip() or os.environ.get("CONCLAVE_EXPORT_DENY_REGEX", "").strip()
    if extra:
        try:
            if re.search(extra, text, re.IGNORECASE):  # as every other place this pattern is checked
                return "outbound content blocked by platform DLP policy"
        except re.error:
            return "outbound content blocked: invalid platform export_deny_regex"
    return None


def outbox_url() -> str:
    return os.environ.get("ACTIONS_URL", "postgresql://conclave_actions_writer@localhost:5432/conclave_actions")


def digest(args: dict) -> str:
    return "sha256:" + hashlib.sha256(json.dumps(args, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


_STATE_NOTES = {
    "queued": "Approved and waiting to be sent. It has not been sent yet.",
    "sending": "It is being sent right now.",
    "sent": "It was sent.",
    "failed": "It was not sent.",
    "blocked": "It was not sent.",
    "unconfirmed": "It may or may not have gone out. Do not send it again without asking.",
}


def load_artifact_bytes(art: dict) -> bytes:
    """Load exact bytes for an email attachment artifact (inline content, local file://, or S3)."""
    if art.get("inline_content") is not None:
        return str(art["inline_content"]).encode("utf-8")
    uri = str(art.get("uri") or "").strip()
    if uri.startswith("file://"):
        p = Path(uri.removeprefix("file://"))
        if not p.is_file():
            raise ValueError(f"attachment file not found: {p.name}")
        return p.read_bytes()
    if uri.startswith("s3://"):
        import boto3

        rest = uri.removeprefix("s3://")
        bucket, _, key = rest.partition("/")
        if not bucket or not key:
            raise ValueError("invalid s3 attachment URI")
        obj = boto3.client("s3").get_object(Bucket=bucket, Key=key)
        return obj["Body"].read()
    raise ValueError("attachment bytes are not available for outbound delivery")


def scan_attachment_bytes_dlp(name: str, data: bytes, deny_regex: str = "") -> str | None:
    """Check an attachment's name and everything it says. A file that can't be read in full is not sent (H7/M-7)."""
    try:
        texts = [name, *attachment_texts(name, data)]
    except Unreadable as exc:
        return f"outbound content blocked by DLP: {name} can't be checked for sensitive content, because {exc}"
    return next((hit for text in texts if (hit := scan_outbound_dlp(text, deny_regex))), None)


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
        ready=lambda: connect_sync(outbox_url()).close(),
    )

    async def gated(
        call,
        tool: str,
        kind: str,
        args: dict,
        recipients: list[str],
        summary: dict,
        *,
        extra_label_ids: list[int] | None = None,
        skip_principal_lookup: bool = False,
    ) -> CallToolResult:
        # Guard.check("email_send") just refreshed runtime_config with max_age=0 (preserving actions_frozen
        # immediacy); read it immediately so CoreClient reuses that warm snapshot without an extra HTTP call.
        # Fail closed if runtime_config cannot be read so export_deny_regex is never silently bypassed.
        rt_cfg = await core.runtime_config(max_age=2.0)
        deny_re = str(rt_cfg.get("export_deny_regex") or "")

        # Verify all recipients concurrently (bounded) in parallel with fetching the task's label set.
        sem = asyncio.Semaphore(16)

        async def _check_recipient(r: str):
            async with sem:
                return await core.principal(r)

        if skip_principal_lookup:
            label_info = await core.label_set_info(call.claims.task_id)
        else:
            gathered = await asyncio.gather(
                *(_check_recipient(r) for r in recipients),
                core.label_set_info(call.claims.task_id),
                return_exceptions=True,
            )
            principal_results = gathered[:-1]
            label_info_res = gathered[-1]

            unknown: list[str] = []
            for r, res in zip(recipients, principal_results, strict=True):
                if isinstance(res, BaseException):
                    raise res
                if res is None:
                    unknown.append(r)
            if unknown:
                return text_result(
                    json.dumps(
                        {
                            "error": f"unknown recipients: {', '.join(unknown)}",
                            "invalid_parameters": ["to"],
                            "unknown_recipients": unknown,
                            "lookup_tools": ["conclave__list_people"],
                            "hint": "Call conclave__list_people to look up valid colleague principal_ids for 'to'.",
                        }
                    ),
                    is_error=True,
                )
            if isinstance(label_info_res, BaseException):
                raise label_info_res
            label_info = label_info_res

        # DLP scan on outbound text BEFORE creating any approval or enqueueing.
        outbound_text = "\n".join(str(args.get(k) or "") for k in ("subject", "body", "message"))
        dlp_err = scan_outbound_dlp(outbound_text, deny_re)
        if dlp_err:
            return _result(call, dlp_err, status="declined", is_error=True)

        label_ids = sorted(set(label_info["label_ids"]) | set(extra_label_ids or []))
        untrusted = bool(label_info.get("untrusted_data_read", bool(label_ids)))
        if recipients and not await core.flow_allowed(label_ids, recipients):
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
        # H-3: Verify every attached artifact's live SHA-256 matches the hashes locked on the approved row.
        if kind == "email" and isinstance(summary.get("attachments"), list) and summary["attachments"]:
            apr_summary = apr.get("summary") if isinstance(apr.get("summary"), dict) else {}
            approved_hashes = {
                str(a.get("artifact_id")): str(a.get("sha256") or "")
                for a in (apr_summary.get("attachments") or [])
                if isinstance(a, dict)
            }
            for item in summary["attachments"]:
                aid = str(item.get("artifact_id") or "")
                live_sha = str(item.get("sha256") or "")
                if not live_sha or approved_hashes.get(aid) != live_sha:
                    return _result(
                        call,
                        json.dumps({"status": "declined", "reason": f"attachment {aid} was not bound or changed after approval"}),
                        status="declined",
                        approval_id=apr["approval_id"],
                        is_error=True,
                    )
        from conclave_telemetry import current_trace_headers, current_trace_id

        trace_hdrs = current_trace_headers()
        async with await connect(outbox_url(), application_name=call.claims.task_id) as conn:
            row = await (
                await conn.execute(
                    """
                    insert into outbox (outbox_id, approval_id, task_id, space_id, epoch, requested_by, kind, payload, label_ids,
                                        trace_id, traceparent)
                    values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    on conflict (approval_id) do update set approval_id = excluded.approval_id
                    returning outbox_id, status, note, (xmax = 0) as inserted
                    """,
                    (f"out_{uuid.uuid4().hex[:16]}", apr["approval_id"], call.claims.task_id, call.claims.space,
                     call.claims.epoch, call.claims.requested_by, kind, json.dumps(args), label_ids,
                     current_trace_id(), trace_hdrs.get("traceparent")),
                )
            ).fetchone()
            await conn.commit()
        state = "queued" if row["inserted"] else f"already {row['status']}"
        reply_payload: dict = {
            "status": state,
            "outbox_id": row["outbox_id"],
            "approval_id": apr["approval_id"],
            "note": row["note"] or _STATE_NOTES[row["status"]],
        }
        if kind == "email":
            reply_payload["to"] = args.get("to") or []
            if args.get("attachments"):
                reply_payload["attachments"] = args["attachments"]
        elif kind == "teams":
            if args.get("target"):
                reply_payload["target"] = args["target"]
            if args.get("binding_id"):
                reply_payload["binding_id"] = args["binding_id"]
        return _result(
            call,
            json.dumps(reply_payload),
            approval_id=apr["approval_id"],
        )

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
        clean_attachments = sorted({a.strip() for a in (attachments or []) if isinstance(a, str) and a.strip()})
        att_labels: list[int] = []
        att_meta: list[dict] = []
        for aid in clean_attachments:
            try:
                art = await core.artifact(aid, task_id=call.claims.task_id)
                att_bytes = await asyncio.to_thread(load_artifact_bytes, art)
            except Exception as exc:  # noqa: BLE001 - from core, a disk or a bucket: said, and nothing is sent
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
            # H7: DLP-scan attachment content and bind SHA-256 of the approved bytes into the approval summary.
            att_dlp = scan_attachment_bytes_dlp(att_name, att_bytes, deny_re)
            if att_dlp:
                return _result(call, att_dlp, status="declined", is_error=True)
            att_labels.extend(int(x) for x in (art.get("label_ids") or []))
            att_meta.append({
                "artifact_id": art.get("artifact_id") or aid,
                "name": att_name,
                "size_bytes": len(att_bytes),
                "sha256": hashlib.sha256(att_bytes).hexdigest(),
            })
        args: dict = {"to": to, "subject": subject, "body": body}
        if clean_attachments:
            args["attachments"] = clean_attachments
        # Include canonical args (M3) and full body + attachment hashes so approver & send_gate verify exact bytes.
        summary: dict = {"action": "Send email", "args": args, "to": to, "subject": subject, "preview": body[:280], "body": body}
        if att_meta:
            summary["attachments"] = att_meta
        return await gated(call, "email_send", "email", args, to, summary, extra_label_ids=att_labels)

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
        # H8: Forbid passing both target types and validate channel bindings against the current room in core.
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
            call, "teams_send", "teams", args, recipients, summary, skip_principal_lookup=skip_lookup
        )

    return server


def main() -> None:
    serve(create(), 8204)
