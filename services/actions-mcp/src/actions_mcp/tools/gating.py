from __future__ import annotations

import asyncio
import json
import uuid

from conclave_mcp_kit import CoreClient, text_result
from conclave_mcp_kit.stores import connect
from mcp.types import CallToolResult

from actions_mcp.outbound_checks import scan_outbound_dlp
from actions_mcp.results import _STATE_NOTES, _result
from actions_mcp.settings import SERVER, digest, outbox_url


async def _add_to_outbox(call, kind: str, args: dict, label_ids, apr, trace_hdrs, conn):
    from conclave_telemetry import current_trace_id

    row = await (
        await conn.execute(
            """
                    insert into outbox (outbox_id, approval_id, task_id, space_id, epoch, requested_by, kind, payload, label_ids,
                                        trace_id, traceparent)
                    values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    on conflict (approval_id) do update set approval_id = excluded.approval_id
                    returning outbox_id, status, note, (xmax = 0) as inserted
                    """,
            (
                f"out_{uuid.uuid4().hex[:16]}",
                apr["approval_id"],
                call.claims.task_id,
                call.claims.space,
                call.claims.epoch,
                call.claims.requested_by,
                kind,
                json.dumps(args),
                label_ids,
                current_trace_id(),
                trace_hdrs.get("traceparent"),
            ),
        )
    ).fetchone()
    await conn.commit()
    return row


async def _check_recipient(core: CoreClient | None, sem, r: str):
    async with sem:
        return await core.principal(r)


async def _check_principals_and_labels(core: CoreClient | None, call, recipients: list[str], sem):
    gathered = await asyncio.gather(
        *(_check_recipient(core, sem, r) for r in recipients),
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
    return label_info_res, unknown


def _unknown_people_answer(unknown) -> CallToolResult:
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


def _waiting_answer(call, apr) -> CallToolResult:
    return _result(
        call,
        json.dumps(
            {
                "status": "approval_required",
                "approval_id": apr["approval_id"],
                "approver": apr["approver"],
            }
        ),
        status="approval_required",
        approval_id=apr["approval_id"],
    )


def _refused_answer(call, apr, aid) -> CallToolResult:
    return _result(
        call,
        json.dumps(
            {
                "status": "declined",
                "reason": f"attachment {aid} was not bound or changed after approval",
            }
        ),
        status="declined",
        approval_id=apr["approval_id"],
        is_error=True,
    )


def _started_answer(call, kind: str, args: dict, apr, reply_payload: dict) -> CallToolResult:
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


async def gated(
    core: CoreClient | None,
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
    rt_cfg = await core.runtime_config(max_age=2.0)
    deny_re = str(rt_cfg.get("export_deny_regex") or "")

    sem = asyncio.Semaphore(16)

    if skip_principal_lookup:
        label_info = await core.label_set_info(call.claims.task_id)
    else:
        label_info_res, unknown = await _check_principals_and_labels(core, call, recipients, sem)
        if unknown:
            return _unknown_people_answer(unknown)
        if isinstance(label_info_res, BaseException):
            raise label_info_res
        label_info = label_info_res

    outbound_text = "\n".join(str(args.get(k) or "") for k in ("subject", "body", "message"))
    dlp_err = scan_outbound_dlp(outbound_text, deny_re)
    if dlp_err:
        return _result(call, dlp_err, status="declined", is_error=True)

    label_ids = sorted(set(label_info["label_ids"]) | set(extra_label_ids or []))
    untrusted = bool(label_info.get("untrusted_data_read", bool(label_ids)))
    if recipients and not await core.flow_allowed(label_ids, recipients):
        return _result(
            call,
            "This work includes information that can't go to all of these recipients.",
            status="declined",
            is_error=True,
        )
    summary = {**summary, "integrity": "untrusted_data_read" if untrusted else "user_only"}
    apr = await core.request_approval(call.claims.task_id, f"{SERVER}.{tool}", digest(args), summary)
    if apr["status"] == "pending":
        return _waiting_answer(call, apr)
    if apr["status"] != "approved":
        return _result(
            call,
            json.dumps({"status": "declined", "approval_id": apr["approval_id"]}),
            status="declined",
            approval_id=apr["approval_id"],
            is_error=True,
        )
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
                return _refused_answer(call, apr, aid)
    from conclave_telemetry import current_trace_headers

    trace_hdrs = current_trace_headers()
    async with await connect(outbox_url(), application_name=call.claims.task_id) as conn:
        row = await _add_to_outbox(call, kind, args, label_ids, apr, trace_hdrs, conn)
    state = "queued" if row["inserted"] else f"already {row['status']}"
    reply_payload: dict = {
        "status": state,
        "outbox_id": row["outbox_id"],
        "approval_id": apr["approval_id"],
        "note": row["note"] or _STATE_NOTES[row["status"]],
    }
    return _started_answer(call, kind, args, apr, reply_payload)
