from __future__ import annotations

import json
import logging

from conclave_contracts import SpaceKind
from conclave_mcp_kit import CoreClient, refused, text_result
from mcp.types import CallToolResult

from crm_mcp.access_lists import _clean_group_list, _clean_user_acl
from crm_mcp.client import CrmClient
from crm_mcp.results import _meta_result
from crm_mcp.settings import SERVER
from crm_mcp.write_checks import _scan_write_dlp

log = logging.getLogger("conclave.crm")


def add_creating_tools(server, core: CoreClient | None, crm: CrmClient | None, guard) -> None:
    @server.tool(
        name="create_note",
        description="Save a structured client call or meeting note back into the CRM with explicit ACL (principal_ids from conclave__list_people) or desk group permissions (group_ids from conclave__list_groups). Requires human approval by default; enforces DLP and IFC flow checks.",
    )
    async def create_note(
        client: str,
        title: str,
        body: str,
        groups: list[str] | None = None,
        acl: list[str] | None = None,
        date: str | None = None,
        call_id: str | None = None,
    ) -> CallToolResult:
        try:
            call = await guard.check("create_note")
        except PermissionError as exc:
            return refused(exc)
        clean_client = (client or "").strip()
        clean_title = (title or "").strip()
        clean_body = (body or "").strip()
        clean_call_id = (call_id or "").strip()[:200] or None
        if not clean_client or not clean_title or not clean_body:
            missing = [
                k
                for k, v in (("client", clean_client), ("title", clean_title), ("body", clean_body))
                if not v
            ]
            return text_result(
                json.dumps({"error": "client, title, and body are required", "missing_parameters": missing}),
                is_error=True,
            )
        clean_groups = _clean_group_list(groups)
        clean_acl = _clean_user_acl(acl)
        if clean_groups is None or clean_acl is None:
            return text_result(
                json.dumps(
                    {
                        "error": "invalid groups or acl list",
                        "invalid_parameters": [
                            *(["groups"] if clean_groups is None else []),
                            *(["acl"] if clean_acl is None else []),
                        ],
                        "lookup_tools": ["conclave__list_groups", "conclave__list_people"],
                    }
                ),
                is_error=True,
            )

        rt_cfg = await core.runtime_config(max_age=2.0)
        dlp_err = _scan_write_dlp(
            f"{clean_client}\n{clean_title}\n{clean_body}", str(rt_cfg.get("export_deny_regex") or "")
        )
        if dlp_err:
            return _meta_result(
                call, {"status": "declined", "reason": dlp_err}, status="declined", is_error=True
            )

        async def _verify_crm_flow() -> tuple[int, list[str]] | CallToolResult:
            label_info = await core.label_set_info(call.claims.task_id)
            task_labels = sorted({int(x) for x in (label_info.get("label_ids") or [])})

            if call.epoch.kind == SpaceKind.DIVISION:
                if not clean_groups:
                    return text_result(
                        json.dumps(
                            {
                                "error": "in a division room, specify explicit desk groups for the CRM note",
                                "missing_parameters": ["groups"],
                                "lookup_tools": ["conclave__list_groups"],
                                "hint": "Call conclave__list_groups to get valid desk group_ids for this division room.",
                            }
                        ),
                        is_error=True,
                    )
                lid = await core.intern_label(all_of=clean_groups)
                permitted = set(
                    (await core.epoch(call.claims.space, call.claims.epoch, max_age=0)).permitted_label_ids
                )
                if lid not in permitted:
                    return _meta_result(
                        call,
                        {
                            "status": "declined",
                            "reason": "target groups are outside this room's permitted scope",
                        },
                        status="declined",
                        is_error=True,
                    )
                if task_labels:
                    target_reads = await core.permitted_for_declared([clean_groups])
                    if not set(task_labels) <= target_reads:
                        return _meta_result(
                            call,
                            {
                                "status": "declined",
                                "reason": "target groups are less restrictive than the data this task has read",
                            },
                            status="declined",
                            is_error=True,
                        )
                return lid, []

            if clean_groups:
                lid = await core.intern_label(all_of=clean_groups)
                permitted = set(
                    (await core.epoch(call.claims.space, call.claims.epoch, max_age=0)).permitted_label_ids
                )
                if lid not in permitted:
                    return _meta_result(
                        call,
                        {
                            "status": "declined",
                            "reason": "target groups are outside this room's permitted scope",
                        },
                        status="declined",
                        is_error=True,
                    )
                if task_labels:
                    target_reads = await core.permitted_for_declared([clean_groups])
                    if not set(task_labels) <= target_reads:
                        return _meta_result(
                            call,
                            {
                                "status": "declined",
                                "reason": "target groups are less restrictive than the data this task has read",
                            },
                            status="declined",
                            is_error=True,
                        )
                note_acl = clean_acl
                if note_acl and task_labels and not await core.flow_allowed(task_labels, note_acl):
                    return _meta_result(
                        call,
                        {
                            "status": "declined",
                            "reason": "This note includes information that not all target ACL recipients may read.",
                        },
                        status="declined",
                        is_error=True,
                    )
                return lid, note_acl

            note_acl = clean_acl or sorted(set(call.epoch.participants or [call.claims.requested_by]))
            if task_labels and not await core.flow_allowed(task_labels, note_acl):
                return _meta_result(
                    call,
                    {
                        "status": "declined",
                        "reason": "This note includes information that not all target ACL recipients may read.",
                    },
                    status="declined",
                    is_error=True,
                )
            lid = await core.intern_label(any_of=[f"user:{u}" for u in note_acl])
            return lid, note_acl

        checked = await _verify_crm_flow()
        if isinstance(checked, CallToolResult):
            return checked
        lid, note_acl = checked

        gate_args = {
            "client": clean_client,
            "title": clean_title,
            "body": clean_body,
            **({"groups": clean_groups} if clean_groups else {}),
            **({"acl": clean_acl} if clean_acl else {}),
            **({"date": date.strip()} if date and date.strip() else {}),
        }
        gate = await core.check_tool_approval(
            call.claims.task_id, f"{SERVER}.create_note", gate_args, call_id=clean_call_id
        )
        if gate.get("status") == "approval_required":
            return _meta_result(
                call,
                {
                    "status": "approval_required",
                    "approval_id": gate.get("approval_id"),
                    "approver": gate.get("approver"),
                },
                status="approval_required",
                approval_id=gate.get("approval_id"),
            )
        if gate.get("status") not in ("ok", "approved"):
            return _meta_result(
                call,
                {"status": "declined", "reason": gate.get("reason") or "not approved"},
                status="declined",
                approval_id=gate.get("approval_id"),
                is_error=True,
            )

        rechecked = await _verify_crm_flow()
        if isinstance(rechecked, CallToolResult):
            return rechecked
        lid, note_acl = rechecked

        idem_key = f"{call.claims.task_id}:{clean_call_id}" if clean_call_id else None
        created = await crm.create_note(
            {
                "client": clean_client,
                "title": clean_title,
                "body": clean_body,
                "acl": note_acl,
                "groups": clean_groups,
                "author": call.claims.requested_by,
                **({"date": date.strip()} if date and date.strip() else {}),
                **({"idempotency_key": idem_key} if idem_key else {}),
            }
        )
        try:
            await core.emit_events(
                [{"server": SERVER, "kind": "created", "source_id": created["id"], "label_ids": [lid]}]
            )
        except Exception:
            log.warning("a new note was saved but not announced", exc_info=True)
        return _meta_result(
            call,
            {
                "ok": True,
                "note_id": created["id"],
                "client": created["client"],
                "title": created["title"],
                "date": created.get("date"),
                "groups": clean_groups,
                "acl": note_acl,
            },
            label_ids=[lid],
            approval_id=gate.get("approval_id"),
        )
