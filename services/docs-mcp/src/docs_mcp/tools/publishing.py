from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from typing import Any

from conclave_mcp_kit import CoreClient, refused, text_result
from conclave_mcp_kit.stores import connect
from mcp.types import CallToolResult

from docs_mcp.chunks import _chunk_text
from docs_mcp.embed import to_pgvector
from docs_mcp.publish_checks import _scan_publish_dlp
from docs_mcp.results import _meta_result
from docs_mcp.settings import SERVER, write_url


async def _already_published_answer(call, doc_id, conn, existing, _audience_fields) -> CallToolResult:
    cnt = await (
        await conn.execute("select count(*)::int as n from chunk where doc_id = %s", (doc_id,))
    ).fetchone()
    ex_all = list(existing.get("acg_all_of") or [])
    ex_any = list(existing.get("acg_any_of") or [])
    return _meta_result(
        call,
        {
            "ok": True,
            "doc_id": existing["doc_id"],
            "title": existing["title"],
            "source": existing["source"],
            "chunks": int((cnt or {}).get("n") or 0),
            "label_id": existing["label_id"],
            **_audience_fields(ex_all, ex_any),
            "idempotent": True,
        },
        label_ids=[int(existing["label_id"])],
    )


async def _write_document(
    emb,
    call,
    clean_title,
    clean_body,
    clean_source,
    _resolve_and_verify_label,
    audience_label,
    doc_id,
    _audience_fields,
    gate,
) -> CallToolResult:
    if gate.get("status") == "approval_required":
        return _meta_result(
            call,
            {
                "status": "approval_required",
                "approval_id": gate.get("approval_id"),
                "approver": gate.get("approver"),
                "audience": audience_label,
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

    rechecked = await _resolve_and_verify_label()
    if isinstance(rechecked, CallToolResult):
        return rechecked
    lid, doc_all_of, doc_any_of, audience_label = rechecked

    chunks = _chunk_text(clean_body)
    vecs = await asyncio.to_thread(emb.embed, chunks)
    async with await connect(write_url(), application_name=call.claims.task_id) as conn:
        inserted = await (
            await conn.execute(
                """insert into document (doc_id, title, source, uri, acg_all_of, acg_any_of, label_id)
                       values (%s, %s, %s, %s, %s, %s, %s)
                       on conflict (doc_id) do nothing
                       returning doc_id""",
                (
                    doc_id,
                    clean_title,
                    clean_source,
                    f"conclave://task/{call.claims.task_id}",
                    doc_all_of,
                    doc_any_of,
                    lid,
                ),
            )
        ).fetchone()
        if inserted:
            for idx, (chunk_text, vec) in enumerate(zip(chunks, vecs, strict=True)):
                await conn.execute(
                    """insert into chunk (chunk_id, doc_id, ord, text, embedding, label_id)
                           values (%s, %s, %s, %s, %s::vector, %s)
                           on conflict (chunk_id) do nothing""",
                    (f"{doc_id}_c{idx}", doc_id, idx, chunk_text, to_pgvector(vec), lid),
                )
        await conn.commit()

    return _meta_result(
        call,
        {
            "ok": True,
            "doc_id": doc_id,
            "title": clean_title,
            "source": clean_source,
            "chunks": len(chunks),
            "label_id": lid,
            **_audience_fields(doc_all_of, doc_any_of),
        },
        label_ids=[lid],
        approval_id=gate.get("approval_id"),
    )


def add_publishing_tools(server, core: CoreClient | None, emb, guard) -> None:
    @server.tool(
        name="publish",
        description="Publish a research note or credit memo into the firm's searchable document library with explicit ACG label_groups (from conclave__list_groups) or audience='firm_wide' when explicitly publishing unlabelled firm-wide content. Requires human approval by default; enforces DLP and IFC scoping.",
    )
    async def publish(
        title: str,
        body: str,
        source: str = "conclave",
        label_groups: list[str] | None = None,
        audience: str = "",
        call_id: str | None = None,
    ) -> CallToolResult:
        try:
            call = await guard.check("publish")
        except PermissionError as exc:
            return refused(exc)
        clean_title = (title or "").strip()[:240]
        clean_body = (body or "").strip()
        clean_source = (source or "conclave").strip()[:120] or "conclave"
        clean_audience = (audience or "").strip().lower()
        clean_call_id = (call_id or "").strip()[:200] or None
        if not clean_title or not clean_body:
            missing = [k for k, v in (("title", clean_title), ("body", clean_body)) if not v]
            return text_result(
                json.dumps({"error": "title and body are required", "missing_parameters": missing}),
                is_error=True,
            )
        if clean_audience and clean_audience != "firm_wide":
            return text_result(
                json.dumps(
                    {
                        "error": "audience may only be 'firm_wide' (or omit and specify label_groups)",
                        "invalid_parameters": ["audience"],
                        "lookup_tools": ["conclave__list_groups"],
                    }
                ),
                is_error=True,
            )

        rt_cfg = await core.runtime_config(max_age=2.0)
        dlp_err = _scan_publish_dlp(
            f"{clean_title}\n{clean_body}", str(rt_cfg.get("export_deny_regex") or "")
        )
        if dlp_err:
            return _meta_result(
                call, {"status": "declined", "reason": dlp_err}, status="declined", is_error=True
            )

        clean_groups = sorted({g.strip() for g in (label_groups or []) if isinstance(g, str) and g.strip()})
        if clean_groups and clean_audience == "firm_wide":
            return text_result(
                json.dumps(
                    {
                        "error": "pass either label_groups or audience='firm_wide', not both",
                        "invalid_parameters": ["label_groups", "audience"],
                    }
                ),
                is_error=True,
            )

        async def _resolve_and_verify_label() -> tuple[int, list[str], list[str], str] | CallToolResult:
            label_info = await core.label_set_info(call.claims.task_id)
            task_labels = sorted({int(x) for x in (label_info.get("label_ids") or [])})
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
                            "reason": "target label_groups are outside this room's permitted scope",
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
                                "reason": "target label_groups are less restrictive than the data this task has read",
                            },
                            status="declined",
                            is_error=True,
                        )
                return lid, clean_groups, [], f"Groups: {', '.join(clean_groups)}"
            if len(task_labels) == 1 and clean_audience != "firm_wide":
                lid = task_labels[0]
                lbl = await core.get_label(lid)
                if lbl.get("none_of"):
                    return _meta_result(
                        call,
                        {
                            "status": "declined",
                            "reason": "content with exclusion barrier labels cannot be published without explicit approved label_groups",
                        },
                        status="declined",
                        is_error=True,
                    )
                all_of = list(lbl.get("all_of") or [])
                any_of = list(lbl.get("any_of") or [])
                if all_of or any_of:
                    aud_desc = (
                        f"Groups (all): {', '.join(all_of)}"
                        if all_of
                        else f"Groups (any): {', '.join(any_of)}"
                    )
                    return lid, all_of, any_of, aud_desc
            if clean_audience == "firm_wide":
                if task_labels:
                    target_reads = await core.permitted_for_declared([[]])
                    if not set(task_labels) <= target_reads:
                        return _meta_result(
                            call,
                            {
                                "status": "declined",
                                "reason": "restricted task data cannot be published firm-wide",
                            },
                            status="declined",
                            is_error=True,
                        )
                lid = await core.intern_label(all_of=[])
                return lid, [], [], "Firm-wide (all employees)"
            if not task_labels or len(task_labels) == 1:
                return text_result(
                    json.dumps(
                        {
                            "error": "specify explicit label_groups (or audience='firm_wide' to publish to everyone in the firm)",
                            "missing_parameters": ["label_groups | audience"],
                            "lookup_tools": ["conclave__list_groups"],
                            "hint": "Call conclave__list_groups to retrieve valid ACG group_ids for label_groups, or set audience='firm_wide' if publishing unlabelled firm-wide content.",
                        }
                    ),
                    is_error=True,
                )
            return text_result(
                json.dumps(
                    {
                        "error": "task has multiple distinct source labels; pass explicit label_groups at least as restrictive as every source label",
                        "missing_parameters": ["label_groups"],
                        "lookup_tools": ["conclave__list_groups"],
                        "hint": "Call conclave__list_groups to select valid ACG group_ids covering every source read by this task.",
                    }
                ),
                is_error=True,
            )

        resolved = await _resolve_and_verify_label()
        if isinstance(resolved, CallToolResult):
            return resolved
        _lid, _doc_all_of, _doc_any_of, audience_label = resolved

        doc_id = (
            f"doc_{hashlib.sha256(f'{call.claims.task_id}:{clean_call_id}'.encode()).hexdigest()[:12]}"
            if clean_call_id
            else f"doc_{uuid.uuid4().hex[:12]}"
        )

        def _audience_fields(all_of: list[str], any_of: list[str]) -> dict[str, Any]:
            if all_of and any_of:
                return {
                    "audience": f"Groups (all): {', '.join(all_of)}; (any): {', '.join(any_of)}",
                    "label_groups": all_of,
                    "label_any_of": any_of,
                }
            if all_of:
                return {"audience": f"Groups: {', '.join(all_of)}", "label_groups": all_of}
            if any_of:
                return {"audience": f"Groups (any): {', '.join(any_of)}", "label_any_of": any_of}
            return {"audience": "Firm-wide (all employees)", "label_groups": []}

        if clean_call_id:
            async with await connect(write_url(), application_name=call.claims.task_id) as conn:
                existing = await (
                    await conn.execute(
                        "select doc_id, title, source, label_id, acg_all_of, acg_any_of from document where doc_id = %s",
                        (doc_id,),
                    )
                ).fetchone()
                if existing:
                    return await _already_published_answer(call, doc_id, conn, existing, _audience_fields)

        gate_args = {
            "title": clean_title,
            "body": clean_body,
            "source": clean_source,
            **({"label_groups": clean_groups} if clean_groups else {}),
            **({"audience": clean_audience} if clean_audience else {}),
        }
        gate = await core.check_tool_approval(
            call.claims.task_id, f"{SERVER}.publish", gate_args, call_id=clean_call_id
        )
        return await _write_document(
            emb,
            call,
            clean_title,
            clean_body,
            clean_source,
            _resolve_and_verify_label,
            audience_label,
            doc_id,
            _audience_fields,
            gate,
        )
