from __future__ import annotations

import hashlib
import os
from concurrent.futures import wait
from typing import Any

from actions_mcp.attachments import load_artifact_bytes, scan_attachment_bytes_dlp
from actions_mcp.outbound_checks import scan_outbound_dlp
from actions_mcp.relay.clients import _http_get, _http_post, _reverify_executor
from actions_mcp.relay.freezing import _relay_headers
from actions_mcp.settings import digest


def _run_send_checks(
    row: dict, session_url, policy_url, headers, payload, is_teams_binding, att_label_ids: list[int]
) -> str | None:
    effective_labels = sorted({*(int(x) for x in (row.get("label_ids") or [])), *att_label_ids})
    recipients = payload.get("to") if isinstance(payload, dict) else None
    if (
        recipients is None
        and row.get("kind") == "teams"
        and isinstance(payload, dict)
        and payload.get("target")
        and not payload.get("binding_id")
    ):
        recipients = [str(payload["target"])]
    need_task = bool(session_url and row.get("task_id"))
    ep_num = row.get("epoch")
    need_epoch_now = bool((need_task or is_teams_binding) and ep_num is not None and row.get("space_id"))
    need_send_check = bool(session_url)
    need_flow = bool(policy_url and isinstance(recipients, list) and recipients)

    def _get_task() -> dict:
        r = _http_get(f"{session_url}/v1/tasks/{row['task_id']}", headers=headers, timeout=5)
        r.raise_for_status()
        return r.json()

    def _get_epoch(epoch_num: int) -> dict:
        r = _http_get(
            f"{session_url}/v1/spaces/{row['space_id']}/epochs/{epoch_num}",
            headers=headers,
            timeout=5,
        )
        r.raise_for_status()
        return r.json()

    def _get_send_check() -> str | None:
        r = _http_get(
            f"{session_url}/v1/approvals/{row['approval_id']}/send-check",
            headers=headers,
            params={"args_digest": digest(payload)},
            timeout=5,
        )
        if r.status_code == 404:
            return "blocked: this was not approved"
        r.raise_for_status()
        verdict = r.json()
        if verdict.get("allowed") is not True:
            return str(verdict.get("reason") or "blocked: the content has not passed its check")
        return None

    def _post_flow(readers: list[str] | None = None) -> bool:
        r = _http_post(
            f"{policy_url}/v1/flow-check",
            headers=headers,
            json={"label_ids": effective_labels, "readers": readers if readers is not None else recipients},
            timeout=5,
        )
        r.raise_for_status()
        return bool(r.json().get("allowed", False))

    tasks: dict[str, Any] = {}
    pool = _reverify_executor()
    if need_task:
        tasks["task"] = pool.submit(_get_task)
    if need_epoch_now:
        tasks["epoch"] = pool.submit(_get_epoch, ep_num)
    if need_send_check:
        tasks["send_check"] = pool.submit(_get_send_check)
    if need_flow:
        tasks["flow"] = pool.submit(_post_flow)

    if tasks:
        wait(tasks.values())

    epoch_info_row: dict | None = None
    if "task" in tasks:
        task = tasks["task"].result()
        if task.get("status") == "cancelled":
            return "blocked: originating task was cancelled"
        if "epoch" in tasks:
            epoch_info_row = tasks["epoch"].result()
            if epoch_info_row.get("end_reason") == "revocation":
                return "blocked: originating epoch ended by an entitlement revocation"
        elif task.get("epoch") is not None and row.get("space_id"):
            epoch_info_row = _get_epoch(task["epoch"])
            if epoch_info_row.get("end_reason") == "revocation":
                return "blocked: originating epoch ended by an entitlement revocation"
    elif "epoch" in tasks:
        epoch_info_row = tasks["epoch"].result()

    if "send_check" in tasks:
        reason = tasks["send_check"].result()
        if reason is not None:
            return reason

    if "flow" in tasks and not tasks["flow"].result():
        return "blocked: recipients are no longer permitted to receive this work"

    if is_teams_binding:
        if not policy_url or not epoch_info_row:
            return "blocked: cannot verify room readership for Teams channel binding"
        binding_readers = sorted(set(epoch_info_row.get("participants") or [row.get("requested_by") or ""]))
        binding_readers = [r for r in binding_readers if r]
        if not binding_readers or not _post_flow(binding_readers):
            return "blocked: room members are no longer permitted to receive this work"
    return None


def _reverify_send_allowed(row: dict, cfg: dict) -> str | None:
    """Re-verify epoch revocation, task cancellation, live flow_allowed, and DLP right before sending.

    Runs the independent read-only HTTP checks concurrently over the shared pooled ``httpx.Client`` and
    evaluates results in strict fail-closed priority order. Returns a non-leaking block reason if delivery
    must be aborted, or None if cleared to send.
    """
    session_url = os.environ.get("CONCLAVE_SESSION_URL", "").strip().rstrip("/")
    policy_url = os.environ.get("CONCLAVE_POLICY_URL", "").strip().rstrip("/")
    headers = _relay_headers()

    payload = row.get("payload") or {}
    deny_re = str(cfg.get("export_deny_regex") or "")
    outbound_text = "\n".join(str(payload.get(k) or "") for k in ("subject", "body", "message"))
    dlp_err = scan_outbound_dlp(outbound_text, deny_re)
    if dlp_err:
        return dlp_err

    is_teams_binding = (
        row.get("kind") == "teams" and isinstance(payload, dict) and bool(payload.get("binding_id"))
    )
    if (
        row.get("kind") == "teams"
        and isinstance(payload, dict)
        and payload.get("target")
        and payload.get("binding_id")
    ):
        return "blocked: Teams message cannot specify both target and binding_id"
    if is_teams_binding:
        if not session_url or not row.get("space_id"):
            return "blocked: cannot verify Teams channel binding without session service"
        row_lids = sorted({int(x) for x in (row.get("label_ids") or [])})
        br_params: dict[str, str] = {"provider": "teams"}
        if row_lids:
            br_params["label_ids"] = ",".join(str(x) for x in row_lids)
        br = _http_get(
            f"{session_url}/v1/spaces/{row['space_id']}/channel-bindings/{payload['binding_id']}",
            headers=headers,
            params=br_params,
            timeout=5,
        )
        if br.status_code == 403:
            try:
                detail = br.json().get("detail") or "Teams channel bridge egress denied"
            except (ValueError, AttributeError):
                detail = "Teams channel bridge egress denied"
            return f"blocked: {detail}"
        if br.status_code != 200:
            return "blocked: Teams channel binding is no longer valid or enabled for this room"

    attachments = (
        payload.get("attachments") if (isinstance(payload, dict) and row.get("kind") == "email") else None
    )
    att_label_ids: list[int] = []
    if attachments:
        if not session_url or not row.get("task_id"):
            return "blocked: cannot verify email attachments without session service"
        apr_r = _http_get(f"{session_url}/v1/approvals/{row['approval_id']}", headers=headers, timeout=5)
        if apr_r.status_code != 200:
            return "blocked: cannot verify approved attachment digests"
        apr_summary = apr_r.json().get("summary") or {}
        approved_digests = {
            str(a.get("artifact_id")): str(a.get("sha256") or "")
            for a in (apr_summary.get("attachments") or [])
            if isinstance(a, dict)
        }
        verified_attachments: list[dict[str, Any]] = []
        for aid in attachments:
            art_r = _http_get(
                f"{session_url}/v1/artifacts/{aid}",
                headers=headers,
                params={"task_id": row["task_id"]},
                timeout=5,
            )
            if art_r.status_code != 200:
                return f"blocked: attachment {aid} is no longer accessible"
            art = art_r.json()
            try:
                att_bytes = load_artifact_bytes(art)
            except Exception:
                return f"blocked: attachment {aid} bytes are unavailable"
            actual_sha = hashlib.sha256(att_bytes).hexdigest()
            expected_sha = approved_digests.get(str(aid))
            if not expected_sha or actual_sha != expected_sha:
                return f"blocked: attachment {aid} changed after approval"
            att_name = str(art.get("title") or art.get("name") or aid)
            att_dlp = scan_attachment_bytes_dlp(att_name, att_bytes, deny_re)
            if att_dlp:
                return att_dlp
            att_label_ids.extend(int(x) for x in (art.get("label_ids") or []))
            verified_attachments.append({"name": att_name, "bytes": att_bytes, "sha256": actual_sha})
        row["_verified_attachments"] = verified_attachments

    return _run_send_checks(row, session_url, policy_url, headers, payload, is_teams_binding, att_label_ids)
