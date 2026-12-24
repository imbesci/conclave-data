"""Sends queued outbox rows. Locally it appends to a mailbox file; on AWS it sends through SES.

Rows are claimed one per short transaction with ``for update skip locked`` so several relays can run without
sending anything twice. Before every send, the relay re-verifies fail-closed:
  1. Live platform kill-switches for the row's specific action tool (never hardcoded to one tool).
  2. Epoch non-revocation & task non-cancellation (eliminating enqueue-to-send TOCTOU).
  3. Live IFC flow_allowed check against recipients for the row's label_ids.
  4. Live DLP scan against credential patterns & platform export_deny_regex.
  5. Core still has this exact payload as approved and, where the room or the firm asks for it, as checked against
     its sources.
Transient delivery errors retry with bounded exponential backoff up to MAX_RELAY_ATTEMPTS before failing.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
from conclave_contracts import tool_matches
from conclave_mcp_kit.stores import connect_sync

from .server import digest, outbox_url, scan_outbound_dlp

MAX_RELAY_ATTEMPTS = int(os.environ.get("CONCLAVE_RELAY_MAX_ATTEMPTS", "5"))
_KIND_TO_TOOL = {"email": "actions.email_send"}


def _tool_for_kind(kind: str) -> str:
    return _KIND_TO_TOOL.get(kind, f"actions.{kind}")


def _relay_headers() -> dict[str, str]:
    if os.environ.get("CONCLAVE_SERVICE_AUTH") == "k8s":
        token = Path(os.environ.get("CONCLAVE_PROJECTED_TOKEN", "/var/run/secrets/conclave/token")).read_text().strip()
    else:
        token = os.environ.get("CONCLAVE_SERVICE_TOKEN", "dev-service-token")
    return {"Authorization": f"Bearer {token}", "X-Conclave-Service": "actions-relay"}


def _fetch_runtime_config() -> dict | None:
    session_url = os.environ.get("CONCLAVE_SESSION_URL", "").strip().rstrip("/")
    if not session_url:
        return None
    try:
        r = httpx.get(f"{session_url}/v1/config/runtime", headers=_relay_headers(), timeout=5)
        r.raise_for_status()
        return r.json()
    except Exception:  # noqa: BLE001 - fail-closed
        return None


def _is_frozen_for_tool(cfg: dict | None, tool: str) -> bool:
    if cfg is None:
        return True
    if cfg.get("actions_frozen", False):
        return True
    if "actions" in (cfg.get("disabled_servers") or []):
        return True
    if any(tool_matches(p, tool) for p in (cfg.get("disabled_tools") or [])):
        return True
    for cc in cfg.get("connectors") or []:
        if cc.get("server_id") == "actions" and not cc.get("enabled", True):
            return True
    return False


def _actions_frozen(tool: str = "actions.email_send") -> bool:
    """Fail-closed kill-switch check: pauses outbox drain if core is unreachable or the tool is disabled."""
    return _is_frozen_for_tool(_fetch_runtime_config(), tool)


def _reverify_send_allowed(row: dict, cfg: dict) -> str | None:
    """Re-verify epoch revocation, task cancellation, live flow_allowed, and DLP right before sending.

    Returns a non-leaking block reason if delivery must be aborted, or None if cleared to send.
    """
    session_url = os.environ.get("CONCLAVE_SESSION_URL", "").strip().rstrip("/")
    policy_url = os.environ.get("CONCLAVE_POLICY_URL", "").strip().rstrip("/")
    headers = _relay_headers()

    payload = row.get("payload") or {}
    outbound_text = "\n".join(str(payload.get(k) or "") for k in ("subject", "body"))
    dlp_err = scan_outbound_dlp(outbound_text, str(cfg.get("export_deny_regex") or ""))
    if dlp_err:
        return dlp_err

    if session_url and row.get("task_id"):
        r_task = httpx.get(f"{session_url}/v1/tasks/{row['task_id']}", headers=headers, timeout=5)
        r_task.raise_for_status()
        task = r_task.json()
        if task.get("status") == "cancelled":
            return "blocked: originating task was cancelled"
        ep_num = row.get("epoch") or task.get("epoch")
        if ep_num is not None and row.get("space_id"):
            r_ep = httpx.get(
                f"{session_url}/v1/spaces/{row['space_id']}/epochs/{ep_num}",
                headers=headers,
                timeout=5,
            )
            r_ep.raise_for_status()
            if r_ep.json().get("end_reason") == "revocation":
                return "blocked: originating epoch ended by an entitlement revocation"

    if session_url:
        r_check = httpx.get(
            f"{session_url}/v1/approvals/{row['approval_id']}/send-check",
            headers=headers,
            params={"args_digest": digest(payload)},
            timeout=5,
        )
        if r_check.status_code == 404:
            return "blocked: this was not approved"
        r_check.raise_for_status()
        verdict = r_check.json()
        if verdict.get("allowed") is not True:
            return str(verdict.get("reason") or "blocked: the content has not passed its check")

    recipients = payload.get("to") if isinstance(payload, dict) else None
    if policy_url and isinstance(recipients, list) and recipients:
        r_flow = httpx.post(
            f"{policy_url}/v1/flow-check",
            headers=headers,
            json={"label_ids": list(row.get("label_ids") or []), "readers": recipients},
            timeout=5,
        )
        r_flow.raise_for_status()
        if not r_flow.json().get("allowed", False):
            return "blocked: recipients are no longer permitted to receive this work"
    return None


def _send_local(row: dict) -> None:
    path = Path(os.environ.get("CONCLAVE_MAILBOX", "/tmp/conclave-mailbox.jsonl"))
    with path.open("a") as f:
        f.write(json.dumps({"outbox_id": row["outbox_id"], "kind": row["kind"], **row["payload"]}) + "\n")


def _send_ses(row: dict) -> None:
    import boto3

    domain = os.environ.get("CONCLAVE_EMAIL_DOMAIN", "").strip()
    sender = os.environ.get("CONCLAVE_EMAIL_FROM", "").strip()
    if not domain or domain == "example.com" or not sender or sender.endswith("@example.com"):
        raise RuntimeError(
            "CONCLAVE_EMAIL_DOMAIN and CONCLAVE_EMAIL_FROM must be configured to real domains for SES relay mode"
        )
    p = row["payload"]
    boto3.client("sesv2").send_email(
        FromEmailAddress=sender,
        Destination={"ToAddresses": [f"{u}@{domain}" for u in p["to"]]},
        Content={"Simple": {"Subject": {"Data": p["subject"]}, "Body": {"Text": {"Data": p["body"]}}}},
    )


def relay_once(url: str | None = None, batch: int = 20) -> int:
    send = _send_ses if os.environ.get("CONCLAVE_RELAY") == "ses" else _send_local
    sent = 0
    with connect_sync(url or outbox_url()) as conn:
        for _ in range(batch):
            cfg = _fetch_runtime_config()
            if cfg is None or cfg.get("actions_frozen", False) or "actions" in (cfg.get("disabled_servers") or []):
                break
            row = conn.execute(
                """select * from outbox
                   where status = 'queued'
                     and (next_attempt_at is null or next_attempt_at <= now())
                   order by created_at limit 1
                   for update skip locked"""
            ).fetchone()
            if not row:
                conn.rollback()
                break
            tool = _tool_for_kind(str(row.get("kind") or "email"))
            if _is_frozen_for_tool(cfg, tool):
                conn.rollback()
                break
            try:
                block_reason = _reverify_send_allowed(row, cfg)
            except Exception as exc:  # noqa: BLE001 - core temporarily unreachable: pause/retry later, never send unverified
                attempts = int(row.get("attempts") or 0) + 1
                backoff = min(300, 2 ** min(attempts, 8))
                next_at = datetime.now(UTC) + timedelta(seconds=backoff)
                conn.execute(
                    "update outbox set attempts = %s, next_attempt_at = %s, error = %s where outbox_id = %s",
                    (attempts, next_at, f"reverify deferred: {str(exc)[:400]}", row["outbox_id"]),
                )
                conn.commit()
                break
            if block_reason:
                conn.execute(
                    "update outbox set status = 'blocked', error = %s where outbox_id = %s",
                    (block_reason[:500], row["outbox_id"]),
                )
                conn.commit()
                continue
            try:
                send(row)
                conn.execute(
                    "update outbox set status = 'sent', sent_at = now(), attempts = coalesce(attempts, 0) + 1, error = null where outbox_id = %s",
                    (row["outbox_id"],),
                )
                sent += 1
            except Exception as exc:  # noqa: BLE001 - retry transient failures with exponential backoff
                attempts = int(row.get("attempts") or 0) + 1
                if attempts >= MAX_RELAY_ATTEMPTS:
                    conn.execute(
                        "update outbox set status = 'failed', attempts = %s, error = %s where outbox_id = %s",
                        (attempts, str(exc)[:500], row["outbox_id"]),
                    )
                else:
                    backoff = min(300, 2 ** min(attempts, 8))
                    next_at = datetime.now(UTC) + timedelta(seconds=backoff)
                    conn.execute(
                        "update outbox set attempts = %s, next_attempt_at = %s, error = %s where outbox_id = %s",
                        (attempts, next_at, str(exc)[:500], row["outbox_id"]),
                    )
            conn.commit()
    return sent


def main() -> None:
    parser = argparse.ArgumentParser(description="Send queued Conclave actions")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--interval", type=float, default=2.0)
    args = parser.parse_args()
    while True:
        n = relay_once()
        if args.once:
            print(f"sent {n}")
            return
        time.sleep(args.interval)
