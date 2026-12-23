"""Sends queued outbox rows. Locally it appends to a mailbox file; on AWS it sends through SES.

Rows are claimed one per short transaction with ``for update skip locked`` so several relays can run without
sending anything twice, and each send re-checks all live platform kill-switches fail-closed (H6).
"""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path

import httpx
from conclave_contracts import tool_matches
from conclave_mcp_kit.stores import connect_sync

from .server import outbox_url


def _actions_frozen() -> bool:
    """Fail-closed kill-switch check: pauses outbox drain if core is unreachable, CONCLAVE_SESSION_URL is unset,
    actions_frozen is true, the actions server/tool is disabled, or the actions connector is disabled."""
    session_url = os.environ.get("CONCLAVE_SESSION_URL", "").strip().rstrip("/")
    if not session_url:
        return True
    try:
        if os.environ.get("CONCLAVE_SERVICE_AUTH") == "k8s":
            token = Path(os.environ.get("CONCLAVE_PROJECTED_TOKEN", "/var/run/secrets/conclave/token")).read_text().strip()
        else:
            token = os.environ.get("CONCLAVE_SERVICE_TOKEN", "dev-service-token")
        r = httpx.get(
            f"{session_url}/v1/config/runtime",
            headers={"Authorization": f"Bearer {token}", "X-Conclave-Service": "actions-relay"},
            timeout=5,
        )
        r.raise_for_status()
        cfg = r.json()
        if cfg.get("actions_frozen", False):
            return True
        if "actions" in (cfg.get("disabled_servers") or []):
            return True
        if any(tool_matches(p, "actions.email_send") for p in (cfg.get("disabled_tools") or [])):
            return True
        for cc in cfg.get("connectors") or []:
            if cc.get("server_id") == "actions" and not cc.get("enabled", True):
                return True
        return False
    except Exception:  # noqa: BLE001 - fail-closed: pause relay if core cannot confirm unfrozen
        return True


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
            if _actions_frozen():
                break
            row = conn.execute(
                "select * from outbox where status = 'queued' order by created_at limit 1 for update skip locked"
            ).fetchone()
            if not row:
                conn.rollback()
                break
            try:
                send(row)
                conn.execute(
                    "update outbox set status = 'sent', sent_at = now() where outbox_id = %s",
                    (row["outbox_id"],),
                )
                sent += 1
            except Exception as exc:  # noqa: BLE001 - keep going; the row records why
                conn.execute(
                    "update outbox set status = 'failed', error = %s where outbox_id = %s",
                    (str(exc)[:500], row["outbox_id"]),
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
