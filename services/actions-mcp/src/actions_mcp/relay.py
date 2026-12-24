"""Sends queued outbox rows. Locally it appends to a mailbox file; on AWS it sends through SES.

Several relays can run at once: each takes one row at a time with ``for update skip locked``. Before every send, the
relay re-verifies fail-closed:
  1. Live platform kill-switches for the row's specific action tool (never hardcoded to one tool).
  2. Epoch non-revocation & task non-cancellation (eliminating enqueue-to-send TOCTOU).
  3. Live IFC flow_allowed check against recipients for the row's label_ids.
  4. Live DLP scan against credential patterns & platform export_deny_regex.
  5. Core still has this exact payload as approved and, where the room or the firm asks for it, as checked against
     its sources.
Then the row is marked ``sending`` and committed before the mail service is called, so nothing is sent twice: if the
relay stops or the connection breaks in the middle, nobody can know whether it went out, and the row becomes
``unconfirmed`` instead of being sent again. When the mail service clearly did not take it, the relay tries again for
RETRY_HOURS with growing pauses, then gives up. Whatever did not go out is reported to core, which tells people.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import psycopg
from conclave_contracts import tool_matches
from conclave_mcp_kit.stores import connect_sync

from .server import digest, outbox_url, scan_outbound_dlp

log = logging.getLogger("actions-relay")

RETRY_HOURS = float(os.environ.get("CONCLAVE_RELAY_RETRY_HOURS", "24"))
MAX_PAUSE_SECONDS = 300
SENDING_MINUTES = 5  # far longer than one send may take; a row still "sending" after this was interrupted
MAX_REPORTS = 180  # about a week of hourly tries to tell core

NOTE_REFUSED = "The mail service refused this email, so it was not sent."
NOTE_GAVE_UP = "This email could not be sent for too long, so it was not sent."
NOTE_UNCONFIRMED = (
    "Sending was interrupted, so this email may or may not have gone out. Check with the recipients before sending it again."
)
_KIND_TO_TOOL = {"email": "actions.email_send"}


class NotAccepted(Exception):
    """The mail service refused this very email. Trying again would not help."""


class MaybeSent(Exception):
    """The connection broke after the email was handed over, so nobody can say whether it went out."""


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
    from botocore.config import Config
    from botocore.exceptions import ClientError, HTTPClientError

    domain = os.environ.get("CONCLAVE_EMAIL_DOMAIN", "").strip()
    sender = os.environ.get("CONCLAVE_EMAIL_FROM", "").strip()
    if not domain or domain == "example.com" or not sender or sender.endswith("@example.com"):
        raise RuntimeError(
            "CONCLAVE_EMAIL_DOMAIN and CONCLAVE_EMAIL_FROM must be configured to real domains for SES relay mode"
        )
    p = row["payload"]
    # One try per call: the library's own retries could send twice after a lost answer.
    client = boto3.client("sesv2", config=Config(connect_timeout=10, read_timeout=30, retries={"total_max_attempts": 1}))
    try:
        client.send_email(
            FromEmailAddress=sender,
            Destination={"ToAddresses": [f"{u}@{domain}" for u in p["to"]]},
            Content={"Simple": {"Subject": {"Data": p["subject"]}, "Body": {"Text": {"Data": p["body"]}}}},
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("MessageRejected", "BadRequestException"):
            raise NotAccepted(str(exc)) from exc
        raise
    except HTTPClientError as exc:  # no answer in time, or the connection closed; failing to connect is another error
        raise MaybeSent(str(exc)) from exc


def _pause(attempts: int) -> datetime:
    return datetime.now(UTC) + timedelta(seconds=min(MAX_PAUSE_SECONDS, 2 ** min(attempts, 9)))


def _given_up(row: dict) -> bool:
    since = row.get("first_failed_at")
    return since is not None and datetime.now(UTC) - since >= timedelta(hours=RETRY_HOURS)


def _record(url: str, outbox_id: str, **changes: object) -> None:
    """Write down how a send ended, on a fresh connection and more than once if need be.

    If this never succeeds the row stays ``sending`` and becomes ``unconfirmed`` later. It is never sent again.
    """
    columns = ", ".join(f"{name} = %({name})s" for name in changes)
    for left in (2, 1, 0):
        try:
            with connect_sync(url) as conn:
                conn.execute(
                    f"update outbox set {columns} where outbox_id = %(id)s and status in ('sending', 'unconfirmed')",
                    {**changes, "id": outbox_id},
                )
            return
        except psycopg.Error:
            if not left:
                raise
            time.sleep(1)


def _deliver(url: str, row: dict) -> bool:
    """Send one claimed row and record the outcome."""
    send = _send_ses if os.environ.get("CONCLAVE_RELAY") == "ses" else _send_local
    now = datetime.now(UTC)
    try:
        send(row)
    except MaybeSent as exc:
        _record(url, row["outbox_id"], status="unconfirmed", error=str(exc)[:500], note=NOTE_UNCONFIRMED)
    except NotAccepted as exc:
        _record(url, row["outbox_id"], status="failed", error=str(exc)[:500], note=NOTE_REFUSED)
    except Exception as exc:  # noqa: BLE001 - it did not go out: try again later, for a day
        if _given_up(row):
            _record(url, row["outbox_id"], status="failed", error=str(exc)[:500], note=NOTE_GAVE_UP)
        else:
            _record(
                url, row["outbox_id"], status="queued", error=str(exc)[:500],
                next_attempt_at=_pause(row["attempts"]), first_failed_at=row["first_failed_at"] or now,
            )  # fmt: skip
    else:
        _record(url, row["outbox_id"], status="sent", sent_at=datetime.now(UTC), error=None, note=None)
        return True
    return False


def relay_once(url: str | None = None, batch: int = 20) -> int:
    url = url or outbox_url()
    sent = 0
    with connect_sync(url) as conn:
        conn.execute(
            """update outbox set status = 'unconfirmed', error = 'the relay stopped while sending', note = %s
               where status = 'sending' and claimed_at < now() - make_interval(mins => %s)""",
            (NOTE_UNCONFIRMED, SENDING_MINUTES),
        )
        conn.commit()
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
                error = f"reverify deferred: {str(exc)[:400]}"
                if _given_up(row):
                    conn.execute(
                        "update outbox set status = 'failed', error = %s, note = %s where outbox_id = %s",
                        (error, NOTE_GAVE_UP, row["outbox_id"]),
                    )
                else:
                    tries = row["verify_attempts"] + 1
                    conn.execute(
                        """update outbox set verify_attempts = %s, next_attempt_at = %s, error = %s,
                             first_failed_at = coalesce(first_failed_at, now()) where outbox_id = %s""",
                        (tries, _pause(tries), error, row["outbox_id"]),
                    )
                conn.commit()
                break
            if block_reason:
                conn.execute(
                    "update outbox set status = 'blocked', error = %s, note = %s where outbox_id = %s",
                    (block_reason[:500], block_reason[:500], row["outbox_id"]),
                )
                conn.commit()
                continue
            claimed = conn.execute(
                """update outbox set status = 'sending', claimed_at = now(), attempts = attempts + 1, verify_attempts = 0,
                     next_attempt_at = null where outbox_id = %s returning *""",
                (row["outbox_id"],),
            ).fetchone()
            conn.commit()  # from here on no other relay, and no later run of this one, sends it again
            sent += _deliver(url, claimed)
    return sent


def report_undelivered(url: str | None = None, batch: int = 20) -> int:
    """Tell core about emails that did not go out, so the person who approved one hears about it.

    A core that does not know this call yet answers 404. The row is kept and tried again, up to about a week.
    """
    session_url = os.environ.get("CONCLAVE_SESSION_URL", "").strip().rstrip("/")
    if not session_url:
        return 0
    told = 0
    with connect_sync(url or outbox_url()) as conn:
        for _ in range(batch):
            row = conn.execute(
                """select * from outbox
                   where status in ('failed', 'blocked', 'unconfirmed') and reported_at is null
                     and report_attempts < %s and (report_next_at is null or report_next_at <= now())
                   order by created_at limit 1
                   for update skip locked""",
                (MAX_REPORTS,),
            ).fetchone()
            if not row:
                conn.rollback()
                break
            try:
                httpx.post(
                    f"{session_url}/v1/approvals/{row['approval_id']}/delivery",
                    headers=_relay_headers(),
                    json={"status": row["status"], "outbox_id": row["outbox_id"], "reason": row["note"] or ""},
                    timeout=5,
                ).raise_for_status()
            except Exception as exc:  # noqa: BLE001 - keep it and tell core later
                tries = row["report_attempts"] + 1
                log.warning("could not report outbox row %s (%s) to core: %s", row["outbox_id"], row["status"], exc)
                conn.execute(
                    "update outbox set report_attempts = %s, report_next_at = %s where outbox_id = %s",
                    (tries, datetime.now(UTC) + timedelta(seconds=min(3600, 30 * 2 ** min(tries, 7))), row["outbox_id"]),
                )
            else:
                conn.execute("update outbox set reported_at = now() where outbox_id = %s", (row["outbox_id"],))
                told += 1
            conn.commit()
    return told


def main() -> None:
    parser = argparse.ArgumentParser(description="Send queued Conclave actions")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--interval", type=float, default=2.0)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    if args.once:
        print(f"sent {relay_once()}")
        report_undelivered()
        return
    while True:
        for step in (relay_once, report_undelivered):
            try:
                step()
            except Exception:  # the database was away for a moment: carry on
                log.exception("the relay could not finish a round; trying again")
        time.sleep(args.interval)
