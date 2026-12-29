"""Sends queued outbox rows. Locally it appends to a mailbox file; on AWS it sends through SES.

Each email that is not finished has one Temporal workflow (``outbox_workflow.py``), so one that is stuck holds up no
other. The outbox row stays the record: the workflow asks ``attend`` for the row's next step, waits as long as it says
and asks again. The relay looks at the outbox every few seconds and starts the workflows that are missing. Several relays
can run at once. Before every send, the relay re-verifies fail-closed:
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
import asyncio
import contextlib
import json
import logging
import os
import signal
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NamedTuple

import httpx
import psycopg
from conclave_contracts import tool_matches
from conclave_mcp_kit import service_headers
from conclave_mcp_kit.stores import connect_sync
from temporalio import activity
from temporalio.client import Client
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError
from temporalio.worker import Worker

from .outbox_workflow import AttendEmail
from .server import digest, outbox_url, scan_outbound_dlp

log = logging.getLogger("actions-relay")

RETRY_HOURS = float(os.environ.get("CONCLAVE_RELAY_RETRY_HOURS", "24"))
MAX_PAUSE_SECONDS = 300
SENDING_MINUTES = 5  # far longer than one send may take; a row still "sending" after this was interrupted
MAX_REPORTS = 180  # about a week of hourly tries to tell core
FROZEN_PAUSE = 15.0  # while sending is switched off, or core can't say whether it is
BUSY_PAUSE = 5.0  # another relay has the row
SENDERS = 8  # emails looked after at the same time
RECHECK_SECONDS = 60.0  # how often a row whose workflow was started is checked again
TASK_QUEUE = "conclave-actions"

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
    return service_headers("actions-relay")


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


class Step(NamedTuple):
    status: str
    again_in: float | None  # seconds until the row needs somebody again; None when it is finished


def _pause(attempts: int) -> float:
    return float(min(MAX_PAUSE_SECONDS, 2 ** min(attempts, 9)))


def _at(seconds: float) -> datetime:
    return datetime.now(UTC) + timedelta(seconds=seconds)


def _left(until: datetime) -> float:
    """Seconds until then, and a little more so that the time has really come."""
    return max(0.0, (until - datetime.now(UTC)).total_seconds()) + 0.05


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


def _deliver(url: str, row: dict) -> Step:
    """Send one claimed row and record the outcome."""
    send = _send_ses if os.environ.get("CONCLAVE_RELAY") == "ses" else _send_local
    oid = row["outbox_id"]
    try:
        send(row)
    except MaybeSent as exc:
        _record(url, oid, status="unconfirmed", error=str(exc)[:500], note=NOTE_UNCONFIRMED)
        return Step("unconfirmed", 0)
    except NotAccepted as exc:
        _record(url, oid, status="failed", error=str(exc)[:500], note=NOTE_REFUSED)
        return Step("failed", 0)
    except Exception as exc:  # noqa: BLE001 - it did not go out: try again later, for a day
        if _given_up(row):
            _record(url, oid, status="failed", error=str(exc)[:500], note=NOTE_GAVE_UP)
            return Step("failed", 0)
        pause = _pause(row["attempts"])
        _record(
            url, oid, status="queued", error=str(exc)[:500],
            next_attempt_at=_at(pause), first_failed_at=row["first_failed_at"] or datetime.now(UTC),
        )  # fmt: skip
        return Step("queued", pause)
    _record(url, oid, status="sent", sent_at=datetime.now(UTC), error=None, note=None)
    return Step("sent", None)


def attend(outbox_id: str, url: str | None = None) -> Step:
    """Take the row's next step: send it, or tell core that it did not go out. Safe to repeat at any moment."""
    from conclave_telemetry import current_trace_id, domain_context, start_span

    url = url or outbox_url()
    claimed = None
    parent_carrier: dict[str, str] | None = None
    domain_fields: dict[str, object] = {"outbox_id": outbox_id}
    with connect_sync(url, application_name="actions-relay") as conn:
        row = conn.execute("select * from outbox where outbox_id = %s for update skip locked", (outbox_id,)).fetchone()
        if row is None:
            held = conn.execute("select status from outbox where outbox_id = %s", (outbox_id,)).fetchone()
            return Step(held["status"], BUSY_PAUSE) if held else Step("gone", None)
        domain_fields.update(
            approval_id=row.get("approval_id"),
            task_id=row.get("task_id"),
            space_id=row.get("space_id"),
        )
        if not current_trace_id():
            parent_carrier = {"traceparent": row["traceparent"]} if row.get("traceparent") else None
        ctx_mgr = (
            start_span("outbox.attend", parent_carrier=parent_carrier, **domain_fields)
            if parent_carrier
            else domain_context(**domain_fields)
        )
        with ctx_mgr:
            if row["status"] == "sending":
                stale_at = row["claimed_at"] + timedelta(minutes=SENDING_MINUTES)
                if stale_at > datetime.now(UTC):
                    return Step("sending", _left(stale_at))
                conn.execute(
                    "update outbox set status = 'unconfirmed', error = 'the relay stopped while sending', note = %s where outbox_id = %s",
                    (NOTE_UNCONFIRMED, outbox_id),
                )
                return Step("unconfirmed", 0)
            if row["status"] in ("failed", "blocked", "unconfirmed"):
                return _report(conn, row)
            if row["status"] != "queued":
                return Step(row["status"], None)

            if row["next_attempt_at"] and row["next_attempt_at"] > datetime.now(UTC):
                return Step("queued", _left(row["next_attempt_at"]))
            cfg = _fetch_runtime_config()
            if cfg is None or _is_frozen_for_tool(cfg, _tool_for_kind(str(row.get("kind") or "email"))):
                return Step("queued", FROZEN_PAUSE)
            try:
                block_reason = _reverify_send_allowed(row, cfg)
            except Exception as exc:  # noqa: BLE001 - core temporarily unreachable: pause/retry later, never send unverified
                error = f"reverify deferred: {str(exc)[:400]}"
                if _given_up(row):
                    conn.execute(
                        "update outbox set status = 'failed', error = %s, note = %s where outbox_id = %s",
                        (error, NOTE_GAVE_UP, outbox_id),
                    )
                    return Step("failed", 0)
                tries = row["verify_attempts"] + 1
                pause = _pause(tries)
                conn.execute(
                    """update outbox set verify_attempts = %s, next_attempt_at = %s, error = %s,
                         first_failed_at = coalesce(first_failed_at, now()) where outbox_id = %s""",
                    (tries, _at(pause), error, outbox_id),
                )
                return Step("queued", pause)
            if block_reason:
                conn.execute(
                    "update outbox set status = 'blocked', error = %s, note = %s where outbox_id = %s",
                    (block_reason[:500], block_reason[:500], outbox_id),
                )
                return Step("blocked", 0)
            claimed = conn.execute(
                """update outbox set status = 'sending', claimed_at = now(), attempts = attempts + 1, verify_attempts = 0,
                     next_attempt_at = null where outbox_id = %s returning *""",
                (outbox_id,),
            ).fetchone()
            conn.commit()  # from here on no other relay, and no later run of this one, sends it again
    deliver_ctx = (
        start_span("outbox.deliver", parent_carrier=parent_carrier, **domain_fields)
        if parent_carrier
        else domain_context(**domain_fields)
    )
    with deliver_ctx:
        return _deliver(url, claimed)


def _report(conn: psycopg.Connection, row: dict) -> Step:
    """Tell core about an email that did not go out, so the person who approved it hears about it.

    A core that does not know this call yet answers 404. The row is kept and tried again, up to about a week.
    """
    session_url = os.environ.get("CONCLAVE_SESSION_URL", "").strip().rstrip("/")
    if not session_url or row["reported_at"] or row["report_attempts"] >= MAX_REPORTS:
        return Step(row["status"], None)
    if row["report_next_at"] and row["report_next_at"] > datetime.now(UTC):
        return Step(row["status"], _left(row["report_next_at"]))
    try:
        httpx.post(
            f"{session_url}/v1/approvals/{row['approval_id']}/delivery",
            headers=_relay_headers(),
            json={"status": row["status"], "outbox_id": row["outbox_id"], "reason": row["note"] or ""},
            timeout=5,
        ).raise_for_status()
    except Exception as exc:  # noqa: BLE001 - keep it and tell core later
        tries = row["report_attempts"] + 1
        pause = float(min(3600, 30 * 2 ** min(tries, 7)))
        log.warning("could not report outbox row %s (%s) to core: %s", row["outbox_id"], row["status"], exc)
        conn.execute(
            "update outbox set report_attempts = %s, report_next_at = %s where outbox_id = %s",
            (tries, _at(pause), row["outbox_id"]),
        )
        return Step(row["status"], pause)
    conn.execute("update outbox set reported_at = now() where outbox_id = %s", (row["outbox_id"],))
    return Step(row["status"], None)


def _open_rows_with_trace(url: str | None = None) -> list[dict]:
    """Open outbox rows with their saved W3C trace context for workflow startup."""
    from conclave_telemetry import suppress_tracing

    reports = bool(os.environ.get("CONCLAVE_SESSION_URL", "").strip())
    with suppress_tracing(), connect_sync(url or outbox_url(), application_name="actions-relay") as conn:
        return conn.execute(
            """select outbox_id, traceparent, task_id, approval_id from outbox
               where status in ('queued', 'sending')
                  or (%s and status in ('failed', 'blocked', 'unconfirmed') and reported_at is null and report_attempts < %s)
               order by created_at""",
            (reports, MAX_REPORTS),
        ).fetchall()


def open_rows(url: str | None = None) -> list[str]:
    """The rows that still need something, oldest first: to be sent, or to be reported to core."""
    return [r["outbox_id"] for r in _open_rows_with_trace(url)]


def relay_once(url: str | None = None) -> int:
    """Do what is due for every open row, without Temporal. Returns how many emails were sent."""
    sent = 0
    for oid in open_rows(url):
        step = attend(oid, url)
        if step.again_in == 0:  # it did not go out: core is told at once
            attend(oid, url)
        sent += step.status == "sent"
    return sent


@activity.defn(name="attend_email")
def attend_email(outbox_id: str) -> Step:
    try:
        return attend(outbox_id)
    except Exception as exc:
        # The details stay in this log: Temporal keeps what an activity raises, and an error can quote the email.
        log.exception("outbox row %s could not be looked after; trying again", outbox_id)
        raise ApplicationError("the outbox row could not be looked after", type=type(exc).__name__) from None


class Starter:
    """Sees to it that every open row has its workflow."""

    def __init__(self, client: Client, task_queue: str = TASK_QUEUE) -> None:
        self.client, self.task_queue = client, task_queue
        self.started: dict[str, float] = {}

    async def round(self) -> None:
        from conclave_telemetry import start_span

        rows = await asyncio.to_thread(_open_rows_with_trace)
        still_open = {r["outbox_id"] for r in rows}
        self.started = {oid: at for oid, at in self.started.items() if oid in still_open}
        now = time.monotonic()
        for r in rows:
            oid = r["outbox_id"]
            if now - self.started.get(oid, float("-inf")) < RECHECK_SECONDS:
                continue
            parent_carrier = {"traceparent": r["traceparent"]} if r.get("traceparent") else None
            with start_span(
                "outbox.start_workflow",
                parent_carrier=parent_carrier,
                outbox_id=oid,
                task_id=r.get("task_id"),
                approval_id=r.get("approval_id"),
            ):
                await self.client.start_workflow(
                    AttendEmail.run,
                    oid,
                    id=f"conclave-email-{oid}",
                    task_queue=self.task_queue,
                    id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE,
                    id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
                )
            self.started[oid] = now

    async def run(self, interval: float) -> None:
        while True:
            try:
                await self.round()
            except Exception:  # the database or Temporal was away for a moment: carry on
                log.exception("the relay could not finish a round; trying again")
            await asyncio.sleep(interval)


def email_worker(client: Client, threads: ThreadPoolExecutor, task_queue: str = TASK_QUEUE) -> Worker:
    """The worker for these workflows. ``threads`` needs room for SENDERS.

    Note: ``TracingInterceptor`` is installed on the Temporal ``Client`` in ``_connect()`` and
    automatically inherited by ``Worker``; adding it again here would emit duplicate spans.
    """
    return Worker(
        client,
        task_queue=task_queue,
        workflows=[AttendEmail],
        activities=[attend_email],
        activity_executor=threads,
        max_concurrent_activities=SENDERS,
        graceful_shutdown_timeout=timedelta(seconds=25),  # a send under way may finish and be written down
    )


async def _connect() -> Client:
    from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
    from temporalio.contrib.opentelemetry import TracingInterceptor

    address = os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")
    while True:
        try:
            return await Client.connect(
                address,
                namespace=os.environ.get("TEMPORAL_NAMESPACE", "default"),
                interceptors=[TracingInterceptor(propagator=TraceContextTextMapPropagator())],
            )
        except Exception as exc:  # noqa: BLE001 - it may start after us
            log.warning("Temporal at %s is not reachable yet: %s", address, exc)
            await asyncio.sleep(2)


async def serve(interval: float) -> None:
    # Asked to stop: finish the sends under way, or their rows would end up "unconfirmed".
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
    client = await _connect()
    with ThreadPoolExecutor(max_workers=SENDERS, thread_name_prefix="email") as threads:
        async with asyncio.TaskGroup() as tasks:  # if the worker fails for good, so does the process, and it is restarted
            tasks.create_task(email_worker(client, threads).run())
            tasks.create_task(Starter(client).run(interval))


def main() -> None:
    from conclave_telemetry import setup_telemetry, shutdown_telemetry

    setup_telemetry("conclave-actions-relay")
    try:
        parser = argparse.ArgumentParser(description="Send queued Conclave actions")
        parser.add_argument("--once", action="store_true", help="do what is due now and stop, without Temporal")
        parser.add_argument("--interval", type=float, default=2.0, help="seconds between looks for new rows")
        args = parser.parse_args()
        if args.once:
            print(f"sent {relay_once()}")
            return
        with contextlib.suppress(asyncio.CancelledError, KeyboardInterrupt):
            asyncio.run(serve(args.interval))
    finally:
        shutdown_telemetry()
