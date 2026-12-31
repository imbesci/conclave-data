from __future__ import annotations

import logging
import os
import time
from datetime import UTC, datetime, timedelta
from typing import NamedTuple

import psycopg
from conclave_mcp_kit.stores import connect_sync

from actions_mcp.relay.clients import _db_conn, _http_post
from actions_mcp.relay.errors import MaybeSent, NotAccepted
from actions_mcp.relay.freezing import (
    _fetch_runtime_config,
    _is_frozen_for_tool,
    _relay_headers,
    _tool_for_kind,
)
from actions_mcp.relay.reverifying import _reverify_send_allowed
from actions_mcp.relay.senders import _send_local, _send_ses, _send_teams_production
from actions_mcp.relay.settings import (
    BUSY_PAUSE,
    FROZEN_PAUSE,
    MAX_PAUSE_SECONDS,
    MAX_REPORTS,
    NOTE_GAVE_UP,
    NOTE_REFUSED,
    NOTE_UNCONFIRMED,
    RETRY_HOURS,
    SENDING_MINUTES,
)
from actions_mcp.settings import outbox_url

log = logging.getLogger("actions-relay")


class Step(NamedTuple):
    status: str
    again_in: float | None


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
    """Write down how a send ended, retrying on transient DB failures.

    If this never succeeds the row stays ``sending`` and becomes ``unconfirmed`` later. It is never sent again.
    """
    columns = ", ".join(f"{name} = %({name})s" for name in changes)
    for left in (2, 1, 0):
        try:
            cm = connect_sync(url, application_name="actions-relay") if left == 0 else _db_conn(url)
            with cm as conn:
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
    is_prod_relay = os.environ.get("CONCLAVE_RELAY") == "ses"
    if row.get("kind") == "teams":
        send = _send_teams_production if is_prod_relay else _send_local
    else:
        send = _send_ses if is_prod_relay else _send_local
    oid = row["outbox_id"]
    try:
        send(row)
    except MaybeSent as exc:
        _record(url, oid, status="unconfirmed", error=str(exc)[:500], note=NOTE_UNCONFIRMED)
        return Step("unconfirmed", 0)
    except NotAccepted as exc:
        _record(url, oid, status="failed", error=str(exc)[:500], note=NOTE_REFUSED)
        return Step("failed", 0)
    except Exception as exc:
        if _given_up(row):
            _record(url, oid, status="failed", error=str(exc)[:500], note=NOTE_GAVE_UP)
            return Step("failed", 0)
        pause = _pause(row["attempts"])
        _record(
            url,
            oid,
            status="queued",
            error=str(exc)[:500],
            next_attempt_at=_at(pause),
            first_failed_at=row["first_failed_at"] or datetime.now(UTC),
        )
        return Step("queued", pause)
    _record(url, oid, status="sent", sent_at=datetime.now(UTC), error=None, note=None)
    return Step("sent", None)


def _report_unlocked(url: str, row: dict) -> Step:
    """Tell core about an email that did not go out without holding a DB lock across the HTTP call.

    A core that does not know this call yet answers 404. The row is kept and tried again, up to about a week.
    """
    session_url = os.environ.get("CONCLAVE_SESSION_URL", "").strip().rstrip("/")
    if not session_url or row["reported_at"] or row["report_attempts"] >= MAX_REPORTS:
        return Step(row["status"], None)
    if row["report_next_at"] and row["report_next_at"] > datetime.now(UTC):
        return Step(row["status"], _left(row["report_next_at"]))
    report_err: Exception | None = None
    try:
        _http_post(
            f"{session_url}/v1/approvals/{row['approval_id']}/delivery",
            headers=_relay_headers(),
            json={"status": row["status"], "outbox_id": row["outbox_id"], "reason": row["note"] or ""},
            timeout=5,
        ).raise_for_status()
    except Exception as exc:
        report_err = exc

    with _db_conn(url, application_name="actions-relay") as conn:
        fresh = conn.execute(
            "select status, reported_at, report_attempts from outbox where outbox_id = %s for update skip locked",
            (row["outbox_id"],),
        ).fetchone()
        if fresh is None:
            return Step(row["status"], BUSY_PAUSE)
        if fresh["reported_at"]:
            return Step(fresh["status"], None)
        if report_err is not None:
            tries = fresh["report_attempts"] + 1
            pause = float(min(3600, 30 * 2 ** min(tries, 7)))
            log.warning(
                "could not report outbox row %s (%s) to core: %s",
                row["outbox_id"],
                fresh["status"],
                report_err,
            )
            conn.execute(
                "update outbox set report_attempts = %s, report_next_at = %s where outbox_id = %s",
                (tries, _at(pause), row["outbox_id"]),
            )
            return Step(fresh["status"], pause)
        conn.execute("update outbox set reported_at = now() where outbox_id = %s", (row["outbox_id"],))
        return Step(fresh["status"], None)


def _put_off_verification(outbox_id: str, conn, verify_err: Exception | None, fresh) -> Step:
    error = f"reverify deferred: {str(verify_err)[:400]}"
    if _given_up(fresh):
        conn.execute(
            "update outbox set status = 'failed', error = %s, note = %s where outbox_id = %s",
            (error, NOTE_GAVE_UP, outbox_id),
        )
        return Step("failed", 0)
    tries = fresh["verify_attempts"] + 1
    pause = _pause(tries)
    conn.execute(
        """update outbox set verify_attempts = %s, next_attempt_at = %s, error = %s,
                         first_failed_at = coalesce(first_failed_at, now()) where outbox_id = %s""",
        (tries, _at(pause), error, outbox_id),
    )
    return Step("queued", pause)


def _step_without_sending(conn, row: dict, outbox_id: str) -> Step | None:
    """What becomes of a row that is not sent now, or None when it is this row's turn."""
    if row["status"] == "sending":
        stale_at = row["claimed_at"] + timedelta(minutes=SENDING_MINUTES)
        if stale_at > datetime.now(UTC):
            return Step("sending", _left(stale_at))
        conn.execute(
            "update outbox set status = 'unconfirmed', error = 'the relay stopped while sending', note = %s where outbox_id = %s",
            (NOTE_UNCONFIRMED, outbox_id),
        )
        return Step("unconfirmed", 0)
    if row["status"] not in ("queued", "failed", "blocked", "unconfirmed"):
        return Step(row["status"], None)
    if row["status"] == "queued" and row["next_attempt_at"] and row["next_attempt_at"] > datetime.now(UTC):
        return Step("queued", _left(row["next_attempt_at"]))
    return None


def attend(outbox_id: str, url: str | None = None) -> Step:
    """Take the row's next step: send it, or tell core that it did not go out. Safe to repeat at any moment.

    External HTTP verification and delivery reporting run strictly outside Postgres row locks; a short
    ``FOR UPDATE SKIP LOCKED`` transaction verifies the row is still unchanged before transitioning
    ``queued -> sending`` and committing prior to calling the mail service, preserving strict at-most-once safety.
    """
    from conclave_telemetry import current_trace_id, domain_context, start_span

    url = url or outbox_url()
    claimed = None
    parent_carrier: dict[str, str] | None = None
    domain_fields: dict[str, object] = {"outbox_id": outbox_id}

    with _db_conn(url, application_name="actions-relay") as conn:
        row = conn.execute(
            "select * from outbox where outbox_id = %s for update skip locked", (outbox_id,)
        ).fetchone()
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
        waiting = _step_without_sending(conn, row, outbox_id)
        if waiting is not None:
            return waiting

    ctx_mgr = (
        start_span("outbox.attend", parent_carrier=parent_carrier, **domain_fields)
        if parent_carrier
        else domain_context(**domain_fields)
    )
    with ctx_mgr:
        if row["status"] in ("failed", "blocked", "unconfirmed"):
            return _report_unlocked(url, row)

        cfg = _fetch_runtime_config()
        if cfg is None or _is_frozen_for_tool(cfg, _tool_for_kind(str(row.get("kind") or "email"))):
            return Step("queued", FROZEN_PAUSE)

        block_reason: str | None = None
        verify_err: Exception | None = None
        try:
            block_reason = _reverify_send_allowed(row, cfg)
        except Exception as exc:
            verify_err = exc

        with _db_conn(url, application_name="actions-relay") as conn:
            fresh = conn.execute(
                "select * from outbox where outbox_id = %s for update skip locked", (outbox_id,)
            ).fetchone()
            if fresh is None:
                held = conn.execute("select status from outbox where outbox_id = %s", (outbox_id,)).fetchone()
                return Step(held["status"], BUSY_PAUSE) if held else Step("gone", None)
            if fresh["status"] != "queued":
                return Step(fresh["status"], None if fresh["status"] == "sent" else BUSY_PAUSE)
            if fresh["next_attempt_at"] and fresh["next_attempt_at"] > datetime.now(UTC):
                return Step("queued", _left(fresh["next_attempt_at"]))
            if fresh["payload"] != row["payload"] or fresh["label_ids"] != row["label_ids"]:
                return Step("queued", 0)
            if verify_err is not None:
                return _put_off_verification(outbox_id, conn, verify_err, fresh)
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
            conn.commit()
    if "_verified_attachments" in row:
        claimed["_verified_attachments"] = row["_verified_attachments"]

    deliver_ctx = (
        start_span("outbox.deliver", parent_carrier=parent_carrier, **domain_fields)
        if parent_carrier
        else domain_context(**domain_fields)
    )
    with deliver_ctx:
        return _deliver(url, claimed)
