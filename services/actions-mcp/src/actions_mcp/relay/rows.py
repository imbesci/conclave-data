from __future__ import annotations

import os

from actions_mcp.relay.clients import _db_conn
from actions_mcp.relay.settings import MAX_REPORTS
from actions_mcp.settings import outbox_url


def _open_rows_with_trace(url: str | None = None) -> list[dict]:
    """Open outbox rows with their saved W3C trace context for workflow startup."""
    from conclave_telemetry import suppress_tracing

    reports = bool(os.environ.get("CONCLAVE_SESSION_URL", "").strip())
    with suppress_tracing(), _db_conn(url or outbox_url(), application_name="actions-relay") as conn:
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
