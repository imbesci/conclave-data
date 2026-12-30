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
import atexit
import contextlib
import hashlib
import json
import logging
import mimetypes
import os
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import UTC, datetime, timedelta
from email.message import EmailMessage
from pathlib import Path
from typing import Any, NamedTuple

import httpx
import psycopg
from conclave_contracts import tool_matches
from conclave_mcp_kit import service_headers
from conclave_mcp_kit.stores import _evict_iam_token, _iam_kwargs, connect_sync
from psycopg.rows import dict_row
from temporalio import activity
from temporalio.client import Client
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError
from temporalio.worker import Worker

from .outbox_workflow import AttendEmail
from .server import digest, load_artifact_bytes, outbox_url, scan_attachment_bytes_dlp, scan_outbound_dlp

try:
    from psycopg_pool import ConnectionPool
except ImportError:  # pragma: no cover - psycopg-pool is installed in all Conclave runtimes
    ConnectionPool = None  # type: ignore[assignment,misc]

log = logging.getLogger("actions-relay")

_DEFAULT_CONNECT_SYNC = connect_sync
_DEFAULT_HTTPX_GET = httpx.get
_DEFAULT_HTTPX_POST = httpx.post

_POOL_LOCK = threading.Lock()
_POOLS: dict[tuple[str, bool, str], Any] = {}

_HTTP_CLIENT_LOCK = threading.Lock()
_HTTP_CLIENT: httpx.Client | None = None

_SES_CLIENT_LOCK = threading.Lock()
_SES_CLIENT: tuple[object, Any] | None = None

_REVERIFY_POOL_LOCK = threading.Lock()
_REVERIFY_POOL: ThreadPoolExecutor | None = None


class _IamSyncConnection(psycopg.Connection):
    """Supplies a cached RDS IAM auth token whenever the pool opens a fresh physical connection."""

    @classmethod
    def connect(cls, conninfo: str = "", **kwargs: Any):  # type: ignore[override]
        iam = _iam_kwargs(conninfo)
        try:
            return super().connect(conninfo, **{**kwargs, **iam})
        except psycopg.OperationalError as exc:
            timeout_cls = getattr(psycopg.errors, "ConnectionTimeout", None)
            if not iam or (timeout_cls is not None and isinstance(exc, timeout_cls)):
                raise
            _evict_iam_token(conninfo)
            fresh_iam = _iam_kwargs(conninfo)
            return super().connect(conninfo, **{**kwargs, **fresh_iam})


def _pool_for(url: str, *, application_name: str = "actions-relay") -> Any:
    use_iam = os.environ.get("CONCLAVE_STORE_IAM") == "1"
    app_name = application_name[:63]
    key = (url, use_iam, app_name)
    pool = _POOLS.get(key)
    if pool is not None and not pool.closed:
        return pool
    with _POOL_LOCK:
        pool = _POOLS.get(key)
        if pool is not None and not pool.closed:
            return pool
        max_size = max(1, int(os.environ.get("CONCLAVE_RELAY_POOL_MAX", "4")))
        min_size = min(1, max_size)
        conn_cls = _IamSyncConnection if use_iam else psycopg.Connection
        pool_kwargs: dict[str, Any] = {
            "min_size": min_size,
            "max_size": max_size,
            "max_idle": 60.0,
            "timeout": 5.0,
            "kwargs": {"row_factory": dict_row, "application_name": app_name},
            "connection_class": conn_cls,
            "open": True,
        }
        check_fn = getattr(ConnectionPool, "check_connection", None)
        if check_fn is not None:
            pool_kwargs["check"] = check_fn
        pool = ConnectionPool(url, **pool_kwargs)
        _POOLS[key] = pool
        return pool


@contextlib.contextmanager
def _db_conn(url: str, *, application_name: str = "actions-relay"):
    """Borrow a pooled Postgres connection (or fall back to ``connect_sync`` when monkeypatched/disabled)."""
    if (
        connect_sync is not _DEFAULT_CONNECT_SYNC
        or ConnectionPool is None
        or os.environ.get("CONCLAVE_STORE_POOL", "1") == "0"
    ):
        with connect_sync(url, application_name=application_name) as conn:
            yield conn
        return
    pool = _pool_for(url, application_name=application_name)
    with pool.connection() as conn:
        yield conn


def _http_client() -> httpx.Client:
    global _HTTP_CLIENT
    client = _HTTP_CLIENT
    if client is not None and not client.is_closed:
        return client
    with _HTTP_CLIENT_LOCK:
        client = _HTTP_CLIENT
        if client is not None and not client.is_closed:
            return client
        # Expire idle keep-alive sockets before uvicorn's 5s default to avoid stale-socket retries.
        limits = httpx.Limits(max_connections=32, max_keepalive_connections=16, keepalive_expiry=4.0)
        client = httpx.Client(timeout=5.0, limits=limits)
        _HTTP_CLIENT = client
        return client


def _http_get(url: str, **kwargs: Any) -> httpx.Response:
    if httpx.get is not _DEFAULT_HTTPX_GET:
        return httpx.get(url, **kwargs)
    return _http_client().get(url, **kwargs)


def _http_post(url: str, **kwargs: Any) -> httpx.Response:
    if httpx.post is not _DEFAULT_HTTPX_POST:
        return httpx.post(url, **kwargs)
    return _http_client().post(url, **kwargs)


def _reverify_executor() -> ThreadPoolExecutor:
    global _REVERIFY_POOL
    pool = _REVERIFY_POOL
    if pool is not None:
        return pool
    with _REVERIFY_POOL_LOCK:
        if _REVERIFY_POOL is None:
            _REVERIFY_POOL = ThreadPoolExecutor(max_workers=16, thread_name_prefix="relay-verify")
        return _REVERIFY_POOL


def _ses_client() -> Any:
    """Return a cached singleton boto3 sesv2 client (keyed by factory identity for clean test mocking)."""
    global _SES_CLIENT
    import boto3
    from botocore.config import Config

    factory = boto3.client
    cached = _SES_CLIENT
    if cached is not None and cached[0] is factory:
        return cached[1]
    with _SES_CLIENT_LOCK:
        cached = _SES_CLIENT
        if cached is not None and cached[0] is factory:
            return cached[1]
        # One try per call: the library's own retries could send twice after a lost answer.
        client = factory(
            "sesv2",
            config=Config(connect_timeout=10, read_timeout=30, retries={"total_max_attempts": 1}),
        )
        _SES_CLIENT = (factory, client)
        return client


def close_resources() -> None:
    """Close persistent DB pools, HTTP keep-alive client, and verify thread pool cleanly on shutdown."""
    global _HTTP_CLIENT, _REVERIFY_POOL
    with _POOL_LOCK:
        pools = list(_POOLS.values())
        _POOLS.clear()
    for pool in pools:
        with contextlib.suppress(Exception):
            if not pool.closed:
                pool.close()
    with _HTTP_CLIENT_LOCK:
        client, _HTTP_CLIENT = _HTTP_CLIENT, None
    if client is not None and not client.is_closed:
        with contextlib.suppress(Exception):
            client.close()
    with _REVERIFY_POOL_LOCK:
        ex, _REVERIFY_POOL = _REVERIFY_POOL, None
    if ex is not None:
        ex.shutdown(wait=False)


atexit.register(close_resources)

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
_KIND_TO_TOOL = {"email": "actions.email_send", "teams": "actions.teams_send"}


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
        r = _http_get(f"{session_url}/v1/config/runtime", headers=_relay_headers(), timeout=5)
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

    # H8: Forbid mixed Teams target + binding_id and re-verify channel binding in core before sending.
    is_teams_binding = row.get("kind") == "teams" and isinstance(payload, dict) and bool(payload.get("binding_id"))
    if row.get("kind") == "teams" and isinstance(payload, dict) and payload.get("target") and payload.get("binding_id"):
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
            except (ValueError, AttributeError):  # not JSON, or not an object
                detail = "Teams channel bridge egress denied"
            return f"blocked: {detail}"
        if br.status_code != 200:
            return "blocked: Teams channel binding is no longer valid or enabled for this room"

    # H7: Re-verify every email attachment: live access, SHA-256 against approved digest, DLP scan, and labels.
    attachments = payload.get("attachments") if (isinstance(payload, dict) and row.get("kind") == "email") else None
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
            except Exception:  # noqa: BLE001 - from a disk or a bucket: not sent, whatever went wrong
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

    effective_labels = sorted({*(int(x) for x in (row.get("label_ids") or [])), *att_label_ids})
    recipients = payload.get("to") if isinstance(payload, dict) else None
    if recipients is None and row.get("kind") == "teams" and isinstance(payload, dict) and payload.get("target") and not payload.get("binding_id"):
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
        elif (
            task.get("epoch") is not None
            and row.get("space_id")
        ):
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

    # H8: Re-check live flow against ALL current room participants for Teams channel bindings!
    if is_teams_binding:
        if not policy_url or not epoch_info_row:
            return "blocked: cannot verify room readership for Teams channel binding"
        binding_readers = sorted(set(epoch_info_row.get("participants") or [row.get("requested_by") or ""]))
        binding_readers = [r for r in binding_readers if r]
        if not binding_readers or not _post_flow(binding_readers):
            return "blocked: room members are no longer permitted to receive this work"
    return None


def _send_local(row: dict) -> None:
    path = Path(os.environ.get("CONCLAVE_MAILBOX", "/tmp/conclave-mailbox.jsonl"))
    with path.open("a") as f:
        f.write(json.dumps({"outbox_id": row["outbox_id"], "kind": row["kind"], **row["payload"]}) + "\n")


def _send_ses(row: dict) -> None:
    from botocore.exceptions import ClientError, HTTPClientError

    domain = os.environ.get("CONCLAVE_EMAIL_DOMAIN", "").strip()
    sender = os.environ.get("CONCLAVE_EMAIL_FROM", "").strip()
    if not domain or domain == "example.com" or not sender or sender.endswith("@example.com"):
        raise RuntimeError(
            "CONCLAVE_EMAIL_DOMAIN and CONCLAVE_EMAIL_FROM must be configured to real domains for SES relay mode"
        )
    p = row["payload"]
    subject_str = str(p.get("subject") or "")
    if "\r" in subject_str or "\n" in subject_str:
        raise NotAccepted("email subject cannot contain newline characters")
    to_addrs = [f"{u}@{domain}" for u in p["to"]]
    client = _ses_client()
    # H7: When attachments are present, build a raw MIME email with the SHA-256-verified bytes.
    if p.get("attachments"):
        verified = row.get("_verified_attachments")
        if not verified or len(verified) != len(p["attachments"]):
            raise NotAccepted("approved attachment bytes could not be verified before sending")
        try:
            msg = EmailMessage()
            msg["From"] = sender
            msg["To"] = ", ".join(to_addrs)
            msg["Subject"] = subject_str
            msg.set_content(str(p["body"]))
            for att in verified:
                ctype, _ = mimetypes.guess_type(att["name"])
                maintype, _, subtype = (ctype or "application/octet-stream").partition("/")
                msg.add_attachment(att["bytes"], maintype=maintype, subtype=subtype or "octet-stream", filename=att["name"])
            raw_bytes = msg.as_bytes()
        except ValueError as exc:
            raise NotAccepted(f"invalid email header or MIME payload: {exc}") from exc
        content: dict[str, Any] = {"Raw": {"Data": raw_bytes}}
    else:
        content = {"Simple": {"Subject": {"Data": subject_str}, "Body": {"Text": {"Data": p["body"]}}}}
    try:
        client.send_email(
            FromEmailAddress=sender,
            Destination={"ToAddresses": to_addrs},
            Content=content,
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("MessageRejected", "BadRequestException"):
            raise NotAccepted(str(exc)) from exc
        raise
    except HTTPClientError as exc:  # no answer in time, or the connection closed; failing to connect is another error
        raise MaybeSent(str(exc)) from exc


def _send_teams_production(row: dict) -> None:
    """H8 + L-2: Fail closed in production unless an outbound Teams webhook URL and dedicated bearer token are set.

    Never sends internal cluster service credentials to CONCLAVE_TEAMS_OUTBOUND_URL, and classifies post-send
    timeouts/read errors as MaybeSent so the relay never sends duplicates.
    """
    outbound_url = os.environ.get("CONCLAVE_TEAMS_OUTBOUND_URL", "").strip()
    outbound_token = os.environ.get("CONCLAVE_TEAMS_OUTBOUND_TOKEN", "").strip()
    if not outbound_url or not outbound_token:
        raise NotAccepted(
            "Teams outbound delivery is not configured in production (CONCLAVE_TEAMS_OUTBOUND_URL and CONCLAVE_TEAMS_OUTBOUND_TOKEN required)"
        )
    try:
        resp = _http_post(
            outbound_url,
            headers={
                "Authorization": f"Bearer {outbound_token}",
                "Content-Type": "application/json",
                "Idempotency-Key": str(row["outbox_id"]),
            },
            json={
                "outbox_id": row["outbox_id"],
                "space_id": row.get("space_id"),
                "requested_by": row.get("requested_by"),
                **row["payload"],
            },
            timeout=15,
        )
    except (httpx.TimeoutException, httpx.ReadError, httpx.RemoteProtocolError) as exc:
        raise MaybeSent(str(exc)) from exc
    if 400 <= resp.status_code < 500:
        raise NotAccepted(f"Teams outbound endpoint refused delivery ({resp.status_code}): {resp.text[:200]}")
    resp.raise_for_status()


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
    except Exception as exc:  # noqa: BLE001 - keep it and tell core later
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
            log.warning("could not report outbox row %s (%s) to core: %s", row["outbox_id"], fresh["status"], report_err)
            conn.execute(
                "update outbox set report_attempts = %s, report_next_at = %s where outbox_id = %s",
                (tries, _at(pause), row["outbox_id"]),
            )
            return Step(fresh["status"], pause)
        conn.execute("update outbox set reported_at = now() where outbox_id = %s", (row["outbox_id"],))
        return Step(fresh["status"], None)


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

    # Phase 1: short DB transaction to inspect status (and handle local-only transitions).
    with _db_conn(url, application_name="actions-relay") as conn:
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

    # Phase 2: external HTTP calls with zero DB locks or transactions held.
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
        except Exception as exc:  # noqa: BLE001 - core temporarily unreachable: pause/retry later, never send unverified
            verify_err = exc

        # Phase 3: short atomic DB transaction to commit block/deferral or claim ``sending``.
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
                # Row changed concurrently while verifying: re-verify immediately against the latest payload/labels.
                return Step("queued", 0)
            if verify_err is not None:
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
    if "_verified_attachments" in row:
        claimed["_verified_attachments"] = row["_verified_attachments"]

    deliver_ctx = (
        start_span("outbox.deliver", parent_carrier=parent_carrier, **domain_fields)
        if parent_carrier
        else domain_context(**domain_fields)
    )
    with deliver_ctx:
        return _deliver(url, claimed)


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
        close_resources()
        shutdown_telemetry()
