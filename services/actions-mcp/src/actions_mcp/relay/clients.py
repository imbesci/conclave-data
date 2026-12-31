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

import atexit
import contextlib
import logging
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx
import psycopg
from conclave_mcp_kit.stores import _evict_iam_token, _iam_kwargs, connect_sync
from psycopg.rows import dict_row

try:
    from psycopg_pool import ConnectionPool
except ImportError:
    ConnectionPool = None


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
    def connect(cls, conninfo: str = "", **kwargs: Any):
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
