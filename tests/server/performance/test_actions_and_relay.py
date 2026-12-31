from __future__ import annotations

import asyncio
import contextlib
import json
import threading
import time
from typing import Any

import httpx

from tests.server.performance.helpers import _fake_claims


async def test_actions_gated_parallelizes_recipients_and_reuses_warm_runtime_config(monkeypatch):
    from actions_mcp import server as actions_server

    active_principals = 0
    max_active_principals = 0
    cfg_fetches = 0

    class _FakeCore:
        def __init__(self):
            self._cfg: tuple[float, dict[str, Any]] | None = None

        async def runtime_config(self, max_age: float = 2.0) -> dict[str, Any]:
            nonlocal cfg_fetches
            if self._cfg and time.monotonic() - self._cfg[0] < max_age:
                return self._cfg[1]
            cfg_fetches += 1
            cfg = {"actions_frozen": False, "export_deny_regex": ""}
            self._cfg = (time.monotonic(), cfg)
            return cfg

        async def principal(self, pid: str):
            nonlocal active_principals, max_active_principals
            active_principals += 1
            max_active_principals = max(max_active_principals, active_principals)
            try:
                await asyncio.sleep(0.04)
                return None if pid == "ghost" else {"principal_id": pid}
            finally:
                active_principals -= 1

        async def label_set_info(self, _task_id: str):
            await asyncio.sleep(0.04)
            return {"label_ids": [1], "untrusted_data_read": False}

        async def flow_allowed(self, _lids, _readers):
            return True

        async def request_approval(self, *_a, **_kw):
            return {"status": "pending", "approval_id": "apr_1", "approver": "ana"}

    class _FakeGuard:
        def __init__(self, _srv, core):
            self.core = core

        async def check(self, _tool: str):
            await self.core.runtime_config(max_age=0.0)
            return type("Call", (), {"claims": _fake_claims("actions.email_send")})()

    monkeypatch.setattr(actions_server, "Guard", _FakeGuard)
    core = _FakeCore()
    srv = actions_server.create(core=core, jwks={"keys": []})
    send_fn = srv._tool_manager.get_tool("email_send").fn

    t0 = time.monotonic()
    res = await send_fn(to=["u1", "u2", "u3", "u4", "u5"], subject="Hello", body="Clean body")
    elapsed = time.monotonic() - t0
    assert res.is_error is False
    assert max_active_principals >= 4
    assert elapsed < 0.16, f"expected parallel principal+label_set checks (<0.16s), took {elapsed:.3f}s"
    assert cfg_fetches == 1

    bad = await send_fn(to=["u1", "ghost"], subject="Hi", body="Body")
    assert bad.is_error is True and "unknown recipients: ghost" in bad.content[0].text

    import pytest

    async def _broken_cfg(max_age: float = 2.0):
        if max_age > 0:
            raise RuntimeError("session-svc unreachable")
        return {"actions_frozen": False}

    monkeypatch.setattr(core, "runtime_config", _broken_cfg)
    with pytest.raises(RuntimeError, match="session-svc unreachable"):
        await send_fn(to=["u1"], subject="Hi", body="Body")


def test_relay_pooling_ses_singleton_and_parallel_reverify(monkeypatch):
    import boto3
    from actions_mcp.relay import clients, delivering, reverifying, rows

    clients.close_resources()
    c1 = clients._http_client()
    c2 = clients._http_client()
    assert c1 is c2 and not c1.is_closed
    clients.close_resources()
    assert c1.is_closed is True

    created = 0

    def _ses_factory(name: str, *, config):
        nonlocal created
        assert name == "sesv2"
        assert config.retries == {"total_max_attempts": 1}
        created += 1
        return object()

    monkeypatch.setattr(boto3, "client", _ses_factory)
    s1 = clients._ses_client()
    s2 = clients._ses_client()
    assert s1 is s2 and created == 1

    pool_inits: list[dict[str, Any]] = []

    class _FakePool:
        @staticmethod
        def check_connection(conn):
            return None

        def __init__(self, conninfo, **kwargs):
            self.conninfo = conninfo
            self.kwargs = kwargs
            self.closed = False
            pool_inits.append({"conninfo": conninfo, **kwargs})

        def close(self):
            self.closed = True

    monkeypatch.setattr(clients, "ConnectionPool", _FakePool)
    monkeypatch.setenv("CONCLAVE_STORE_IAM", "1")
    p1 = clients._pool_for("postgresql://u@rds.internal:5432/actions")
    p2 = clients._pool_for("postgresql://u@rds.internal:5432/actions")
    assert p1 is p2
    assert len(pool_inits) == 1
    assert pool_inits[0]["min_size"] == 1
    assert pool_inits[0]["max_size"] == 4
    assert pool_inits[0]["timeout"] == 5.0
    assert pool_inits[0]["check"] is _FakePool.check_connection
    assert pool_inits[0]["connection_class"] is clients._IamSyncConnection
    clients.close_resources()
    assert p1.closed is True

    import psycopg

    attempts_used: list[str] = []

    class _FailConn:
        def execute(self, *_a, **_kw):
            raise psycopg.OperationalError("dead pooled socket")

    @contextlib.contextmanager
    def _failing_pool_conn(*_a, **_kw):
        attempts_used.append("pool")
        yield _FailConn()

    class _GoodFreshConn:
        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

        def execute(self, *_a, **_kw):
            return None

    def _fresh_connect(*_a, **_kw):
        attempts_used.append("fresh")
        return _GoodFreshConn()

    with monkeypatch.context() as mp:
        mp.setattr(delivering, "_db_conn", _failing_pool_conn)
        mp.setattr(rows, "_db_conn", _failing_pool_conn)
        mp.setattr(clients, "connect_sync", _fresh_connect)
        mp.setattr(delivering, "connect_sync", _fresh_connect)
        mp.setattr(delivering.time, "sleep", lambda _s: None)
        delivering._record("postgresql://fake/actions", "out_1", status="sent")
    assert attempts_used == ["pool", "pool", "fresh"]

    monkeypatch.setenv("CONCLAVE_SESSION_URL", "http://session.test")
    monkeypatch.setenv("CONCLAVE_POLICY_URL", "http://policy.test")
    lock = threading.Lock()
    active = 0
    max_active = 0

    def _fake_get(url: str, **_kw):
        nonlocal active, max_active
        with lock:
            active += 1
            max_active = max(max_active, active)
        try:
            time.sleep(0.05)
            if "/v1/tasks/" in url:
                return httpx.Response(
                    200, json={"status": "running", "epoch": 1}, request=httpx.Request("GET", url)
                )
            if "/epochs/" in url:
                return httpx.Response(200, json={"end_reason": None}, request=httpx.Request("GET", url))
            if "/send-check" in url:
                return httpx.Response(200, json={"allowed": True}, request=httpx.Request("GET", url))
            raise AssertionError(f"unexpected GET {url}")
        finally:
            with lock:
                active -= 1

    def _fake_post(url: str, **_kw):
        nonlocal active, max_active
        with lock:
            active += 1
            max_active = max(max_active, active)
        try:
            time.sleep(0.05)
            return httpx.Response(200, json={"allowed": True}, request=httpx.Request("POST", url))
        finally:
            with lock:
                active -= 1

    monkeypatch.setattr(clients.httpx, "get", _fake_get)
    monkeypatch.setattr(clients.httpx, "post", _fake_post)

    row = {
        "outbox_id": "out_1",
        "approval_id": "apr_1",
        "task_id": "task_1",
        "space_id": "sp_1",
        "epoch": 1,
        "label_ids": [1],
        "payload": {"to": ["ben"], "subject": "Hi", "body": "Clean"},
    }
    t0 = time.monotonic()
    assert reverifying._reverify_send_allowed(row, {"export_deny_regex": ""}) is None
    elapsed = time.monotonic() - t0
    assert max_active >= 3
    assert elapsed < 0.16, f"expected parallel reverify (<0.16s for 4x50ms calls), took {elapsed:.3f}s"
    clients.close_resources()


def test_relay_attend_releases_db_lock_before_http_and_guards_payload_mutation(monkeypatch):
    from actions_mcp.relay import delivering, freezing, rows

    db_open = False
    events: list[str] = []
    row_state = {
        "outbox_id": "out_1",
        "approval_id": "apr_1",
        "task_id": "t_1",
        "space_id": "sp_1",
        "epoch": 1,
        "kind": "email",
        "status": "queued",
        "payload": {"to": ["ben"], "subject": "Hi", "body": "Orig"},
        "label_ids": [1],
        "attempts": 0,
        "verify_attempts": 0,
        "next_attempt_at": None,
        "first_failed_at": None,
        "traceparent": None,
    }

    class _FakeCur:
        def __init__(self, row):
            self._row = row

        def fetchone(self):
            return dict(self._row) if self._row is not None else None

    class _FakeConn:
        def execute(self, sql: str, params=None):
            s = " ".join(sql.lower().split())
            if "update outbox set status = 'sending'" in s:
                row_state["status"] = "sending"
                row_state["attempts"] += 1
                events.append("db_claim_sending")
                return _FakeCur(row_state)
            return _FakeCur(row_state)

        def commit(self):
            events.append("db_commit")

    @contextlib.contextmanager
    def _fake_db_conn(*_a, **_kw):
        nonlocal db_open
        db_open = True
        events.append("db_enter")
        try:
            yield _FakeConn()
        finally:
            db_open = False
            events.append("db_exit")

    def _fake_cfg():
        assert db_open is False, "DB lock must NOT be held during _fetch_runtime_config!"
        events.append("http_cfg")
        return {"actions_frozen": False}

    def _fake_reverify(row, cfg):
        assert db_open is False, "DB lock must NOT be held during _reverify_send_allowed!"
        events.append("http_reverify")

    def _fake_deliver(_url, claimed):
        assert db_open is False
        events.append(f"deliver:{claimed['status']}")
        return delivering.Step("sent", None)

    monkeypatch.setattr(delivering, "_db_conn", _fake_db_conn)
    monkeypatch.setattr(rows, "_db_conn", _fake_db_conn)
    monkeypatch.setattr(delivering, "_fetch_runtime_config", _fake_cfg)
    monkeypatch.setattr(freezing, "_fetch_runtime_config", _fake_cfg)
    monkeypatch.setattr(delivering, "_reverify_send_allowed", _fake_reverify)
    monkeypatch.setattr(delivering, "_deliver", _fake_deliver)

    step = delivering.attend("out_1", "postgresql://fake/actions")
    assert step == delivering.Step("sent", None)
    assert events == [
        "db_enter",
        "db_exit",
        "http_cfg",
        "http_reverify",
        "db_enter",
        "db_claim_sending",
        "db_commit",
        "db_exit",
        "deliver:sending",
    ]

    events.clear()
    row_state["status"] = "queued"
    delivered = []
    monkeypatch.setattr(
        delivering, "_deliver", lambda _u, c: delivered.append(c) or delivering.Step("sent", None)
    )

    def _mutating_and_blocking_reverify(row, cfg):
        row_state["payload"] = {"to": ["ben"], "subject": "Hi", "body": "UPDATED"}
        return "blocked: stale verdict"

    monkeypatch.setattr(delivering, "_reverify_send_allowed", _mutating_and_blocking_reverify)
    step2 = delivering.attend("out_1", "postgresql://fake/actions")
    assert step2 == delivering.Step("queued", 0)
    assert delivered == []
    assert row_state["status"] == "queued"

    from datetime import UTC, datetime, timedelta

    row_state["status"] = "queued"
    row_state["next_attempt_at"] = None

    def _deferring_reverify(row, cfg):
        row_state["next_attempt_at"] = datetime.now(UTC) + timedelta(seconds=60)

    monkeypatch.setattr(delivering, "_reverify_send_allowed", _deferring_reverify)
    step3 = delivering.attend("out_1", "postgresql://fake/actions")
    assert step3.status == "queued" and step3.again_in is not None and step3.again_in > 30
    assert delivered == []
    assert row_state["status"] == "queued"


def test_store1_query_engine_huge_int_returns_inf_not_overflow():
    """LOW 3: integer aggregates exceeding float max (~1.8e308) return inf/-inf matching HEAD instead of OverflowError."""
    import math

    from store1_mcp.query.running import execute_query
    from store1_mcp.query.specs import QuerySpec

    spec = QuerySpec.model_validate(
        {
            "kind": "exposure",
            "measures": [{"op": "sum", "field": "exposure", "name": "total_exp"}],
        }
    )

    class _HugeCursor:
        async def fetchone(self):
            return {
                "rows_json": [{"total_exp": 10**400}, {"total_exp": -(10**400)}],
                "label_ids": [1],
                "missing_json": {"records": 2, "exposure": 0},
            }

    class _HugeConn:
        async def execute(self, _sql, _params=None):
            return _HugeCursor()

    res = asyncio.run(execute_query(_HugeConn(), spec, [1]))
    assert math.isinf(res["rows"][0]["total_exp"]) and res["rows"][0]["total_exp"] > 0
    assert math.isinf(res["rows"][1]["total_exp"]) and res["rows"][1]["total_exp"] < 0


def test_actions_relay_iam_connection_evicts_cached_token_and_retries(monkeypatch):
    """LOW 9: actions relay _IamSyncConnection evicts stale IAM token on OperationalError and retries once."""
    import psycopg
    from actions_mcp.relay import clients
    from conclave_mcp_kit import stores as kit_stores

    monkeypatch.setenv("CONCLAVE_STORE_IAM", "1")
    url = "postgresql://relay@db.example:5432/conclave_actions"
    kit_stores._evict_iam_token(url)
    minted = iter(["tok_stale", "tok_fresh"])

    class _FakeRds:
        def generate_db_auth_token(self, *_a):
            return next(minted)

    monkeypatch.setattr(kit_stores, "_rds_client", lambda _r: _FakeRds())
    seen: list[str] = []

    def _fake_connect(cls, conninfo="", **kwargs):
        seen.append(kwargs["password"])
        if len(seen) == 1:
            raise psycopg.OperationalError("bad iam token")
        return "ok_sync_conn"

    monkeypatch.setattr(psycopg.Connection, "connect", classmethod(_fake_connect))
    assert clients._IamSyncConnection.connect(url) == "ok_sync_conn"
    assert seen == ["tok_stale", "tok_fresh"]
    kit_stores._evict_iam_token(url)


def test_crm_change_watcher_includes_cursor_version_in_idempotency_key():
    """M-E: cursor_version changes across polls so A->B->A edits get distinct keys while crash retries share one."""
    from crm_mcp.changes.watcher import CrmChangeWatcher

    class _FakeCur:
        def __init__(self, row=None):
            self._row = row
            self.rowcount = 1

        async def fetchone(self):
            return self._row

    class _FakeTx:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_a):
            return False

    state = {"seen": {"n1": "digA"}, "initialized": True, "cursor_version": 1}
    emitted: list[dict] = []

    class _FakeConn:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_a):
            return False

        def transaction(self):
            return _FakeTx()

        async def execute(self, sql, params=None):
            s = " ".join(sql.lower().split())
            if "returning seen, initialized, cursor_version" in s:
                return _FakeCur(dict(state))
            if "cursor_version = cursor_version + 1" in s:
                state["seen"] = json.loads(params[0])
                state["cursor_version"] += 1
            return _FakeCur()

    class _FakeCore:
        async def intern_label(self, **_kw):
            return 1

        async def emit_events(self, evs):
            emitted.extend(evs)
            return len(evs)

    digests = iter(["digB", "digA"])

    class _FakeCrm:
        async def list_changes(self):
            return [
                {"id": "n1", "digest": next(digests), "acl": ["ana"], "groups": [], "excluded_groups": []}
            ]

    from crm_mcp.changes import watcher as changes_watcher

    orig_connect = changes_watcher.connect

    async def _fake_connect(*_a, **_kw):
        return _FakeConn()

    changes_watcher.connect = _fake_connect
    try:
        watcher = CrmChangeWatcher(_FakeCore(), _FakeCrm(), db_url="postgresql://fake/db")
        assert asyncio.run(watcher.poll()) == 1
        assert asyncio.run(watcher.poll()) == 1
    finally:
        changes_watcher.connect = orig_connect

    assert len(emitted) == 2
    assert emitted[0]["idempotency_key"] == "crm:crm-mcp:1:n1:digB"
    assert emitted[1]["idempotency_key"] == "crm:crm-mcp:2:n1:digA"
    assert emitted[0]["idempotency_key"] != emitted[1]["idempotency_key"]
