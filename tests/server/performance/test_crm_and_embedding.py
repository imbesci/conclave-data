from __future__ import annotations

import asyncio
import contextlib
import io
import json
import threading
import time
from typing import Any

import httpx
from conclave_contracts import EpochInfo, SpaceKind

from tests.server.performance.helpers import _fake_claims


def _fake_epoch(
    *,
    space_id: str = "sp-1",
    epoch: int = 1,
    kind: SpaceKind = SpaceKind.PRIVATE,
    participants: list[str] | None = None,
    permitted_label_ids: list[int] | None = None,
) -> EpochInfo:
    return EpochInfo(
        space_id=space_id,
        epoch=epoch,
        kind=kind,
        participants=participants if participants is not None else ["ana", "ben"],
        permitted_label_ids=permitted_label_ids if permitted_label_ids is not None else [1, 2],
        plabels_hash="h",
        ended=False,
        end_reason=None,
        division_id="div-credit" if kind == SpaceKind.DIVISION else None,
    )


def test_bedrock_titan_embedder_parallel_order_and_singleton_client(monkeypatch):
    import boto3
    from docs_mcp import embed as embed_mod

    lock = threading.Lock()
    active = 0
    max_active = 0
    created_clients = 0

    class _FakeBedrockClient:
        def invoke_model(self, *, modelId: str, body: str):
            nonlocal active, max_active
            with lock:
                active += 1
                max_active = max(max_active, active)
            try:
                time.sleep(0.03)
                text = json.loads(body)["inputText"]
                idx = int(text.split("-")[-1])
                return {"body": io.BytesIO(json.dumps({"embedding": [float(idx)]}).encode())}
            finally:
                with lock:
                    active -= 1

    def _factory(service_name: str, **_kw):
        nonlocal created_clients
        assert service_name == "bedrock-runtime"
        created_clients += 1
        return _FakeBedrockClient()

    monkeypatch.setattr(boto3, "client", _factory)
    monkeypatch.setattr(embed_mod, "_BEDROCK_CLIENT", None)

    e1 = embed_mod.BedrockTitanEmbedder()
    e2 = embed_mod.BedrockTitanEmbedder()
    assert e1.client is e2.client
    assert created_clients == 1

    texts = [f"chunk-{i}" for i in range(16)]
    t0 = time.monotonic()
    vecs = e1.embed(texts)
    elapsed = time.monotonic() - t0
    assert vecs == [[float(i)] for i in range(16)]
    assert 2 <= max_active <= 8
    assert elapsed < 0.30, f"expected parallel embedding, took {elapsed:.3f}s"
    assert e1.embed([]) == []
    assert e1.embed(["chunk-99"]) == [[99.0]]

    started_chunks: list[str] = []

    class _FailingClient:
        def invoke_model(self, *, modelId: str, body: str):
            text = json.loads(body)["inputText"]
            with lock:
                started_chunks.append(text)
            if text == "fail-0":
                raise RuntimeError("bedrock throttled")
            time.sleep(0.08)
            return {"body": io.BytesIO(json.dumps({"embedding": [1.0]}).encode())}

    monkeypatch.setattr(boto3, "client", lambda *_a, **_kw: _FailingClient())
    monkeypatch.setattr(embed_mod, "_BEDROCK_CLIENT", None)
    e_fail = embed_mod.BedrockTitanEmbedder(max_workers=2)
    import pytest

    with pytest.raises(RuntimeError, match="bedrock throttled"):
        e_fail.embed(["fail-0", *[f"later-{i}" for i in range(1, 20)]])
    assert len(started_chunks) < 6, (
        f"expected pending futures cancelled on first error, started {len(started_chunks)}"
    )


async def test_crm_client_reuses_pooled_async_client_and_aclose():
    from crm_mcp.client import CrmClient

    seen_auth: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen_auth.append(req.headers.get("Authorization", ""))
        if req.url.path == "/api/changes":
            return httpx.Response(200, json={"notes": [{"id": "n1", "digest": "d1"}]})
        return httpx.Response(200, json={"intersection_pushdown": True, "has_more": False, "notes": []})

    crm = CrmClient(base="http://crm.local", key="secret", transport=httpx.MockTransport(handler))
    c1 = crm._client()
    assert await crm.list_changes() == [{"id": "n1", "digest": "d1"}]
    c2 = crm._client()
    assert c1 is c2
    assert await crm.search_shared(["ana"], "") == ([], False)
    assert crm._client() is c1
    assert seen_auth == ["Bearer secret", "Bearer secret"]

    await crm.aclose()
    assert c1.is_closed is True
    c3 = crm._client()
    assert c3 is not c1 and not c3.is_closed
    await crm.aclose()


async def test_crm_parallel_label_interning_dedup_and_conditional_epoch_refresh(monkeypatch):
    from crm_mcp import server as crm_server

    active = 0
    max_active = 0
    intern_calls: list[tuple] = []
    epoch_calls = 0

    class _FakeCore:
        async def intern_label(self, *, all_of=None, any_of=None, none_of=None) -> int:
            nonlocal active, max_active
            key = (tuple(all_of or ()), tuple(any_of or ()), tuple(none_of or ()))
            intern_calls.append(key)
            active += 1
            max_active = max(max_active, active)
            try:
                await asyncio.sleep(0.03)
                if none_of and "bad-group" in none_of:
                    req = httpx.Request("POST", "http://policy/v1/labels:intern")
                    raise httpx.HTTPStatusError("400", request=req, response=httpx.Response(400, request=req))
                return 100 + len(set(intern_calls))
            finally:
                active -= 1

        async def epoch(self, space: str, epoch: int, max_age: float = 15.0) -> EpochInfo:
            nonlocal epoch_calls
            epoch_calls += 1
            return _fake_epoch(permitted_label_ids=list(range(100, 200)))

        async def record_reads(self, *_a, **_kw):
            return None

    class _FakeGuard:
        def __init__(self, _srv, core):
            self.core = core

        async def check(self, _tool: str):
            ep = await self.core.epoch("sp-1", 1, max_age=0)
            return type(
                "Call",
                (),
                {"claims": _fake_claims("crm.search"), "epoch": ep, "permitted": ep.permitted_label_ids},
            )()

    notes = [
        {"id": f"n-{i}", "title": f"T{i}", "body": f"B{i}", "acl": ["ana", f"u{i % 4}"]} for i in range(20)
    ]
    notes.append(
        {"id": "bad-malformed", "title": "Bad", "body": "X", "acl": ["ana"], "excluded_groups": "not-a-list"}
    )
    notes.append(
        {"id": "bad-rejected", "title": "Rej", "body": "X", "acl": ["ana"], "excluded_groups": ["bad-group"]}
    )

    class _FakeCrm:
        async def search_shared(self, _users, _q):
            return notes, False

    monkeypatch.setattr(crm_server, "Guard", _FakeGuard)
    srv = crm_server.create(core=_FakeCore(), crm=_FakeCrm(), jwks={"keys": []})
    search_fn = srv._tool_manager.get_tool("search").fn

    res1 = await search_fn(query="", limit=50)
    assert res1.is_error is False
    items1 = json.loads(res1.content[0].text)["items"]
    assert len(items1) == 20
    assert len(intern_calls) == 5
    assert max_active >= 2
    assert epoch_calls == 2

    notes.pop()
    intern_calls.clear()
    epoch_calls = 0
    res2 = await search_fn(query="", limit=50)
    assert res2.is_error is False
    assert len(json.loads(res2.content[0].text)["items"]) == 20
    assert intern_calls == []
    assert epoch_calls == 1


async def test_crm_change_watcher_never_holds_db_across_http(monkeypatch, caplog):
    import logging

    from crm_mcp.changes import watcher as changes_watcher

    timeline: list[str] = []
    emitted_batches: list[list[dict[str, Any]]] = []
    db_open = False
    cursor_state = {"seen": {"n1": "old"}, "initialized": True, "lease_owner": None}
    lease_blocked = False
    phase3_rowcount = 1
    renew_count = 0
    slow_http = False

    class _FakeCur:
        def __init__(self, row, rowcount: int = 1):
            self._row = row
            self.rowcount = rowcount

        async def fetchone(self):
            return self._row

    class _FakeConn:
        async def __aenter__(self):
            nonlocal db_open
            db_open = True
            timeline.append("db_open")
            return self

        async def __aexit__(self, *_a):
            nonlocal db_open
            db_open = False
            timeline.append("db_close")

        @contextlib.asynccontextmanager
        async def transaction(self):
            yield self

        async def execute(self, sql: str, params=None):
            nonlocal renew_count
            s = " ".join(sql.lower().split())
            if "returning seen, initialized" in s:
                if lease_blocked:
                    return _FakeCur(None, rowcount=0)
                cursor_state["lease_owner"] = params[0]
                return _FakeCur(
                    {"seen": dict(cursor_state["seen"]), "initialized": cursor_state["initialized"]}
                )
            if "set lease_until =" in s and "set lease_owner = null" not in s:
                renew_count += 1
                timeline.append("lease_renewed")
                return _FakeCur(None, rowcount=1)
            if "set seen =" in s:
                if phase3_rowcount:
                    cursor_state["seen"] = json.loads(params[0])
                    cursor_state["initialized"] = True
                    cursor_state["lease_owner"] = None
                timeline.append("cursor_updated_seen")
                return _FakeCur(None, rowcount=phase3_rowcount)
            if "set lease_owner = null" in s:
                if phase3_rowcount:
                    cursor_state["lease_owner"] = None
                timeline.append("lease_released_only")
                return _FakeCur(None, rowcount=phase3_rowcount)
            return _FakeCur(None)

    async def _fake_connect(*_a, **_kw):
        return _FakeConn()

    class _FakeCrm:
        def __init__(self, items):
            self.items = items

        async def list_changes(self):
            assert db_open is False, "DB connection/tx must be closed before list_changes HTTP call!"
            if slow_http:
                await asyncio.sleep(1.25)
            timeline.append("http_list_changes")
            return self.items

    class _FakeCore:
        async def intern_label(self, **_kw):
            assert db_open is False, "DB connection/tx must be closed before intern_label HTTP call!"
            timeline.append("http_intern_label")
            return 7

        async def emit_events(self, events):
            assert db_open is False, "DB connection/tx must be closed before emit_events HTTP call!"
            emitted_batches.append(events)
            timeline.append("http_emit_events")
            return len(events)

    monkeypatch.setattr(changes_watcher, "connect", _fake_connect)

    w = changes_watcher.CrmChangeWatcher(
        _FakeCore(), _FakeCrm([{"id": "n1", "digest": "new", "acl": ["ana"]}]), db_url="postgresql://fake/db"
    )
    assert await w.poll() == 1
    assert timeline == [
        "db_open",
        "db_close",
        "http_list_changes",
        "http_intern_label",
        "http_emit_events",
        "db_open",
        "cursor_updated_seen",
        "db_close",
    ]
    assert cursor_state["lease_owner"] is None
    assert emitted_batches[0][0]["idempotency_key"] == "crm:crm-mcp:0:n1:new"

    timeline.clear()
    assert await w.poll() == 0
    assert "cursor_updated_seen" not in timeline
    assert "lease_released_only" in timeline

    phase3_rowcount = 0
    with caplog.at_level(logging.WARNING, logger="conclave.crm.changes"):
        assert await w.poll() == 0
    assert any("lease lost before phase 3 commit" in rec.message for rec in caplog.records)
    phase3_rowcount = 1

    w_short = changes_watcher.CrmChangeWatcher(
        _FakeCore(),
        _FakeCrm([{"id": "n1", "digest": "new", "acl": ["ana"]}]),
        db_url="postgresql://fake/db",
        lease_seconds=5.0,
    )
    w_short.lease_seconds = 1.0
    renew_count = 0
    slow_http = True
    assert await w_short.poll() == 0
    slow_http = False
    assert renew_count >= 1

    timeline.clear()
    lease_blocked = True
    assert await w.poll() == 0
    assert "http_list_changes" not in timeline


def test_crm_mock_caches_sha256_digests_until_file_changes(tmp_path, monkeypatch):
    import hashlib

    from crm_mock import app as crm_mock_mod
    from fastapi.testclient import TestClient

    crm_file = tmp_path / "crm.json"
    crm_file.write_text(json.dumps({"notes": [{"id": "n1", "body": "v1", "acl": ["ana"]}]}))
    monkeypatch.setenv("CRM_DATA", str(crm_file))
    monkeypatch.setattr(crm_mock_mod, "_NOTES_CACHE", None)

    hash_calls = 0
    orig_sha256 = hashlib.sha256

    def _counting_sha256(data=b""):
        nonlocal hash_calls
        hash_calls += 1
        return orig_sha256(data)

    monkeypatch.setattr(crm_mock_mod.hashlib, "sha256", _counting_sha256)
    client = TestClient(crm_mock_mod.app)
    hdrs = {"Authorization": "Bearer dev-crm-key"}

    r1 = client.get("/api/changes", headers=hdrs)
    assert r1.status_code == 200 and hash_calls == 1
    d1 = r1.json()["notes"][0]["digest"]

    r2 = client.get("/api/changes", headers=hdrs)
    assert r2.status_code == 200 and hash_calls == 1
    assert r2.json()["notes"][0]["digest"] == d1

    crm_file.write_text(json.dumps({"notes": [{"id": "n1", "body": "v2 updated", "acl": ["ana"]}]}))
    r3 = client.get("/api/changes", headers=hdrs)
    assert r3.status_code == 200 and hash_calls == 2
    assert r3.json()["notes"][0]["digest"] != d1
