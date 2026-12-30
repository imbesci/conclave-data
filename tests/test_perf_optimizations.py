"""Pure unit tests (no Postgres stack) verifying root-cause performance optimizations across conclave-data."""

from __future__ import annotations

import asyncio
import contextlib
import io
import json
import threading
import time
from importlib import resources
from typing import Any

import httpx
from conclave_contracts import EpochInfo, SpaceKind, TaskTokenClaims


def _fake_claims(tool: str, *, task_id: str = "task-1", space: str = "sp-1", epoch: int = 1) -> TaskTokenClaims:
    return TaskTokenClaims(
        sub=task_id,
        aud=f"https://mcp.conclave.test/{tool.split('.')[0]}",
        iss="https://broker.conclave.test",
        jti="jti-1",
        exp=int(time.time()) + 300,
        iat=int(time.time()),
        root_task=task_id,
        space=space,
        epoch=epoch,
        requested_by="ana",
        agent="lead",
        scope=tool,
        plabels_hash="h",
    )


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


# ---------------------------------------------------------------------------
# 1. store1-mcp: single-scan combined SQL, pre-parsed numerics, migrations
# ---------------------------------------------------------------------------


def test_store1_build_combined_sql_single_scan_and_preparsed_numbers():
    from store1_mcp.query_engine import build_combined_sql, parse_spec

    # Current table with multiple measures + weighted_avg + ratio + share_of_total + having + sort
    spec = parse_spec(
        {
            "kind": "exposure",
            "group_by": ["sector"],
            "measures": [
                {"name": "tot_exp", "op": "sum", "field": "exposure"},
                {"name": "avg_exp", "op": "avg", "field": "exposure"},
                {"name": "wavg_exp", "op": "weighted_avg", "field": "exposure", "weight_field": "limit"},
                {"name": "tot_lim", "op": "sum", "field": "limit"},
                {"name": "med_exp", "op": "median", "field": "exposure"},
            ],
            "ratios": [{"name": "util", "numerator": "tot_exp", "denominator": "tot_lim"}],
            "share_of_total": ["tot_exp"],
            "having": [{"measure": "tot_exp", "op": "gt", "value": 10}],
            "sort_by": [{"field": "util", "direction": "desc"}],
            "limit": 10,
        }
    )
    combined, display, params = build_combined_sql(spec, [1, 2])
    assert params["limit"] == 11
    assert "base as materialized (" in combined
    assert "json_agg(row_json order by _rn)" in combined
    assert "array_agg(distinct label_id)" in combined
    assert "json_build_object('records'" in combined
    # Numeric JSONB regex extraction appears ONCE per field (in base), NOT repeated across sum/avg/wavg/median/missing!
    assert combined.count("jsonb_typeof(body->'exposure')") == 1
    assert combined.count("jsonb_typeof(body->'limit')") == 1
    assert 'sum("_num_exposure")' in combined
    assert '("_num_exposure") * ("_num_limit")' in combined
    assert "from enriched" in display

    # as_of WITHOUT user filters pushes superseded_on directly into record_history scan
    asof_no_flt = parse_spec(
        {"kind": "exposure", "as_of": "2026-06-30", "measures": [{"name": "exp", "op": "sum", "field": "exposure"}]}
    )
    sql_asof, _, _ = build_combined_sql(asof_no_flt, [1])
    assert "base as materialized (" in sql_asof
    assert "superseded_on is null or superseded_on > %(as_of)s" in sql_asof
    assert "visible as" not in sql_asof

    # as_of WITH user filters retains full visible/snap/taint materialization
    asof_flt = parse_spec(
        {
            "kind": "exposure",
            "as_of": "2026-06-30",
            "filters": [{"field": "sector", "op": "eq", "value": "Transport"}],
            "measures": [{"name": "exp", "op": "sum", "field": "exposure"}],
        }
    )
    sql_asof_flt, _, _ = build_combined_sql(asof_flt, [1])
    assert "visible as materialized (" in sql_asof_flt
    assert "snap as materialized (" in sql_asof_flt
    assert "matched_first as (" in sql_asof_flt

    # series_by materializes shared history CTEs
    series_spec = parse_spec(
        {
            "kind": "exposure",
            "series_by": "quarter",
            "measures": [{"name": "exp", "op": "sum", "field": "exposure"}],
        }
    )
    sql_series, _, _ = build_combined_sql(series_spec, [1])
    assert "visible as materialized (" in sql_series
    assert "period_latest as materialized (" in sql_series
    assert "periods as materialized (" in sql_series
    assert "snap as materialized (" in sql_series
    assert "base as materialized (" in sql_series

    # compare_to consolidates cur_taint + pri_taint + missing + compared rows in 1 query
    cmp_spec = parse_spec(
        {
            "kind": "exposure",
            "as_of": "2026-12-31",
            "compare_to": "2026-03-31",
            "group_by": ["issuer"],
            "measures": [{"name": "exp", "op": "sum", "field": "exposure"}],
        }
    )
    sql_cmp, _, _ = build_combined_sql(cmp_spec, [1])
    assert "cur_base as materialized (" in sql_cmp
    assert "pri_base as materialized (" in sql_cmp
    assert "select label_id from cur_taint" in sql_cmp
    assert "select label_id from pri_taint" in sql_cmp
    assert "from cur_base union all select record_id" in sql_cmp

    # count-only query skips missing aggregation work
    cnt_spec = parse_spec({"kind": "exposure", "measures": [{"name": "n", "op": "count"}]})
    sql_cnt, _, _ = build_combined_sql(cnt_spec, [1])
    assert "'{}'::json as missing_json" in sql_cnt


async def test_store1_execute_query_pipelines_and_handles_edge_cases():
    from store1_mcp.query_engine import execute_query, parse_spec

    spec = parse_spec(
        {
            "kind": "exposure",
            "group_by": ["issuer"],
            "measures": [{"name": "exp", "op": "sum", "field": "exposure"}],
            "limit": 1,
        }
    )

    class _FakeCursor:
        def __init__(self, row):
            self._row = row

        async def fetchone(self):
            return self._row

    class _FakePipelineConn:
        def __init__(self, payload_row):
            self.payload_row = payload_row
            self.executed: list[str] = []
            self.pipeline_entered = 0

        @contextlib.asynccontextmanager
        async def pipeline(self):
            self.pipeline_entered += 1
            yield self

        async def execute(self, sql, params=None):
            self.executed.append(sql)
            return _FakeCursor(self.payload_row if "rows_json" in sql else None)

    conn = _FakePipelineConn(
        {
            "rows_json": [
                {"issuer": "Northwind", "exp": 182, "row_count": 2},
                {"issuer": "Harbor", "exp": 95, "row_count": 1},
            ],
            "label_ids": [3, 1, 3],
            "missing_json": {"records": 4, "exposure": 1},
        }
    )
    res = await execute_query(conn, spec, [1, 3])
    assert conn.pipeline_entered == 1
    assert len(conn.executed) == 2
    assert "statement_timeout" in conn.executed[0]
    assert res["contributing_labels"] == [1, 3]
    assert res["rows"] == [{"issuer": "Northwind", "exp": 182.0, "row_count": 2}]
    assert type(res["rows"][0]["exp"]) is float
    assert type(res["rows"][0]["row_count"]) is int
    assert res["evidence"]["truncated"] is True
    assert res["evidence"]["missing"] == {"exposure": 1}
    assert "Only the first 1 rows are shown" in res["plain_query"]
    assert "1 of 4 matching records has no usable exposure figure" in res["plain_query"]

    # Numeric measure/ratio/change/share columns preserve float while count/count_distinct/row_count stay int.
    cmp_spec = parse_spec(
        {
            "kind": "exposure",
            "as_of": "2026-12-31",
            "compare_to": "2026-03-31",
            "measures": [
                {"name": "tot", "op": "sum", "field": "exposure"},
                {"name": "n_rec", "op": "count"},
            ],
            "ratios": [{"name": "r1", "numerator": "tot", "denominator": "n_rec"}],
            "share_of_total": ["tot"],
        }
    )
    cmp_conn = _FakePipelineConn(
        {
            "rows_json": [
                {
                    "tot": 100,
                    "tot_prior": 50,
                    "tot_change": 50,
                    "tot_pct_change": 1,
                    "n_rec": 4,
                    "n_rec_prior": 2,
                    "n_rec_change": 2,
                    "n_rec_pct_change": 1,
                    "r1": 25,
                    "r1_prior": 25,
                    "r1_change": 0,
                    "r1_pct_change": 0,
                    "tot_share": 1,
                    "row_count": 4,
                }
            ],
            "label_ids": [1],
            "missing_json": {"records": 4, "exposure": 0},
        }
    )
    cmp_res = await execute_query(cmp_conn, cmp_spec, [1])
    row0 = cmp_res["rows"][0]
    for fcol in (
        "tot",
        "tot_prior",
        "tot_change",
        "tot_pct_change",
        "n_rec_change",
        "n_rec_pct_change",
        "r1",
        "r1_prior",
        "r1_change",
        "r1_pct_change",
        "tot_share",
    ):
        assert type(row0[fcol]) is float, f"expected float for {fcol}, got {type(row0[fcol])}"
    for icol in ("n_rec", "n_rec_prior", "row_count"):
        assert type(row0[icol]) is int, f"expected int for {icol}, got {type(row0[icol])}"

    # Empty result & connection without .pipeline() (like RaceConn)
    class _NoPipeConn:
        def __init__(self):
            self.executed: list[str] = []

        async def execute(self, sql, params=None):
            self.executed.append(sql)
            return _FakeCursor({"rows_json": [], "label_ids": [], "missing_json": {"records": 0, "exposure": 0}})

    np_conn = _NoPipeConn()
    empty_res = await execute_query(np_conn, spec, [1])
    assert len(np_conn.executed) == 2
    assert empty_res["rows"] == []
    assert empty_res["contributing_labels"] == []
    assert "truncated" not in empty_res["evidence"]
    assert "missing" not in empty_res["evidence"]


def test_store1_and_docs_new_migrations_present_and_well_formed():
    s1_mig = resources.files("store1_mcp").joinpath("migrations/0008_query_indexes_and_crm_cursor_lease.sql").read_text()
    assert "on record (kind, label_id)" in s1_mig
    assert "on record_history (kind, label_id, as_of desc)" in s1_mig
    assert "on record_history (kind, as_of, superseded_on)" in s1_mig
    assert "create or replace function store1_link_history" not in s1_mig.lower()
    assert "record_history:' || rid" not in s1_mig
    assert "lease_owner" in s1_mig and "lease_until" in s1_mig and "cursor_version" in s1_mig

    s1_prev = resources.files("store1_mcp").joinpath("migrations/0007_history_superseded_on.sql").read_text()
    assert "pg_advisory_xact_lock(hashtext('conclave.store1.record_history'))" in s1_prev

    docs_mig = resources.files("docs_mcp").joinpath("migrations/0006_document_label_index.sql").read_text()
    assert "on document (label_id)" in docs_mig


# ---------------------------------------------------------------------------
# 2. docs-mcp: concurrent guard+embed, combined set_config, O(C) export, Bedrock parallel embed
# ---------------------------------------------------------------------------


def test_docs_render_export_markdown_is_linear_and_ordered():
    from docs_mcp.server import _render_export_markdown

    docs = [{"doc_id": f"doc-{i:04d}", "title": f"Title {i}", "label_id": 10 + (i % 3)} for i in range(400)]
    chunks = [
        {"doc_id": f"doc-{i:04d}", "text": f"doc {i} chunk {j}", "label_id": 20 + (j % 2)}
        for i in range(400)
        for j in range(10)
    ]
    t0 = time.monotonic()
    data, label_ids = _render_export_markdown(docs, chunks)
    elapsed = time.monotonic() - t0
    assert elapsed < 1.0
    text = data.decode()
    assert "# Title 0\n\n<!-- doc-0000 -->\n\ndoc 0 chunk 0\n\ndoc 0 chunk 1" in text
    assert "# Title 399\n\n<!-- doc-0399 -->" in text
    assert label_ids == [10, 11, 12, 20, 21]


def test_docs_tune_ann_sql_combines_set_configs():
    from docs_mcp.server import _tune_ann_sql

    sql_08 = _tune_ann_sql((0, 8))
    assert "hnsw.ef_search" in sql_08 and "hnsw.iterative_scan" in sql_08
    assert sql_08.lower().count("select ") == 1

    sql_07 = _tune_ann_sql((0, 7))
    assert "hnsw.ef_search" in sql_07 and "iterative_scan" not in sql_07


async def test_docs_search_checks_guard_before_embed_and_fails_closed(monkeypatch):
    from docs_mcp import server as docs_server

    events: list[str] = []

    class _SlowGuard:
        def __init__(self, fail: bool = False):
            self.fail = fail

        async def check(self, tool: str):
            events.append("guard_start")
            await asyncio.sleep(0.02)
            events.append("guard_end")
            if self.fail:
                raise PermissionError("revoked")
            return type("Call", (), {"claims": _fake_claims("docs.search"), "permitted": [1]})()

    class _SlowEmbedder:
        def embed(self, texts: list[str]) -> list[list[float]]:
            events.append("embed_start")
            events.append("embed_end")
            return [[0.5, 0.5]]

    db_called = False
    to_pgvec_calls = 0
    orig_to_pgvec = docs_server.to_pgvector

    def _counting_to_pgvec(v):
        nonlocal to_pgvec_calls
        to_pgvec_calls += 1
        return orig_to_pgvec(v)

    class _FakeCursor:
        async def fetchone(self):
            return {"extversion": "0.8.0"}

        async def fetchall(self):
            return []

    class _FakeConn:
        def __init__(self):
            self.sqls: list[str] = []

        @contextlib.asynccontextmanager
        async def pipeline(self):
            yield self

        async def execute(self, sql, params=None):
            self.sqls.append(sql)
            return _FakeCursor()

    fake_conn = _FakeConn()

    @contextlib.asynccontextmanager
    async def _fake_tx(*_a, **_kw):
        nonlocal db_called
        db_called = True
        yield fake_conn

    class _FakeCore:
        async def record_reads(self, *_a, **_kw):
            return None

    monkeypatch.setattr(docs_server, "embedder", lambda: _SlowEmbedder())
    monkeypatch.setattr(docs_server, "labeled_tx", _fake_tx)
    monkeypatch.setattr(docs_server, "to_pgvector", _counting_to_pgvec)
    monkeypatch.setattr(docs_server, "_vector_version", (0, 8))

    # 1. Fail-closed when Guard refuses: NEVER calls emb.embed() or touches DB!
    monkeypatch.setattr(docs_server, "Guard", lambda *_a, **_kw: _SlowGuard(fail=True))
    srv_deny = docs_server.create(core=_FakeCore(), artifacts=object(), jwks={"keys": []})
    search_fn_deny = srv_deny._tool_manager.get_tool("search").fn
    res_deny = await search_fn_deny(query="northwind", k=5)
    assert res_deny.is_error is True
    assert db_called is False
    assert events == ["guard_start", "guard_end"], f"embedder must NOT run when guard denies: {events}"

    # 2. Succeeds strictly in order: guard.check completes BEFORE emb.embed, with single to_pgvector + pipeline!
    events.clear()
    to_pgvec_calls = 0
    monkeypatch.setattr(docs_server, "Guard", lambda *_a, **_kw: _SlowGuard(fail=False))
    srv_ok = docs_server.create(core=_FakeCore(), artifacts=object(), jwks={"keys": []})
    search_fn_ok = srv_ok._tool_manager.get_tool("search").fn
    res_ok = await search_fn_ok(query="northwind", k=5)
    assert res_ok.is_error is False
    assert db_called is True
    assert to_pgvec_calls == 1
    assert events == ["guard_start", "guard_end", "embed_start", "embed_end"]
    assert len(fake_conn.sqls) == 2
    assert "hnsw.iterative_scan" in fake_conn.sqls[0]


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

    # On first chunk exception, unstarted pending futures are cancelled immediately.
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
    assert len(started_chunks) < 6, f"expected pending futures cancelled on first error, started {len(started_chunks)}"


# ---------------------------------------------------------------------------
# 3. crm-mcp & crm-mock: pooled CrmClient, parallel intern + conditional epoch, lease watcher, digest cache
# ---------------------------------------------------------------------------


async def test_crm_client_reuses_pooled_async_client_and_aclose():
    from crm_mcp.server import CrmClient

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
            return type("Call", (), {"claims": _fake_claims("crm.search"), "epoch": ep, "permitted": ep.permitted_label_ids})()

    # 20 notes across only 4 distinct valid ACLs + 1 malformed + 1 rejected by policy-svc
    notes = [
        {"id": f"n-{i}", "title": f"T{i}", "body": f"B{i}", "acl": ["ana", f"u{i % 4}"]}
        for i in range(20)
    ]
    notes.append({"id": "bad-malformed", "title": "Bad", "body": "X", "acl": ["ana"], "excluded_groups": "not-a-list"})
    notes.append({"id": "bad-rejected", "title": "Rej", "body": "X", "acl": ["ana"], "excluded_groups": ["bad-group"]})

    class _FakeCrm:
        async def search_shared(self, _users, _q):
            return notes, False

    monkeypatch.setattr(crm_server, "Guard", _FakeGuard)
    srv = crm_server.create(core=_FakeCore(), crm=_FakeCrm(), jwks={"keys": []})
    search_fn = srv._tool_manager.get_tool("search").fn

    # Cold call: deduplicates 20 notes -> 4 valid + 1 rejected = 5 intern calls concurrently, refreshes epoch once!
    res1 = await search_fn(query="", limit=50)
    assert res1.is_error is False
    items1 = json.loads(res1.content[0].text)["items"]
    assert len(items1) == 20
    assert len(intern_calls) == 5
    assert max_active >= 2
    assert epoch_calls == 2  # 1 in Guard.check + 1 refresh because new labels were interned

    # Warm call: 0 intern calls -> skips redundant epoch refresh!
    notes.pop()  # remove bad-rejected so all remaining valid notes are cached
    intern_calls.clear()
    epoch_calls = 0
    res2 = await search_fn(query="", limit=50)
    assert res2.is_error is False
    assert len(json.loads(res2.content[0].text)["items"]) == 20
    assert intern_calls == []
    assert epoch_calls == 1  # ONLY Guard.check! ZERO redundant epoch refresh!


async def test_crm_change_watcher_never_holds_db_across_http(monkeypatch, caplog):
    import logging

    from crm_mcp import changes as crm_changes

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
                return _FakeCur({"seen": dict(cursor_state["seen"]), "initialized": cursor_state["initialized"]})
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

    monkeypatch.setattr(crm_changes, "connect", _fake_connect)

    # 1. Changed note: DB opens/closes for lease, HTTP runs outside DB, event carries deterministic idempotency_key.
    w = crm_changes.CrmChangeWatcher(
        _FakeCore(), _FakeCrm([{"id": "n1", "digest": "new", "acl": ["ana"]}]), db_url="postgresql://fake/db"
    )
    assert await w.poll() == 1
    assert timeline == [
        "db_open", "db_close",
        "http_list_changes", "http_intern_label", "http_emit_events",
        "db_open", "cursor_updated_seen", "db_close",
    ]
    assert cursor_state["lease_owner"] is None
    assert emitted_batches[0][0]["idempotency_key"] == "crm:crm-mcp:0:n1:new"

    # 2. Idle poll: does NOT rewrite `seen` JSONB!
    timeline.clear()
    assert await w.poll() == 0
    assert "cursor_updated_seen" not in timeline
    assert "lease_released_only" in timeline

    # 3. Phase 3 lease-loss detection logs a warning when rowcount == 0.
    phase3_rowcount = 0
    with caplog.at_level(logging.WARNING, logger="conclave.crm.changes"):
        assert await w.poll() == 0
    assert any("lease lost before phase 3 commit" in rec.message for rec in caplog.records)
    phase3_rowcount = 1

    # 4. Background lease renewal runs during long Phase 2 and cancels cleanly before Phase 3.
    w_short = crm_changes.CrmChangeWatcher(
        _FakeCore(),
        _FakeCrm([{"id": "n1", "digest": "new", "acl": ["ana"]}]),
        db_url="postgresql://fake/db",
        lease_seconds=5.0,
    )
    w_short.lease_seconds = 1.0  # interval = max(1.0, 0.5) = 1.0s
    renew_count = 0
    slow_http = True
    assert await w_short.poll() == 0
    slow_http = False
    assert renew_count >= 1

    # 5. Contended lease: returns 0 immediately without calling CRM!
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

    # Second poll on unchanged file does ZERO SHA-256 hashing!
    r2 = client.get("/api/changes", headers=hdrs)
    assert r2.status_code == 200 and hash_calls == 1
    assert r2.json()["notes"][0]["digest"] == d1

    # Modifying the file invalidates cache and recomputes digest!
    crm_file.write_text(json.dumps({"notes": [{"id": "n1", "body": "v2 updated", "acl": ["ana"]}]}))
    r3 = client.get("/api/changes", headers=hdrs)
    assert r3.status_code == 200 and hash_calls == 2
    assert r3.json()["notes"][0]["digest"] != d1


# ---------------------------------------------------------------------------
# 4. actions-mcp & actions-relay: parallel recipients, pooled DB/HTTP, SES singleton, lock-free attend
# ---------------------------------------------------------------------------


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
            # Mimics Guard.check() for server="actions": max_age=0.0!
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
    assert cfg_fetches == 1  # ONLY Guard.check(max_age=0.0)! gated() reused warm snapshot!

    # Unknown recipient still fails before approval
    bad = await send_fn(to=["u1", "ghost"], subject="Hi", body="Body")
    assert bad.is_error is True and "unknown recipients: ghost" in bad.content[0].text

    # runtime_config failure in gated() fails closed instead of silently clearing export_deny_regex.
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
    from actions_mcp import relay

    # 1. Persistent pooled httpx.Client & clean close_resources()
    relay.close_resources()
    c1 = relay._http_client()
    c2 = relay._http_client()
    assert c1 is c2 and not c1.is_closed
    relay.close_resources()
    assert c1.is_closed is True

    # 2. Singleton boto3 sesv2 client (reused while factory unchanged, refreshed if monkeypatched)
    created = 0

    def _ses_factory(name: str, *, config):
        nonlocal created
        assert name == "sesv2"
        assert config.retries == {"total_max_attempts": 1}
        created += 1
        return object()

    monkeypatch.setattr(boto3, "client", _ses_factory)
    s1 = relay._ses_client()
    s2 = relay._ses_client()
    assert s1 is s2 and created == 1

    # 3. _pool_for uses min_size=1, max_size=4, timeout=5, check_connection, and _IamSyncConnection when CONCLAVE_STORE_IAM=1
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

    monkeypatch.setattr(relay, "ConnectionPool", _FakePool)
    monkeypatch.setenv("CONCLAVE_STORE_IAM", "1")
    p1 = relay._pool_for("postgresql://u@rds.internal:5432/actions")
    p2 = relay._pool_for("postgresql://u@rds.internal:5432/actions")
    assert p1 is p2
    assert len(pool_inits) == 1
    assert pool_inits[0]["min_size"] == 1
    assert pool_inits[0]["max_size"] == 4
    assert pool_inits[0]["timeout"] == 5.0
    assert pool_inits[0]["check"] is _FakePool.check_connection
    assert pool_inits[0]["connection_class"] is relay._IamSyncConnection
    relay.close_resources()
    assert p1.closed is True

    # 3b. _record uses fresh connect_sync() directly on its final retry attempt!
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
        mp.setattr(relay, "_db_conn", _failing_pool_conn)
        mp.setattr(relay, "connect_sync", _fresh_connect)
        mp.setattr(relay.time, "sleep", lambda _s: None)
        relay._record("postgresql://fake/actions", "out_1", status="sent")
    assert attempts_used == ["pool", "pool", "fresh"]

    # 4. _reverify_send_allowed runs task, epoch, send-check, flow-check IN PARALLEL!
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
                return httpx.Response(200, json={"status": "running", "epoch": 1}, request=httpx.Request("GET", url))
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

    monkeypatch.setattr(relay.httpx, "get", _fake_get)
    monkeypatch.setattr(relay.httpx, "post", _fake_post)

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
    assert relay._reverify_send_allowed(row, {"export_deny_regex": ""}) is None
    elapsed = time.monotonic() - t0
    assert max_active >= 3
    assert elapsed < 0.16, f"expected parallel reverify (<0.16s for 4x50ms calls), took {elapsed:.3f}s"
    relay.close_resources()


def test_relay_attend_releases_db_lock_before_http_and_guards_payload_mutation(monkeypatch):
    from actions_mcp import relay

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
        return relay.Step("sent", None)

    monkeypatch.setattr(relay, "_db_conn", _fake_db_conn)
    monkeypatch.setattr(relay, "_fetch_runtime_config", _fake_cfg)
    monkeypatch.setattr(relay, "_reverify_send_allowed", _fake_reverify)
    monkeypatch.setattr(relay, "_deliver", _fake_deliver)

    step = relay.attend("out_1", "postgresql://fake/actions")
    assert step == relay.Step("sent", None)
    assert events == [
        "db_enter", "db_exit",
        "http_cfg", "http_reverify",
        "db_enter", "db_claim_sending", "db_commit", "db_exit",
        "deliver:sending",
    ]

    # Concurrent payload mutation between Phase 1 and Phase 3 aborts claim cleanly without sending,
    # even when _reverify_send_allowed returned a block_reason against the stale payload!
    events.clear()
    row_state["status"] = "queued"
    delivered = []
    monkeypatch.setattr(relay, "_deliver", lambda _u, c: delivered.append(c) or relay.Step("sent", None))

    def _mutating_and_blocking_reverify(row, cfg):
        row_state["payload"] = {"to": ["ben"], "subject": "Hi", "body": "UPDATED"}
        return "blocked: stale verdict"

    monkeypatch.setattr(relay, "_reverify_send_allowed", _mutating_and_blocking_reverify)
    step2 = relay.attend("out_1", "postgresql://fake/actions")
    assert step2 == relay.Step("queued", 0)
    assert delivered == []
    assert row_state["status"] == "queued"

    # Phase 3 re-checks fresh next_attempt_at and defers if another relay pushed it into the future.
    from datetime import UTC, datetime, timedelta

    row_state["status"] = "queued"
    row_state["next_attempt_at"] = None

    def _deferring_reverify(row, cfg):
        row_state["next_attempt_at"] = datetime.now(UTC) + timedelta(seconds=60)

    monkeypatch.setattr(relay, "_reverify_send_allowed", _deferring_reverify)
    step3 = relay.attend("out_1", "postgresql://fake/actions")
    assert step3.status == "queued" and step3.again_in is not None and step3.again_in > 30
    assert delivered == []
    assert row_state["status"] == "queued"


def test_store1_query_engine_huge_int_returns_inf_not_overflow():
    """LOW 3: integer aggregates exceeding float max (~1.8e308) return inf/-inf matching HEAD instead of OverflowError."""
    import math

    from store1_mcp.query_engine import QuerySpec, execute_query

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
    from actions_mcp import relay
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
    assert relay._IamSyncConnection.connect(url) == "ok_sync_conn"
    assert seen == ["tok_stale", "tok_fresh"]
    kit_stores._evict_iam_token(url)


def test_crm_change_watcher_includes_cursor_version_in_idempotency_key():
    """M-E: cursor_version changes across polls so A->B->A edits get distinct keys while crash retries share one."""
    from crm_mcp.changes import CrmChangeWatcher

    # Verify the SQL and key format in CrmChangeWatcher source + behavior with a fake DB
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
            return [{"id": "n1", "digest": next(digests), "acl": ["ana"], "groups": [], "excluded_groups": []}]

    import crm_mcp.changes as changes_mod

    orig_connect = changes_mod.connect

    async def _fake_connect(*_a, **_kw):
        return _FakeConn()

    changes_mod.connect = _fake_connect  # type: ignore[assignment]
    try:
        watcher = CrmChangeWatcher(_FakeCore(), _FakeCrm(), db_url="postgresql://fake/db")
        assert asyncio.run(watcher.poll()) == 1  # A -> B at cursor_version 1
        assert asyncio.run(watcher.poll()) == 1  # B -> A at cursor_version 2
    finally:
        changes_mod.connect = orig_connect  # type: ignore[assignment]

    assert len(emitted) == 2
    assert emitted[0]["idempotency_key"] == "crm:crm-mcp:1:n1:digB"
    assert emitted[1]["idempotency_key"] == "crm:crm-mcp:2:n1:digA"
    assert emitted[0]["idempotency_key"] != emitted[1]["idempotency_key"]
