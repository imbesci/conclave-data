from __future__ import annotations

import asyncio
import contextlib
import time
from importlib import resources

from tests.server.performance.helpers import _fake_claims


def test_store1_build_combined_sql_single_scan_and_preparsed_numbers():
    from store1_mcp.query.combined_sql import build_combined_sql
    from store1_mcp.query.parsing import parse_spec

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
    assert combined.count("jsonb_typeof(body->'exposure')") == 1
    assert combined.count("jsonb_typeof(body->'limit')") == 1
    assert 'sum("_num_exposure")' in combined
    assert '("_num_exposure") * ("_num_limit")' in combined
    assert "from enriched" in display

    asof_no_flt = parse_spec(
        {
            "kind": "exposure",
            "as_of": "2026-06-30",
            "measures": [{"name": "exp", "op": "sum", "field": "exposure"}],
        }
    )
    sql_asof, _, _ = build_combined_sql(asof_no_flt, [1])
    assert "base as materialized (" in sql_asof
    assert "superseded_on is null or superseded_on > %(as_of)s" in sql_asof
    assert "visible as" not in sql_asof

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

    cnt_spec = parse_spec({"kind": "exposure", "measures": [{"name": "n", "op": "count"}]})
    sql_cnt, _, _ = build_combined_sql(cnt_spec, [1])
    assert "'{}'::json as missing_json" in sql_cnt


async def test_store1_execute_query_pipelines_and_handles_edge_cases():
    from store1_mcp.query.parsing import parse_spec
    from store1_mcp.query.running import execute_query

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

    class _NoPipeConn:
        def __init__(self):
            self.executed: list[str] = []

        async def execute(self, sql, params=None):
            self.executed.append(sql)
            return _FakeCursor(
                {"rows_json": [], "label_ids": [], "missing_json": {"records": 0, "exposure": 0}}
            )

    np_conn = _NoPipeConn()
    empty_res = await execute_query(np_conn, spec, [1])
    assert len(np_conn.executed) == 2
    assert empty_res["rows"] == []
    assert empty_res["contributing_labels"] == []
    assert "truncated" not in empty_res["evidence"]
    assert "missing" not in empty_res["evidence"]


def test_store1_and_docs_new_migrations_present_and_well_formed():
    s1_mig = (
        resources.files("store1_mcp")
        .joinpath("migrations/0008_query_indexes_and_crm_cursor_lease.sql")
        .read_text()
    )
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


def test_docs_render_export_markdown_is_linear_and_ordered():
    from docs_mcp.markdown import _render_export_markdown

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
    from docs_mcp.vector_search import _tune_ann_sql

    sql_08 = _tune_ann_sql((0, 8))
    assert "hnsw.ef_search" in sql_08 and "hnsw.iterative_scan" in sql_08
    assert sql_08.lower().count("select ") == 1

    sql_07 = _tune_ann_sql((0, 7))
    assert "hnsw.ef_search" in sql_07 and "iterative_scan" not in sql_07


async def test_docs_search_checks_guard_before_embed_and_fails_closed(monkeypatch):
    from docs_mcp import server as docs_server
    from docs_mcp import vector_search
    from docs_mcp.tools import exporting, publishing, reading, searching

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
    orig_to_pgvec = searching.to_pgvector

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
    monkeypatch.setattr(exporting, "labeled_tx", _fake_tx)
    monkeypatch.setattr(reading, "labeled_tx", _fake_tx)
    monkeypatch.setattr(searching, "labeled_tx", _fake_tx)
    monkeypatch.setattr(publishing, "to_pgvector", _counting_to_pgvec)
    monkeypatch.setattr(searching, "to_pgvector", _counting_to_pgvec)
    monkeypatch.setattr(vector_search, "_vector_version", (0, 8))

    monkeypatch.setattr(docs_server, "Guard", lambda *_a, **_kw: _SlowGuard(fail=True))
    srv_deny = docs_server.create(core=_FakeCore(), artifacts=object(), jwks={"keys": []})
    search_fn_deny = srv_deny._tool_manager.get_tool("search").fn
    res_deny = await search_fn_deny(query="northwind", k=5)
    assert res_deny.is_error is True
    assert db_called is False
    assert events == ["guard_start", "guard_end"], f"embedder must NOT run when guard denies: {events}"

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
