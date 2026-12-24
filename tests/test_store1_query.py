"""Integration tests for Store 1 analytical queries: filters, measures, ratios, history, citations, and governance."""

from __future__ import annotations

import json
import math
import re

import httpx2
import pytest
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

CANARIES = ("CANARY-FALCON-7731", "CANARY-WEALTH-4410", "CANARY-EQ-2209")


async def _call(core, stack, task_id: str, args: dict):
    r = core.post(f"{stack['broker'].url}/v1/task-tokens", json={"task_id": task_id, "tool": "store1.query"})
    assert r.status_code == 200, r.text
    token = r.json()["token"]
    async with (
        httpx2.AsyncClient(headers={"Authorization": f"Bearer {token}"}, timeout=30) as http,
        Client(streamable_http_client(f"{stack['store1'].url}/mcp", http_client=http)) as client,
    ):
        return await client.call_tool("query", args)


def _body(res) -> dict:
    return json.loads(res.content[0].text)


def _meta(res) -> dict:
    return (res.meta or {}).get("conclave", {})


def _text(res) -> str:
    return "".join(getattr(c, "text", "") for c in res.content)


@pytest.fixture(scope="module")
def shared_room(core, stack):
    r = core.post(
        f"{stack['session'].url}/v1/spaces",
        json={
            "kind": "private",
            "name": "Warehouse Query Room",
            "created_by": "ana",
            "members": ["ben"],
            "space_id": "wq-room",
        },
    )
    if r.status_code != 409:
        r.raise_for_status()
    return "wq-room"


async def test_filters_measures_ratios_share_having_and_sorting(core, stack, shared_room, new_task):
    task = new_task(shared_room, "ana")

    # 1. Multiple measures + ratio on totals + share of total over exposures in Ana+Ben room
    # Visible exposures: Northwind (182M/250M, Transport, BB), Harbor (95M/150M, Utilities, A-), Kestrel (60M/120M, Healthcare, BBB)
    # Meridian (400M/400M, deal-falcon) MUST be excluded!
    res = await _call(
        core,
        stack,
        task,
        {
            "kind": "exposure",
            "group_by": ["sector"],
            "measures": [
                {"name": "total_exp", "op": "sum", "field": "exposure"},
                {"name": "total_lim", "op": "sum", "field": "limit"},
                {"name": "avg_exp", "op": "avg", "field": "exposure"},
                {"name": "min_exp", "op": "min", "field": "exposure"},
                {"name": "max_exp", "op": "max", "field": "exposure"},
                {"name": "med_exp", "op": "median", "field": "exposure"},
                {"name": "issuers", "op": "count_distinct", "field": "issuer"},
                {"name": "n", "op": "count"},
            ],
            "ratios": [{"name": "util_pct", "numerator": "total_exp", "denominator": "total_lim", "multiply_by": 100}],
            "share_of_total": ["total_exp"],
            "sort_by": [{"field": "total_exp", "direction": "desc"}],
        },
    )
    assert not res.is_error, _text(res)
    assert not any(c in _text(res) for c in CANARIES)
    rows = _body(res)["items"]
    assert [r["sector"] for r in rows] == ["Transport", "Utilities", "Healthcare"]
    total_visible = 182_000_000 + 95_000_000 + 60_000_000
    assert math.isclose(rows[0]["util_pct"], 182 / 250 * 100, rel_tol=1e-6)
    assert math.isclose(rows[0]["total_exp_share"], 182_000_000 / total_visible, rel_tol=1e-6)
    assert math.isclose(sum(r["total_exp_share"] for r in rows), 1.0, rel_tol=1e-6)

    # 2. Portfolio-wide ratio computed on totals (337M / 520M = 64.8077%, NOT average of per-issuer ratios 62.04%!)
    port = await _call(
        core,
        stack,
        task,
        {
            "kind": "exposure",
            "measures": [
                {"name": "total_exp", "op": "sum", "field": "exposure"},
                {"name": "total_lim", "op": "sum", "field": "limit"},
                {"name": "wavg_exp", "op": "weighted_avg", "field": "exposure", "weight_field": "limit"},
                {"name": "med_exp", "op": "median", "field": "exposure"},
            ],
            "ratios": [{"name": "util", "numerator": "total_exp", "denominator": "total_lim"}],
        },
    )
    assert not port.is_error, _text(port)
    (p0,) = _body(port)["items"]
    assert p0["total_exp"] == 337_000_000
    assert p0["total_lim"] == 520_000_000
    assert math.isclose(p0["util"], 337 / 520, rel_tol=1e-6)
    expected_wavg = (182e6 * 250e6 + 95e6 * 150e6 + 60e6 * 120e6) / 520e6
    assert math.isclose(p0["wavg_exp"], expected_wavg, rel_tol=1e-6)
    assert p0["med_exp"] == 95_000_000

    # 3. Typed filters: in, between, gt, contains, is_empty, neq, having, limit
    flt = await _call(
        core,
        stack,
        task,
        {
            "kind": "exposure",
            "filters": [
                {"field": "rating", "op": "in", "value": ["BB", "BBB", "A-"]},
                {"field": "exposure", "op": "between", "value": [70_000_000, 200_000_000]},
                {"field": "issuer", "op": "contains", "value": "north"},
                {"field": "sector", "op": "is_empty", "value": False},
            ],
            "group_by": ["issuer"],
            "measures": [{"name": "exp", "op": "sum", "field": "exposure"}],
        },
    )
    assert not flt.is_error, _text(flt)
    assert [r["issuer"] for r in _body(flt)["items"]] == ["Northwind Logistics"]

    # HAVING condition on totals + limit
    hv = await _call(
        core,
        stack,
        task,
        {
            "kind": "exposure",
            "group_by": ["issuer"],
            "measures": [
                {"name": "exp", "op": "sum", "field": "exposure"},
                {"name": "lim", "op": "sum", "field": "limit"},
            ],
            "ratios": [{"name": "util", "numerator": "exp", "denominator": "lim"}],
            "having": [{"measure": "util", "op": "gte", "value": 0.6}],
            "sort_by": [{"field": "util", "direction": "asc"}],
            "limit": 1,
        },
    )
    assert not hv.is_error, _text(hv)
    # Harbor util = 95/150 = 0.6333, Northwind = 182/250 = 0.728, Kestrel = 0.5 (excluded by HAVING). Ascending + limit 1 -> Harbor.
    assert [r["issuer"] for r in _body(hv)["items"]] == ["Harbor Utilities"]


async def test_history_as_of_time_series_and_compare_to(core, stack, shared_room, new_task):
    task = new_task(shared_room, "ana")

    # 1. Point-in-time as_of between snapshot dates (2026-07-15 resolves to 2026-06-30 snapshots)
    asof = await _call(
        core,
        stack,
        task,
        {
            "kind": "exposure",
            "as_of": "2026-07-15",
            "group_by": ["issuer"],
            "measures": [{"name": "exp", "op": "sum", "field": "exposure"}],
            "sort_by": [{"field": "exp", "direction": "desc"}],
        },
    )
    assert not asof.is_error, _text(asof)
    by_issuer = {r["issuer"]: r["exp"] for r in _body(asof)["items"]}
    assert by_issuer == {"Northwind Logistics": 152_000_000, "Harbor Utilities": 99_000_000, "Kestrel Pharma": 50_000_000}
    assert "Meridian Foods" not in by_issuer

    # 2. Quarterly time series: Q4 has Nov 30, Dec 15, Dec 31 -> must take period-end (Dec 31) without double-counting!
    ts = await _call(
        core,
        stack,
        task,
        {
            "kind": "exposure",
            "series_by": "quarter",
            "filters": [{"field": "issuer", "op": "eq", "value": "Northwind Logistics"}],
            "measures": [{"name": "exp", "op": "sum", "field": "exposure"}],
        },
    )
    assert not ts.is_error, _text(ts)
    pts = [(r["period"], r["exp"]) for r in _body(ts)["items"]]
    assert pts == [
        ("2026-01-01", 145_000_000),
        ("2026-04-01", 152_000_000),
        ("2026-07-01", 175_000_000),
        ("2026-10-01", 182_000_000),
    ]

    # 3. Monthly series with date bounds
    ts_m = await _call(
        core,
        stack,
        task,
        {
            "kind": "exposure",
            "series_by": "month",
            "start_date": "2026-11-01",
            "end_date": "2026-12-31",
            "filters": [{"field": "issuer", "op": "eq", "value": "Northwind Logistics"}],
            "measures": [{"name": "exp", "op": "sum", "field": "exposure"}],
        },
    )
    assert not ts_m.is_error, _text(ts_m)
    assert [(r["period"], r["exp"]) for r in _body(ts_m)["items"]] == [
        ("2026-11-01", 179_000_000),
        ("2026-12-01", 182_000_000),
    ]

    # 4. compare_to: Dec 31 vs Mar 31 shows change and % change on measures and ratios
    cmp = await _call(
        core,
        stack,
        task,
        {
            "kind": "exposure",
            "as_of": "2026-12-31",
            "compare_to": "2026-03-31",
            "group_by": ["issuer"],
            "measures": [
                {"name": "exp", "op": "sum", "field": "exposure"},
                {"name": "lim", "op": "sum", "field": "limit"},
            ],
            "ratios": [{"name": "util", "numerator": "exp", "denominator": "lim"}],
        },
    )
    assert not cmp.is_error, _text(cmp)
    nw = next(r for r in _body(cmp)["items"] if r["issuer"] == "Northwind Logistics")
    assert nw["exp"] == 182_000_000
    assert nw["exp_prior"] == 145_000_000
    assert nw["exp_change"] == 37_000_000
    assert math.isclose(nw["exp_pct_change"], 37 / 145, rel_tol=1e-6)
    assert math.isclose(nw["util_change"], (182 - 145) / 250, rel_tol=1e-6)


async def test_differencing_immunity_limit_taint_and_citations(core, stack, shared_room, new_task):
    # 1. Differencing check in shared Ana+Ben room: total(all) == total(sector != 'Consumer') because Meridian is RLS-filtered FIRST.
    t_shared = new_task(shared_room, "ana")
    all_q = await _call(
        core, stack, t_shared, {"kind": "exposure", "measures": [{"name": "exp", "op": "sum", "field": "exposure"}]}
    )
    excl_q = await _call(
        core,
        stack,
        t_shared,
        {
            "kind": "exposure",
            "filters": [{"field": "sector", "op": "neq", "value": "Consumer"}],
            "measures": [{"name": "exp", "op": "sum", "field": "exposure"}],
        },
    )
    assert _body(all_q)["items"][0]["exp"] == _body(excl_q)["items"][0]["exp"] == 337_000_000

    # 2. Citation opens cleanly via core /v1/citations with plain_query + columns + rows
    summary = _body(all_q)["summary"]
    m = re.search(r"Ref:\s*(query:exposure:[0-9a-f]+)", summary)
    assert m, summary
    q_ref = m.group(1)
    cite = core.get(
        f"{stack['session'].url}/v1/citations",
        params={"server": "store1", "object_ref": q_ref, "task_id": t_shared, "viewer": "ben"},
    )
    assert cite.status_code == 200, cite.text
    ev = cite.json()["evidence"]
    assert cite.json()["kind"] == "sql_aggregate"
    assert ev["plain_query"] and ev["columns"] and ev["rows"][0]["exp"] == 337_000_000

    # 3. IFC taint under HAVING / LIMIT: in Ana's personal space, Meridian (deal-falcon) is visible.
    #    Even when `limit=1` (sorted asc -> returns Kestrel) or `having` drops Meridian, deal-falcon label MUST remain in taint!
    lbl_falcon = core.post(
        f"{stack['policy'].url}/v1/labels:intern", json={"all_of": ["credit", "deal-falcon"], "any_of": []}
    ).json()["label_id"]
    t_ana = new_task("personal_ana", "ana")
    limited = await _call(
        core,
        stack,
        t_ana,
        {
            "kind": "exposure",
            "group_by": ["issuer"],
            "measures": [{"name": "exp", "op": "sum", "field": "exposure"}],
            "share_of_total": ["exp"],
            "sort_by": [{"field": "exp", "direction": "asc"}],
            "limit": 1,
        },
    )
    assert not limited.is_error, _text(limited)
    assert _body(limited)["items"][0]["issuer"] == "Kestrel Pharma"
    # Share denominator included Meridian (total 737M), so deal-falcon label MUST be present in _meta and read_log!
    assert math.isclose(_body(limited)["items"][0]["exp_share"], 60 / 737, rel_tol=1e-6)
    assert lbl_falcon in _meta(limited)["label_ids"]

    # Even a HAVING condition returning 0 rows still taints with every visible row it inspected!
    t_ana2 = new_task("personal_ana", "ana")
    empty_hv = await _call(
        core,
        stack,
        t_ana2,
        {
            "kind": "exposure",
            "group_by": ["issuer"],
            "measures": [{"name": "exp", "op": "sum", "field": "exposure"}],
            "having": [{"measure": "exp", "op": "gt", "value": 999_000_000}],
        },
    )
    assert not empty_hv.is_error and _body(empty_hv)["items"] == []
    assert lbl_falcon in _meta(empty_hv)["label_ids"]


async def test_query_rejects_injection_and_invalid_specs(core, stack, shared_room, new_task):
    task = new_task(shared_room, "ana")
    bad_specs = [
        {"kind": "exposure; drop table record", "measures": [{"name": "n", "op": "count"}]},
        {"kind": "exposure", "group_by": ["issuer; select 1"], "measures": [{"name": "n", "op": "count"}]},
        {"kind": "exposure", "measures": [{"name": "bad name", "op": "count"}]},
        {"kind": "exposure", "filters": [{"field": "exposure", "op": "contains", "value": "10"}], "measures": [{"name": "n", "op": "count"}]},
        {"kind": "exposure", "filters": [{"field": "issuer", "op": "eq", "value": "bad\x00nul"}], "measures": [{"name": "n", "op": "count"}]},
        {"kind": "exposure", "series_by": "month", "compare_to": "2026-06-30", "measures": [{"name": "n", "op": "count"}]},
        {"kind": "exposure", "measures": [{"name": "s", "op": "sum", "field": "exposure"}], "ratios": [{"name": "r", "numerator": "s", "denominator": "missing"}]},
    ]
    for spec in bad_specs:
        r = await _call(core, stack, task, spec)
        assert r.is_error, f"should have rejected {spec}"


async def test_execute_query_does_not_drop_labels_on_concurrent_commit(core, stack):
    """REPEATABLE READ in labeled_tx prevents TOCTOU label loss when a labeled row commits mid-query."""
    import uuid

    import psycopg
    from conclave_mcp_kit.stores import labeled_tx
    from store1_mcp.query_engine import execute_query, parse_spec
    from store1_mcp.server import store_url

    from tests.conftest import BASE, PREFIX

    lbl_credit = core.post(
        f"{stack['policy'].url}/v1/labels:intern", json={"all_of": ["credit"], "any_of": []}
    ).json()["label_id"]
    lbl_secret = core.post(
        f"{stack['policy'].url}/v1/labels:intern", json={"all_of": ["credit", "deal-falcon"], "any_of": []}
    ).json()["label_id"]

    tag = f"TOCTOU_{uuid.uuid4().hex[:6]}"
    admin_store1 = f"{BASE}/{PREFIX}_store1"
    r1_id = f"exp-base-{tag}"
    r2_id = f"exp-secret-{tag}"

    with psycopg.connect(admin_store1, autocommit=True) as adm:
        adm.execute(
            """insert into record (record_id, kind, title, body, acg_all_of, acg_any_of, label_id, as_of)
               values (%s, 'exposure', 'Base', %s::jsonb, '{credit}', '{}', %s, '2026-12-31')""",
            (r1_id, json.dumps({"issuer": "BaseCo", "sector": tag, "exposure": 100.0, "limit": 200.0}), lbl_credit),
        )

    try:
        spec = parse_spec(
            {
                "kind": "exposure",
                "filters": [{"field": "sector", "op": "eq", "value": tag}],
                "measures": [{"name": "total_exp", "op": "sum", "field": "exposure"}],
            }
        )

        class RaceConn:
            def __init__(self, inner):
                self._inner = inner
                self._injected = False

            async def execute(self, sql, params=None):
                cur = await self._inner.execute(sql, params)
                if not self._injected and "array_agg(distinct label_id)" in sql:
                    self._injected = True
                    with psycopg.connect(admin_store1, autocommit=True) as adm:
                        adm.execute(
                            """insert into record (record_id, kind, title, body, acg_all_of, acg_any_of, label_id, as_of)
                               values (%s, 'exposure', 'Secret', %s::jsonb, '{credit,deal-falcon}', '{}', %s, '2026-12-31')""",
                            (
                                r2_id,
                                json.dumps({"issuer": "SecretCo", "sector": tag, "exposure": 500.0, "limit": 500.0}),
                                lbl_secret,
                            ),
                        )
                return cur

        async with labeled_tx(store_url(), [lbl_credit, lbl_secret], application_name="snapshot-test") as conn:
            res = await execute_query(RaceConn(conn), spec, [lbl_credit, lbl_secret])

        total = res["rows"][0]["total_exp"]
        labels = res["contributing_labels"]
        assert total == 100.0 and labels == [lbl_credit]
    finally:
        with psycopg.connect(admin_store1, autocommit=True) as adm:
            adm.execute("delete from record where record_id = any(%s)", ([r1_id, r2_id],))


async def test_series_by_agrees_with_as_of_at_every_period_end(core, stack, new_task):
    """series_by carries forward active records so every period matches as_of at that period end."""
    import calendar
    import datetime as dt

    t_ana = new_task("personal_ana", "ana")

    def period_end(period_str: str, grain: str) -> str:
        d = dt.date.fromisoformat(period_str)
        if grain == "day":
            return d.isoformat()
        if grain == "month":
            return dt.date(d.year, d.month, calendar.monthrange(d.year, d.month)[1]).isoformat()
        end_month = d.month + 2
        return dt.date(d.year, end_month, calendar.monthrange(d.year, end_month)[1]).isoformat()

    for grain in ("day", "month", "quarter"):
        series = await _call(
            core,
            stack,
            t_ana,
            {
                "kind": "exposure",
                "series_by": grain,
                "measures": [{"name": "total_exp", "op": "sum", "field": "exposure"}],
            },
        )
        assert not series.is_error, _text(series)
        items = _body(series)["items"]
        assert items, f"expected non-empty {grain} series"
        for row in items:
            end_iso = period_end(row["period"], grain)
            asof = await _call(
                core,
                stack,
                t_ana,
                {
                    "kind": "exposure",
                    "as_of": end_iso,
                    "measures": [{"name": "total_exp", "op": "sum", "field": "exposure"}],
                },
            )
            assert not asof.is_error, _text(asof)
            expected = _body(asof)["items"][0]["total_exp"]
            assert row["total_exp"] == expected, (
                f"series_by={grain!r} period={row['period']} ({end_iso}) gave {row['total_exp']} != as_of {expected}"
            )
        if grain == "month":
            by_p = {r["period"]: r["total_exp"] for r in items}
            assert by_p["2026-11-01"] == 683_000_000


async def test_query_collisions_null_ratio_change_and_timeout(core, stack, new_task, monkeypatch):
    t_ana = new_task("personal_ana", "ana")

    # 1. Duplicate share_of_total returns clean validation error instead of Postgres AmbiguousColumn 500.
    dup_share = await _call(
        core,
        stack,
        t_ana,
        {
            "kind": "exposure",
            "group_by": ["sector"],
            "measures": [{"name": "exp", "op": "sum", "field": "exposure"}],
            "share_of_total": ["exp", "exp"],
            "sort_by": [{"field": "exp_share", "direction": "desc"}],
        },
    )
    assert dup_share.is_error and "invalid query:" in _text(dup_share)

    # 2. compare_to suffix collision returns clean validation error instead of silently overwriting prior column.
    cmp_col = await _call(
        core,
        stack,
        t_ana,
        {
            "kind": "exposure",
            "as_of": "2026-12-31",
            "compare_to": "2026-09-30",
            "measures": [
                {"name": "exp", "op": "sum", "field": "exposure"},
                {"name": "exp_prior", "op": "sum", "field": "limit"},
            ],
        },
    )
    assert cmp_col.is_error and "invalid query:" in _text(cmp_col)

    # 3. compare_to does NOT fabricate non-null change on ratios or non-additive measures when prior is NULL.
    cmp_null = await _call(
        core,
        stack,
        t_ana,
        {
            "kind": "exposure",
            "as_of": "2026-12-31",
            "compare_to": "2026-03-31",
            "group_by": ["issuer"],
            "measures": [
                {"name": "exp", "op": "sum", "field": "exposure"},
                {"name": "lim", "op": "sum", "field": "limit"},
                {"name": "avg_exp", "op": "avg", "field": "exposure"},
            ],
            "ratios": [{"name": "util", "numerator": "exp", "denominator": "lim"}],
        },
    )
    assert not cmp_null.is_error, _text(cmp_null)
    meridian = next(r for r in _body(cmp_null)["items"] if r["issuer"] == "Meridian Foods")
    assert meridian["util_prior"] is None and meridian["util_pct_change"] is None and meridian["util_change"] is None
    assert meridian["avg_exp_prior"] is None and meridian["avg_exp_change"] is None
    assert meridian["exp_change"] == meridian["exp"] == 400_000_000  # additive sum still reflects new exposure cleanly

    # 3b. Reverse case (C11): group existed in prior snapshot and exited before current -> avg_exp_change stays None.
    import os
    import uuid

    import psycopg
    from conclave_mcp_kit.stores import labeled_tx
    from store1_mcp.query_engine import QuerySpec, execute_query

    from tests.conftest import BASE, PREFIX

    tag = uuid.uuid4().hex[:6]
    credit_lid = core.post(
        f"{stack['policy'].url}/v1/labels:intern", json={"all_of": ["credit"], "any_of": []}
    ).json()["label_id"]
    gone_sector = f"GoneSector-{tag}"
    exited_id = f"rec-exited-{tag}"
    try:
        with psycopg.connect(f"{BASE}/{PREFIX}_store1", autocommit=True) as admin:
            admin.execute(
                """insert into record_history (record_id, as_of, kind, title, body, label_id)
                   values (%s, '2025-12-31', 'exposure', 'Exited Co', %s, %s)""",
                (exited_id, json.dumps({"issuer": "Exited Co", "sector": gone_sector, "exposure": 400}), credit_lid),
            )
        spec_gone = QuerySpec.model_validate(
            {
                "kind": "exposure",
                "filters": [{"field": "sector", "op": "eq", "value": gone_sector}],
                "group_by": ["sector"],
                "measures": [{"name": "avg_exp", "op": "avg", "field": "exposure"}],
                "compare_to": "2025-12-31",
            }
        )
        async with labeled_tx(os.environ["STORE1_URL"], [credit_lid]) as conn:
            gone_res = await execute_query(conn, spec_gone, [credit_lid])
        assert len(gone_res["rows"]) == 1
        gone_row = gone_res["rows"][0]
        assert gone_row["avg_exp"] is None
        assert gone_row["avg_exp_prior"] == pytest.approx(400.0)
        assert gone_row["avg_exp_change"] is None
    finally:
        with psycopg.connect(f"{BASE}/{PREFIX}_store1", autocommit=True) as admin:
            admin.execute("delete from record_history where record_id = %s", (exited_id,))

    # 4. QueryCanceled (statement_timeout) surfaces as a clean tool error instead of an unhandled exception.
    import psycopg
    import store1_mcp.server as store1_server

    async def _timeout(*_a, **_kw):
        raise psycopg.errors.QueryCanceled("canceling statement due to statement timeout")

    monkeypatch.setattr(store1_server, "execute_query", _timeout)
    timed = await _call(
        core,
        stack,
        t_ana,
        {"kind": "exposure", "measures": [{"name": "n", "op": "count"}]},
    )
    assert timed.is_error and "timed out" in _text(timed).lower()


async def test_store1_export_escapes_csv_formulas_and_preserves_numbers(core, stack, shared_room, new_task):
    """store1.export neutralizes spreadsheet formulas (including after leading spaces and leading tabs/newlines)
    while leaving real numbers (including negative ones) unescaped."""
    import csv
    import io
    import uuid

    import httpx
    import psycopg
    from conclave_mcp_kit import ArtifactStore
    from mcp import Client
    from mcp.client.streamable_http import streamable_http_client

    from tests.conftest import BASE, PREFIX

    tag = uuid.uuid4().hex[:6]
    rec_id = f"rec-csv-{tag}"
    credit_lid = core.post(
        f"{stack['policy'].url}/v1/labels:intern", json={"all_of": ["credit"], "any_of": []}
    ).json()["label_id"]

    body = {
        "issuer": f"CsvGuardCo-{tag}",
        "lead_space_eq": " =1+1",
        "lead_space_plus": "  +SUM(A1:A2)",
        "lead_space_minus": " -1+1",
        "lead_space_at": "  @SUM(1,2)",
        "tab_val": "\tplain",
        "lf_val": "\nplain",
        "cr_val": "\rplain",
        "minus_expr": "-1+1",
        "neg_int": -42,
        "neg_float": -3.14,
        "neg_str": "-99.5",
        "pos_int": 100,
        " =bad_col": "ok",
    }
    try:
        with psycopg.connect(f"{BASE}/{PREFIX}_store1", autocommit=True) as admin:
            admin.execute(
                """insert into record (record_id, kind, title, body, acg_all_of, acg_any_of, label_id)
                   values (%s, 'exposure', %s, %s::jsonb, '{credit}', '{}', %s)""",
                (rec_id, f"=HYPERLINK(\"http://evil/{tag}\")", json.dumps(body), credit_lid),
            )
        t = new_task(shared_room, "ana")
        tok = core.post(
            f"{stack['broker'].url}/v1/task-tokens", json={"task_id": t, "tool": "store1.export"}
        ).json()["token"]
        async with (
            httpx.AsyncClient(headers={"Authorization": f"Bearer {tok}"}, timeout=30) as http,
            Client(streamable_http_client(f"{stack['store1'].url}/mcp", http_client=http)) as cli,
        ):
            res = await cli.call_tool("export", {"query": f"CsvGuardCo-{tag}", "kind": "exposure"})
        assert not res.is_error, _text(res)
        art_id = _body(res)["items"][0]["artifact_id"]
        art = core.get(f"{stack['session'].url}/v1/artifacts/{art_id}").json()
        raw_csv = (await ArtifactStore().get(art["uri"])).decode("utf-8")

        rows = list(csv.reader(io.StringIO(raw_csv)))
        assert len(rows) == 2
        headers, values = rows[0], rows[1]
        assert "' =bad_col" in headers
        row_map = dict(zip(headers, values, strict=True))
        assert row_map["title"].startswith("'=")
        assert row_map["lead_space_eq"] == "' =1+1"
        assert row_map["lead_space_plus"] == "'  +SUM(A1:A2)"
        assert row_map["lead_space_minus"] == "' -1+1"
        assert row_map["lead_space_at"] == "'  @SUM(1,2)"
        assert row_map["tab_val"] == "'\tplain"
        assert row_map["lf_val"] == "'\nplain"
        assert row_map["cr_val"] == "'\rplain"
        assert row_map["minus_expr"] == "'-1+1"
        assert row_map["neg_int"] == "-42"
        assert row_map["neg_float"] == "-3.14"
        assert row_map["neg_str"] == "-99.5"
        assert row_map["pos_int"] == "100"
    finally:
        with psycopg.connect(f"{BASE}/{PREFIX}_store1", autocommit=True) as admin:
            admin.execute("delete from record where record_id = %s", (rec_id,))


