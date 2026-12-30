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
    assert ev["query"] == {"kind": "exposure", "measures": [{"name": "exp", "op": "sum", "field": "exposure"}], "limit": 50}, (
        "the question itself, which a widget asks again"
    )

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


@pytest.mark.asyncio
async def test_series_by_excludes_filtered_out_records_from_periods_and_labels(stack):
    """W-4: Filtered-out records must never fabricate phantom periods in series_by or leak via omitted taint,
    while any snapshot that supersedes an earlier matching snapshot must bring its label into contributing_labels."""
    import psycopg
    from psycopg.rows import dict_row
    from store1_mcp import query_engine

    from tests.conftest import BASE, PREFIX

    url = f"{BASE}/{PREFIX}_store1"
    async with await psycopg.AsyncConnection.connect(url, row_factory=dict_row) as conn:
        cur = await conn.execute("select distinct label_id from record")
        all_labels = sorted({r["label_id"] for r in await cur.fetchall()})
        cur_t = await conn.execute(
            "select distinct label_id from record where kind = 'exposure' and body->>'sector' = 'Transport'"
        )
        transport_labels = {r["label_id"] for r in await cur_t.fetchall()}
        other_label = next(lbl for lbl in all_labels if lbl not in transport_labels)
        t_label = next(iter(transport_labels))
        try:
            # 1. Filtered-out sector record with stricter label on a future date must not create a 2027-07-01 period.
            await conn.execute(
                """insert into record (record_id, kind, title, body, acg_all_of, acg_any_of, label_id, as_of)
                   values ('recheck_other_sector', 'exposure', 'Energy Exp',
                           '{"sector": "Energy", "issuer": "EnergyCo", "exposure": 100000000, "limit": 200000000}',
                           ARRAY['credit'], '{}', %s, '2027-09-30')""",
                (other_label,),
            )
            await conn.execute(
                """insert into record_history (record_id, as_of, kind, title, body, acg_all_of, acg_any_of, label_id)
                   values ('recheck_other_sector', '2027-09-30', 'exposure', 'Energy Exp',
                           '{"sector": "Energy", "issuer": "EnergyCo", "exposure": 100000000, "limit": 200000000}',
                           ARRAY['credit'], '{}', %s)""",
                (other_label,),
            )
            spec = query_engine.parse_spec({
                "kind": "exposure",
                "filters": [{"field": "sector", "op": "eq", "value": "Transport"}],
                "measures": [{"op": "sum", "field": "exposure", "name": "total_exp"}],
                "series_by": "quarter",
            })
            res_with = await query_engine.execute_query(conn, spec, all_labels)
            res_without = await query_engine.execute_query(
                conn, spec, [lbl for lbl in all_labels if lbl != other_label]
            )
            assert [r["period"] for r in res_with["rows"]] == [r["period"] for r in res_without["rows"]]
            assert "2027-07-01" not in [r["period"] for r in res_with["rows"]]
            assert other_label not in res_with["contributing_labels"]

            # 2. A record that matched in Q1 (t_label) and moved to another sector in Q2 (other_label) changes Q2's
            #    total by removing itself, so other_label MUST appear in contributing_labels for both as_of and series_by.
            await conn.execute(
                """insert into record_history (record_id, as_of, kind, title, body, acg_all_of, acg_any_of, label_id)
                   values ('recheck_reclass', '2026-03-31', 'exposure', 'Reclass Co',
                           '{"sector": "Transport", "issuer": "ReclassCo", "exposure": 40000000, "limit": 100000000}',
                           ARRAY['credit'], '{}', %s),
                          ('recheck_reclass', '2026-06-30', 'exposure', 'Reclass Co',
                           '{"sector": "Energy", "issuer": "ReclassCo", "exposure": 40000000, "limit": 100000000}',
                           ARRAY['credit'], '{}', %s)""",
                (t_label, other_label),
            )
            asof_spec = query_engine.parse_spec({
                "kind": "exposure",
                "filters": [{"field": "sector", "op": "eq", "value": "Transport"}],
                "measures": [{"op": "sum", "field": "exposure", "name": "total_exp"}],
                "as_of": "2026-06-30",
            })
            asof_res = await query_engine.execute_query(conn, asof_spec, all_labels)
            assert other_label in asof_res["contributing_labels"]
            series_res = await query_engine.execute_query(conn, spec, all_labels)
            assert other_label in series_res["contributing_labels"]
        finally:
            await conn.rollback()


@pytest.mark.asyncio
async def test_compare_to_additive_pct_change_matches_change_when_current_missing(stack):
    """W-7: Additive measures (sum, count, count_distinct) report pct_change consistent with change (-1.0 / +1.0)
    when a group existed in the prior period and has no matching rows in the current period, while non-additive
    measures (avg, min, max, median) keep change and pct_change as None."""
    import psycopg
    from psycopg.rows import dict_row
    from store1_mcp import query_engine

    from tests.conftest import BASE, PREFIX

    url = f"{BASE}/{PREFIX}_store1"
    async with await psycopg.AsyncConnection.connect(url, row_factory=dict_row) as conn:
        cur = await conn.execute("select distinct label_id from record where kind = 'exposure'")
        lbl = (await cur.fetchone())["label_id"]
        try:
            await conn.execute(
                """insert into record_history (record_id, as_of, kind, title, body, acg_all_of, acg_any_of, label_id)
                   values ('recheck_gone', '2025-12-31', 'exposure', 'Gone Exp',
                           '{"sector": "RecheckExited", "issuer": "GoneCo", "exposure": 100000000, "pnl": -5000000, "limit": 200000000}',
                           ARRAY['credit'], '{}', %s),
                          ('recheck_gone', '2026-12-31', 'exposure', 'Gone Exp',
                           '{"sector": "OtherSector", "issuer": "GoneCo", "exposure": 100000000, "pnl": -5000000, "limit": 200000000}',
                           ARRAY['credit'], '{}', %s)""",
                (lbl, lbl),
            )
            spec = query_engine.parse_spec({
                "kind": "exposure",
                "filters": [{"field": "sector", "op": "eq", "value": "RecheckExited"}],
                "group_by": ["sector"],
                "measures": [
                    {"op": "sum", "field": "exposure", "name": "total_exp"},
                    {"op": "sum", "field": "pnl", "name": "total_pnl"},
                    {"op": "count", "name": "rec_cnt"},
                    {"op": "count_distinct", "field": "issuer", "name": "iss_cnt"},
                    {"op": "avg", "field": "exposure", "name": "avg_exp"},
                ],
                "as_of": "2026-12-31",
                "compare_to": "2025-12-31",
            })
            res = await query_engine.execute_query(conn, spec, [lbl])
            assert len(res["rows"]) == 1
            row = res["rows"][0]
            assert row["total_exp_change"] == -100_000_000.0
            assert row["total_exp_pct_change"] == -1.0
            assert row["total_pnl_change"] == 5_000_000.0
            assert row["total_pnl_pct_change"] == 1.0
            assert row["rec_cnt_change"] == -1.0 and row["rec_cnt_pct_change"] == -1.0
            assert row["iss_cnt_change"] == -1.0 and row["iss_cnt_pct_change"] == -1.0
            assert row["avg_exp_change"] is None and row["avg_exp_pct_change"] is None
        finally:
            await conn.rollback()


@pytest.mark.asyncio
async def test_query_engine_matches_python_reference_and_noninterference_across_generated_queries(stack):
    """Compare query_engine against a plain Python reference calculator over many generated queries with mixed labels,
    checking both figures and contributing_labels as well as subset non-interference."""
    import calendar
    import datetime as dt
    import random
    import statistics

    import psycopg
    from psycopg.rows import dict_row
    from store1_mcp import query_engine

    from tests.conftest import BASE, PREFIX

    def _field_val(rec: dict, field: str):
        if field in ("record_id", "title", "as_of"):
            return rec[field]
        v = rec["body"].get(field)
        fs = query_engine.CATALOG[field]
        if fs.kind == "number":
            return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else None
        if fs.kind == "text":
            return None if v is None else str(v)
        return v

    def _match_filter(rec: dict, flt: query_engine.FilterSpec) -> bool:
        fs = query_engine.CATALOG[flt.field]
        val = _field_val(rec, flt.field)
        op = flt.op
        if op == "is_empty":
            empty = (val is None or val == "") if fs.kind == "text" else (val is None)
            return empty if flt.value else not empty
        if op == "contains":
            return isinstance(val, str) and str(flt.value).lower() in val.lower()
        if op == "in":
            vals = [query_engine._parse_typed(fs, x, flt.field) for x in flt.value]
            return val is not None and val in vals
        if op == "not_in":
            vals = [query_engine._parse_typed(fs, x, flt.field) for x in flt.value]
            return val is None or val not in vals
        if op == "between":
            lo = query_engine._parse_typed(fs, flt.value[0], flt.field)
            hi = query_engine._parse_typed(fs, flt.value[1], flt.field)
            return val is not None and lo <= val <= hi
        if op in ("gt", "gte", "lt", "lte"):
            target = query_engine._parse_typed(fs, flt.value, flt.field)
            if val is None:
                return False
            return {"gt": val > target, "gte": val >= target, "lt": val < target, "lte": val <= target}[op]
        target = query_engine._parse_typed(fs, flt.value, flt.field)
        if op == "eq":
            return val is not None and val == target
        return val != target

    def _matches(rec: dict, spec: query_engine.QuerySpec) -> bool:
        return all(_match_filter(rec, f) for f in spec.filters)

    def _period_bounds(d: dt.date, grain: str) -> tuple[dt.date, dt.date]:
        if grain == "day":
            return d, d
        if grain == "month":
            last = calendar.monthrange(d.year, d.month)[1]
            return dt.date(d.year, d.month, 1), dt.date(d.year, d.month, last)
        q_month = ((d.month - 1) // 3) * 3 + 1
        end_month = q_month + 2
        last = calendar.monthrange(d.year, end_month)[1]
        return dt.date(d.year, q_month, 1), dt.date(d.year, end_month, last)

    def _agg_rows(base: list[dict], spec: query_engine.QuerySpec, include_period: bool) -> list[dict]:
        dims = (["period"] if include_period else []) + list(spec.group_by)
        buckets: dict[tuple, list[dict]] = {}
        for r in base:
            key = tuple(r["period"] if d == "period" else _field_val(r, d) for d in dims)
            buckets.setdefault(key, []).append(r)
        if not dims and not base:
            return []
        grouped: list[dict] = []
        for key, items in buckets.items():
            row: dict = {d: k for d, k in zip(dims, key, strict=True)}
            for m in spec.measures:
                if m.op == "count":
                    row[m.name] = len(items) if not m.field else sum(1 for x in items if _field_val(x, m.field) is not None)
                elif m.op == "count_distinct":
                    row[m.name] = len({_field_val(x, m.field) for x in items if _field_val(x, m.field) is not None})
                elif m.op == "weighted_avg":
                    num = 0.0
                    den = 0.0
                    has_val = False
                    for x in items:
                        fv = _field_val(x, m.field)
                        wv = _field_val(x, m.weight_field)
                        if fv is not None and wv is not None:
                            num += fv * wv
                            has_val = True
                        if fv is not None and wv is not None:
                            den += wv
                    row[m.name] = (num / den) if (has_val and den != 0) else None
                else:
                    vals = [_field_val(x, m.field) for x in items if _field_val(x, m.field) is not None]
                    if not vals:
                        row[m.name] = None
                    elif m.op == "sum":
                        row[m.name] = sum(vals)
                    elif m.op == "avg":
                        row[m.name] = sum(vals) / len(vals)
                    elif m.op == "min":
                        row[m.name] = min(vals)
                    elif m.op == "max":
                        row[m.name] = max(vals)
                    elif m.op == "median":
                        row[m.name] = float(statistics.median(vals))
            row["row_count"] = len(items)
            for rt in spec.ratios:
                nv, dv = row[rt.numerator], row[rt.denominator]
                row[rt.name] = ((nv / dv) * rt.multiply_by) if (nv is not None and dv not in (None, 0)) else None
            grouped.append(row)
        for sm in spec.share_of_total:
            if include_period:
                totals: dict = {}
                for row in grouped:
                    if row[sm] is not None:
                        totals[row["period"]] = totals.get(row["period"], 0.0) + row[sm]
                for row in grouped:
                    tot = totals.get(row["period"])
                    row[f"{sm}_share"] = (row[sm] / tot) if (row[sm] is not None and tot not in (None, 0)) else None
            else:
                tot = sum(row[sm] for row in grouped if row[sm] is not None)
                for row in grouped:
                    row[f"{sm}_share"] = (row[sm] / tot) if (row[sm] is not None and tot != 0) else None
        return grouped

    def _pass_having(row: dict, spec: query_engine.QuerySpec) -> bool:
        for h in spec.having:
            val = row.get(h.measure)
            if val is None:
                return False
            if h.op == "between":
                if not (float(h.value[0]) <= val <= float(h.value[1])):
                    return False
            else:
                tgt = float(h.value)
                ok = {
                    "eq": val == tgt,
                    "neq": val != tgt,
                    "gt": val > tgt,
                    "gte": val >= tgt,
                    "lt": val < tgt,
                    "lte": val <= tgt,
                }[h.op]
                if not ok:
                    return False
        return True

    def _sort_rows(rows: list[dict], spec: query_engine.QuerySpec, include_period: bool) -> list[dict]:
        if spec.sort_by:
            keys = [(s.field, s.direction == "desc") for s in spec.sort_by]
        elif include_period:
            keys = [("period", False), *((g, False) for g in spec.group_by)]
        else:
            keys = [(spec.measures[0].name, True)]
        out = list(rows)
        for field, desc in reversed(keys):
            non_null = [r for r in out if r.get(field) is not None]
            nulls = [r for r in out if r.get(field) is None]
            non_null.sort(key=lambda r, f=field: r[f], reverse=desc)
            out = non_null + nulls
        return out[: spec.limit]

    def _replaced_by(history: list[dict], rec: dict, day: dt.date) -> bool:
        """The record had a newer snapshot by that day, whatever its label: the older one no longer counts."""
        return any(h["record_id"] == rec["record_id"] and rec["as_of"] < h["as_of"] <= day for h in history)

    def _eval_side(current: list[dict], history: list[dict], spec: query_engine.QuerySpec, permitted: set[int], target_as_of: str | None):
        if target_as_of is None:
            base = [r for r in current if r["kind"] == spec.kind and r["label_id"] in permitted and _matches(r, spec)]
            return base, {r["label_id"] for r in base}
        cutoff = dt.date.fromisoformat(target_as_of)
        visible = [r for r in history if r["kind"] == spec.kind and r["label_id"] in permitted and r["as_of"] <= cutoff]
        latest: dict[str, dict] = {}
        for r in visible:
            prev = latest.get(r["record_id"])
            if prev is None or r["as_of"] > prev["as_of"]:
                latest[r["record_id"]] = r
        latest = {rid: r for rid, r in latest.items() if not _replaced_by(history, r, cutoff)}
        base = [r for r in latest.values() if _matches(r, spec)]
        base_ids = {r["record_id"] for r in base}
        taint = {r["label_id"] for r in base}
        first_match: dict[str, dt.date] = {}
        for r in visible:
            if _matches(r, spec):
                cur_d = first_match.get(r["record_id"])
                if cur_d is None or r["as_of"] < cur_d:
                    first_match[r["record_id"]] = r["as_of"]
        for rid, snap in latest.items():
            if rid not in base_ids and rid in first_match and first_match[rid] < snap["as_of"]:
                taint.add(snap["label_id"])
        return base, taint

    def _ref_eval(current: list[dict], history: list[dict], spec: query_engine.QuerySpec, permitted: list[int]) -> tuple[list[dict], list[int]]:
        perm = set(permitted)
        if spec.compare_to:
            cur_base, cur_taint = _eval_side(current, history, spec, perm, spec.as_of)
            pri_base, pri_taint = _eval_side(current, history, spec, perm, spec.compare_to)
            cur_enr = _agg_rows(cur_base, spec, False)
            pri_enr = _agg_rows(pri_base, spec, False)
            dims = list(spec.group_by)
            cur_map = {tuple(r[d] for d in dims): r for r in cur_enr}
            pri_map = {tuple(r[d] for d in dims): r for r in pri_enr}
            all_keys = set(cur_map) | set(pri_map)
            additive = {m.name for m in spec.measures if m.op in ("sum", "count", "count_distinct")}
            metrics = [m.name for m in spec.measures] + [r.name for r in spec.ratios]
            compared: list[dict] = []
            for k in all_keys:
                c_row, p_row = cur_map.get(k, {}), pri_map.get(k, {})
                row: dict = {d: v for d, v in zip(dims, k, strict=True)}
                for col in metrics:
                    cv, pv = c_row.get(col), p_row.get(col)
                    row[col] = cv
                    row[f"{col}_prior"] = pv
                    if col in additive:
                        c0 = 0.0 if cv is None else cv
                        p0 = 0.0 if pv is None else pv
                        row[f"{col}_change"] = c0 - p0
                        row[f"{col}_pct_change"] = ((c0 - pv) / abs(pv)) if (pv not in (None, 0)) else None
                    else:
                        row[f"{col}_change"] = (cv - pv) if (cv is not None and pv is not None) else None
                        row[f"{col}_pct_change"] = ((cv - pv) / abs(pv)) if (cv is not None and pv not in (None, 0)) else None
                for sm in spec.share_of_total:
                    row[f"{sm}_share"] = c_row.get(f"{sm}_share")
                row["row_count"] = c_row.get("row_count", 0)
                if _pass_having(row, spec):
                    compared.append(row)
            return _sort_rows(compared, spec, False), sorted(cur_taint | pri_taint)

        if spec.series_by:
            grain = spec.series_by
            end_d = dt.date.fromisoformat(spec.end_date) if spec.end_date else None
            start_d = dt.date.fromisoformat(spec.start_date) if spec.start_date else None
            visible = [
                r for r in history
                if r["kind"] == spec.kind and r["label_id"] in perm and (end_d is None or r["as_of"] <= end_d)
            ]
            # Latest snapshot per (period, record_id) up to end_date
            p_latest: dict[tuple[dt.date, str], tuple[dt.date, dict]] = {}
            p_first_match: dict[tuple[dt.date, str], dt.date] = {}
            for r in visible:
                p_start, p_end = _period_bounds(r["as_of"], grain)
                key = (p_start, r["record_id"])
                prev = p_latest.get(key)
                if prev is None or r["as_of"] > prev[1]["as_of"]:
                    p_latest[key] = (p_end, r)
                if _matches(r, spec) and (start_d is None or r["as_of"] >= start_d):
                    fm = p_first_match.get(key)
                    if fm is None or r["as_of"] < fm:
                        p_first_match[key] = r["as_of"]
            p_latest = {
                k: (p_end, r) for k, (p_end, r) in p_latest.items()
                if not _replaced_by(history, r, min(p_end, end_d) if end_d else p_end)
            }
            driven: dict[dt.date, dt.date] = {}
            for (p_start, _rid), (p_end, rec) in p_latest.items():
                if _matches(rec, spec):
                    driven[p_start] = p_end
            # Every period from the first to the last of those, but none still to come unless it has a snapshot itself.
            periods: dict[dt.date, dt.date] = {}
            day = min(driven, default=dt.date.max)
            while driven and day <= max(driven):
                p_start, p_end = _period_bounds(day, grain)
                if (start_d is None or p_end >= start_d) and (p_start in driven or p_start <= dt.date.today()):
                    periods[p_start] = p_end
                day = p_end + dt.timedelta(days=1)
            first_match: dict[str, dt.date] = {}
            for r in visible:
                if _matches(r, spec):
                    fm = first_match.get(r["record_id"])
                    if fm is None or r["as_of"] < fm:
                        first_match[r["record_id"]] = r["as_of"]
            base: list[dict] = []
            taint: set[int] = set()
            for p_start, p_end in sorted(periods.items()):
                snap: dict[str, dict] = {}
                for r in visible:
                    if r["as_of"] <= p_end:
                        prev = snap.get(r["record_id"])
                        if prev is None or r["as_of"] > prev["as_of"]:
                            snap[r["record_id"]] = r
                day = min(p_end, end_d) if end_d else p_end
                for rid, rec in snap.items():
                    if _replaced_by(history, rec, day):
                        continue
                    if _matches(rec, spec):
                        base.append({**rec, "period": p_start.isoformat()})
                        taint.add(rec["label_id"])
                    elif rid in first_match and first_match[rid] < rec["as_of"]:
                        taint.add(rec["label_id"])
            for (p_start, rid), (_p_end, rec) in p_latest.items():
                if p_start not in periods and (p_start, rid) in p_first_match and p_first_match[(p_start, rid)] < rec["as_of"]:
                    taint.add(rec["label_id"])
            enr = [r for r in _agg_rows(base, spec, True) if _pass_having(r, spec)]
            return _sort_rows(enr, spec, True), sorted(taint)

        base, taint = _eval_side(current, history, spec, perm, spec.as_of)
        enr = [r for r in _agg_rows(base, spec, False) if _pass_having(r, spec)]
        return _sort_rows(enr, spec, False), sorted(taint)

    def _rows_close(a: list[dict], b: list[dict]) -> bool:
        if len(a) != len(b):
            return False
        for ra, rb in zip(a, b, strict=True):
            if set(ra) != set(rb):
                return False
            for k in ra:
                va, vb = ra[k], rb[k]
                if isinstance(va, (int, float)) and isinstance(vb, (int, float)):
                    if not math.isclose(float(va), float(vb), rel_tol=1e-7, abs_tol=1e-7):
                        return False
                elif va != vb:
                    return False
        return True

    url = f"{BASE}/{PREFIX}_store1"
    async with await psycopg.AsyncConnection.connect(url, row_factory=dict_row) as conn:
        try:
            # Build a self-contained mixed-label dataset using kind='position' isolated in an uncommitted tx.
            await conn.execute("delete from record_history where kind = 'position'")
            await conn.execute("delete from record where kind = 'position'")
            labels = [101, 102, 103, 104]
            rng = random.Random(20260407)
            sectors = ["Transport", "Energy", "Healthcare", "Utilities"]
            ratings = ["BB", "BBB", "A-", None]
            desks = ["Credit", "Rates", "Distressed"]
            dates = [
                dt.date(2025, 12, 31),
                dt.date(2026, 1, 15),
                dt.date(2026, 3, 31),
                dt.date(2026, 4, 15),
                dt.date(2026, 6, 30),
                dt.date(2026, 9, 30),
                dt.date(2026, 12, 31),
                dt.date(2027, 9, 30),
            ]
            history_rows: list[dict] = []
            current_rows: list[dict] = []
            # 16 synthetic records with mixed labels, including reclassifications across dates & same-quarter switches
            for i in range(16):
                rid = f"gen_pos_{i:02d}"
                # Choose 1..4 distinct dates; put record 15 solely on 2027-09-30 in Energy with label 104 (phantom-period probe)
                if i == 15:
                    rec_dates = [dt.date(2027, 9, 30)]
                elif i == 14:
                    # Same-quarter match -> non-match transition with distinct labels
                    rec_dates = [dt.date(2026, 4, 15), dt.date(2026, 6, 30)]
                else:
                    rec_dates = sorted(rng.sample(dates[:-1], rng.randint(1, 4)))
                base_sector = "Energy" if i == 15 else sectors[i % len(sectors)]
                base_lbl = 104 if i == 15 else labels[i % len(labels)]
                for step, d in enumerate(rec_dates):
                    if i == 14:
                        sec = "Transport" if step == 0 else "Energy"
                        lbl = 101 if step == 0 else 104
                    elif i % 5 == 0 and step > 0:
                        sec = sectors[(i + step) % len(sectors)]
                        lbl = labels[(i + step) % len(labels)]
                    else:
                        sec = base_sector
                        lbl = base_lbl
                    body: dict = {
                        "sector": sec,
                        "issuer": f"Issuer_{i % 7}",
                        "desk": desks[(i + step) % len(desks)],
                        "notional": None if (i == 3 and step == 0) else float(rng.choice([0, 25, 50, 100, 150, 200])),
                        "pnl": float(rng.choice([-30, -10, 0, 15, 40])),
                        "limit": float(rng.choice([0, 100, 200, 300])),
                    }
                    rtg = ratings[(i + step) % len(ratings)]
                    if rtg is not None:
                        body["rating"] = rtg
                    rec = {
                        "record_id": rid,
                        "as_of": d,
                        "kind": "position",
                        "title": f"Pos {rid}",
                        "body": body,
                        "label_id": lbl,
                    }
                    history_rows.append(rec)
                    await conn.execute(
                        """insert into record_history (record_id, as_of, kind, title, body, acg_all_of, acg_any_of, label_id)
                           values (%s, %s, 'position', %s, %s::jsonb, ARRAY['credit'], '{}', %s)""",
                        (rid, d, rec["title"], json.dumps(body), lbl),
                    )
                latest = history_rows[-1]
                current_rows.append(latest)
                await conn.execute(
                    """insert into record (record_id, kind, title, body, acg_all_of, acg_any_of, label_id, as_of)
                       values (%s, 'position', %s, %s::jsonb, ARRAY['credit'], '{}', %s, %s)""",
                    (rid, latest["title"], json.dumps(latest["body"]), latest["label_id"], latest["as_of"]),
                )

            modes = ["current", "as_of", "series_quarter", "series_month", "series_day", "compare_to"]
            filter_choices = [
                [],
                [{"field": "sector", "op": "eq", "value": "Transport"}],
                [{"field": "sector", "op": "in", "value": ["Transport", "Healthcare"]}],
                [{"field": "sector", "op": "neq", "value": "Energy"}],
                [{"field": "notional", "op": "gte", "value": 50}],
                [{"field": "notional", "op": "between", "value": [25, 150]}],
                [{"field": "rating", "op": "is_empty", "value": False}],
                [{"field": "rating", "op": "is_empty", "value": True}],
                [{"field": "issuer", "op": "contains", "value": "Issuer_1"}],
                [{"field": "sector", "op": "not_in", "value": ["Energy", "Utilities"]}],
            ]

            queries_checked = 0
            non_empty_checked = 0
            stripped_checked = 0
            having_dropped = 0
            for q_idx in range(120):
                mode = modes[q_idx % len(modes)]
                perm = sorted(rng.sample(labels, rng.randint(2, 4)))
                flts = list(rng.choice(filter_choices))
                grp = rng.choice([[], ["sector"], ["desk"], ["sector", "rating"]])
                measures = [
                    {"name": "tot_not", "op": "sum", "field": "notional"},
                    {"name": "avg_pnl", "op": "avg", "field": "pnl"},
                    {"name": "cnt", "op": "count"},
                ]
                extra_m = rng.choice([
                    {"name": "wavg_pnl", "op": "weighted_avg", "field": "pnl", "weight_field": "notional"},
                    {"name": "med_not", "op": "median", "field": "notional"},
                    {"name": "min_not", "op": "min", "field": "notional"},
                    {"name": "max_not", "op": "max", "field": "notional"},
                    {"name": "dist_iss", "op": "count_distinct", "field": "issuer"},
                ])
                measures.append(extra_m)
                raw: dict = {"kind": "position", "filters": flts, "group_by": grp, "measures": measures}
                if q_idx % 3 == 0:
                    raw["ratios"] = [{"name": "pnl_rate", "numerator": "avg_pnl", "denominator": "tot_not", "multiply_by": 100}]
                if q_idx % 4 == 0 and grp:
                    raw["share_of_total"] = ["tot_not"]
                if q_idx % 4 == 1:
                    raw["having"] = [rng.choice([
                        {"measure": "tot_not", "op": "gte", "value": 120},
                        {"measure": "cnt", "op": "gte", "value": 2},
                        {"measure": "avg_pnl", "op": "gt", "value": 0},
                    ])]
                if mode == "as_of":
                    raw["as_of"] = rng.choice(["2026-03-31", "2026-06-30", "2026-12-31"])
                elif mode == "series_quarter":
                    raw["series_by"] = "quarter"
                    if q_idx % 2 == 0:
                        raw["start_date"] = rng.choice(["2026-01-01", "2026-04-01", "2026-05-01"])
                elif mode == "series_month":
                    raw["series_by"] = "month"
                    raw["start_date"] = "2026-01-01"
                    raw["end_date"] = "2026-12-31"
                elif mode == "series_day":
                    raw["series_by"] = "day"
                elif mode == "compare_to":
                    if q_idx % 2 == 0:
                        raw["as_of"] = "2026-12-31"
                    raw["compare_to"] = rng.choice(["2025-12-31", "2026-06-30"])

                # Deterministic sort tie-broken by group dims / period so SQL and Python order agree on ties.
                primary_sort = "tot_not_change" if (mode == "compare_to" and q_idx % 3 == 1) else "tot_not"
                sorts = [{"field": primary_sort, "direction": rng.choice(["asc", "desc"])}]
                if raw.get("series_by"):
                    sorts.append({"field": "period", "direction": "asc"})
                for g in grp[: 4 - len(sorts)]:
                    sorts.append({"field": g, "direction": "asc"})
                raw["sort_by"] = sorts[:4]
                raw["limit"] = rng.choice([1, 2, 5, 50])

                spec = query_engine.parse_spec(raw)
                got = await query_engine.execute_query(conn, spec, perm)
                exp_rows, exp_labels = _ref_eval(current_rows, history_rows, spec, perm)

                assert got["contributing_labels"] == exp_labels, (q_idx, raw, perm, got["contributing_labels"], exp_labels)
                assert _rows_close(got["rows"], exp_rows), (q_idx, raw, perm, got["rows"], exp_rows)

                # Direct subset non-interference: stripping ALL labels outside contributing_labels must yield identical rows!
                stripped = await query_engine.execute_query(conn, spec, got["contributing_labels"])
                assert _rows_close(stripped["rows"], got["rows"]), (
                    "Non-interference violated", q_idx, raw, perm, got["contributing_labels"], got["rows"], stripped["rows"]
                )
                queries_checked += 1
                if got["rows"]:
                    non_empty_checked += 1
                if len(got["contributing_labels"]) < len(perm):
                    stripped_checked += 1
                if raw.get("having") and not got["rows"] and got["contributing_labels"]:
                    having_dropped += 1

            assert queries_checked == 120 and non_empty_checked > 50 and stripped_checked > 25 and having_dropped >= 3
        finally:
            await conn.rollback()



async def test_a19_a_cut_result_says_that_there_is_more(core, stack, shared_room, new_task):
    """A19: 1 of several issuers must never pass for all of them. A20: a number too large is a plain message."""
    ask = {
        "kind": "exposure",
        "measures": [{"name": "exp", "op": "sum", "field": "exposure"}],
        "group_by": ["issuer"],
    }
    whole = await _call(core, stack, new_task(shared_room, "ana"), ask)
    groups = len(_body(whole)["items"])
    assert groups > 1 and "there are more" not in _text(whole)
    exact = await _call(core, stack, new_task(shared_room, "ana"), {**ask, "limit": groups})
    assert len(_body(exact)["items"]) == groups and "there are more" not in _text(exact)
    cut = await _call(core, stack, new_task(shared_room, "ana"), {**ask, "limit": groups - 1})
    assert len(_body(cut)["items"]) == groups - 1
    assert f"Only the first {groups - 1} rows are shown; there are more" in _text(cut)

    from store1_mcp.query_engine import QueryError, parse_spec

    with pytest.raises(QueryError, match="too large"):
        parse_spec({**ask, "filters": [{"field": "exposure", "op": "gt", "value": 10**400}]})


_HISTORY = """insert into record_history (record_id, as_of, kind, title, body, label_id) values (%s, %s, 'position', %s, %s, %s)"""


@pytest.fixture
async def positions(stack):
    """A store holding no positions but the test's own, undone afterwards."""
    import psycopg
    from psycopg.rows import dict_row

    from tests.conftest import BASE, PREFIX

    async with await psycopg.AsyncConnection.connect(f"{BASE}/{PREFIX}_store1", row_factory=dict_row) as conn:
        try:
            await conn.execute("delete from record_history where kind = 'position'")
            await conn.execute("delete from record where kind = 'position'")
            yield conn
        finally:
            await conn.rollback()


async def _positions(conn, permitted, **extra):
    from store1_mcp import query_engine

    measures = extra.pop("measures", [{"name": "total", "op": "sum", "field": "notional"}])
    spec = query_engine.parse_spec({"kind": "position", "measures": measures, **extra})
    return await query_engine.execute_query(conn, spec, permitted)


async def test_an_old_open_figure_never_stands_in_for_a_newer_hidden_one(positions):
    """A record that moved behind a wall in September isn't in the totals from September on, as in the current table."""
    conn, room, wall = positions, 9101, 9102
    steps = [("falcon", "2026-06-30", 100, room), ("falcon", "2026-09-15", 500, wall)]
    steps += [("harbor", d, 50, room) for d in ("2026-06-30", "2026-09-30", "2026-12-31")]
    for rid, day, notional, label in steps:
        await conn.execute(_HISTORY, (rid, day, rid, json.dumps({"issuer": rid, "notional": notional}), label))

    assert (await _positions(conn, [room], as_of="2026-06-30"))["rows"][0]["total"] == 150
    assert (await _positions(conn, [room], as_of="2026-09-14"))["rows"][0]["total"] == 150  # still open the day before
    later = await _positions(conn, [room], as_of="2026-12-31")
    assert (later["rows"][0]["total"], later["contributing_labels"]) == (50, [room])
    assert (await _positions(conn, [room, wall], as_of="2026-12-31"))["rows"][0]["total"] == 550

    moved = (await _positions(conn, [room], as_of="2026-12-31", compare_to="2026-06-30"))["rows"][0]
    assert (moved["total"], moved["total_prior"], moved["total_change"]) == (50, 150, -100)

    async def series(grain, **extra):
        return {r["period"]: r["total"] for r in (await _positions(conn, [room], series_by=grain, **extra))["rows"]}

    assert await series("quarter") == {"2026-04-01": 150, "2026-07-01": 50, "2026-10-01": 50}
    # A series that ends before the move doesn't say that something changed afterwards.
    assert await series("quarter", end_date="2026-09-14") == {"2026-04-01": 150}

    # Moved back into the open: it counts again from that day. Taken out of the history: the older one runs on.
    await conn.execute(_HISTORY, ("falcon", "2026-12-01", "falcon", json.dumps({"notional": 70}), room))
    assert (await _positions(conn, [room], as_of="2026-12-31"))["rows"][0]["total"] == 120
    await conn.execute("delete from record_history where record_id = 'falcon' and as_of > '2026-06-30'")
    assert (await _positions(conn, [room], as_of="2026-12-31"))["rows"][0]["total"] == 150


async def test_a_series_lists_the_periods_in_which_nothing_new_was_booked(positions):
    """A quiet month still has figures: those as_of gives for its last day. Neighbouring rows are consecutive periods."""
    import calendar
    import datetime as dt

    conn, room, wall = positions, 9101, 9102
    steps = [("a", "2026-03-31", 100, room), ("a", "2026-06-30", 120, room), ("a", "2026-10-31", 150, room)]
    steps += [("b", "2026-03-31", 200, room), ("c", "2026-03-31", 300, room), ("c", "2026-09-30", 50, wall)]
    for rid, day, notional, label in steps:
        await conn.execute(_HISTORY, (rid, day, rid, json.dumps({"issuer": rid, "notional": notional}), label))

    async def series(grain, permitted=(room,), **extra):
        res = await _positions(conn, list(permitted), series_by=grain, **extra)
        return {r["period"]: r["total"] for r in res["rows"]}

    months = {"2026-04-01": 600, "2026-05-01": 600, "2026-06-01": 620, "2026-07-01": 620, "2026-08-01": 620}
    months |= {"2026-09-01": 320, "2026-10-01": 350}
    # Nothing before the first snapshot and nothing after the last one the room can see.
    assert await series("month") == {"2026-03-01": 600, **months}
    assert await series("month", start_date="2026-01-01", end_date="2026-12-15") == {"2026-03-01": 600, **months}
    assert await series("month", start_date="2026-04-10", end_date="2026-10-31") == months
    assert await series("quarter") == {"2026-01-01": 600, "2026-04-01": 620, "2026-07-01": 320, "2026-10-01": 350}
    for period, total in months.items():
        first = dt.date.fromisoformat(period)
        last = first.replace(day=calendar.monthrange(first.year, first.month)[1]).isoformat()
        assert (await _positions(conn, [room], as_of=last))["rows"][0]["total"] == total

    # The last snapshot is hidden: the series stops where it would without it, and says nothing of it.
    await conn.execute(_HISTORY, ("d", "2026-11-30", "d", json.dumps({"notional": 1}), wall))
    hidden = await _positions(conn, [room], series_by="month")
    assert [r["period"] for r in hidden["rows"]] == ["2026-03-01", *months]
    assert hidden["contributing_labels"] == [room]
    assert "Periods after the latest new snapshot, or still to come without one, are not listed" in hidden["plain_query"]

    # A record that no longer matches the filter leaves no row behind; the periods it did match all have one.
    only_c = {"filters": [{"field": "issuer", "op": "eq", "value": "c"}]}
    assert await series("month", **only_c) == {"2026-03-01": 300}
    assert await series("month", (room, wall), **only_c) == {
        "2026-03-01": 300, "2026-04-01": 300, "2026-05-01": 300, "2026-06-01": 300, "2026-07-01": 300, "2026-08-01": 300, "2026-09-01": 50,
    }  # fmt: skip

    cut = await _positions(conn, [room], series_by="month", limit=7)
    assert len(cut["rows"]) == 7 and "Only the first 7 rows are shown; there are more" in cut["plain_query"]
    assert "there are more" not in (await _positions(conn, [room], series_by="month", limit=8))["plain_query"]


async def test_a_series_does_not_fill_in_periods_that_are_still_to_come(positions):
    import datetime as dt

    conn, room = positions, 9101
    today = dt.date.today()
    days = [today - dt.timedelta(days=3), today + dt.timedelta(days=5)]
    for day in days:
        await conn.execute(_HISTORY, ("a", day, "a", json.dumps({"notional": 10}), room))
    rows = (await _positions(conn, [room], series_by="day"))["rows"]
    assert [r["period"] for r in rows] == [str(days[0] + dt.timedelta(days=n)) for n in range(4)] + [str(days[1])]


async def test_the_date_a_snapshot_was_replaced_is_kept_for_any_order_and_filled_in_for_old_rows(positions):
    from importlib import resources

    conn = positions

    async def dates():
        rows = await (await conn.execute("select as_of, superseded_on from record_history where record_id = 'x' order by 1")).fetchall()
        return [(str(r["as_of"]), r["superseded_on"] and str(r["superseded_on"])) for r in rows]

    # As the loader, which row-level security applies to.
    await conn.execute("set local role conclave_ingest")
    for day in ("2026-03-01", "2026-01-01", "2026-02-01"):
        await conn.execute(_HISTORY, ("x", day, "x", "{}", 1))
    linked = [("2026-01-01", "2026-02-01"), ("2026-02-01", "2026-03-01"), ("2026-03-01", None)]
    assert await dates() == linked
    await conn.execute("update record_history set as_of = '2026-04-01' where record_id = 'x' and as_of = '2026-02-01'")
    assert await dates() == [("2026-01-01", "2026-03-01"), ("2026-03-01", "2026-04-01"), ("2026-04-01", None)]
    await conn.execute("update record_history set as_of = '2026-02-01' where record_id = 'x' and as_of = '2026-04-01'")
    await conn.execute("reset role")

    await conn.execute("update record_history set superseded_on = null")
    migration = resources.files("store1_mcp").joinpath("migrations/0007_history_superseded_on.sql").read_text()
    await conn.execute(migration)
    assert await dates() == linked
    forced = await (await conn.execute("select relforcerowsecurity from pg_class where relname = 'record_history'")).fetchone()
    assert forced["relforcerowsecurity"] is True


async def test_a_figure_written_as_text_counts_and_one_that_is_no_number_is_named(positions):
    conn, room = positions, 9101
    figures = {"a": 100, "b": "250.5", "c": " 1e2 ", "d": "n/a", "e": "1,200", "f": None, "g": "9" * 400}
    for rid, notional in figures.items():
        body = json.dumps({"issuer": rid, "notional": notional, "pnl": 1})
        await conn.execute(
            "insert into record (record_id, kind, title, body, label_id) values (%s, 'position', %s, %s, %s)", (rid, rid, body, room)
        )
        await conn.execute(_HISTORY, (rid, "2026-06-30", rid, body, room))
    for extra in ({}, {"as_of": "2026-12-31"}, {"series_by": "quarter"}, {"compare_to": "2026-06-30"}):
        res = await _positions(conn, [room], **extra)
        assert res["rows"][0]["total"] == 450.5
        assert "Not in the figures: 4 of 7 matching records have no usable notional figure." in res["plain_query"]
        assert res["evidence"]["missing"] == {"notional": 4}
    big = await _positions(conn, [room], filters=[{"field": "notional", "op": "gte", "value": 200}])
    assert big["rows"][0]["total"] == 250.5 and "Not in the figures" not in big["plain_query"]
    assert "Not in" not in (await _positions(conn, [room], measures=[{"name": "p", "op": "sum", "field": "pnl"}]))["plain_query"]
    assert "Not in" not in (await _positions(conn, [9999]))["plain_query"]  # nothing about records the room can't see


async def test_the_simple_sum_says_how_many_figures_it_left_out(core, stack, shared_room, new_task):
    import psycopg

    from tests.conftest import BASE, PREFIX
    from tests.test_data_plane import body as items
    from tests.test_data_plane import call

    with psycopg.connect(f"{BASE}/{PREFIX}_store1", autocommit=True) as admin:
        label = admin.execute("select label_id from record where kind = 'exposure' limit 1").fetchone()[0]
        try:
            for rid, value in (("txt-1", "250"), ("txt-2", "n/a")):
                admin.execute(
                    "insert into record (record_id, kind, title, body, label_id) values (%s, 'exposure', %s, %s, %s)",
                    (rid, rid, json.dumps({"issuer": "Text Co", "exposure": value}), label),
                )
            res = await call(core, stack, new_task(shared_room, "ana"), "store1.aggregate",
                             {"kind": "exposure", "sum_field": "exposure", "group_by": "issuer"})  # fmt: skip
        finally:
            admin.execute("delete from record where record_id like 'txt-%'")
    groups = {g["group"]: g for g in items(res)["items"]}
    assert (groups["Text Co"]["total"], groups["Text Co"]["count"], groups["Text Co"]["missing"]) == (250, 2, 1)
    assert all("missing" not in g for name, g in groups.items() if name != "Text Co")


async def test_columns_say_which_figures_are_fractions(core, stack, shared_room, new_task):
    """A share or % change of 0.95 is 95%. A ratio may be a share, a price or a multiple, so it only says it is a ratio."""
    task = new_task(shared_room, "ana")
    res = await _call(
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
                {"name": "n", "op": "count"},
            ],
            "ratios": [
                {"name": "util", "numerator": "exp", "denominator": "lim"},
                {"name": "util_x100", "numerator": "exp", "denominator": "lim", "multiply_by": 100},
                {"name": "util_bps", "numerator": "exp", "denominator": "lim", "multiply_by": 10000},
                {"name": "avg_size", "numerator": "exp", "denominator": "n"},
            ],
            "share_of_total": ["exp"],
        },
    )
    assert not res.is_error, _text(res)
    ref = re.search(r"Ref:\s*(query:exposure:[0-9a-f]+)", _body(res)["summary"]).group(1)
    cite = core.get(
        f"{stack['session'].url}/v1/citations",
        params={"server": "store1", "object_ref": ref, "task_id": task, "viewer": "ana"},
    )
    units: dict[str, set[str]] = {}
    for col in cite.json()["evidence"]["columns"]:
        units.setdefault(col.get("unit", ""), set()).add(col["key"])
    names = ("exp", "lim", "n", "util", "util_x100", "util_bps", "avg_size")
    assert units["fraction"] == {"exp_share", *(f"{n}_pct_change" for n in names)}
    assert units["ratio"] == {f"{r}{x}" for r in ("util", "avg_size") for x in ("", "_prior", "_change")}
    assert units["percent"] == {"util_x100", "util_x100_prior", "util_x100_change"}
