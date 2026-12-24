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
