from __future__ import annotations

import json

import pytest

from tests.store1.helpers import _body, _call, _text


async def test_query_rejects_injection_and_invalid_specs(core, stack, shared_room, new_task):
    task = new_task(shared_room, "ana")
    bad_specs = [
        {"kind": "exposure; drop table record", "measures": [{"name": "n", "op": "count"}]},
        {"kind": "exposure", "group_by": ["issuer; select 1"], "measures": [{"name": "n", "op": "count"}]},
        {"kind": "exposure", "measures": [{"name": "bad name", "op": "count"}]},
        {
            "kind": "exposure",
            "filters": [{"field": "exposure", "op": "contains", "value": "10"}],
            "measures": [{"name": "n", "op": "count"}],
        },
        {
            "kind": "exposure",
            "filters": [{"field": "issuer", "op": "eq", "value": "bad\x00nul"}],
            "measures": [{"name": "n", "op": "count"}],
        },
        {
            "kind": "exposure",
            "series_by": "month",
            "compare_to": "2026-06-30",
            "measures": [{"name": "n", "op": "count"}],
        },
        {
            "kind": "exposure",
            "measures": [{"name": "s", "op": "sum", "field": "exposure"}],
            "ratios": [{"name": "r", "numerator": "s", "denominator": "missing"}],
        },
    ]
    for spec in bad_specs:
        r = await _call(core, stack, task, spec)
        assert r.is_error, f"should have rejected {spec}"


async def test_execute_query_does_not_drop_labels_on_concurrent_commit(core, stack):
    """REPEATABLE READ in labeled_tx prevents TOCTOU label loss when a labeled row commits mid-query."""
    import uuid

    import psycopg
    from conclave_mcp_kit.stores import labeled_tx
    from store1_mcp.query.parsing import parse_spec
    from store1_mcp.query.running import execute_query
    from store1_mcp.settings import store_url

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
            (
                r1_id,
                json.dumps({"issuer": "BaseCo", "sector": tag, "exposure": 100.0, "limit": 200.0}),
                lbl_credit,
            ),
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
                                json.dumps(
                                    {"issuer": "SecretCo", "sector": tag, "exposure": 500.0, "limit": 500.0}
                                ),
                                lbl_secret,
                            ),
                        )
                return cur

        async with labeled_tx(
            store_url(), [lbl_credit, lbl_secret], application_name="snapshot-test"
        ) as conn:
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
    assert (
        meridian["util_prior"] is None
        and meridian["util_pct_change"] is None
        and meridian["util_change"] is None
    )
    assert meridian["avg_exp_prior"] is None and meridian["avg_exp_change"] is None
    assert meridian["exp_change"] == meridian["exp"] == 400_000_000

    import os
    import uuid

    import psycopg
    from conclave_mcp_kit.stores import labeled_tx
    from store1_mcp.query.running import execute_query
    from store1_mcp.query.specs import QuerySpec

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
                (
                    exited_id,
                    json.dumps({"issuer": "Exited Co", "sector": gone_sector, "exposure": 400}),
                    credit_lid,
                ),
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

    import psycopg
    from store1_mcp.tools import querying

    async def _timeout(*_a, **_kw):
        raise psycopg.errors.QueryCanceled("canceling statement due to statement timeout")

    monkeypatch.setattr(querying, "execute_query", _timeout)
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
                (rec_id, f'=HYPERLINK("http://evil/{tag}")', json.dumps(body), credit_lid),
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
