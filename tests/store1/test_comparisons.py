from __future__ import annotations

import pytest


@pytest.mark.asyncio
async def test_series_by_excludes_filtered_out_records_from_periods_and_labels(stack):
    """W-4: Filtered-out records must never fabricate phantom periods in series_by or leak via omitted taint,
    while any snapshot that supersedes an earlier matching snapshot must bring its label into contributing_labels."""
    import psycopg
    from psycopg.rows import dict_row
    from store1_mcp.query import parsing, running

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
            spec = parsing.parse_spec(
                {
                    "kind": "exposure",
                    "filters": [{"field": "sector", "op": "eq", "value": "Transport"}],
                    "measures": [{"op": "sum", "field": "exposure", "name": "total_exp"}],
                    "series_by": "quarter",
                }
            )
            res_with = await running.execute_query(conn, spec, all_labels)
            res_without = await running.execute_query(
                conn, spec, [lbl for lbl in all_labels if lbl != other_label]
            )
            assert [r["period"] for r in res_with["rows"]] == [r["period"] for r in res_without["rows"]]
            assert "2027-07-01" not in [r["period"] for r in res_with["rows"]]
            assert other_label not in res_with["contributing_labels"]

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
            asof_spec = parsing.parse_spec(
                {
                    "kind": "exposure",
                    "filters": [{"field": "sector", "op": "eq", "value": "Transport"}],
                    "measures": [{"op": "sum", "field": "exposure", "name": "total_exp"}],
                    "as_of": "2026-06-30",
                }
            )
            asof_res = await running.execute_query(conn, asof_spec, all_labels)
            assert other_label in asof_res["contributing_labels"]
            series_res = await running.execute_query(conn, spec, all_labels)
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
    from store1_mcp.query import parsing, running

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
            spec = parsing.parse_spec(
                {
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
                }
            )
            res = await running.execute_query(conn, spec, [lbl])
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
