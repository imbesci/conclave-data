from __future__ import annotations

import json
import re

import pytest

from tests.store1.helpers import _body, _call, _text


async def test_a_cut_result_says_that_there_is_more(core, stack, shared_room, new_task):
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

    from store1_mcp.query.errors import QueryError
    from store1_mcp.query.parsing import parse_spec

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
    from store1_mcp.query import parsing, running

    measures = extra.pop("measures", [{"name": "total", "op": "sum", "field": "notional"}])
    spec = parsing.parse_spec({"kind": "position", "measures": measures, **extra})
    return await running.execute_query(conn, spec, permitted)


async def test_an_old_open_figure_never_stands_in_for_a_newer_hidden_one(positions):
    """A record that moved behind a wall in September isn't in the totals from September on, as in the current table."""
    conn, room, wall = positions, 9101, 9102
    steps = [("falcon", "2026-06-30", 100, room), ("falcon", "2026-09-15", 500, wall)]
    steps += [("harbor", d, 50, room) for d in ("2026-06-30", "2026-09-30", "2026-12-31")]
    for rid, day, notional, label in steps:
        await conn.execute(
            _HISTORY, (rid, day, rid, json.dumps({"issuer": rid, "notional": notional}), label)
        )

    assert (await _positions(conn, [room], as_of="2026-06-30"))["rows"][0]["total"] == 150
    assert (await _positions(conn, [room], as_of="2026-09-14"))["rows"][0]["total"] == 150
    later = await _positions(conn, [room], as_of="2026-12-31")
    assert (later["rows"][0]["total"], later["contributing_labels"]) == (50, [room])
    assert (await _positions(conn, [room, wall], as_of="2026-12-31"))["rows"][0]["total"] == 550

    moved = (await _positions(conn, [room], as_of="2026-12-31", compare_to="2026-06-30"))["rows"][0]
    assert (moved["total"], moved["total_prior"], moved["total_change"]) == (50, 150, -100)

    async def series(grain, **extra):
        return {
            r["period"]: r["total"]
            for r in (await _positions(conn, [room], series_by=grain, **extra))["rows"]
        }

    assert await series("quarter") == {"2026-04-01": 150, "2026-07-01": 50, "2026-10-01": 50}
    assert await series("quarter", end_date="2026-09-14") == {"2026-04-01": 150}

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
        await conn.execute(
            _HISTORY, (rid, day, rid, json.dumps({"issuer": rid, "notional": notional}), label)
        )

    async def series(grain, permitted=(room,), **extra):
        res = await _positions(conn, list(permitted), series_by=grain, **extra)
        return {r["period"]: r["total"] for r in res["rows"]}

    months = {"2026-04-01": 600, "2026-05-01": 600, "2026-06-01": 620, "2026-07-01": 620, "2026-08-01": 620}
    months |= {"2026-09-01": 320, "2026-10-01": 350}
    assert await series("month") == {"2026-03-01": 600, **months}
    assert await series("month", start_date="2026-01-01", end_date="2026-12-15") == {
        "2026-03-01": 600,
        **months,
    }
    assert await series("month", start_date="2026-04-10", end_date="2026-10-31") == months
    assert await series("quarter") == {
        "2026-01-01": 600,
        "2026-04-01": 620,
        "2026-07-01": 320,
        "2026-10-01": 350,
    }
    for period, total in months.items():
        first = dt.date.fromisoformat(period)
        last = first.replace(day=calendar.monthrange(first.year, first.month)[1]).isoformat()
        assert (await _positions(conn, [room], as_of=last))["rows"][0]["total"] == total

    await conn.execute(_HISTORY, ("d", "2026-11-30", "d", json.dumps({"notional": 1}), wall))
    hidden = await _positions(conn, [room], series_by="month")
    assert [r["period"] for r in hidden["rows"]] == ["2026-03-01", *months]
    assert hidden["contributing_labels"] == [room]
    assert (
        "Periods after the latest new snapshot, or still to come without one, are not listed"
        in hidden["plain_query"]
    )

    only_c = {"filters": [{"field": "issuer", "op": "eq", "value": "c"}]}
    assert await series("month", **only_c) == {"2026-03-01": 300}
    assert await series("month", (room, wall), **only_c) == {
        "2026-03-01": 300,
        "2026-04-01": 300,
        "2026-05-01": 300,
        "2026-06-01": 300,
        "2026-07-01": 300,
        "2026-08-01": 300,
        "2026-09-01": 50,
    }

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
    assert [r["period"] for r in rows] == [str(days[0] + dt.timedelta(days=n)) for n in range(4)] + [
        str(days[1])
    ]


async def test_the_date_a_snapshot_was_replaced_is_kept_for_any_order_and_filled_in_for_old_rows(positions):
    from importlib import resources

    conn = positions

    async def dates():
        rows = await (
            await conn.execute(
                "select as_of, superseded_on from record_history where record_id = 'x' order by 1"
            )
        ).fetchall()
        return [(str(r["as_of"]), r["superseded_on"] and str(r["superseded_on"])) for r in rows]

    await conn.execute("set local role conclave_ingest")
    for day in ("2026-03-01", "2026-01-01", "2026-02-01"):
        await conn.execute(_HISTORY, ("x", day, "x", "{}", 1))
    linked = [("2026-01-01", "2026-02-01"), ("2026-02-01", "2026-03-01"), ("2026-03-01", None)]
    assert await dates() == linked
    await conn.execute(
        "update record_history set as_of = '2026-04-01' where record_id = 'x' and as_of = '2026-02-01'"
    )
    assert await dates() == [("2026-01-01", "2026-03-01"), ("2026-03-01", "2026-04-01"), ("2026-04-01", None)]
    await conn.execute(
        "update record_history set as_of = '2026-02-01' where record_id = 'x' and as_of = '2026-04-01'"
    )
    await conn.execute("reset role")

    await conn.execute("update record_history set superseded_on = null")
    migration = (
        resources.files("store1_mcp").joinpath("migrations/0007_history_superseded_on.sql").read_text()
    )
    await conn.execute(migration)
    assert await dates() == linked
    forced = await (
        await conn.execute("select relforcerowsecurity from pg_class where relname = 'record_history'")
    ).fetchone()
    assert forced["relforcerowsecurity"] is True


async def test_a_figure_written_as_text_counts_and_one_that_is_no_number_is_named(positions):
    conn, room = positions, 9101
    figures = {"a": 100, "b": "250.5", "c": " 1e2 ", "d": "n/a", "e": "1,200", "f": None, "g": "9" * 400}
    for rid, notional in figures.items():
        body = json.dumps({"issuer": rid, "notional": notional, "pnl": 1})
        await conn.execute(
            "insert into record (record_id, kind, title, body, label_id) values (%s, 'position', %s, %s, %s)",
            (rid, rid, body, room),
        )
        await conn.execute(_HISTORY, (rid, "2026-06-30", rid, body, room))
    for extra in ({}, {"as_of": "2026-12-31"}, {"series_by": "quarter"}, {"compare_to": "2026-06-30"}):
        res = await _positions(conn, [room], **extra)
        assert res["rows"][0]["total"] == 450.5
        assert (
            "Not in the figures: 4 of 7 matching records have no usable notional figure."
            in res["plain_query"]
        )
        assert res["evidence"]["missing"] == {"notional": 4}
    big = await _positions(conn, [room], filters=[{"field": "notional", "op": "gte", "value": 200}])
    assert big["rows"][0]["total"] == 250.5 and "Not in the figures" not in big["plain_query"]
    assert (
        "Not in"
        not in (await _positions(conn, [room], measures=[{"name": "p", "op": "sum", "field": "pnl"}]))[
            "plain_query"
        ]
    )
    assert "Not in" not in (await _positions(conn, [9999]))["plain_query"]


async def test_the_simple_sum_says_how_many_figures_it_left_out(core, stack, shared_room, new_task):
    import psycopg

    from tests.access.data_plane.helpers import body as items
    from tests.access.data_plane.helpers import call
    from tests.conftest import BASE, PREFIX

    with psycopg.connect(f"{BASE}/{PREFIX}_store1", autocommit=True) as admin:
        label = admin.execute("select label_id from record where kind = 'exposure' limit 1").fetchone()[0]
        try:
            for rid, value in (("txt-1", "250"), ("txt-2", "n/a")):
                admin.execute(
                    "insert into record (record_id, kind, title, body, label_id) values (%s, 'exposure', %s, %s, %s)",
                    (rid, rid, json.dumps({"issuer": "Text Co", "exposure": value}), label),
                )
            res = await call(
                core,
                stack,
                new_task(shared_room, "ana"),
                "store1.aggregate",
                {"kind": "exposure", "sum_field": "exposure", "group_by": "issuer"},
            )
        finally:
            admin.execute("delete from record where record_id like 'txt-%'")
    groups = {g["group"]: g for g in items(res)["items"]}
    assert (groups["Text Co"]["total"], groups["Text Co"]["count"], groups["Text Co"]["missing"]) == (
        250,
        2,
        1,
    )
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
