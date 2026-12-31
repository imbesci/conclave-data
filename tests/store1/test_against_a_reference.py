from __future__ import annotations

import json
import math

import pytest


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
    from store1_mcp.query import fields, parsing, running, specs, where_sql

    from tests.conftest import BASE, PREFIX

    def _field_val(rec: dict, field: str):
        if field in ("record_id", "title", "as_of"):
            return rec[field]
        v = rec["body"].get(field)
        fs = fields.CATALOG[field]
        if fs.kind == "number":
            return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else None
        if fs.kind == "text":
            return None if v is None else str(v)
        return v

    def _match_filter(rec: dict, flt: specs.FilterSpec) -> bool:
        fs = fields.CATALOG[flt.field]
        val = _field_val(rec, flt.field)
        op = flt.op
        if op == "is_empty":
            empty = (val is None or val == "") if fs.kind == "text" else (val is None)
            return empty if flt.value else not empty
        if op == "contains":
            return isinstance(val, str) and str(flt.value).lower() in val.lower()
        if op == "in":
            vals = [where_sql._parse_typed(fs, x, flt.field) for x in flt.value]
            return val is not None and val in vals
        if op == "not_in":
            vals = [where_sql._parse_typed(fs, x, flt.field) for x in flt.value]
            return val is None or val not in vals
        if op == "between":
            lo = where_sql._parse_typed(fs, flt.value[0], flt.field)
            hi = where_sql._parse_typed(fs, flt.value[1], flt.field)
            return val is not None and lo <= val <= hi
        if op in ("gt", "gte", "lt", "lte"):
            target = where_sql._parse_typed(fs, flt.value, flt.field)
            if val is None:
                return False
            return {"gt": val > target, "gte": val >= target, "lt": val < target, "lte": val <= target}[op]
        target = where_sql._parse_typed(fs, flt.value, flt.field)
        if op == "eq":
            return val is not None and val == target
        return val != target

    def _matches(rec: dict, spec: specs.QuerySpec) -> bool:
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

    def _agg_rows(base: list[dict], spec: specs.QuerySpec, include_period: bool) -> list[dict]:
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
                    row[m.name] = (
                        len(items)
                        if not m.field
                        else sum(1 for x in items if _field_val(x, m.field) is not None)
                    )
                elif m.op == "count_distinct":
                    row[m.name] = len(
                        {_field_val(x, m.field) for x in items if _field_val(x, m.field) is not None}
                    )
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
                row[rt.name] = (
                    ((nv / dv) * rt.multiply_by) if (nv is not None and dv not in (None, 0)) else None
                )
            grouped.append(row)
        for sm in spec.share_of_total:
            if include_period:
                totals: dict = {}
                for row in grouped:
                    if row[sm] is not None:
                        totals[row["period"]] = totals.get(row["period"], 0.0) + row[sm]
                for row in grouped:
                    tot = totals.get(row["period"])
                    row[f"{sm}_share"] = (
                        (row[sm] / tot) if (row[sm] is not None and tot not in (None, 0)) else None
                    )
            else:
                tot = sum(row[sm] for row in grouped if row[sm] is not None)
                for row in grouped:
                    row[f"{sm}_share"] = (row[sm] / tot) if (row[sm] is not None and tot != 0) else None
        return grouped

    def _pass_having(row: dict, spec: specs.QuerySpec) -> bool:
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

    def _sort_rows(rows: list[dict], spec: specs.QuerySpec, include_period: bool) -> list[dict]:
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

    def _eval_side(
        current: list[dict],
        history: list[dict],
        spec: specs.QuerySpec,
        permitted: set[int],
        target_as_of: str | None,
    ):
        if target_as_of is None:
            base = [
                r
                for r in current
                if r["kind"] == spec.kind and r["label_id"] in permitted and _matches(r, spec)
            ]
            return base, {r["label_id"] for r in base}
        cutoff = dt.date.fromisoformat(target_as_of)
        visible = [
            r
            for r in history
            if r["kind"] == spec.kind and r["label_id"] in permitted and r["as_of"] <= cutoff
        ]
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

    def _ref_eval(
        current: list[dict], history: list[dict], spec: specs.QuerySpec, permitted: list[int]
    ) -> tuple[list[dict], list[int]]:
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
                        row[f"{col}_pct_change"] = (
                            ((cv - pv) / abs(pv)) if (cv is not None and pv not in (None, 0)) else None
                        )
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
                r
                for r in history
                if r["kind"] == spec.kind and r["label_id"] in perm and (end_d is None or r["as_of"] <= end_d)
            ]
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
                k: (p_end, r)
                for k, (p_end, r) in p_latest.items()
                if not _replaced_by(history, r, min(p_end, end_d) if end_d else p_end)
            }
            driven: dict[dt.date, dt.date] = {}
            for (p_start, _rid), (p_end, rec) in p_latest.items():
                if _matches(rec, spec):
                    driven[p_start] = p_end
            periods: dict[dt.date, dt.date] = {}
            day = min(driven, default=dt.date.max)
            while driven and day <= max(driven):
                p_start, p_end = _period_bounds(day, grain)
                if (start_d is None or p_end >= start_d) and (
                    p_start in driven or p_start <= dt.date.today()
                ):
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
                if (
                    p_start not in periods
                    and (p_start, rid) in p_first_match
                    and p_first_match[(p_start, rid)] < rec["as_of"]
                ):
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
            for i in range(16):
                rid = f"gen_pos_{i:02d}"
                if i == 15:
                    rec_dates = [dt.date(2027, 9, 30)]
                elif i == 14:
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
                        "notional": None
                        if (i == 3 and step == 0)
                        else float(rng.choice([0, 25, 50, 100, 150, 200])),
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
                extra_m = rng.choice(
                    [
                        {
                            "name": "wavg_pnl",
                            "op": "weighted_avg",
                            "field": "pnl",
                            "weight_field": "notional",
                        },
                        {"name": "med_not", "op": "median", "field": "notional"},
                        {"name": "min_not", "op": "min", "field": "notional"},
                        {"name": "max_not", "op": "max", "field": "notional"},
                        {"name": "dist_iss", "op": "count_distinct", "field": "issuer"},
                    ]
                )
                measures.append(extra_m)
                raw: dict = {"kind": "position", "filters": flts, "group_by": grp, "measures": measures}
                if q_idx % 3 == 0:
                    raw["ratios"] = [
                        {
                            "name": "pnl_rate",
                            "numerator": "avg_pnl",
                            "denominator": "tot_not",
                            "multiply_by": 100,
                        }
                    ]
                if q_idx % 4 == 0 and grp:
                    raw["share_of_total"] = ["tot_not"]
                if q_idx % 4 == 1:
                    raw["having"] = [
                        rng.choice(
                            [
                                {"measure": "tot_not", "op": "gte", "value": 120},
                                {"measure": "cnt", "op": "gte", "value": 2},
                                {"measure": "avg_pnl", "op": "gt", "value": 0},
                            ]
                        )
                    ]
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

                primary_sort = "tot_not_change" if (mode == "compare_to" and q_idx % 3 == 1) else "tot_not"
                sorts = [{"field": primary_sort, "direction": rng.choice(["asc", "desc"])}]
                if raw.get("series_by"):
                    sorts.append({"field": "period", "direction": "asc"})
                for g in grp[: 4 - len(sorts)]:
                    sorts.append({"field": g, "direction": "asc"})
                raw["sort_by"] = sorts[:4]
                raw["limit"] = rng.choice([1, 2, 5, 50])

                spec = parsing.parse_spec(raw)
                got = await running.execute_query(conn, spec, perm)
                exp_rows, exp_labels = _ref_eval(current_rows, history_rows, spec, perm)

                assert got["contributing_labels"] == exp_labels, (
                    q_idx,
                    raw,
                    perm,
                    got["contributing_labels"],
                    exp_labels,
                )
                assert _rows_close(got["rows"], exp_rows), (q_idx, raw, perm, got["rows"], exp_rows)

                stripped = await running.execute_query(conn, spec, got["contributing_labels"])
                assert _rows_close(stripped["rows"], got["rows"]), (
                    "Non-interference violated",
                    q_idx,
                    raw,
                    perm,
                    got["contributing_labels"],
                    got["rows"],
                    stripped["rows"],
                )
                queries_checked += 1
                if got["rows"]:
                    non_empty_checked += 1
                if len(got["contributing_labels"]) < len(perm):
                    stripped_checked += 1
                if raw.get("having") and not got["rows"] and got["contributing_labels"]:
                    having_dropped += 1

            assert (
                queries_checked == 120
                and non_empty_checked > 50
                and stripped_checked > 25
                and having_dropped >= 3
            )
        finally:
            await conn.rollback()
