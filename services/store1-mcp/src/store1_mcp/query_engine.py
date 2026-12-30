"""Parameterised analytical query engine for Store 1 (the structured warehouse).

Supports typed filters, multiple measures (sum, avg, weighted_avg, min, max, count, count_distinct, median),
ratios of aggregated totals, share of total, HAVING conditions, sorting, row limits, statement timeout,
point-in-time `as_of`, period-end time series (`day`, `month`, `quarter`), and period-over-period comparisons
(`compare_to`).

Security & governance invariants:
* Every column, table, operator, and aggregate function comes strictly from static catalog allow-lists;
  user-supplied values are always passed as psycopg query parameters.
* Row-level label filtering (`label_id = ANY(permitted)`, reinforced by Postgres forced RLS on both `record`
  and `record_history`) is applied FIRST on every row before point-in-time deduplication, user filters,
  grouping, ratios, share-of-total, HAVING, or LIMIT.
* Contributing label IDs are unioned across EVERY visible row that entered the aggregation (before HAVING
  and LIMIT, and across both dates for `compare_to`), so rankings, shares, ratios, and empty HAVING results
  never drop taint.
* A snapshot counts only for the dates it was the record's state. `record_history.superseded_on` holds the date of the
  record's next snapshot whatever its label, so a record that moved behind a wall drops out from that date, exactly
  as it does when the current table is read, and an older open figure never stands in for a newer hidden one.
* Records without a usable number in a measured field are counted and named in the answer, never dropped in silence.
* Hidden rows never enter the query, cannot trigger type casts or divide-by-zero errors, and cannot be
  inferred by comparing filtered totals.

Production history note:
  In a real institutional warehouse (Snowflake, BigQuery, Postgres), historical queries read EOD snapshot
  tables partitioned by `as_of` or SCD Type-2 (`valid_from`, `valid_to`) tables carrying each snapshot's
  entitlement label, with live label checks applied at query time.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import re
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, Field, ValidationError

ALLOWED_KINDS = frozenset({"exposure", "position", "deal", "memo", "note"})
FILTER_OPS = ("eq", "neq", "in", "not_in", "between", "gt", "gte", "lt", "lte", "contains", "is_empty")
MEASURE_OPS = ("sum", "avg", "weighted_avg", "min", "max", "count", "count_distinct", "median")
HAVING_OPS = ("eq", "neq", "gt", "gte", "lt", "lte", "between")
SERIES_GRAINS = ("day", "month", "quarter")

MAX_FILTERS = 20
MAX_GROUPS = 4
MAX_MEASURES = 12
MAX_RATIOS = 8
MAX_SHARES = 6
MAX_HAVING = 10
MAX_SORTS = 4
MAX_IN_VALUES = 50
MAX_LIMIT = 200
STATEMENT_TIMEOUT_MS = 5_000

_IDENT_RE = re.compile(r"^[a-z][a-z0-9_]{0,39}$")


@dataclass(frozen=True)
class FieldSpec:
    name: str
    kind: Literal["text", "number", "date"]
    sql_expr: str
    label: str
    groupable: bool = True


# Loaders sometimes write a figure as text ("250000000"). Plain numbers in text count; anything else ("n/a", "1,200",
# "$5m") is no usable number. The lengths are bounded so a value can't grow past what a float holds.
_NUMBER_TEXT = r"^ *[+-]?[0-9]{1,40}(\.[0-9]{1,40})?([eE][+-]?[0-9]{1,2})? *$"


def num_json(key: str) -> str:
    """SQL for a figure in ``body``: its number, or null when it is missing or not a number. ``key`` is allow-listed."""
    return (
        f"(case jsonb_typeof(body->'{key}') when 'number' then (body->>'{key}')::numeric "
        f"when 'string' then case when body->>'{key}' ~ '{_NUMBER_TEXT}' then (body->>'{key}')::numeric end end)"
    )


CATALOG: dict[str, FieldSpec] = {
    "record_id": FieldSpec("record_id", "text", "record_id", "Record ID"),
    "title": FieldSpec("title", "text", "title", "Title"),
    "issuer": FieldSpec("issuer", "text", "body->>'issuer'", "Issuer"),
    "book": FieldSpec("book", "text", "body->>'book'", "Book"),
    "sector": FieldSpec("sector", "text", "body->>'sector'", "Sector"),
    "desk": FieldSpec("desk", "text", "body->>'desk'", "Desk"),
    "rating": FieldSpec("rating", "text", "body->>'rating'", "Rating"),
    "summary": FieldSpec("summary", "text", "body->>'summary'", "Summary", groupable=False),
    "exposure": FieldSpec("exposure", "number", num_json("exposure"), "Exposure", groupable=False),
    "limit": FieldSpec("limit", "number", num_json("limit"), "Limit", groupable=False),
    "notional": FieldSpec("notional", "number", num_json("notional"), "Notional", groupable=False),
    "pnl": FieldSpec("pnl", "number", num_json("pnl"), "P&L", groupable=False),
    "as_of": FieldSpec("as_of", "date", "as_of", "As of"),
}

NUMERIC_FIELDS = sorted(k for k, v in CATALOG.items() if v.kind == "number")
GROUP_FIELDS = sorted(k for k, v in CATALOG.items() if v.groupable)
ALL_FIELDS = sorted(CATALOG)


class QueryError(ValueError):
    """Invalid query specification; message is safe and actionable for the caller."""


class FilterSpec(BaseModel):
    field: str
    op: Literal["eq", "neq", "in", "not_in", "between", "gt", "gte", "lt", "lte", "contains", "is_empty"]
    value: Any = None


class MeasureSpec(BaseModel):
    name: str = Field(min_length=1, max_length=40)
    op: Literal["sum", "avg", "weighted_avg", "min", "max", "count", "count_distinct", "median"]
    field: str | None = None
    weight_field: str | None = None


class RatioSpec(BaseModel):
    name: str = Field(min_length=1, max_length=40)
    numerator: str = Field(min_length=1, max_length=40)
    denominator: str = Field(min_length=1, max_length=40)
    multiply_by: float = Field(default=1.0, gt=0, le=1_000_000)


class HavingSpec(BaseModel):
    measure: str = Field(min_length=1, max_length=48)
    op: Literal["eq", "neq", "gt", "gte", "lt", "lte", "between"]
    value: Any


class SortSpec(BaseModel):
    field: str = Field(min_length=1, max_length=48)
    direction: Literal["asc", "desc"] = "desc"


class QuerySpec(BaseModel):
    kind: str
    filters: list[FilterSpec] = Field(default_factory=list, max_length=MAX_FILTERS)
    group_by: list[str] = Field(default_factory=list, max_length=MAX_GROUPS)
    measures: list[MeasureSpec] = Field(min_length=1, max_length=MAX_MEASURES)
    ratios: list[RatioSpec] = Field(default_factory=list, max_length=MAX_RATIOS)
    share_of_total: list[str] = Field(default_factory=list, max_length=MAX_SHARES)
    having: list[HavingSpec] = Field(default_factory=list, max_length=MAX_HAVING)
    sort_by: list[SortSpec] = Field(default_factory=list, max_length=MAX_SORTS)
    limit: int = Field(default=50, ge=1, le=MAX_LIMIT)
    as_of: str | None = None
    series_by: Literal["day", "month", "quarter"] | None = None
    start_date: str | None = None
    end_date: str | None = None
    compare_to: str | None = None


def _reject_nul(value: Any, depth: int = 0) -> None:
    if depth > 24:
        raise QueryError("query is nested too deeply")
    if isinstance(value, str):
        if "\x00" in value:
            raise QueryError("query contains disallowed NUL bytes")
    elif isinstance(value, dict):
        for k, v in value.items():
            _reject_nul(k, depth + 1)
            _reject_nul(v, depth + 1)
    elif isinstance(value, list):
        for item in value:
            _reject_nul(item, depth + 1)


def _parse_date(raw: Any, label: str) -> dt.date:
    if not isinstance(raw, str):
        raise QueryError(f"{label} must be an ISO date like '2026-12-31'")
    try:
        return dt.date.fromisoformat(raw.strip())
    except ValueError:
        raise QueryError(f"{label} must be an ISO date like '2026-12-31', not {raw!r}") from None


def _parse_number(raw: Any, label: str) -> float:
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise QueryError(f"{label} must be a number")
    try:
        val = float(raw)
    except OverflowError:
        raise QueryError(f"{label} is too large") from None
    if not math.isfinite(val):
        raise QueryError(f"{label} must be a finite number")
    return val


def _parse_text(raw: Any, label: str) -> str:
    if not isinstance(raw, str):
        raise QueryError(f"{label} must be text")
    if len(raw) > 200:
        raise QueryError(f"{label} is longer than 200 characters")
    return raw


def _parse_typed(spec: FieldSpec, raw: Any, label: str) -> Any:
    if spec.kind == "number":
        return _parse_number(raw, label)
    if spec.kind == "date":
        return _parse_date(raw, label)
    return _parse_text(raw, label)


def _escape_like(text: str) -> str:
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _clean_num(val: Any) -> Any:
    if isinstance(val, Decimal):
        return float(val)
    if isinstance(val, dt.date):
        return val.isoformat()
    return val


def parse_spec(raw: dict[str, Any]) -> QuerySpec:
    _reject_nul(raw)
    try:
        spec = QuerySpec.model_validate(raw)
    except ValidationError as exc:
        first = exc.errors()[0]
        loc = ".".join(str(p) for p in first["loc"])
        raise QueryError(f"{loc}: {first['msg']}" if loc else first["msg"]) from None

    if spec.kind not in ALLOWED_KINDS:
        raise QueryError(f"unsupported kind {spec.kind!r}; choose from {sorted(ALLOWED_KINDS)}")
    if spec.series_by and spec.compare_to:
        raise QueryError("series_by and compare_to cannot be combined in one query")
    if spec.series_by and spec.as_of:
        raise QueryError("use start_date/end_date with series_by instead of as_of")
    if spec.as_of:
        _parse_date(spec.as_of, "as_of")
    if spec.compare_to:
        _parse_date(spec.compare_to, "compare_to")
    if spec.start_date:
        _parse_date(spec.start_date, "start_date")
    if spec.end_date:
        _parse_date(spec.end_date, "end_date")
    if spec.start_date and spec.end_date and _parse_date(spec.start_date, "start_date") > _parse_date(spec.end_date, "end_date"):
        raise QueryError("start_date must be on or before end_date")

    seen_groups: set[str] = set()
    for g in spec.group_by:
        fs = CATALOG.get(g)
        if not fs or not fs.groupable:
            raise QueryError(f"unsupported group_by field {g!r}; choose from {GROUP_FIELDS}")
        if g in seen_groups:
            raise QueryError(f"duplicate group_by field {g!r}")
        seen_groups.add(g)

    reserved = set(seen_groups) | {"period", "row_count", "label_ids"}
    measure_names: set[str] = set()
    for m in spec.measures:
        if not _IDENT_RE.fullmatch(m.name) or m.name in reserved or m.name in measure_names:
            raise QueryError(f"invalid or duplicate measure name {m.name!r}")
        measure_names.add(m.name)
        if m.op == "count":
            if m.field is not None and m.field not in CATALOG:
                raise QueryError(f"measure {m.name}: unknown field {m.field!r}")
        elif m.op == "count_distinct":
            if not m.field or m.field not in CATALOG:
                raise QueryError(f"measure {m.name}: count_distinct requires a field from {ALL_FIELDS}")
        elif m.op == "weighted_avg":
            f_spec = CATALOG.get(m.field or "")
            w_spec = CATALOG.get(m.weight_field or "")
            if not f_spec or f_spec.kind != "number":
                raise QueryError(f"measure {m.name}: weighted_avg requires numeric field from {NUMERIC_FIELDS}")
            if not w_spec or w_spec.kind != "number":
                raise QueryError(f"measure {m.name}: weighted_avg requires numeric weight_field from {NUMERIC_FIELDS}")
        else:
            f_spec = CATALOG.get(m.field or "")
            if not f_spec or f_spec.kind != "number":
                raise QueryError(f"measure {m.name}: {m.op} requires numeric field from {NUMERIC_FIELDS}")

    ratio_names: set[str] = set()
    for r in spec.ratios:
        if not _IDENT_RE.fullmatch(r.name) or r.name in reserved or r.name in measure_names or r.name in ratio_names:
            raise QueryError(f"invalid or duplicate ratio name {r.name!r}")
        if r.numerator not in measure_names:
            raise QueryError(f"ratio {r.name}: unknown numerator measure {r.numerator!r}")
        if r.denominator not in measure_names:
            raise QueryError(f"ratio {r.name}: unknown denominator measure {r.denominator!r}")
        ratio_names.add(r.name)

    share_names: set[str] = set()
    for s_m in spec.share_of_total:
        if s_m not in measure_names:
            raise QueryError(f"share_of_total: unknown measure {s_m!r}")
        col = f"{s_m}_share"
        if col in share_names or col in measure_names or col in ratio_names or col in reserved:
            raise QueryError(f"share_of_total: duplicate or colliding column {col!r}")
        share_names.add(col)

    computed_cols = measure_names | ratio_names | share_names
    compare_cols: set[str] = set()
    if spec.compare_to:
        existing_cols = reserved | computed_cols
        for base in measure_names | ratio_names:
            for suffix in ("_prior", "_change", "_pct_change"):
                gen = f"{base}{suffix}"
                if gen in existing_cols or gen in compare_cols:
                    raise QueryError(f"compare_to: column name collision on {gen!r}")
                compare_cols.add(gen)
    having_cols = computed_cols | compare_cols
    for h in spec.having:
        if h.measure not in having_cols:
            raise QueryError(f"having: unknown measure/ratio/share {h.measure!r}; available: {sorted(having_cols)}")
        if h.op == "between":
            if not isinstance(h.value, list) or len(h.value) != 2:
                raise QueryError(f"having {h.measure}: between requires [low, high]")
            lo, hi = _parse_number(h.value[0], "having low"), _parse_number(h.value[1], "having high")
            if lo > hi:
                raise QueryError(f"having {h.measure}: low must be <= high")
        else:
            _parse_number(h.value, f"having {h.measure}")

    valid_sort = set(seen_groups) | computed_cols | compare_cols | ({"period"} if spec.series_by else set())
    for s in spec.sort_by:
        if s.field not in valid_sort:
            raise QueryError(f"sort_by: unknown field {s.field!r}; available: {sorted(valid_sort)}")

    # Validate filters early so errors are clear.
    for idx, flt in enumerate(spec.filters):
        _compile_filter(flt, {}, f"f{idx}")

    return spec


def _compile_filter(flt: FilterSpec, params: dict[str, Any], prefix: str) -> str:
    fs = CATALOG.get(flt.field)
    if not fs:
        raise QueryError(f"filter field {flt.field!r} is not supported; choose from {ALL_FIELDS}")
    expr = fs.sql_expr
    op = flt.op

    if op == "is_empty":
        if not isinstance(flt.value, bool):
            raise QueryError(f"filter {flt.field} is_empty requires true or false")
        if fs.kind == "text":
            return f"({expr} is null or {expr} = '')" if flt.value else f"({expr} is not null and {expr} <> '')"
        return f"({expr} is null)" if flt.value else f"({expr} is not null)"

    if op == "contains":
        if fs.kind != "text":
            raise QueryError(f"filter {flt.field}: contains is only valid on text fields")
        needle = _parse_text(flt.value, f"filter {flt.field}")
        k = f"{prefix}_like"
        params[k] = f"%{_escape_like(needle)}%"
        return f"({expr} ilike %({k})s escape '\\')"

    if op in ("in", "not_in"):
        if not isinstance(flt.value, list) or not (1 <= len(flt.value) <= MAX_IN_VALUES):
            raise QueryError(f"filter {flt.field} {op} requires a list of 1..{MAX_IN_VALUES} values")
        vals = [_parse_typed(fs, v, f"filter {flt.field}") for v in flt.value]
        k = f"{prefix}_in"
        params[k] = vals
        cast = {"number": "numeric[]", "date": "date[]", "text": "text[]"}[fs.kind]
        if op == "in":
            return f"({expr} = any(%({k})s::{cast}))"
        return f"({expr} is null or not ({expr} = any(%({k})s::{cast})))"

    if op == "between":
        if fs.kind not in ("number", "date"):
            raise QueryError(f"filter {flt.field}: between is only valid on number or date fields")
        if not isinstance(flt.value, list) or len(flt.value) != 2:
            raise QueryError(f"filter {flt.field} between requires [low, high]")
        lo = _parse_typed(fs, flt.value[0], f"filter {flt.field} low")
        hi = _parse_typed(fs, flt.value[1], f"filter {flt.field} high")
        if lo > hi:
            raise QueryError(f"filter {flt.field} between: low must be <= high")
        k1, k2 = f"{prefix}_lo", f"{prefix}_hi"
        params[k1], params[k2] = lo, hi
        return f"({expr} >= %({k1})s and {expr} <= %({k2})s)"

    if op in ("gt", "gte", "lt", "lte"):
        if fs.kind not in ("number", "date"):
            raise QueryError(f"filter {flt.field}: {op} is only valid on number or date fields")
        sym = {"gt": ">", "gte": ">=", "lt": "<", "lte": "<="}[op]
        k = f"{prefix}_v"
        params[k] = _parse_typed(fs, flt.value, f"filter {flt.field}")
        return f"({expr} {sym} %({k})s)"

    # eq / neq
    k = f"{prefix}_v"
    params[k] = _parse_typed(fs, flt.value, f"filter {flt.field}")
    if op == "eq":
        return f"({expr} = %({k})s)"
    return f"({expr} is distinct from %({k})s)"


def _numeric_measure_fields(spec: QuerySpec) -> list[str]:
    """Distinct numeric fields referenced by any measure (including count/count_distinct on numeric fields)."""
    used = [
        f
        for m in spec.measures
        for f in (m.field, m.weight_field)
        if f and CATALOG[f].kind == "number"
    ]
    return list(dict.fromkeys(used))


def _measure_sql(m: MeasureSpec, preparsed: set[str] | None = None) -> str:
    def _col(field: str) -> str:
        if preparsed and field in preparsed:
            return f'"_num_{field}"'
        return CATALOG[field].sql_expr

    if m.op == "count":
        if not m.field:
            return "count(*)"
        return f"count({_col(m.field)})"
    if m.op == "count_distinct":
        return f"count(distinct {_col(m.field)})"  # type: ignore[arg-type]
    expr = _col(m.field)  # type: ignore[arg-type]
    if m.op == "sum":
        return f"sum({expr})"
    if m.op == "avg":
        return f"avg({expr})"
    if m.op == "min":
        return f"min({expr})"
    if m.op == "max":
        return f"max({expr})"
    if m.op == "median":
        return f"percentile_cont(0.5) within group (order by {expr})"
    if m.op == "weighted_avg":
        wexpr = _col(m.weight_field)  # type: ignore[arg-type]
        return f"(sum(({expr}) * ({wexpr})) / nullif(sum(case when ({expr}) is not null then ({wexpr}) end), 0))"
    raise QueryError(f"unsupported measure op {m.op}")


def _having_sql(h: HavingSpec, params: dict[str, Any], idx: int) -> str:
    col = f'"{h.measure}"'
    if h.op == "between":
        k1, k2 = f"hv_{idx}_lo", f"hv_{idx}_hi"
        params[k1], params[k2] = _parse_number(h.value[0], h.measure), _parse_number(h.value[1], h.measure)
        return f"({col} >= %({k1})s and {col} <= %({k2})s)"
    sym = {"eq": "=", "neq": "!=", "gt": ">", "gte": ">=", "lt": "<", "lte": "<="}[h.op]
    k = f"hv_{idx}_v"
    params[k] = _parse_number(h.value, h.measure)
    return f"({col} {sym} %({k})s)"


def _base_cte_sql(
    spec: QuerySpec,
    params: dict[str, Any],
    *,
    as_of_override: str | None = None,
    cte_prefix: str = "",
    preparsed_fields: tuple[str, ...] = (),
    materialize: bool = False,
) -> tuple[str, str, list[str]]:
    """Build the RLS-first + user-filter base and taint CTEs for current table, `as_of`, or `series_by`.

    Returns ``(cte_sql, taint_cte_name, extra_group_selects)`` where `cte_sql` defines `{cte_prefix}base` and
    `{taint_cte_name}` yields every ``label_id`` of a visible row that influenced the query (through data, periods,
    grouping, ordering, or superseding an earlier matching snapshot).
    """
    p = cte_prefix
    mat = " materialized" if materialize else ""
    extra_nums = "".join(f', {CATALOG[f].sql_expr} as "_num_{f}"' for f in preparsed_fields)
    filter_clauses = [_compile_filter(flt, params, f"{p}f{i}") for i, flt in enumerate(spec.filters)]
    user_where = (" and " + " and ".join(filter_clauses)) if filter_clauses else ""

    if spec.series_by:
        grain = spec.series_by  # allow-listed literal: day | month | quarter
        period_span = {"day": "1 day", "month": "1 month", "quarter": "3 months"}[grain]
        period_end = f"(date_trunc('{grain}', as_of::timestamp) + interval '{period_span}' - interval '1 day')::date"
        end_bound = ""
        if spec.end_date:
            params[f"{p}end_date"] = _parse_date(spec.end_date, "end_date")
            end_bound = f"and as_of <= %({p}end_date)s"
            # The last period stops at the end date: what happened after it is not part of this answer.
            period_end = f"least({period_end}, %({p}end_date)s::date)"
        start_bound = period_bound = ""
        first_period = "min(period)"
        if spec.start_date:
            params[f"{p}start_date"] = _parse_date(spec.start_date, "start_date")
            start_bound = f"and as_of >= %({p}start_date)s"
            start_period = f"date_trunc('{grain}', %({p}start_date)s::timestamp)::date"
            period_bound = f"where period >= {start_period}"
            first_period = f"greatest(min(period), {start_period})"
        params[f"{p}today"] = dt.date.today()
        # Periods are driven only by records whose period-end snapshot in that period satisfies user_where, so
        # filtered-out records never fabricate phantom periods. The periods between the first and the last of those are
        # listed too, as nothing new in a period doesn't mean no figures, but none that is still to come. The snapshot
        # that was each record's state at every period end is then carried forward and filtered by user_where. A
        # snapshot that something newer had replaced by then is left out, also when the newer one is hidden.
        cte = f"""
        {p}visible as{mat} (
          select record_id, as_of, superseded_on, kind, title, body, label_id
          from record_history
          where label_id = any(%(permitted)s::int[])
            and kind = %(kind)s
            {end_bound}
        ),
        {p}period_latest as{mat} (
          select date_trunc('{grain}', as_of::timestamp)::date as period, {period_end} as period_end,
                 record_id, as_of, kind, title, body, label_id
          from {p}visible
          where (superseded_on is null or superseded_on > {period_end})
        ),
        {p}driven as (
          select distinct period, period_end
          from {p}period_latest
          where true {user_where}
        ),
        {p}periods as{mat} (
          select period, period_end from {p}driven {period_bound}
          union
          select as_of as period, {period_end} as period_end
          from (
            select generate_series({first_period}::timestamp, least(max(period), %({p}today)s::date)::timestamp,
                                   interval '{period_span}')::date as as_of
            from {p}driven
          ) between_them
        ),
        {p}snap as{mat} (
          select v.record_id, v.as_of, v.kind, v.title, v.body, v.label_id, p.period
          from {p}periods p
          join {p}visible v on v.as_of <= p.period_end and (v.superseded_on is null or v.superseded_on > p.period_end)
        ),
        {p}base as{mat} (
          select record_id, as_of, kind, title, body, label_id, period{extra_nums} from {p}snap where true {user_where}
        )"""
        taint_cte = f""",
        {p}matched_first as (
          select record_id, min(as_of) as first_match
          from {p}visible
          where true {user_where}
          group by record_id
        ),
        {p}period_matched_first as (
          select date_trunc('{grain}', as_of::timestamp)::date as period, record_id, min(as_of) as first_match
          from {p}visible
          where true {start_bound} {user_where}
          group by 1, 2
        ),
        {p}taint as (
          select label_id from {p}base
          union
          select s.label_id
          from {p}snap s
          join {p}matched_first mf on mf.record_id = s.record_id
          where mf.first_match < s.as_of
            and not exists (select 1 from {p}base b where b.period = s.period and b.record_id = s.record_id)
          union
          select pl.label_id
          from {p}period_latest pl
          join {p}period_matched_first pmf on pmf.period = pl.period and pmf.record_id = pl.record_id
          where pmf.first_match < pl.as_of {start_bound}
            and not exists (select 1 from {p}periods p where p.period = pl.period)
        )"""
        return cte, taint_cte, ["period"]

    target_date = as_of_override or spec.as_of
    if target_date:
        params[f"{p}as_of"] = _parse_date(target_date, "as_of")
        if not filter_clauses:
            # With no user filters, every active snapshot enters base directly; superseded snapshots cannot
            # affect taint, so we push the superseded_on predicate straight into the record_history scan.
            cte = f"""
            {p}base as{mat} (
              select record_id, as_of, kind, title, body, label_id{extra_nums}
              from record_history
              where label_id = any(%(permitted)s::int[])
                and kind = %(kind)s
                and as_of <= %({p}as_of)s
                and (superseded_on is null or superseded_on > %({p}as_of)s)
            )"""
            taint_cte = f""",
            {p}taint as (
              select label_id from {p}base
            )"""
            return cte, taint_cte, []
        cte = f"""
        {p}visible as{mat} (
          select record_id, as_of, superseded_on, kind, title, body, label_id
          from record_history
          where label_id = any(%(permitted)s::int[])
            and kind = %(kind)s
            and as_of <= %({p}as_of)s
        ),
        {p}snap as{mat} (
          select record_id, as_of, kind, title, body, label_id
          from {p}visible
          where superseded_on is null or superseded_on > %({p}as_of)s
        ),
        {p}base as{mat} (
          select record_id, as_of, kind, title, body, label_id{extra_nums} from {p}snap where true {user_where}
        )"""
        taint_cte = f""",
        {p}matched_first as (
          select record_id, min(as_of) as first_match
          from {p}visible
          where true {user_where}
          group by record_id
        ),
        {p}taint as (
          select label_id from {p}base
          union
          select s.label_id
          from {p}snap s
          join {p}matched_first mf on mf.record_id = s.record_id
          where mf.first_match < s.as_of
            and not exists (select 1 from {p}base b where b.record_id = s.record_id)
        )"""
        return cte, taint_cte, []

    cte = f"""
    {p}base as{mat} (
      select record_id, as_of, kind, title, body, label_id{extra_nums}
      from record
      where label_id = any(%(permitted)s::int[])
        and kind = %(kind)s
        {user_where}
    )"""
    taint_cte = f""",
    {p}taint as (
      select label_id from {p}base
    )"""
    return cte, taint_cte, []


def _aggregate_block(
    spec: QuerySpec,
    params: dict[str, Any],
    *,
    prefix: str = "",
    include_period: bool = False,
    preparsed: set[str] | None = None,
) -> str:
    """Build `{prefix}grouped` and `{prefix}enriched` CTEs on top of `{prefix}base`."""
    p = prefix
    dim_cols: list[tuple[str, str]] = []
    if include_period:
        dim_cols.append(("period", "period"))
    for g in spec.group_by:
        dim_cols.append((g, CATALOG[g].sql_expr))

    select_dims = [f'{expr} as "{name}"' for name, expr in dim_cols]
    select_measures = [f'{_measure_sql(m, preparsed)} as "{m.name}"' for m in spec.measures]
    group_clause = f"group by {', '.join(str(i) for i in range(1, len(dim_cols) + 1))}" if dim_cols else ""
    having_non_empty = "having count(*) > 0" if not dim_cols else ""

    grouped_select = ", ".join([*select_dims, *select_measures, "count(*)::int as row_count"])
    grouped_cte = f"""
    {p}grouped as (
      select {grouped_select}
      from {p}base
      {group_clause}
      {having_non_empty}
    )"""

    # Enriched CTE: ratios computed on aggregated totals + share_of_total window functions
    extra_exprs: list[str] = []
    for idx, r in enumerate(spec.ratios):
        if r.multiply_by == 1.0:
            extra_exprs.append(f'("{r.numerator}"::numeric / nullif("{r.denominator}"::numeric, 0)) as "{r.name}"')
        else:
            mk = f"{p}rm_{idx}"
            params[mk] = r.multiply_by
            extra_exprs.append(
                f'(("{r.numerator}"::numeric / nullif("{r.denominator}"::numeric, 0)) * %({mk})s) as "{r.name}"'
            )
    part = 'partition by "period"' if include_period else ""
    for s_m in spec.share_of_total:
        extra_exprs.append(f'("{s_m}"::numeric / nullif(sum("{s_m}"::numeric) over ({part}), 0)) as "{s_m}_share"')

    enriched_select = ", ".join(["*", *extra_exprs]) if extra_exprs else "*"
    enriched_cte = f"""
    {p}enriched as (
      select {enriched_select}
      from {p}grouped
    )"""
    return f"{grouped_cte},{enriched_cte}"


def build_sql(spec: QuerySpec, permitted: list[int]) -> tuple[str, str, dict[str, Any]]:
    """Build ``(data_sql, labels_sql, params)`` for ``spec``."""
    params: dict[str, Any] = {"permitted": list(permitted), "kind": spec.kind, "limit": spec.limit + 1}  # one more, to know whether that is all

    if spec.compare_to:
        cur_cte, cur_taint, _ = _base_cte_sql(spec, params, as_of_override=spec.as_of, cte_prefix="cur_")
        pri_cte, pri_taint, _ = _base_cte_sql(spec, params, as_of_override=spec.compare_to, cte_prefix="pri_")
        cur_agg = _aggregate_block(spec, params, prefix="cur_", include_period=False)
        pri_agg = _aggregate_block(spec, params, prefix="pri_", include_period=False)

        dims = list(spec.group_by)
        if dims:
            dim_list = ", ".join(f'"{g}"' for g in dims)
            keys_cte = f"""
        compare_keys as (
          select distinct {dim_list} from cur_enriched
          union
          select distinct {dim_list} from pri_enriched
        )"""
            cur_join = " and ".join(f'k."{g}" is not distinct from c."{g}"' for g in dims)
            pri_join = " and ".join(f'k."{g}" is not distinct from p."{g}"' for g in dims)
            from_clause = (
                f"from compare_keys k "
                f"left join cur_enriched c on {cur_join} "
                f"left join pri_enriched p on {pri_join}"
            )
            sel_parts: list[str] = [f'k."{g}" as "{g}"' for g in dims]
        else:
            keys_cte = """
        compare_keys as (
          select 1 as _k where exists (select 1 from cur_enriched) or exists (select 1 from pri_enriched)
        )"""
            from_clause = "from compare_keys k left join cur_enriched c on true left join pri_enriched p on true"
            sel_parts = []
        additive_names = {m.name for m in spec.measures if m.op in ("sum", "count", "count_distinct")}
        metric_names = [m.name for m in spec.measures] + [r.name for r in spec.ratios]
        for col in metric_names:
            sel_parts.append(f'c."{col}" as "{col}"')
            sel_parts.append(f'p."{col}" as "{col}_prior"')
            if col in additive_names:
                sel_parts.append(f'(coalesce(c."{col}"::numeric, 0) - coalesce(p."{col}"::numeric, 0)) as "{col}_change"')
                sel_parts.append(
                    f'((coalesce(c."{col}"::numeric, 0) - p."{col}"::numeric) / nullif(abs(p."{col}"::numeric), 0)) as "{col}_pct_change"'
                )
            else:
                sel_parts.append(f'(c."{col}"::numeric - p."{col}"::numeric) as "{col}_change"')
                sel_parts.append(
                    f'((c."{col}"::numeric - p."{col}"::numeric) / nullif(abs(p."{col}"::numeric), 0)) as "{col}_pct_change"'
                )
        for s_m in spec.share_of_total:
            sel_parts.append(f'c."{s_m}_share" as "{s_m}_share"')
        sel_parts.append("coalesce(c.row_count, 0)::int as row_count")

        having_sql = ""
        if spec.having:
            h_clauses = [_having_sql(h, params, i) for i, h in enumerate(spec.having)]
            having_sql = "where " + " and ".join(h_clauses)

        if spec.sort_by:
            order_sql = "order by " + ", ".join(
                f'"{s.field}" {s.direction} nulls last' for s in spec.sort_by
            )
        else:
            first_m = spec.measures[0].name
            order_sql = f'order by "{first_m}" desc nulls last'

        common_ctes = f"with {cur_cte}, {pri_cte}, {cur_agg}, {pri_agg}, {keys_cte}"
        data_sql = f"""
        {common_ctes},
        compared as (
          select {', '.join(sel_parts)}
          {from_clause}
        )
        select * from compared
        {having_sql}
        {order_sql}
        limit %(limit)s
        """
        labels_sql = f"""
        with {cur_cte}{cur_taint}, {pri_cte}{pri_taint}
        select coalesce(array_agg(distinct label_id), '{{}}'::int[]) as label_ids
        from (
          select label_id from cur_taint
          union all
          select label_id from pri_taint
        ) u
        """
        return data_sql.strip(), labels_sql.strip(), params

    base_cte, taint_cte, extra_dims = _base_cte_sql(spec, params)
    include_period = bool(extra_dims)
    agg_ctes = _aggregate_block(spec, params, include_period=include_period)

    having_sql = ""
    if spec.having:
        h_clauses = [_having_sql(h, params, i) for i, h in enumerate(spec.having)]
        having_sql = "where " + " and ".join(h_clauses)

    if spec.sort_by:
        order_sql = "order by " + ", ".join(
            f'"{s.field}" {s.direction} nulls last' for s in spec.sort_by
        )
    elif include_period:
        dim_ord = "".join(f', "{g}" asc nulls last' for g in spec.group_by)
        order_sql = f'order by "period" asc{dim_ord}'
    else:
        first_m = spec.measures[0].name
        order_sql = f'order by "{first_m}" desc nulls last'

    data_sql = f"""
    with {base_cte}, {agg_ctes}
    select * from enriched
    {having_sql}
    {order_sql}
    limit %(limit)s
    """
    labels_sql = f"""
    with {base_cte}{taint_cte}
    select coalesce(array_agg(distinct label_id), '{{}}'::int[]) as label_ids
    from taint
    """
    return data_sql.strip(), labels_sql.strip(), params


def measured_fields(spec: QuerySpec) -> list[str]:
    """The number fields the figures are made of, each once."""
    used = [f for m in spec.measures if not m.op.startswith("count") for f in (m.field, m.weight_field) if f]
    return list(dict.fromkeys(used))


def missing_sql(spec: QuerySpec, permitted: list[int]) -> tuple[str, dict[str, Any]]:
    """Build ``(sql, params)`` counting matching records and, per measured field, those without a usable number."""
    params: dict[str, Any] = {"permitted": list(permitted), "kind": spec.kind}
    if spec.compare_to:
        cur_cte, _, _ = _base_cte_sql(spec, params, as_of_override=spec.as_of, cte_prefix="cur_")
        pri_cte, _, _ = _base_cte_sql(spec, params, as_of_override=spec.compare_to, cte_prefix="pri_")
        ctes = f"{cur_cte}, {pri_cte}"
        rows = "(select record_id, body from cur_base union all select record_id, body from pri_base) r"
    else:
        ctes, _, _ = _base_cte_sql(spec, params)
        rows = "base"
    counts = "".join(
        f', count(distinct record_id) filter (where {CATALOG[f].sql_expr} is null)::int as "{f}"' for f in measured_fields(spec)
    )
    return f"with {ctes} select count(distinct record_id)::int as records{counts} from {rows}", params


def _missing_words(missing: dict[str, int], records: int) -> str:
    parts = [
        f"{n} of {records} matching {'record' if records == 1 else 'records'} {'has' if n == 1 else 'have'} "
        f"no usable {CATALOG[f].label if f == 'pnl' else CATALOG[f].label.lower()} figure"
        for f, n in missing.items()
    ]
    return f" Not in the figures: {'; '.join(parts)}."


def plain_description(spec: QuerySpec) -> tuple[str, str]:
    """Return ``(title, plain_query)`` describing the query in plain analyst English."""
    kind_plural = {"exposure": "Exposures", "position": "Positions", "deal": "Deals", "memo": "Memos", "note": "Notes"}[spec.kind]
    m_words = []
    for m in spec.measures:
        if m.op == "count":
            m_words.append(f"count of {CATALOG[m.field].label.lower()}" if m.field else "record count")
        elif m.op == "count_distinct":
            m_words.append(f"distinct {CATALOG[m.field].label.lower()}")  # type: ignore[index]
        elif m.op == "weighted_avg":
            m_words.append(f"{CATALOG[m.weight_field].label.lower()}-weighted average {CATALOG[m.field].label.lower()}")  # type: ignore[index]
        else:
            op_lbl = {"sum": "total", "avg": "average", "min": "minimum", "max": "maximum", "median": "median"}[m.op]
            m_words.append(f"{op_lbl} {CATALOG[m.field].label.lower()}")  # type: ignore[index]
    for r in spec.ratios:
        m_words.append(f"ratio {r.name.replace('_', ' ')} ({r.numerator} / {r.denominator})")
    for s_m in spec.share_of_total:
        m_words.append(f"share of {s_m.replace('_', ' ')}")

    title_parts = [kind_plural]
    if spec.group_by:
        title_parts.append("by " + ", ".join(CATALOG[g].label.lower() for g in spec.group_by))
    if spec.series_by:
        title_parts.append(f"over time ({spec.series_by})")
    elif spec.compare_to:
        title_parts.append(f"vs {spec.compare_to}")
    elif spec.as_of:
        title_parts.append(f"as of {spec.as_of}")
    title = " ".join(title_parts)

    parts = [kind_plural]
    if spec.as_of:
        parts.append(f"as of {spec.as_of}")
    if spec.compare_to:
        parts.append(f"compared against {spec.compare_to}")
    if spec.series_by:
        span = ""
        if spec.start_date and spec.end_date:
            span = f" from {spec.start_date} to {spec.end_date}"
        elif spec.start_date:
            span = f" from {spec.start_date}"
        elif spec.end_date:
            span = f" through {spec.end_date}"
        parts.append(f"by {spec.series_by}{span}")
    if spec.filters:
        f_txt = ", ".join(_filter_words(f) for f in spec.filters)
        parts.append(f"where {f_txt}")
    if spec.group_by:
        parts.append("grouped by " + ", ".join(CATALOG[g].label.lower() for g in spec.group_by))
    parts.append("showing " + ", ".join(m_words))
    if spec.having:
        h_txt = ", ".join(f"{h.measure} {h.op} {h.value}" for h in spec.having)
        parts.append(f"filtered on totals where {h_txt}")
    if spec.sort_by:
        s_txt = ", ".join(f"{s.field} ({s.direction})" for s in spec.sort_by)
        parts.append(f"sorted by {s_txt}")
    parts.append(f"(limit {spec.limit})")
    return title, " ".join(parts) + "."


def _filter_words(f: FilterSpec) -> str:
    lbl = CATALOG[f.field].label.lower()
    if f.op == "is_empty":
        return f"{lbl} is empty" if f.value else f"{lbl} is present"
    if f.op == "between":
        return f"{lbl} between {f.value[0]} and {f.value[1]}"
    if f.op in ("in", "not_in"):
        verb = "in" if f.op == "in" else "not in"
        return f"{lbl} {verb} ({', '.join(str(v) for v in f.value)})"
    verb = {"eq": "=", "neq": "!=", "gt": ">", "gte": ">=", "lt": "<", "lte": "<=", "contains": "contains"}[f.op]
    return f"{lbl} {verb} {f.value}"


def output_columns(spec: QuerySpec) -> list[dict[str, str]]:
    """Key and label of each column, and ``unit`` where the number alone could be misread.

    "fraction": 0.95 is 95%. "percent": 95 is. "ratio": one total over another, which may be a share, a price or a multiple.
    """
    ratio_units = {1.0: {"unit": "ratio"}, 100.0: {"unit": "percent"}}
    cols: list[dict[str, str]] = []
    if spec.series_by:
        cols.append({"key": "period", "label": spec.series_by.capitalize()})
    for g in spec.group_by:
        cols.append({"key": g, "label": CATALOG[g].label})
    for name, unit in [(m.name, {}) for m in spec.measures] + [(r.name, ratio_units.get(r.multiply_by, {})) for r in spec.ratios]:
        lbl = name.replace("_", " ").capitalize()
        cols.append({"key": name, "label": lbl, **unit})
        if spec.compare_to:
            cols.append({"key": f"{name}_prior", "label": f"{lbl} (prior)", **unit})
            cols.append({"key": f"{name}_change", "label": f"{lbl} change", **unit})
            cols.append({"key": f"{name}_pct_change", "label": f"{lbl} % change", "unit": "fraction"})
    for s_m in spec.share_of_total:
        cols.append({"key": f"{s_m}_share", "label": f"{s_m.replace('_', ' ').capitalize()} share", "unit": "fraction"})
    cols.append({"key": "row_count", "label": "Records"})
    return cols


def query_ref(spec: QuerySpec) -> str:
    canonical = json.dumps(spec.model_dump(mode="json", exclude_none=True), sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:12]
    return f"query:{spec.kind}:{digest}"


def build_combined_sql(spec: QuerySpec, permitted: list[int]) -> tuple[str, str, dict[str, Any]]:
    """Build a single consolidated SQL query evaluating base/history CTEs once.

    Returns ``(combined_sql, display_sql, params)`` where ``combined_sql`` returns one row with
    ``rows_json`` (ordered JSON array of up to ``spec.limit + 1`` rows), ``label_ids`` (distinct
    contributing label IDs from every visible row that entered the query), and ``missing_json``
    (record count + per-measured-field unusable-number counts), and ``display_sql`` is the concise
    data query shown in evidence citations.
    """
    params: dict[str, Any] = {"permitted": list(permitted), "kind": spec.kind, "limit": spec.limit + 1}
    preparsed_list = tuple(_numeric_measure_fields(spec))
    preparsed_set = set(preparsed_list)
    m_fields = measured_fields(spec)

    def _missing_select(source_sql: str) -> str:
        if not m_fields:
            return "'{}'::json"
        pairs = ["'records', count(distinct record_id)::int"]
        for f in m_fields:
            col = f'"_num_{f}"' if f in preparsed_set else CATALOG[f].sql_expr
            pairs.append(f"'{f}', count(distinct record_id) filter (where {col} is null)::int")
        return f"(select json_build_object({', '.join(pairs)}) from {source_sql})"

    if spec.compare_to:
        cur_cte, cur_taint, _ = _base_cte_sql(
            spec,
            params,
            as_of_override=spec.as_of,
            cte_prefix="cur_",
            preparsed_fields=preparsed_list,
            materialize=True,
        )
        pri_cte, pri_taint, _ = _base_cte_sql(
            spec,
            params,
            as_of_override=spec.compare_to,
            cte_prefix="pri_",
            preparsed_fields=preparsed_list,
            materialize=True,
        )
        cur_agg = _aggregate_block(spec, params, prefix="cur_", include_period=False, preparsed=preparsed_set)
        pri_agg = _aggregate_block(spec, params, prefix="pri_", include_period=False, preparsed=preparsed_set)

        dims = list(spec.group_by)
        if dims:
            dim_list = ", ".join(f'"{g}"' for g in dims)
            keys_cte = f"""
        compare_keys as (
          select distinct {dim_list} from cur_enriched
          union
          select distinct {dim_list} from pri_enriched
        )"""
            cur_join = " and ".join(f'k."{g}" is not distinct from c."{g}"' for g in dims)
            pri_join = " and ".join(f'k."{g}" is not distinct from p."{g}"' for g in dims)
            from_clause = (
                f"from compare_keys k "
                f"left join cur_enriched c on {cur_join} "
                f"left join pri_enriched p on {pri_join}"
            )
            sel_parts: list[str] = [f'k."{g}" as "{g}"' for g in dims]
        else:
            keys_cte = """
        compare_keys as (
          select 1 as _k where exists (select 1 from cur_enriched) or exists (select 1 from pri_enriched)
        )"""
            from_clause = "from compare_keys k left join cur_enriched c on true left join pri_enriched p on true"
            sel_parts = []
        additive_names = {m.name for m in spec.measures if m.op in ("sum", "count", "count_distinct")}
        metric_names = [m.name for m in spec.measures] + [r.name for r in spec.ratios]
        for col in metric_names:
            sel_parts.append(f'c."{col}" as "{col}"')
            sel_parts.append(f'p."{col}" as "{col}_prior"')
            if col in additive_names:
                sel_parts.append(f'(coalesce(c."{col}"::numeric, 0) - coalesce(p."{col}"::numeric, 0)) as "{col}_change"')
                sel_parts.append(
                    f'((coalesce(c."{col}"::numeric, 0) - p."{col}"::numeric) / nullif(abs(p."{col}"::numeric), 0)) as "{col}_pct_change"'
                )
            else:
                sel_parts.append(f'(c."{col}"::numeric - p."{col}"::numeric) as "{col}_change"')
                sel_parts.append(
                    f'((c."{col}"::numeric - p."{col}"::numeric) / nullif(abs(p."{col}"::numeric), 0)) as "{col}_pct_change"'
                )
        for s_m in spec.share_of_total:
            sel_parts.append(f'c."{s_m}_share" as "{s_m}_share"')
        sel_parts.append("coalesce(c.row_count, 0)::int as row_count")

        having_sql = ""
        if spec.having:
            h_clauses = [_having_sql(h, params, i) for i, h in enumerate(spec.having)]
            having_sql = "where " + " and ".join(h_clauses)

        if spec.sort_by:
            order_sql = "order by " + ", ".join(
                f'"{s.field}" {s.direction} nulls last' for s in spec.sort_by
            )
        else:
            first_m = spec.measures[0].name
            order_sql = f'order by "{first_m}" desc nulls last'

        num_cols = "".join(f', "_num_{f}"' for f in m_fields)
        missing_source = (
            f"(select record_id{num_cols} from cur_base union all select record_id{num_cols} from pri_base) r"
        )
        display_sql = f"""
        with {cur_cte}, {pri_cte}, {cur_agg}, {pri_agg}, {keys_cte},
        compared as (
          select {', '.join(sel_parts)}
          {from_clause}
        )
        select * from compared
        {having_sql}
        {order_sql}
        limit %(limit)s
        """.strip()
        combined_sql = f"""
        with {cur_cte}{cur_taint}, {pri_cte}{pri_taint}, {cur_agg}, {pri_agg}, {keys_cte},
        compared as (
          select {', '.join(sel_parts)}
          {from_clause}
        ),
        final_rows as (
          select to_json(t) as row_json, row_number() over () as _rn
          from (
            select * from compared
            {having_sql}
            {order_sql}
            limit %(limit)s
          ) t
        )
        select
          coalesce((select json_agg(row_json order by _rn) from final_rows), '[]'::json) as rows_json,
          coalesce(
            (select array_agg(distinct label_id) from (
              select label_id from cur_taint
              union all
              select label_id from pri_taint
            ) u),
            '{{}}'::int[]
          ) as label_ids,
          {_missing_select(missing_source)} as missing_json
        """.strip()
        return combined_sql, display_sql, params

    base_cte, taint_cte, extra_dims = _base_cte_sql(
        spec, params, preparsed_fields=preparsed_list, materialize=True
    )
    include_period = bool(extra_dims)
    agg_ctes = _aggregate_block(spec, params, include_period=include_period, preparsed=preparsed_set)

    having_sql = ""
    if spec.having:
        h_clauses = [_having_sql(h, params, i) for i, h in enumerate(spec.having)]
        having_sql = "where " + " and ".join(h_clauses)

    if spec.sort_by:
        order_sql = "order by " + ", ".join(
            f'"{s.field}" {s.direction} nulls last' for s in spec.sort_by
        )
    elif include_period:
        dim_ord = "".join(f', "{g}" asc nulls last' for g in spec.group_by)
        order_sql = f'order by "period" asc{dim_ord}'
    else:
        first_m = spec.measures[0].name
        order_sql = f'order by "{first_m}" desc nulls last'

    display_sql = f"""
    with {base_cte}, {agg_ctes}
    select * from enriched
    {having_sql}
    {order_sql}
    limit %(limit)s
    """.strip()
    combined_sql = f"""
    with {base_cte}{taint_cte}, {agg_ctes},
    final_rows as (
      select to_json(t) as row_json, row_number() over () as _rn
      from (
        select * from enriched
        {having_sql}
        {order_sql}
        limit %(limit)s
      ) t
    )
    select
      coalesce((select json_agg(row_json order by _rn) from final_rows), '[]'::json) as rows_json,
      coalesce((select array_agg(distinct label_id) from taint), '{{}}'::int[]) as label_ids,
      {_missing_select("base")} as missing_json
    """.strip()
    return combined_sql, display_sql, params


def _float_columns(spec: QuerySpec) -> set[str]:
    """Output columns whose SQL expressions yield numeric/float8 (coerced to float, matching psycopg rows)."""
    float_cols: set[str] = set()
    for m in spec.measures:
        if m.op not in ("count", "count_distinct"):
            float_cols.add(m.name)
            if spec.compare_to:
                float_cols.add(f"{m.name}_prior")
        if spec.compare_to:
            float_cols.add(f"{m.name}_change")
            float_cols.add(f"{m.name}_pct_change")
    for r in spec.ratios:
        float_cols.add(r.name)
        if spec.compare_to:
            float_cols.add(f"{r.name}_prior")
            float_cols.add(f"{r.name}_change")
            float_cols.add(f"{r.name}_pct_change")
    for s_m in spec.share_of_total:
        float_cols.add(f"{s_m}_share")
    return float_cols


async def execute_query(conn, spec: QuerySpec, permitted: list[int]) -> dict[str, Any]:
    """Run ``spec`` inside an already-labeled transaction with a statement timeout."""
    combined_sql, display_sql, params = build_combined_sql(spec, permitted)
    if hasattr(conn, "pipeline"):
        async with conn.pipeline():
            await conn.execute(f"set local statement_timeout = '{STATEMENT_TIMEOUT_MS}'")
            cur = await conn.execute(combined_sql, params)
            res_row = await cur.fetchone()
    else:
        await conn.execute(f"set local statement_timeout = '{STATEMENT_TIMEOUT_MS}'")
        res_row = await (await conn.execute(combined_sql, params)).fetchone()

    contributing = sorted({int(x) for x in (res_row["label_ids"] if res_row else []) if x is not None})
    raw_rows = res_row["rows_json"] if res_row and res_row.get("rows_json") is not None else []
    if isinstance(raw_rows, str):
        raw_rows = json.loads(raw_rows)
    missing_obj = res_row["missing_json"] if res_row and res_row.get("missing_json") is not None else {}
    if isinstance(missing_obj, str):
        missing_obj = json.loads(missing_obj)
    fields = measured_fields(spec)
    missing = {f: int(missing_obj[f]) for f in fields if missing_obj and missing_obj.get(f)}
    records_count = int(missing_obj.get("records", 0)) if missing_obj else 0

    more = len(raw_rows) > spec.limit
    float_cols = _float_columns(spec)

    def _safe_float(val: float | Decimal) -> float:
        try:
            return float(val)
        except OverflowError:
            return -math.inf if val < 0 else math.inf

    rows = [
        {
            k: _safe_float(v)
            if (k in float_cols and isinstance(v, (int, float, Decimal)) and not isinstance(v, bool))
            else _clean_num(v)
            for k, v in dict(r).items()
        }
        for r in raw_rows[: spec.limit]
    ]
    title, plain = plain_description(spec)
    if spec.series_by:
        # Said of every series: whether it applies would depend on records that aren't in the answer.
        plain += (
            f" Each {spec.series_by} shows the figures as they stood at its end, also when nothing new was booked in it."
            " Periods after the latest new snapshot, or still to come without one, are not listed, which doesn't mean that there is nothing: use as_of for those."
        )
    if more:
        plain += f" Only the first {spec.limit} rows are shown; there are more, so don't add them up or call them all."
    if missing:
        plain += _missing_words(missing, records_count)
    cols = output_columns(spec)
    ref = query_ref(spec)
    evidence: dict[str, Any] = {
        "kind": "sql_aggregate",
        "title": title,
        "plain_query": plain,
        "sql": display_sql,
        # The question itself, so that a person can put it on their Home page and have it asked again.
        "query": {**spec.model_dump(mode="json", exclude_none=True, exclude_defaults=True), "limit": spec.limit},
        "columns": cols,
        "rows": rows,
        **({"truncated": True} if more else {}),
        **({"missing": missing} if missing else {}),
        **({"as_of": spec.as_of} if spec.as_of else {}),
        **({"compare_to": spec.compare_to} if spec.compare_to else {}),
        **({"series_by": spec.series_by} if spec.series_by else {}),
    }
    return {
        "ref": ref,
        "title": title,
        "plain_query": plain,
        "columns": cols,
        "rows": rows,
        "contributing_labels": contributing,
        "evidence": evidence,
    }
