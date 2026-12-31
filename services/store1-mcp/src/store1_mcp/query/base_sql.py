from __future__ import annotations

import datetime as dt
from typing import Any

from store1_mcp.query.fields import CATALOG
from store1_mcp.query.specs import QuerySpec
from store1_mcp.query.where_sql import _compile_filter, _parse_date


def _period_base_sql(
    spec: QuerySpec, params: dict[str, Any], p, mat, extra_nums, user_where
) -> tuple[str, str, list[str]]:
    grain = spec.series_by
    period_span = {"day": "1 day", "month": "1 month", "quarter": "3 months"}[grain]
    period_end = (
        f"(date_trunc('{grain}', as_of::timestamp) + interval '{period_span}' - interval '1 day')::date"
    )
    end_bound = ""
    if spec.end_date:
        params[f"{p}end_date"] = _parse_date(spec.end_date, "end_date")
        end_bound = f"and as_of <= %({p}end_date)s"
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
        return _period_base_sql(spec, params, p, mat, extra_nums, user_where)

    target_date = as_of_override or spec.as_of
    if target_date:
        params[f"{p}as_of"] = _parse_date(target_date, "as_of")
        if not filter_clauses:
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
