from __future__ import annotations

from typing import Any

from store1_mcp.query.base_sql import _base_cte_sql
from store1_mcp.query.fields import CATALOG
from store1_mcp.query.grouped_sql import _aggregate_block, measured_fields
from store1_mcp.query.measure_sql import _having_sql, _numeric_measure_fields
from store1_mcp.query.specs import QuerySpec


def _numeric_columns(spec: QuerySpec, sel_parts: list[str]) -> None:
    additive_names = {m.name for m in spec.measures if m.op in ("sum", "count", "count_distinct")}
    metric_names = [m.name for m in spec.measures] + [r.name for r in spec.ratios]
    for col in metric_names:
        sel_parts.append(f'c."{col}" as "{col}"')
        sel_parts.append(f'p."{col}" as "{col}_prior"')
        if col in additive_names:
            sel_parts.append(
                f'(coalesce(c."{col}"::numeric, 0) - coalesce(p."{col}"::numeric, 0)) as "{col}_change"'
            )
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


def _combined_select(
    spec: QuerySpec,
    params: dict[str, Any],
    m_fields,
    cur_cte,
    cur_taint,
    pri_cte,
    pri_taint,
    cur_agg,
    pri_agg,
    _missing_select,
) -> tuple[str, str, dict[str, Any]]:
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
    _numeric_columns(spec, sel_parts)

    having_sql = ""
    if spec.having:
        h_clauses = [_having_sql(h, params, i) for i, h in enumerate(spec.having)]
        having_sql = "where " + " and ".join(h_clauses)

    if spec.sort_by:
        order_sql = "order by " + ", ".join(f'"{s.field}" {s.direction} nulls last' for s in spec.sort_by)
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
          select {", ".join(sel_parts)}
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
          select {", ".join(sel_parts)}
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

        return _combined_select(
            spec, params, m_fields, cur_cte, cur_taint, pri_cte, pri_taint, cur_agg, pri_agg, _missing_select
        )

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
        order_sql = "order by " + ", ".join(f'"{s.field}" {s.direction} nulls last' for s in spec.sort_by)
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
