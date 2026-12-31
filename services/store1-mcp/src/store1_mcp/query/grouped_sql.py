from __future__ import annotations

from typing import Any

from store1_mcp.query.base_sql import _base_cte_sql
from store1_mcp.query.fields import CATALOG
from store1_mcp.query.measure_sql import _having_sql, _measure_sql
from store1_mcp.query.specs import QuerySpec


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

    extra_exprs: list[str] = []
    for idx, r in enumerate(spec.ratios):
        if r.multiply_by == 1.0:
            extra_exprs.append(
                f'("{r.numerator}"::numeric / nullif("{r.denominator}"::numeric, 0)) as "{r.name}"'
            )
        else:
            mk = f"{p}rm_{idx}"
            params[mk] = r.multiply_by
            extra_exprs.append(
                f'(("{r.numerator}"::numeric / nullif("{r.denominator}"::numeric, 0)) * %({mk})s) as "{r.name}"'
            )
    part = 'partition by "period"' if include_period else ""
    for s_m in spec.share_of_total:
        extra_exprs.append(
            f'("{s_m}"::numeric / nullif(sum("{s_m}"::numeric) over ({part}), 0)) as "{s_m}_share"'
        )

    enriched_select = ", ".join(["*", *extra_exprs]) if extra_exprs else "*"
    enriched_cte = f"""
    {p}enriched as (
      select {enriched_select}
      from {p}grouped
    )"""
    return f"{grouped_cte},{enriched_cte}"


def build_sql(spec: QuerySpec, permitted: list[int]) -> tuple[str, str, dict[str, Any]]:
    """Build ``(data_sql, labels_sql, params)`` for ``spec``."""
    params: dict[str, Any] = {"permitted": list(permitted), "kind": spec.kind, "limit": spec.limit + 1}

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
            from_clause = (
                "from compare_keys k left join cur_enriched c on true left join pri_enriched p on true"
            )
            sel_parts = []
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

        having_sql = ""
        if spec.having:
            h_clauses = [_having_sql(h, params, i) for i, h in enumerate(spec.having)]
            having_sql = "where " + " and ".join(h_clauses)

        if spec.sort_by:
            order_sql = "order by " + ", ".join(f'"{s.field}" {s.direction} nulls last' for s in spec.sort_by)
        else:
            first_m = spec.measures[0].name
            order_sql = f'order by "{first_m}" desc nulls last'

        common_ctes = f"with {cur_cte}, {pri_cte}, {cur_agg}, {pri_agg}, {keys_cte}"
        data_sql = f"""
        {common_ctes},
        compared as (
          select {", ".join(sel_parts)}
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
        order_sql = "order by " + ", ".join(f'"{s.field}" {s.direction} nulls last' for s in spec.sort_by)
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
        f', count(distinct record_id) filter (where {CATALOG[f].sql_expr} is null)::int as "{f}"'
        for f in measured_fields(spec)
    )
    return f"with {ctes} select count(distinct record_id)::int as records{counts} from {rows}", params
