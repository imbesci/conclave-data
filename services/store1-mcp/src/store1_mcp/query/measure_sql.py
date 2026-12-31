from __future__ import annotations

from typing import Any

from store1_mcp.query.errors import QueryError
from store1_mcp.query.fields import CATALOG
from store1_mcp.query.specs import HavingSpec, MeasureSpec, QuerySpec
from store1_mcp.query.where_sql import _parse_number


def _numeric_measure_fields(spec: QuerySpec) -> list[str]:
    """Distinct numeric fields referenced by any measure (including count/count_distinct on numeric fields)."""
    used = [f for m in spec.measures for f in (m.field, m.weight_field) if f and CATALOG[f].kind == "number"]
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
        return f"count(distinct {_col(m.field)})"
    expr = _col(m.field)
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
        wexpr = _col(m.weight_field)
        return (
            f"(sum(({expr}) * ({wexpr})) / nullif(sum(case when ({expr}) is not null then ({wexpr}) end), 0))"
        )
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
