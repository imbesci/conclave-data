from __future__ import annotations

import datetime as dt
import json
import math
from decimal import Decimal
from typing import Any

from store1_mcp.query.combined_sql import build_combined_sql
from store1_mcp.query.describing import _missing_words, output_columns, plain_description, query_ref
from store1_mcp.query.grouped_sql import measured_fields
from store1_mcp.query.limits import STATEMENT_TIMEOUT_MS
from store1_mcp.query.specs import QuerySpec


def _clean_num(val: Any) -> Any:
    if isinstance(val, Decimal):
        return float(val)
    if isinstance(val, dt.date):
        return val.isoformat()
    return val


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
        "query": {
            **spec.model_dump(mode="json", exclude_none=True, exclude_defaults=True),
            "limit": spec.limit,
        },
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
