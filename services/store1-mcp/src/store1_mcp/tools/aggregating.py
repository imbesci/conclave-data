from __future__ import annotations

import json
from decimal import Decimal

from conclave_mcp_kit import CoreClient, labeled_result, labeled_tx, refused, text_result
from mcp.types import CallToolResult

from store1_mcp.query.numbers import num_json
from store1_mcp.settings import ALLOWED_FIELDS, ALLOWED_GROUPS, SERVER, store_url


def add_aggregating_tools(server, core: CoreClient | None, guard) -> None:
    @server.tool(
        name="aggregate",
        description="Simple sum of one numeric field over records of one kind, grouped by one field. "
        f"sum_field: {sorted(ALLOWED_FIELDS)}; group_by: {sorted(ALLOWED_GROUPS)}. "
        "missing in a group counts records whose figure is not a number, so they are not in its total. "
        "Use the query tool instead when you need filters, multiple measures, ratios, share of total, sorting, limits, or history.",
    )
    async def aggregate(kind: str, sum_field: str, group_by: str) -> CallToolResult:
        try:
            call = await guard.check("aggregate")
        except PermissionError as exc:
            return refused(exc)
        if sum_field not in ALLOWED_FIELDS or group_by not in ALLOWED_GROUPS:
            return text_result(
                json.dumps(
                    {
                        "error": "unsupported field",
                        "invalid_parameters": [
                            *(["sum_field"] if sum_field not in ALLOWED_FIELDS else []),
                            *(["group_by"] if group_by not in ALLOWED_GROUPS else []),
                        ],
                        "allowed_sum_fields": sorted(ALLOWED_FIELDS),
                        "allowed_group_by": sorted(ALLOWED_GROUPS),
                    }
                ),
                is_error=True,
            )
        async with labeled_tx(store_url(), call.permitted, application_name=call.claims.task_id) as conn:
            rows = await (
                await conn.execute(
                    f"""
                    select grp,
                           sum(val) as total,
                           count(*) as n,
                           count(*) - count(val) as missing,
                           array_agg(distinct label_id) as label_ids
                    from (
                      select body->>'{group_by}' as grp,
                             {num_json(sum_field)} as val,
                             label_id
                      from record
                      where label_id = any(%s::int[]) and kind = %s and body ? %s
                    ) s
                    group by 1 order by 2 desc nulls last
                    """,
                    (list(call.permitted), kind, sum_field),
                )
            ).fetchall()
        contributing = sorted({lid for r in rows for lid in r["label_ids"]})
        groups = [
            {
                "group": r["grp"],
                "total": float(r["total"]) if isinstance(r["total"], Decimal) else r["total"],
                "count": r["n"],
                **({"missing": r["missing"]} if r["missing"] else {}),
                "label_ids": r["label_ids"],
            }
            for r in rows
        ]
        agg_ref = f"agg:{kind}:{sum_field}:by:{group_by}"
        agg_ev = {
            "kind": "sql_aggregate",
            "title": f"SUM({sum_field}) on {kind} grouped by {group_by}",
            "sql": (
                f"SELECT body->>'{group_by}' AS grp, SUM({num_json(sum_field)}) AS total, COUNT(*) AS n "
                f"FROM record WHERE label_id = ANY($permitted) AND kind = '{kind}' AND body ? '{sum_field}' "
                "GROUP BY 1 ORDER BY 2 DESC NULLS LAST"
            ),
            "rows": [{k: v for k, v in g.items() if k != "label_ids"} for g in groups],
        }
        return await labeled_result(
            call,
            core,
            SERVER,
            [],
            extra_label_ids=contributing,
            payload=groups,
            extra_object_ref=agg_ref,
            extra_evidence=agg_ev,
        )
