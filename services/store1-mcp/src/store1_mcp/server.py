"""Store 1 MCP server: the structured warehouse.

Every query runs on a fresh connection as the reader role with the epoch's permitted labels set, so Postgres
row-level security decides what comes back. Aggregates carry the labels of every row that went into them.
"""

from __future__ import annotations

import csv
import io
import json
import math
import os
import re
from decimal import Decimal
from typing import Any

import psycopg
from conclave_mcp_kit import (
    ArtifactStore,
    CoreClient,
    Guard,
    build_server,
    labeled_result,
    labeled_tx,
    refused,
    serve,
    text_result,
)
from conclave_mcp_kit.stores import connect_sync
from mcp.types import CallToolResult

from store1_mcp.query_engine import (
    ALL_FIELDS,
    ALLOWED_KINDS,
    FILTER_OPS,
    GROUP_FIELDS,
    MEASURE_OPS,
    NUMERIC_FIELDS,
    SERIES_GRAINS,
    QueryError,
    execute_query,
    num_json,
    parse_spec,
)

SERVER = "store1"
ALLOWED_FIELDS = {"notional", "pnl", "exposure", "limit"}
ALLOWED_GROUPS = {"issuer", "book", "sector", "desk", "rating"}
_CSV_FORMULA_TRIGGERS = ("=", "+", "-", "@")
_CSV_PLAIN_NUMBER_RE = re.compile(r"^-?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?$")


def _csv_cell(val: Any) -> Any:
    """Neutralize spreadsheet formula triggers in CSV cells while keeping real numbers (including negatives) as numbers."""
    if val is None:
        return ""
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float, Decimal)):
        return val if math.isfinite(val) else f"'{val}"
    text = str(val)
    if not text:
        return ""
    if _CSV_PLAIN_NUMBER_RE.fullmatch(text):
        return text
    if text.startswith(("\t", "\r", "\n")) or text.lstrip(" \t\r\n").startswith(_CSV_FORMULA_TRIGGERS):
        return "'" + text
    return text


def store_url() -> str:
    return os.environ.get("STORE1_URL", "postgresql://conclave_mcp_reader@localhost:5432/conclave_store1")


def _item(row: dict, *, query: str = "") -> dict:
    return {
        "id": row["record_id"],
        "record_id": row["record_id"],
        "label_id": row["label_id"],
        "kind": row["kind"],
        "title": row["title"],
        "data": row["body"],
        "_evidence": {
            "kind": "sql_row",
            "table": "record",
            "record_id": row["record_id"],
            "record_kind": row["kind"],
            "title": row["title"],
            "fields": row["body"],
        },
    }


def create(core: CoreClient | None = None, artifacts: ArtifactStore | None = None, jwks: dict | None = None):
    core = core or CoreClient(SERVER)
    artifacts = artifacts or ArtifactStore()
    guard = Guard(SERVER, core)
    server = build_server(
        SERVER,
        "Structured warehouse: credit exposures, positions, deals and committee memos. Results are filtered to "
        "what everyone in the space may see.",
        jwks=jwks,
        ready=lambda: connect_sync(store_url()).close(),
    )

    @server.tool(
        name="search",
        description="Full-text search over the firm's data warehouse for records of a company, issuer, deal or position. "
        "Returns records with their ids. For totals, rankings, breakdowns or changes over time use the query tool instead. "
        "kind: exposure, position, deal, memo, note.",
    )
    async def search(query: str, kind: str | None = None, limit: int = 10) -> CallToolResult:
        try:
            call = await guard.check("search")
        except PermissionError as exc:
            return refused(exc)
        limit = max(1, min(limit, 50))
        async with labeled_tx(store_url(), call.permitted, application_name=call.claims.task_id) as conn:
            rows = await (
                await conn.execute(
                    """
                    select record_id, kind, title, body, label_id
                    from record
                    where label_id = any(%(permitted)s::int[])
                      and (%(q)s = '' or tsv @@ websearch_to_tsquery('english', %(q)s))
                      and (%(kind)s::text is null or kind = %(kind)s)
                    order by ts_rank(tsv, websearch_to_tsquery('english', %(q)s)) desc, record_id
                    limit %(limit)s
                    """,
                    {"permitted": list(call.permitted), "q": query.strip(), "kind": kind, "limit": limit},
                )
            ).fetchall()
        return await labeled_result(call, core, SERVER, [_item(r, query=query.strip()) for r in rows])

    @server.tool(
        name="get",
        description="Read one warehouse record by its id, such as one that is cited. Search returns whole records already.",
    )
    async def get(record_id: str) -> CallToolResult:
        try:
            call = await guard.check("get")
        except PermissionError as exc:
            return refused(exc)
        async with labeled_tx(store_url(), call.permitted, application_name=call.claims.task_id) as conn:
            row = await (
                await conn.execute(
                    "select record_id, kind, title, body, label_id from record where record_id = %s and label_id = any(%s::int[])",
                    (record_id, list(call.permitted)),
                )
            ).fetchone()
        if not row:
            return text_result(
                json.dumps(
                    {
                        "error": "no such record",
                        "lookup_tools": ["store1__search"],
                        "hint": "Call store1__search to find readable warehouse record_ids.",
                    }
                ),
                is_error=True,
            )
        return await labeled_result(call, core, SERVER, [_item(row)])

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

    @server.tool(
        name="query",
        description=(
            "Answer a question of figures from the firm's data warehouse: portfolio and loan book totals, concentration, limit "
            "utilization, top holdings, breakdowns by sector, rating or issuer, and changes over time. "
            "Flexible analytical query over warehouse records with typed filters, multiple measures, ratios of totals, "
            "share of total, HAVING conditions on totals, sorting, limits, and point-in-time/time-series/period-over-period history. "
            f"kind: {sorted(ALLOWED_KINDS)}. "
            f"fields: {ALL_FIELDS} (numeric: {NUMERIC_FIELDS}; group_by: {GROUP_FIELDS}). "
            f"filters: [{{field, op, value}}] with op in {list(FILTER_OPS)}. "
            f"measures: [{{name, op, field?, weight_field?}}] with op in {list(MEASURE_OPS)}. "
            "ratios: [{name, numerator, denominator, multiply_by?}] computed on aggregated totals (not row averages). "
            "share_of_total: [measure_name,...] emits <name>_share. "
            "having: [{measure, op, value}]. sort_by: [{field, direction:'asc'|'desc'}]. limit: 1..200. "
            f"history: as_of ('YYYY-MM-DD'), compare_to ('YYYY-MM-DD' for prior/change/pct_change vs as_of or latest), "
            f"or series_by ({list(SERIES_GRAINS)}, optional start_date/end_date). "
            "Example: kind='exposure', group_by=['sector'], filters=[{field:'rating',op:'in',value:['BB','BBB']}], "
            "measures=[{name:'total_exp',op:'sum',field:'exposure'},{name:'total_lim',op:'sum',field:'limit'}], "
            "ratios=[{name:'utilization',numerator:'total_exp',denominator:'total_lim'}], share_of_total=['total_exp']."
        ),
    )
    async def query(
        kind: str,
        measures: list[dict[str, Any]],
        filters: list[dict[str, Any]] | None = None,
        group_by: list[str] | None = None,
        ratios: list[dict[str, Any]] | None = None,
        share_of_total: list[str] | None = None,
        having: list[dict[str, Any]] | None = None,
        sort_by: list[dict[str, Any]] | None = None,
        limit: int = 50,
        as_of: str | None = None,
        series_by: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        compare_to: str | None = None,
    ) -> CallToolResult:
        try:
            call = await guard.check("query")
        except PermissionError as exc:
            return refused(exc)
        try:
            spec = parse_spec(
                {
                    "kind": kind,
                    "measures": measures,
                    "filters": filters or [],
                    "group_by": group_by or [],
                    "ratios": ratios or [],
                    "share_of_total": share_of_total or [],
                    "having": having or [],
                    "sort_by": sort_by or [],
                    "limit": limit,
                    "as_of": as_of,
                    "series_by": series_by,
                    "start_date": start_date,
                    "end_date": end_date,
                    "compare_to": compare_to,
                }
            )
        except QueryError as exc:
            return text_result(f"invalid query: {exc}", is_error=True)

        try:
            async with labeled_tx(store_url(), call.permitted, application_name=call.claims.task_id) as conn:
                res = await execute_query(conn, spec, list(call.permitted))
        except psycopg.errors.QueryCanceled:
            return text_result("query timed out; narrow filters or date range and try again", is_error=True)

        return await labeled_result(
            call,
            core,
            SERVER,
            [],
            extra_label_ids=res["contributing_labels"],
            payload=res["rows"],
            extra_object_ref=res["ref"],
            extra_evidence=res["evidence"],
            summary=f"Ref: {res['ref']} — {res['plain_query']}",
        )

    @server.tool(
        name="export",
        description="Export matching warehouse records as a CSV artifact that the sandbox can load, for charts, models or "
        "analysis in Python over many rows. Returns the artifact id, not the rows.",
    )
    async def export(query: str, kind: str | None = None, name: str = "store1-export.csv") -> CallToolResult:
        try:
            call = await guard.check("export")
        except PermissionError as exc:
            return refused(exc)
        async with labeled_tx(store_url(), call.permitted, application_name=call.claims.task_id) as conn:
            rows = await (
                await conn.execute(
                    """
                    select record_id, kind, title, body, label_id from record
                    where label_id = any(%(permitted)s::int[])
                      and (%(q)s = '' or tsv @@ websearch_to_tsquery('english', %(q)s))
                      and (%(kind)s::text is null or kind = %(kind)s)
                    order by record_id limit 5001
                    """,
                    {"permitted": list(call.permitted), "q": query.strip(), "kind": kind},
                )
            ).fetchall()
        if not rows:
            return text_result(
                json.dumps(
                    {
                        "error": "nothing matched",
                        "query": query,
                        "kind": kind,
                        "lookup_tools": ["store1__search"],
                        "hint": "Broaden query/kind or call store1__search first to verify matching warehouse records.",
                    }
                ),
                is_error=True,
            )
        more, rows = len(rows) > 5000, rows[:5000]
        fields = sorted({k for r in rows for k in r["body"]})
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow([_csv_cell(col) for col in ("record_id", "kind", "title", *fields)])
        for r in rows:
            writer.writerow(
                [
                    _csv_cell(v)
                    for v in (r["record_id"], r["kind"], r["title"], *(r["body"].get(f, "") for f in fields))
                ]
            )
        data = buf.getvalue().encode()
        label_ids = sorted({r["label_id"] for r in rows})
        uri = await artifacts.put(call.claims.space, call.claims.epoch, name, data)
        artifact_id = await core.create_artifact(
            space_id=call.claims.space,
            epoch=call.claims.epoch,
            task_id=call.claims.task_id,
            label_ids=label_ids,
            uri=uri,
            kind="csv",
            name=name,
            size_bytes=len(data),
        )
        return await labeled_result(
            call,
            core,
            SERVER,
            [],
            extra_label_ids=label_ids,
            artifact_ids=[artifact_id],
            summary=f"exported {len(rows)} rows to {artifact_id}"
            + (
                " (more records match; only the first 5,000 are in the file, so narrow the search for the rest)"
                if more
                else ""
            ),
            payload=[
                {
                    "artifact_id": artifact_id,
                    "rows": len(rows),
                    "columns": ["record_id", "kind", "title", *fields],
                }
            ],
        )

    return server


def main() -> None:
    from store1_mcp.changes import start_change_watcher

    core = CoreClient(SERVER)
    watcher_core = CoreClient(SERVER)
    stop = start_change_watcher(watcher_core, store_url)
    try:
        serve(create(core=core), 8201)
    finally:
        stop.set()
