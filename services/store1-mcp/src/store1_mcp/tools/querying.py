from __future__ import annotations

from typing import Any

import psycopg
from conclave_mcp_kit import CoreClient, labeled_result, labeled_tx, refused, text_result
from mcp.types import CallToolResult

from store1_mcp.query.errors import QueryError
from store1_mcp.query.fields import ALL_FIELDS, GROUP_FIELDS, NUMERIC_FIELDS
from store1_mcp.query.limits import ALLOWED_KINDS, FILTER_OPS, MEASURE_OPS, SERIES_GRAINS
from store1_mcp.query.parsing import parse_spec
from store1_mcp.query.running import execute_query
from store1_mcp.settings import SERVER, store_url


def add_querying_tools(server, core: CoreClient | None, guard) -> None:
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
