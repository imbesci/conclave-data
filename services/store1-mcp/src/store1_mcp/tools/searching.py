from __future__ import annotations

from conclave_mcp_kit import CoreClient, labeled_result, labeled_tx, refused
from mcp.types import CallToolResult

from store1_mcp.results import _item
from store1_mcp.settings import SERVER, store_url


def add_searching_tools(server, core: CoreClient | None, guard) -> None:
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
