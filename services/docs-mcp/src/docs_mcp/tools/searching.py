from __future__ import annotations

import asyncio

from conclave_mcp_kit import CoreClient, labeled_result, labeled_tx, refused
from mcp.types import CallToolResult

from docs_mcp.embed import to_pgvector
from docs_mcp.settings import SERVER, store_url
from docs_mcp.vector_search import _ensure_vector_version, _tune_ann_sql


def add_searching_tools(server, core: CoreClient | None, emb, guard) -> None:
    @server.tool(
        name="search",
        description="Search the firm's document library by meaning, such as research reports, investment and credit memos, credit "
        "reviews, board packs, playbooks and outlooks. Returns the best k passages with their document ids. Start here for "
        "what the firm has written on a subject. Not for files people uploaded to this conversation, nor for figures that "
        "the data warehouse holds.",
    )
    async def search(query: str, k: int = 8) -> CallToolResult:
        k = max(1, min(k, 25))
        try:
            call = await guard.check("search")
        except PermissionError as exc:
            return refused(exc)
        [vec] = await asyncio.to_thread(emb.embed, [query])
        vec_str = to_pgvector(vec)
        permitted = list(call.permitted)
        search_sql = """
            select c.chunk_id, c.doc_id, d.title, c.ord, c.page, c.text, c.label_id,
                   1 - (c.embedding <=> %s::vector) as score
            from chunk c join document d using (doc_id)
            where c.label_id = any(%s::int[]) and d.label_id = any(%s::int[])
            order by c.embedding <=> %s::vector
            limit %s
        """
        search_params = (vec_str, permitted, permitted, vec_str, k)
        async with labeled_tx(store_url(), permitted, application_name=call.claims.task_id) as conn:
            ver = await _ensure_vector_version(conn)
            tune_sql = _tune_ann_sql(ver)
            if hasattr(conn, "pipeline"):
                async with conn.pipeline():
                    await conn.execute(tune_sql)
                    cur = await conn.execute(search_sql, search_params)
                    rows = await cur.fetchall()
            else:
                await conn.execute(tune_sql)
                rows = await (await conn.execute(search_sql, search_params)).fetchall()
        items = []
        for r in rows:
            ev: dict = {
                "kind": "passage",
                "doc_id": r["doc_id"],
                "chunk_id": r["chunk_id"],
                "title": r["title"],
                "passage": r["ord"],
                "text": r["text"],
                "score": round(float(r["score"]), 4),
            }
            item: dict = {
                "id": r["chunk_id"],
                "label_id": r["label_id"],
                "doc_id": r["doc_id"],
                "title": r["title"],
                "passage": r["ord"],
                "text": r["text"],
                "score": round(float(r["score"]), 4),
                "_evidence": ev,
            }
            if r["page"] is not None:
                ev["page"] = r["page"]
                item["page"] = r["page"]
            items.append(item)
        return await labeled_result(call, core, SERVER, items)
