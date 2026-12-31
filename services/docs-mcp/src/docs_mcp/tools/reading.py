from __future__ import annotations

import json

from conclave_mcp_kit import CoreClient, labeled_result, labeled_tx, refused, text_result
from mcp.types import CallToolResult

from docs_mcp.settings import SERVER, store_url


def add_reading_tools(server, core: CoreClient | None, guard) -> None:
    @server.tool(
        name="read",
        description="Read one whole document of the firm's library by the doc_id that search returned. Use it when passages "
        "aren't enough: full terms, tables, or the context of a statement.",
    )
    async def read(doc_id: str) -> CallToolResult:
        try:
            call = await guard.check("read")
        except PermissionError as exc:
            return refused(exc)
        permitted = list(call.permitted)
        async with labeled_tx(store_url(), permitted, application_name=call.claims.task_id) as conn:
            doc = await (
                await conn.execute(
                    """
                    select d.doc_id, d.title, d.source, d.label_id,
                           coalesce(
                             (select json_agg(
                                json_build_object('page', c.page, 'text', c.text, 'label_id', c.label_id)
                                order by c.ord
                              )
                              from chunk c
                              where c.doc_id = d.doc_id and c.label_id = any(%s::int[])),
                             '[]'::json
                           ) as chunks
                    from document d
                    where d.doc_id = %s and d.label_id = any(%s::int[])
                    """,
                    (permitted, doc_id, permitted),
                )
            ).fetchone()
        if not doc:
            return text_result(
                json.dumps(
                    {
                        "error": "no such document",
                        "lookup_tools": ["docs__search"],
                        "hint": "Call docs__search to find readable doc_id values.",
                    }
                ),
                is_error=True,
            )
        chunks = doc["chunks"]
        if isinstance(chunks, str):
            chunks = json.loads(chunks)
        full_text = "\n\n".join(c["text"] for c in chunks)
        pages = sorted({c["page"] for c in chunks if c["page"] is not None})
        chunk_labels = sorted(
            {int(c["label_id"]) for c in chunks if int(c["label_id"]) != int(doc["label_id"])}
        )
        ev: dict = {
            "kind": "passage",
            "doc_id": doc["doc_id"],
            "title": doc["title"],
            "source": doc["source"],
            "text": full_text[:8000],
        }
        if pages:
            ev["page"] = pages[0]
            ev["pages"] = len(pages)
        item = {
            "id": doc["doc_id"],
            "doc_id": doc["doc_id"],
            "label_id": doc["label_id"],
            "title": doc["title"],
            "source": doc["source"],
            "text": full_text,
            "_evidence": ev,
        }
        if pages:
            item["pages"] = len(pages)
        return await labeled_result(call, core, SERVER, [item], extra_label_ids=chunk_labels)
