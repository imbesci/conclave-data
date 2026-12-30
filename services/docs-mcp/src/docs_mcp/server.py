"""Store 2 MCP server: semantic search over documents (pgvector), filtered by row-level security."""

from __future__ import annotations

import asyncio
import json
import os
from collections import defaultdict
from typing import Any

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

from .embed import embedder, to_pgvector

SERVER = "docs"
_vector_version: tuple[int, ...] | None = None


def store_url() -> str:
    return os.environ.get("DOCS_URL", "postgresql://conclave_mcp_reader@localhost:5432/conclave_docs")


async def _ensure_vector_version(conn) -> tuple[int, ...]:
    global _vector_version
    if _vector_version is None:
        row = await (await conn.execute("select extversion from pg_extension where extname = 'vector'")).fetchone()
        _vector_version = tuple(int(x) for x in row["extversion"].split(".")[:2]) if row else (0, 0)
    return _vector_version


def _tune_ann_sql(version: tuple[int, ...]) -> str:
    if version >= (0, 8):
        return "select set_config('hnsw.ef_search', '200', true), set_config('hnsw.iterative_scan', 'relaxed_order', true)"
    return "select set_config('hnsw.ef_search', '200', true)"


async def _tune_ann(conn) -> None:
    """Row-level security filters after the index scan. pgvector 0.8+ keeps scanning until it has enough rows;
    older versions get a wider candidate list instead."""
    ver = await _ensure_vector_version(conn)
    await conn.execute(_tune_ann_sql(ver))


def _render_export_markdown(docs: list[dict[str, Any]], chunks: list[dict[str, Any]]) -> tuple[bytes, list[int]]:
    """Group ordered chunks by doc_id in O(C + D) and render one combined markdown artifact + sorted label IDs."""
    chunks_by_doc: dict[str, list[str]] = defaultdict(list)
    chunk_labels: set[int] = set()
    for c in chunks:
        chunks_by_doc[c["doc_id"]].append(c["text"])
        chunk_labels.add(int(c["label_id"]))
    parts = [
        f"# {d['title']}\n\n<!-- {d['doc_id']} -->\n\n{'\n\n'.join(chunks_by_doc[d['doc_id']])}\n"
        for d in docs
    ]
    label_ids = sorted({int(d["label_id"]) for d in docs} | chunk_labels)
    return "\n".join(parts).encode(), label_ids


def create(core: CoreClient | None = None, artifacts: ArtifactStore | None = None, jwks: dict | None = None):
    core = core or CoreClient(SERVER)
    artifacts = artifacts or ArtifactStore()
    guard = Guard(SERVER, core)
    emb = embedder()
    server = build_server(
        SERVER,
        "Research and credit documents. search finds passages by meaning; read returns a whole document. Results are "
        "filtered to what everyone in the space may see.",
        jwks=jwks,
        ready=lambda: connect_sync(store_url()).close(),
    )

    @server.tool(
        name="search",
        description="Search the firm's document library by meaning, such as research reports, investment and credit memos, credit "
        "reviews, board packs, playbooks and outlooks. Returns the best k passages with their document ids. Start here for "
        "what the firm has written on a subject. Not for files people uploaded to this conversation, nor for figures that "
        "the data warehouse holds.",
    )
    async def search(query: str, k: int = 8) -> CallToolResult:
        k = max(1, min(k, 25))
        # Authorize strictly before embedding so revoked/unauthorized callers never invoke paid Bedrock APIs.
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
            return text_result("no such document", is_error=True)
        chunks = doc["chunks"]
        if isinstance(chunks, str):
            chunks = json.loads(chunks)
        full_text = "\n\n".join(c["text"] for c in chunks)
        pages = sorted({c["page"] for c in chunks if c["page"] is not None})
        chunk_labels = sorted({int(c["label_id"]) for c in chunks if int(c["label_id"]) != int(doc["label_id"])})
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
            "label_id": doc["label_id"],
            "title": doc["title"],
            "source": doc["source"],
            "text": full_text,
            "_evidence": ev,
        }
        if pages:
            item["pages"] = len(pages)
        return await labeled_result(call, core, SERVER, [item], extra_label_ids=chunk_labels)

    @server.tool(
        name="export",
        description="Export library documents as one markdown artifact that the sandbox can load, to work through long or "
        "many documents in Python. Returns the artifact id, not the text.",
    )
    async def export(doc_ids: list[str], name: str = "documents.md") -> CallToolResult:
        try:
            call = await guard.check("export")
        except PermissionError as exc:
            return refused(exc)
        permitted = list(call.permitted)
        async with labeled_tx(store_url(), permitted, application_name=call.claims.task_id) as conn:
            docs = await (
                await conn.execute(
                    "select doc_id, title, label_id from document where doc_id = any(%s) and label_id = any(%s::int[]) order by doc_id",
                    (doc_ids, permitted),
                )
            ).fetchall()
            if not docs:
                return text_result("nothing to export", is_error=True)
            found_ids = [d["doc_id"] for d in docs]
            chunks = await (
                await conn.execute(
                    "select doc_id, text, label_id from chunk where doc_id = any(%s) and label_id = any(%s::int[]) order by doc_id, ord",
                    (found_ids, permitted),
                )
            ).fetchall()
        data, label_ids = _render_export_markdown(docs, chunks)
        uri = await artifacts.put(call.claims.space, call.claims.epoch, name, data)
        artifact_id = await core.create_artifact(
            space_id=call.claims.space, epoch=call.claims.epoch, task_id=call.claims.task_id,
            label_ids=label_ids, uri=uri, kind="markdown", name=name, size_bytes=len(data),
        )
        return await labeled_result(
            call, core, SERVER, [], extra_label_ids=label_ids, artifact_ids=[artifact_id],
            payload=[{"artifact_id": artifact_id, "documents": [d["doc_id"] for d in docs]}],
        )

    return server


def main() -> None:
    from .changes import start_change_watcher

    core = CoreClient(SERVER)
    watcher_core = CoreClient(SERVER)
    stop = start_change_watcher(watcher_core, store_url)
    try:
        serve(create(core=core), 8202)
    finally:
        stop.set()
