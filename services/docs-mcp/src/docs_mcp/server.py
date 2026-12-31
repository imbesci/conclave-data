"""Store 2 MCP server: semantic search over documents (pgvector), filtered by row-level security."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import re
import uuid
from collections import defaultdict
from typing import Any

from conclave_contracts import CONCLAVE_META_KEY, ToolResultMeta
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
from conclave_mcp_kit.stores import connect, connect_sync
from mcp.types import CallToolResult, TextContent

from docs_mcp.embed import embedder, to_pgvector

SERVER = "docs"
_vector_version: tuple[int, ...] | None = None
_AWS_KEY_RE = re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")
_PEM_KEY_RE = re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")
_JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\b")


def store_url() -> str:
    return os.environ.get("DOCS_URL", "postgresql://conclave_mcp_reader@localhost:5432/conclave_docs")


def write_url() -> str:
    explicit = os.environ.get("DOCS_WRITE_URL") or os.environ.get("DOCS_INGEST_URL")
    if explicit:
        return explicit
    url = store_url()
    if "conclave_mcp_reader" in url:
        return url.replace("conclave_mcp_reader", "conclave_ingest", 1)
    return url


def _scan_publish_dlp(text: str, deny_regex: str = "") -> str | None:
    if not text:
        return None
    if _AWS_KEY_RE.search(text):
        return "blocked by DLP: contains AWS access key"
    if _PEM_KEY_RE.search(text):
        return "blocked by DLP: contains private key material"
    for m in _JWT_RE.finditer(text):
        hdr = m.group(0).split(".", 1)[0]
        try:
            pad = "=" * ((4 - len(hdr) % 4) % 4)
            decoded = json.loads(base64.urlsafe_b64decode(hdr + pad))
            if isinstance(decoded, dict) and ("alg" in decoded or "typ" in decoded):
                return "blocked by DLP: contains bearer token / JWT"
        except ValueError:
            continue
    extra = (deny_regex or "").strip() or os.environ.get("CONCLAVE_EXPORT_DENY_REGEX", "").strip()
    if extra:
        try:
            if re.search(extra, text, re.IGNORECASE):
                return "blocked by platform DLP policy"
        except re.error:
            return "blocked: invalid platform export_deny_regex"
    return None


def _chunk_text(body: str, max_chars: int = 1500) -> list[str]:
    paras = [p.strip() for p in re.split(r"\n\s*\n+", body.strip()) if p.strip()]
    if not paras:
        return [body.strip()]
    chunks: list[str] = []
    cur = ""
    for p in paras:
        if cur and len(cur) + len(p) + 2 > max_chars:
            chunks.append(cur)
            cur = p
        else:
            cur = f"{cur}\n\n{p}" if cur else p
        while len(cur) > max_chars:
            chunks.append(cur[:max_chars])
            cur = cur[max_chars:].strip()
    if cur:
        chunks.append(cur)
    return chunks


def _meta_result(
    call,
    payload: dict,
    *,
    status: str = "ok",
    approval_id: str | None = None,
    label_ids: list[int] | None = None,
    is_error: bool = False,
) -> CallToolResult:
    meta = ToolResultMeta(
        label_ids=label_ids or [],
        server=SERVER,
        epoch=call.claims.epoch,
        task_id=call.claims.task_id,
        status=status,
        approval_id=approval_id,
    )
    return CallToolResult(
        content=[TextContent(type="text", text=json.dumps(payload, default=str))],
        isError=is_error,
        _meta={CONCLAVE_META_KEY: meta.model_dump()},
    )


async def _ensure_vector_version(conn) -> tuple[int, ...]:
    global _vector_version
    if _vector_version is None:
        row = await (
            await conn.execute("select extversion from pg_extension where extname = 'vector'")
        ).fetchone()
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


def _render_export_markdown(
    docs: list[dict[str, Any]], chunks: list[dict[str, Any]]
) -> tuple[bytes, list[int]]:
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
                return text_result(
                    json.dumps(
                        {
                            "error": "nothing to export",
                            "doc_ids": doc_ids,
                            "lookup_tools": ["docs__search"],
                            "hint": "Call docs__search to obtain readable doc_id values before calling docs__export.",
                        }
                    ),
                    is_error=True,
                )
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
            space_id=call.claims.space,
            epoch=call.claims.epoch,
            task_id=call.claims.task_id,
            label_ids=label_ids,
            uri=uri,
            kind="markdown",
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
            payload=[{"artifact_id": artifact_id, "documents": [d["doc_id"] for d in docs]}],
        )

    @server.tool(
        name="publish",
        description="Publish a research note or credit memo into the firm's searchable document library with explicit ACG label_groups (from conclave__list_groups) or audience='firm_wide' when explicitly publishing unlabelled firm-wide content. Requires human approval by default; enforces DLP and IFC scoping.",
    )
    async def publish(
        title: str,
        body: str,
        source: str = "conclave",
        label_groups: list[str] | None = None,
        audience: str = "",
        call_id: str | None = None,
    ) -> CallToolResult:
        try:
            call = await guard.check("publish")
        except PermissionError as exc:
            return refused(exc)
        clean_title = (title or "").strip()[:240]
        clean_body = (body or "").strip()
        clean_source = (source or "conclave").strip()[:120] or "conclave"
        clean_audience = (audience or "").strip().lower()
        clean_call_id = (call_id or "").strip()[:200] or None
        if not clean_title or not clean_body:
            missing = [k for k, v in (("title", clean_title), ("body", clean_body)) if not v]
            return text_result(
                json.dumps({"error": "title and body are required", "missing_parameters": missing}),
                is_error=True,
            )
        if clean_audience and clean_audience != "firm_wide":
            return text_result(
                json.dumps(
                    {
                        "error": "audience may only be 'firm_wide' (or omit and specify label_groups)",
                        "invalid_parameters": ["audience"],
                        "lookup_tools": ["conclave__list_groups"],
                    }
                ),
                is_error=True,
            )

        rt_cfg = await core.runtime_config(max_age=2.0)
        dlp_err = _scan_publish_dlp(
            f"{clean_title}\n{clean_body}", str(rt_cfg.get("export_deny_regex") or "")
        )
        if dlp_err:
            return _meta_result(
                call, {"status": "declined", "reason": dlp_err}, status="declined", is_error=True
            )

        clean_groups = sorted({g.strip() for g in (label_groups or []) if isinstance(g, str) and g.strip()})
        if clean_groups and clean_audience == "firm_wide":
            return text_result(
                json.dumps(
                    {
                        "error": "pass either label_groups or audience='firm_wide', not both",
                        "invalid_parameters": ["label_groups", "audience"],
                    }
                ),
                is_error=True,
            )

        async def _resolve_and_verify_label() -> tuple[int, list[str], list[str], str] | CallToolResult:
            label_info = await core.label_set_info(call.claims.task_id)
            task_labels = sorted({int(x) for x in (label_info.get("label_ids") or [])})
            if clean_groups:
                lid = await core.intern_label(all_of=clean_groups)
                permitted = set(
                    (await core.epoch(call.claims.space, call.claims.epoch, max_age=0)).permitted_label_ids
                )
                if lid not in permitted:
                    return _meta_result(
                        call,
                        {
                            "status": "declined",
                            "reason": "target label_groups are outside this room's permitted scope",
                        },
                        status="declined",
                        is_error=True,
                    )
                if task_labels:
                    target_reads = await core.permitted_for_declared([clean_groups])
                    if not set(task_labels) <= target_reads:
                        return _meta_result(
                            call,
                            {
                                "status": "declined",
                                "reason": "target label_groups are less restrictive than the data this task has read",
                            },
                            status="declined",
                            is_error=True,
                        )
                return lid, clean_groups, [], f"Groups: {', '.join(clean_groups)}"
            if len(task_labels) == 1 and clean_audience != "firm_wide":
                lid = task_labels[0]
                lbl = await core.get_label(lid)
                if lbl.get("none_of"):
                    return _meta_result(
                        call,
                        {
                            "status": "declined",
                            "reason": "content with exclusion barrier labels cannot be published without explicit approved label_groups",
                        },
                        status="declined",
                        is_error=True,
                    )
                all_of = list(lbl.get("all_of") or [])
                any_of = list(lbl.get("any_of") or [])
                if all_of or any_of:
                    aud_desc = (
                        f"Groups (all): {', '.join(all_of)}"
                        if all_of
                        else f"Groups (any): {', '.join(any_of)}"
                    )
                    return lid, all_of, any_of, aud_desc
            if clean_audience == "firm_wide":
                if task_labels:
                    target_reads = await core.permitted_for_declared([[]])
                    if not set(task_labels) <= target_reads:
                        return _meta_result(
                            call,
                            {
                                "status": "declined",
                                "reason": "restricted task data cannot be published firm-wide",
                            },
                            status="declined",
                            is_error=True,
                        )
                lid = await core.intern_label(all_of=[])
                return lid, [], [], "Firm-wide (all employees)"
            if not task_labels or len(task_labels) == 1:
                return text_result(
                    json.dumps(
                        {
                            "error": "specify explicit label_groups (or audience='firm_wide' to publish to everyone in the firm)",
                            "missing_parameters": ["label_groups | audience"],
                            "lookup_tools": ["conclave__list_groups"],
                            "hint": "Call conclave__list_groups to retrieve valid ACG group_ids for label_groups, or set audience='firm_wide' if publishing unlabelled firm-wide content.",
                        }
                    ),
                    is_error=True,
                )
            return text_result(
                json.dumps(
                    {
                        "error": "task has multiple distinct source labels; pass explicit label_groups at least as restrictive as every source label",
                        "missing_parameters": ["label_groups"],
                        "lookup_tools": ["conclave__list_groups"],
                        "hint": "Call conclave__list_groups to select valid ACG group_ids covering every source read by this task.",
                    }
                ),
                is_error=True,
            )

        resolved = await _resolve_and_verify_label()
        if isinstance(resolved, CallToolResult):
            return resolved
        lid, doc_all_of, doc_any_of, audience_label = resolved

        doc_id = (
            f"doc_{hashlib.sha256(f'{call.claims.task_id}:{clean_call_id}'.encode()).hexdigest()[:12]}"
            if clean_call_id
            else f"doc_{uuid.uuid4().hex[:12]}"
        )

        def _audience_fields(all_of: list[str], any_of: list[str]) -> dict[str, Any]:
            if all_of and any_of:
                return {
                    "audience": f"Groups (all): {', '.join(all_of)}; (any): {', '.join(any_of)}",
                    "label_groups": all_of,
                    "label_any_of": any_of,
                }
            if all_of:
                return {"audience": f"Groups: {', '.join(all_of)}", "label_groups": all_of}
            if any_of:
                return {"audience": f"Groups (any): {', '.join(any_of)}", "label_any_of": any_of}
            return {"audience": "Firm-wide (all employees)", "label_groups": []}

        if clean_call_id:
            async with await connect(write_url(), application_name=call.claims.task_id) as conn:
                existing = await (
                    await conn.execute(
                        "select doc_id, title, source, label_id, acg_all_of, acg_any_of from document where doc_id = %s",
                        (doc_id,),
                    )
                ).fetchone()
                if existing:
                    cnt = await (
                        await conn.execute(
                            "select count(*)::int as n from chunk where doc_id = %s", (doc_id,)
                        )
                    ).fetchone()
                    ex_all = list(existing.get("acg_all_of") or [])
                    ex_any = list(existing.get("acg_any_of") or [])
                    return _meta_result(
                        call,
                        {
                            "ok": True,
                            "doc_id": existing["doc_id"],
                            "title": existing["title"],
                            "source": existing["source"],
                            "chunks": int((cnt or {}).get("n") or 0),
                            "label_id": existing["label_id"],
                            **_audience_fields(ex_all, ex_any),
                            "idempotent": True,
                        },
                        label_ids=[int(existing["label_id"])],
                    )

        gate_args = {
            "title": clean_title,
            "body": clean_body,
            "source": clean_source,
            **({"label_groups": clean_groups} if clean_groups else {}),
            **({"audience": clean_audience} if clean_audience else {}),
        }
        gate = await core.check_tool_approval(
            call.claims.task_id, f"{SERVER}.publish", gate_args, call_id=clean_call_id
        )
        if gate.get("status") == "approval_required":
            return _meta_result(
                call,
                {
                    "status": "approval_required",
                    "approval_id": gate.get("approval_id"),
                    "approver": gate.get("approver"),
                    "audience": audience_label,
                },
                status="approval_required",
                approval_id=gate.get("approval_id"),
            )
        if gate.get("status") not in ("ok", "approved"):
            return _meta_result(
                call,
                {"status": "declined", "reason": gate.get("reason") or "not approved"},
                status="declined",
                approval_id=gate.get("approval_id"),
                is_error=True,
            )

        rechecked = await _resolve_and_verify_label()
        if isinstance(rechecked, CallToolResult):
            return rechecked
        lid, doc_all_of, doc_any_of, audience_label = rechecked

        chunks = _chunk_text(clean_body)
        vecs = await asyncio.to_thread(emb.embed, chunks)
        async with await connect(write_url(), application_name=call.claims.task_id) as conn:
            inserted = await (
                await conn.execute(
                    """insert into document (doc_id, title, source, uri, acg_all_of, acg_any_of, label_id)
                       values (%s, %s, %s, %s, %s, %s, %s)
                       on conflict (doc_id) do nothing
                       returning doc_id""",
                    (
                        doc_id,
                        clean_title,
                        clean_source,
                        f"conclave://task/{call.claims.task_id}",
                        doc_all_of,
                        doc_any_of,
                        lid,
                    ),
                )
            ).fetchone()
            if inserted:
                for idx, (chunk_text, vec) in enumerate(zip(chunks, vecs, strict=True)):
                    await conn.execute(
                        """insert into chunk (chunk_id, doc_id, ord, text, embedding, label_id)
                           values (%s, %s, %s, %s, %s::vector, %s)
                           on conflict (chunk_id) do nothing""",
                        (f"{doc_id}_c{idx}", doc_id, idx, chunk_text, to_pgvector(vec), lid),
                    )
            await conn.commit()

        return _meta_result(
            call,
            {
                "ok": True,
                "doc_id": doc_id,
                "title": clean_title,
                "source": clean_source,
                "chunks": len(chunks),
                "label_id": lid,
                **_audience_fields(doc_all_of, doc_any_of),
            },
            label_ids=[lid],
            approval_id=gate.get("approval_id"),
        )

    return server


def main() -> None:
    from docs_mcp.changes import start_change_watcher

    core = CoreClient(SERVER)
    watcher_core = CoreClient(SERVER)
    stop = start_change_watcher(watcher_core, store_url)
    try:
        serve(create(core=core), 8202)
    finally:
        stop.set()
