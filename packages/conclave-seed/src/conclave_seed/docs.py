from __future__ import annotations

import json

import httpx
import psycopg
from conclave_mcp_kit.migrate import apply_migrations, ensure_database

from conclave_seed.connections import _ingest_conn
from conclave_seed.events import _emit_events
from conclave_seed.labels import _intern
from conclave_seed.reading import _extract_pdf_pages, _front_matter
from conclave_seed.settings import Targets, _seed_dir


def _upsert_document(
    conn: psycopg.Connection,
    *,
    doc_id: str,
    title: str,
    source: str,
    uri: str,
    label: dict,
    label_id: int,
    chunks_with_pages: list[tuple[int | None, str]],
    emb,
    to_pgvector,
) -> str | None:
    prev_doc = conn.execute(
        "select title, source, uri, label_id from document where doc_id = %s",
        (doc_id,),
    ).fetchone()
    prev_chunks = (
        conn.execute("select page, text from chunk where doc_id = %s order by ord", (doc_id,)).fetchall()
        if prev_doc is not None
        else []
    )
    conn.execute(
        """
        insert into document (doc_id, title, source, uri, acg_all_of, acg_any_of, label_id)
        values (%s, %s, %s, %s, %s, %s, %s)
        on conflict (doc_id) do update set title = excluded.title, source = excluded.source, uri = excluded.uri,
          acg_all_of = excluded.acg_all_of, acg_any_of = excluded.acg_any_of, label_id = excluded.label_id
        """,
        (doc_id, title, source, uri, label.get("all_of", []), label.get("any_of", []), label_id),
    )
    conn.execute("delete from chunk where doc_id = %s", (doc_id,))
    if chunks_with_pages:
        vectors = emb.embed([f"{title}\n{text}" for _, text in chunks_with_pages])
        for i, ((page, text), vec) in enumerate(zip(chunks_with_pages, vectors, strict=True)):
            conn.execute(
                "insert into chunk (chunk_id, doc_id, ord, page, text, embedding, label_id) values (%s, %s, %s, %s, %s, %s::vector, %s)",
                (f"{doc_id}#{i}", doc_id, i, page, text, to_pgvector(vec), label_id),
            )
    if prev_doc is None:
        return "document.added"
    if prev_doc != (title, source, uri, label_id) or list(prev_chunks) != list(chunks_with_pages):
        return "document.changed"
    return None


def _seed_one_document(t: Targets, client: httpx.Client, emb, f, events: list[dict], conn) -> None:
    from docs_mcp.embed import chunk_text, to_pgvector

    meta, body = _front_matter(f.read_text())
    label = meta["label"]
    label_id = _intern(client, t, label)
    chunks = [(None, c) for c in chunk_text(body, max_chars=400)]
    ev_kind = _upsert_document(
        conn,
        doc_id=meta["doc_id"],
        title=meta["title"],
        source=meta["source"],
        uri=f"seed://docs/{f.name}",
        label=label,
        label_id=label_id,
        chunks_with_pages=chunks,
        emb=emb,
        to_pgvector=to_pgvector,
    )
    if ev_kind:
        events.append(
            {
                "kind": ev_kind,
                "ref_id": meta["doc_id"],
                "label_ids": [label_id],
                "payload": {"store": "docs"},
            }
        )


def seed_docs(t: Targets, client: httpx.Client) -> int:
    from docs_mcp.embed import chunk_text, embedder, to_pgvector

    from conclave_seed.office_ingest import OFFICE_EXTENSIONS, extract_office_pages

    ensure_database(f"{t.admin_url}/postgres", t.docs_db)
    apply_migrations(t.db(t.docs_db), "docs_mcp")
    emb = embedder()
    docs_dir = _seed_dir() / "docs"
    md_files = sorted(docs_dir.glob("*.md"))
    pdf_files = sorted(docs_dir.glob("*.pdf"))
    office_files = sorted(
        f for f in docs_dir.iterdir() if f.is_file() and f.suffix.lower() in OFFICE_EXTENSIONS
    )
    labels_path = docs_dir / "labels.json"
    doc_labels: dict[str, dict] = json.loads(labels_path.read_text()) if labels_path.exists() else {}

    count = 0
    events: list[dict] = []
    with _ingest_conn(t, t.docs_db) as conn, conn.transaction():
        conn.execute("select set_config('conclave.suppress_change_log', '1', true)")
        for f in md_files:
            _seed_one_document(t, client, emb, f, events, conn)
            count += 1

        for f in pdf_files:
            meta = doc_labels.get(f.name)
            if not meta:
                raise ValueError(f"PDF {f.name} is missing an entry in {labels_path}")
            label = meta["label"]
            label_id = _intern(client, t, label)
            chunks_with_pages: list[tuple[int | None, str]] = []
            for page_num, page_text in _extract_pdf_pages(f):
                for c in chunk_text(page_text, max_chars=400):
                    chunks_with_pages.append((page_num, c))
            ev_kind = _upsert_document(
                conn,
                doc_id=meta["doc_id"],
                title=meta["title"],
                source=meta["source"],
                uri=f"seed://docs/{f.name}",
                label=label,
                label_id=label_id,
                chunks_with_pages=chunks_with_pages,
                emb=emb,
                to_pgvector=to_pgvector,
            )
            if ev_kind:
                events.append(
                    {
                        "kind": ev_kind,
                        "ref_id": meta["doc_id"],
                        "label_ids": [label_id],
                        "payload": {"store": "docs"},
                    }
                )
            count += 1

        for f in office_files:
            meta = doc_labels.get(f.name)
            if not meta:
                raise ValueError(f"Office document {f.name} is missing an entry in {labels_path}")
            label = meta["label"]
            label_id = _intern(client, t, label)
            office_chunks: list[tuple[int | None, str]] = []
            for page_num, page_text in extract_office_pages(f):
                for c in chunk_text(page_text, max_chars=400):
                    office_chunks.append((page_num, c))
            ev_kind = _upsert_document(
                conn,
                doc_id=meta["doc_id"],
                title=meta["title"],
                source=meta["source"],
                uri=f"seed://docs/{f.name}",
                label=label,
                label_id=label_id,
                chunks_with_pages=office_chunks,
                emb=emb,
                to_pgvector=to_pgvector,
            )
            if ev_kind:
                events.append(
                    {
                        "kind": ev_kind,
                        "ref_id": meta["doc_id"],
                        "label_ids": [label_id],
                        "payload": {"store": "docs"},
                    }
                )
            count += 1

        if events:
            _emit_events(client, t, events)
    return count
