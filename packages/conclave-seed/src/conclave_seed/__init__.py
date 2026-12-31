"""Seed the demo firm: groups, people and division spaces in core; labeled data in stores 1 and 2.

Store 3 (the CRM mock) reads ``seed/crm.json`` directly. Every step is idempotent, so the seed can run on
every ``make up`` or via opt-in EKS Helm seed Jobs (``--only core`` under ``conclave-core`` and ``--only stores``
under ``conclave-data``).
"""

from __future__ import annotations

import argparse
import json
import os
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

import httpx
import psycopg
from conclave_mcp_kit.migrate import apply_migrations, ensure_database
from psycopg import sql

DEFAULT_SEED_DIR = Path(__file__).resolve().parents[4] / "seed"


def _seed_dir() -> Path:
    return Path(os.environ.get("CONCLAVE_SEED_DIR", str(DEFAULT_SEED_DIR)))


@dataclass
class Targets:
    session_url: str
    policy_url: str
    admin_url: str
    store1_db: str = "conclave_store1"
    docs_db: str = "conclave_docs"
    actions_db: str = "conclave_actions"
    ingest_role: str = "conclave_ingest"

    @classmethod
    def from_env(cls) -> Targets:
        return cls(
            session_url=os.environ.get("CONCLAVE_SESSION_URL", "http://localhost:8101"),
            policy_url=os.environ.get("CONCLAVE_POLICY_URL", "http://localhost:8102"),
            admin_url=os.environ.get("CONCLAVE_STORE_ADMIN_URL", "postgresql://postgres@localhost:5432"),
            store1_db=os.environ.get("CONCLAVE_STORE1_DB", "conclave_store1"),
            docs_db=os.environ.get("CONCLAVE_DOCS_DB", "conclave_docs"),
            actions_db=os.environ.get("CONCLAVE_ACTIONS_DB", "conclave_actions"),
        )

    def db(self, name: str) -> str:
        return f"{self.admin_url.rstrip('/')}/{name}"

    def ingest(self, name: str) -> str:
        base = self.admin_url.rstrip("/")
        scheme, rest = base.split("://", 1)
        host = rest.split("@", 1)[-1]
        return f"{scheme}://{self.ingest_role}@{host}/{name}"

    def has_admin_password(self) -> bool:
        return bool(urlsplit(self.admin_url).password)


@contextmanager
def _ingest_conn(t: Targets, db_name: str):
    """Open a connection running as ``t.ingest_role``.

    Locally (trust auth, no password in ``admin_url``) we connect directly as ``conclave_ingest``.
    On RDS (password-authenticated ``ADMIN_URL`` secret), we connect as the admin user and switch
    roles via ``SET LOCAL ROLE conclave_ingest`` inside the transaction so forced RLS ingest policies
    apply without needing a separate password for ``conclave_ingest``.
    """
    if t.has_admin_password():
        with psycopg.connect(t.db(db_name)) as conn, conn.transaction():
            try:
                with conn.transaction():
                    conn.execute(sql.SQL("set local role {}").format(sql.Identifier(t.ingest_role)))
            except psycopg.errors.InsufficientPrivilege:
                conn.execute(sql.SQL("grant {} to current_user").format(sql.Identifier(t.ingest_role)))
                conn.execute(sql.SQL("set local role {}").format(sql.Identifier(t.ingest_role)))
            yield conn
    else:
        with psycopg.connect(t.ingest(db_name)) as conn:
            yield conn


def _headers() -> dict[str, str]:
    token_path = os.environ.get("CONCLAVE_PROJECTED_TOKEN", "/var/run/secrets/conclave/token")
    if os.environ.get("CONCLAVE_SERVICE_AUTH") == "k8s":
        token = Path(token_path).read_text().strip()
    else:
        token = os.environ.get("CONCLAVE_SERVICE_TOKEN", "dev-service-token")
    return {"Authorization": f"Bearer {token}", "X-Conclave-Service": "seed"}


def _front_matter(text: str) -> tuple[dict, str]:
    _, head, body = text.split("---", 2)
    meta = {}
    for line in head.strip().splitlines():
        key, _, value = line.partition(":")
        value = value.strip()
        meta[key.strip()] = json.loads(value) if value.startswith("{") else value
    return meta, body.strip()


def _extract_pdf_pages(path: Path) -> list[tuple[int, str]]:
    """Extract 1-indexed ``(page_number, text)`` pairs from a PDF file."""
    from pypdf import PdfReader

    reader = PdfReader(str(path))
    pages: list[tuple[int, str]] = []
    for idx, page in enumerate(reader.pages, start=1):
        text = (page.extract_text() or "").strip()
        if text:
            pages.append((idx, text))
    return pages


def seed_core(t: Targets, client: httpx.Client) -> None:
    world = json.loads((_seed_dir() / "world.json").read_text())
    for g in world["groups"]:
        client.post(f"{t.session_url}/v1/groups", json=g).raise_for_status()
    for p in world["people"]:
        client.post(f"{t.session_url}/v1/principals", json=p).raise_for_status()
    for d in world.get("divisions", []):
        client.post(f"{t.session_url}/v1/divisions", json=d).raise_for_status()
    for r in world.get("roles", []):
        client.post(f"{t.session_url}/v1/roles", json=r).raise_for_status()
    for s in world["spaces"]:
        if client.get(f"{t.session_url}/v1/spaces/{s['space_id']}").status_code == 404:
            client.post(f"{t.session_url}/v1/spaces", json=s).raise_for_status()
    for c in world.get("connectors", []):
        client.post(f"{t.session_url}/v1/connectors", json=c).raise_for_status()
    for ap in world.get("approval_policies", []):
        client.post(f"{t.session_url}/v1/approval-policies", json=ap).raise_for_status()
    existing_playbooks = {
        (pb.get("division_id"), pb["slug"]) for pb in client.get(f"{t.session_url}/v1/playbooks").json()
    }
    for pb in world.get("playbooks", []):
        if (pb.get("division_id"), pb["slug"]) not in existing_playbooks:
            client.post(f"{t.session_url}/v1/playbooks", json=pb).raise_for_status()


def _intern(client: httpx.Client, t: Targets, label: dict) -> int:
    r = client.post(
        f"{t.policy_url}/v1/labels:intern",
        json={"all_of": label.get("all_of", []), "any_of": label.get("any_of", [])},
    )
    r.raise_for_status()
    return r.json()["label_id"]


def _emit_events(client: httpx.Client, t: Targets, events: list[dict]) -> int:
    """Report newly ingested or modified ids and labels to core's event stream."""
    recorded = 0
    for i in range(0, len(events), 500):
        r = client.post(f"{t.session_url}/v1/events", json={"events": events[i : i + 500]})
        r.raise_for_status()
        recorded += int(r.json().get("recorded", 0))
    return recorded


def seed_store1(t: Targets, client: httpx.Client) -> int:
    ensure_database(f"{t.admin_url}/postgres", t.store1_db)
    apply_migrations(t.db(t.store1_db), "store1_mcp")
    raw = json.loads((_seed_dir() / "store1.json").read_text())
    records = raw["records"]
    history = raw.get("history", [])
    events: list[dict] = []
    with _ingest_conn(t, t.store1_db) as conn, conn.transaction():
        conn.execute("select set_config('conclave.suppress_change_log', '1', true)")
        existing = {
            row[0]: (row[1], row[2], row[3], row[4])
            for row in conn.execute("select record_id, kind, title, body, label_id from record").fetchall()
        }
        for r in records:
            label_id = _intern(client, t, r["label"])
            as_of = r.get("as_of", "2026-12-31")
            prev = existing.get(r["record_id"])
            conn.execute(
                """
                insert into record (record_id, kind, title, body, acg_all_of, acg_any_of, label_id, as_of)
                values (%s, %s, %s, %s, %s, %s, %s, %s)
                on conflict (record_id) do update set kind = excluded.kind, title = excluded.title, body = excluded.body,
                  acg_all_of = excluded.acg_all_of, acg_any_of = excluded.acg_any_of, label_id = excluded.label_id,
                  as_of = excluded.as_of, updated_at = now()
                """,
                (
                    r["record_id"],
                    r["kind"],
                    r["title"],
                    json.dumps(r["body"]),
                    r["label"].get("all_of", []),
                    r["label"].get("any_of", []),
                    label_id,
                    as_of,
                ),
            )
            conn.execute(
                """
                insert into record_history (record_id, as_of, kind, title, body, acg_all_of, acg_any_of, label_id)
                values (%s, %s, %s, %s, %s, %s, %s, %s)
                on conflict (record_id, as_of) do update set kind = excluded.kind, title = excluded.title, body = excluded.body,
                  acg_all_of = excluded.acg_all_of, acg_any_of = excluded.acg_any_of, label_id = excluded.label_id
                """,
                (
                    r["record_id"],
                    as_of,
                    r["kind"],
                    r["title"],
                    json.dumps(r["body"]),
                    r["label"].get("all_of", []),
                    r["label"].get("any_of", []),
                    label_id,
                ),
            )
            if prev is None:
                op = "added"
            elif prev != (r["kind"], r["title"], r["body"], label_id):
                op = "changed"
            else:
                op = None
            if op:
                events.append(
                    {
                        "kind": "data.changed",
                        "ref_id": r["record_id"],
                        "label_ids": [label_id],
                        "payload": {"store": "store1", "kind": r["kind"], "op": op},
                    }
                )
        for h in history:
            label_id = _intern(client, t, h["label"])
            conn.execute(
                """
                insert into record_history (record_id, as_of, kind, title, body, acg_all_of, acg_any_of, label_id)
                values (%s, %s, %s, %s, %s, %s, %s, %s)
                on conflict (record_id, as_of) do update set kind = excluded.kind, title = excluded.title, body = excluded.body,
                  acg_all_of = excluded.acg_all_of, acg_any_of = excluded.acg_any_of, label_id = excluded.label_id
                """,
                (
                    h["record_id"],
                    h["as_of"],
                    h["kind"],
                    h["title"],
                    json.dumps(h["body"]),
                    h["label"].get("all_of", []),
                    h["label"].get("any_of", []),
                    label_id,
                ),
            )
        if events:
            _emit_events(client, t, events)
    return len(records)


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


def seed_actions(t: Targets) -> None:
    ensure_database(f"{t.admin_url}/postgres", t.actions_db)
    apply_migrations(t.db(t.actions_db), "actions_mcp")


def run(t: Targets | None = None, *, only: str = "all") -> dict:
    t = t or Targets.from_env()
    out: dict[str, int | bool] = {}
    with httpx.Client(headers=_headers(), timeout=30) as client:
        if only in ("all", "core"):
            seed_core(t, client)
            out["core_seeded"] = True
        if only in ("all", "stores"):
            out["store1_records"] = seed_store1(t, client)
            out["documents"] = seed_docs(t, client)
    if only in ("all", "stores"):
        seed_actions(t)
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description="Seed the Conclave demo firm")
    ap.add_argument(
        "--only",
        choices=("all", "core", "stores"),
        default="all",
        help="Seed both core and data stores (default), or only one half (for split EKS Helm Jobs).",
    )
    args = ap.parse_args()
    print(json.dumps(run(only=args.only)))
