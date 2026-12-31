from __future__ import annotations

import json
import os
import uuid

import psycopg
import pytest
from conclave_mcp_kit import CoreClient
from crm_mcp.changes.watcher import CrmChangeWatcher
from crm_mcp.client import CrmClient
from docs_mcp.changes import poll_changes as poll_docs_changes
from store1_mcp.changes import poll_changes as poll_store1_changes

from tests.conftest import BASE, PREFIX
from tests.events.helpers import _core_events, _max_event_id


@pytest.mark.asyncio
async def test_change_log_upgrade_drains_existing_rows_without_skip_or_duplicate(core, stack):
    """Upgrading pre-txid store1/docs change logs must emit pending rows and never re-emit already-seen rows."""
    from importlib import resources

    from conclave_mcp_kit.migrate import apply_migrations

    tag = uuid.uuid4().hex[:6]
    credit_lid = core.post(
        f"{stack['policy'].url}/v1/labels:intern", json={"all_of": ["credit"], "any_of": []}
    ).json()["label_id"]
    host = BASE.split("@", 1)[-1]
    s1_db, d_db = f"{PREFIX}_upg_s1_{tag}", f"{PREFIX}_upg_docs_{tag}"

    def _apply_upto(db_url: str, pkg: str, stop_before: str) -> None:
        files = sorted(
            (f for f in resources.files(pkg).joinpath("migrations").iterdir() if f.name.endswith(".sql")),
            key=lambda f: f.name,
        )
        with psycopg.connect(db_url, autocommit=True) as conn:
            conn.execute(
                "create table if not exists schema_migration (name text primary key, applied_at timestamptz default now())"
            )
            for f in files:
                if f.name >= stop_before:
                    break
                sql = (
                    f.read_text()
                    .replace("{reader}", "conclave_mcp_reader")
                    .replace("{ingest}", "conclave_ingest")
                )
                with conn.transaction():
                    conn.execute(sql)
                    conn.execute("insert into schema_migration (name) values (%s)", (f.name,))

    try:
        with psycopg.connect(f"{BASE}/postgres", autocommit=True) as admin:
            admin.execute(f"create database {s1_db}")
            admin.execute(f"create database {d_db}")
        s1_admin, d_admin = f"{BASE}/{s1_db}", f"{BASE}/{d_db}"
        s1_reader = f"postgresql://conclave_mcp_reader@{host}/{s1_db}"
        d_reader = f"postgresql://conclave_mcp_reader@{host}/{d_db}"

        _apply_upto(s1_admin, "store1_mcp", "0006_")
        _apply_upto(d_admin, "docs_mcp", "0005_")

        with psycopg.connect(s1_admin, autocommit=True) as conn:
            conn.execute(
                "insert into record (record_id, kind, title, body, label_id) values (%s, 'exposure', 'Done', '{}', %s)",
                (f"rec-done-{tag}", credit_lid),
            )
            done_seq = conn.execute("select max(seq) from record_change_log").fetchone()[0]
            conn.execute(
                "insert into record_change_cursor (consumer, last_seq) values (%s, %s)",
                (f"upg-s1-{tag}", done_seq),
            )
            conn.execute(
                "insert into record (record_id, kind, title, body, label_id) values (%s, 'exposure', 'Pending', '{}', %s)",
                (f"rec-pending-{tag}", credit_lid),
            )

        with psycopg.connect(d_admin, autocommit=True) as conn:
            conn.execute(
                "insert into document (doc_id, title, source, label_id) values (%s, 'Done', 'research', %s)",
                (f"doc-done-{tag}", credit_lid),
            )
            done_dseq = conn.execute("select max(seq) from document_change_log").fetchone()[0]
            conn.execute(
                "insert into document_change_cursor (consumer, last_seq) values (%s, %s)",
                (f"upg-docs-{tag}", done_dseq),
            )
            conn.execute(
                "insert into document (doc_id, title, source, label_id) values (%s, 'Pending', 'research', %s)",
                (f"doc-pending-{tag}", credit_lid),
            )

        assert apply_migrations(s1_admin, "store1_mcp")[0] == "0006_change_order.sql"
        assert apply_migrations(d_admin, "docs_mcp")[0] == "0005_change_order.sql"

        with psycopg.connect(s1_admin, autocommit=True) as conn:
            conn.execute(
                "insert into record (record_id, kind, title, body, label_id) values (%s, 'exposure', 'After', '{}', %s)",
                (f"rec-after-{tag}", credit_lid),
            )
        with psycopg.connect(d_admin, autocommit=True) as conn:
            conn.execute(
                "insert into document (doc_id, title, source, label_id) values (%s, 'After', 'research', %s)",
                (f"doc-after-{tag}", credit_lid),
            )

        before = _max_event_id()
        s1_core = CoreClient("store1", session_url=stack["session"].url, policy_url=stack["policy"].url)
        docs_core = CoreClient("docs", session_url=stack["session"].url, policy_url=stack["policy"].url)
        assert await poll_store1_changes(s1_core, s1_reader, consumer=f"upg-s1-{tag}") == 2
        assert await poll_docs_changes(docs_core, d_reader, consumer=f"upg-docs-{tag}") == 2
        assert await poll_store1_changes(s1_core, s1_reader, consumer=f"upg-s1-{tag}") == 0
        assert await poll_docs_changes(docs_core, d_reader, consumer=f"upg-docs-{tag}") == 0

        evs = _core_events(before)
        s1_refs = [e["ref_id"] for e in evs if e["kind"] == "data.changed"]
        d_refs = [e["ref_id"] for e in evs if e["kind"] == "document.added"]
        assert s1_refs == [f"rec-pending-{tag}", f"rec-after-{tag}"]
        assert d_refs == [f"doc-pending-{tag}", f"doc-after-{tag}"]
    finally:
        with psycopg.connect(f"{BASE}/postgres", autocommit=True) as admin:
            admin.execute(f"drop database if exists {s1_db} with (force)")
            admin.execute(f"drop database if exists {d_db} with (force)")


@pytest.mark.asyncio
async def test_crm_change_watcher_persists_across_restarts_and_deduplicates_replicas(
    stack, tmp_path, monkeypatch
):
    """CRM watcher persists seen digests in Postgres so restarts catch downtime edits and two replicas never double-emit."""
    import asyncio

    tag = uuid.uuid4().hex[:6]
    consumer = f"crm-persist-{tag}"
    crm_file = tmp_path / "crm.json"
    n1 = {
        "id": f"crm-r1-{tag}",
        "client": "Northwind",
        "title": "Init",
        "date": "2026-10-01",
        "body": "v1",
        "groups": ["credit"],
    }
    crm_file.write_text(json.dumps({"notes": [n1]}))
    monkeypatch.setenv("CRM_DATA", str(crm_file))

    crm_client = CrmClient(base=stack["crm-mock"].url)
    crm_core = CoreClient("crm", session_url=stack["session"].url, policy_url=stack["policy"].url)

    w1 = CrmChangeWatcher(crm_core, crm_client, consumer=consumer)
    assert await w1.poll() == 0

    before = _max_event_id()
    n1_v2 = {**n1, "body": "v2 during restart"}
    n2 = {
        "id": f"crm-r2-{tag}",
        "client": "Northwind",
        "title": "New",
        "date": "2026-12-01",
        "body": "new",
        "groups": ["credit"],
    }
    crm_file.write_text(json.dumps({"notes": [n1_v2, n2]}))

    w2 = CrmChangeWatcher(crm_core, crm_client, consumer=consumer)
    assert await w2.poll() == 2
    evs = [e for e in _core_events(before) if e["ref_id"] in (n1["id"], n2["id"])]
    by_ref = {e["ref_id"]: e["payload"]["op"] for e in evs}
    assert by_ref == {n1["id"]: "changed", n2["id"]: "added"}

    before2 = _max_event_id()
    crm_file.write_text(json.dumps({"notes": [{**n1_v2, "body": "v3 concurrent"}, n2]}))
    rep_a = CrmChangeWatcher(crm_core, crm_client, consumer=consumer)
    rep_b = CrmChangeWatcher(crm_core, crm_client, consumer=consumer)
    counts = await asyncio.gather(rep_a.poll(), rep_b.poll())
    assert sum(counts) == 1
    assert await rep_a.poll() == 0 and await rep_b.poll() == 0
    evs2 = [e for e in _core_events(before2) if e["ref_id"] == n1["id"]]
    assert len(evs2) == 1


@pytest.mark.asyncio
async def test_a_bulk_load_is_passed_on_in_one_round_and_old_rows_go(core, stack):
    """One round takes every waiting batch; rows passed on over two weeks ago are removed, others never."""
    from docs_mcp.changes import prune_changes as prune_docs
    from store1_mcp.changes import prune_changes as prune_store1

    tag = uuid.uuid4().hex[:6]
    lid = core.post(
        f"{stack['policy'].url}/v1/labels:intern", json={"all_of": ["credit"], "any_of": []}
    ).json()["label_id"]
    admin, reader = f"{BASE}/{PREFIX}_store1", os.environ["STORE1_URL"]
    client, consumer = CoreClient("store1-mcp"), f"bulk_{tag}"
    await poll_store1_changes(client, reader, consumer=consumer)
    try:
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute(
                """insert into record (record_id, kind, title, body, label_id)
                   select 'bulk-' || %s || '-' || n, 'exposure', 'Bulk', '{}', %s from generate_series(1, 25) n""",
                (tag, lid),
            )
            assert await poll_store1_changes(client, reader, consumer=consumer, limit=10) == 25

            count = "select count(*) from record_change_log where record_id like %s"
            mine = (f"bulk-{tag}-%",)
            assert await prune_store1(reader) == 0 and conn.execute(count, mine).fetchone()[0] == 25
            conn.execute(
                "update record_change_log set changed_at = now() - interval '15 days' where record_id like %s",
                mine,
            )
            conn.execute(
                "insert into record_change_cursor (consumer, last_seq) values (%s, 0)", (f"behind_{tag}",)
            )
            assert await prune_store1(reader) == 0
            conn.execute(
                "delete from record_change_cursor where last_txid < (select max(last_txid) from record_change_cursor)"
            )
            await prune_store1(reader)
            assert conn.execute(count, mine).fetchone()[0] == 0
        assert await prune_docs(os.environ["DOCS_URL"]) == 0
    finally:
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute("delete from record where record_id like %s", (f"bulk-{tag}-%",))
            conn.execute(
                "delete from record_change_cursor where consumer in (%s, %s)", (consumer, f"behind_{tag}")
            )
