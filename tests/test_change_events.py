"""Change-event reporting from conclave-data (seed jobs, store1, docs, CRM) into core's domain_event stream."""

from __future__ import annotations

import json
import os
import uuid

import httpx
import psycopg
import pytest
from conclave_mcp_kit import CoreClient
from conclave_seed import Targets, _headers, seed_docs, seed_store1
from crm_mcp.changes import CrmChangeWatcher
from crm_mcp.server import CrmClient
from docs_mcp.changes import poll_changes as poll_docs_changes
from store1_mcp.changes import poll_changes as poll_store1_changes

from .conftest import BASE, PREFIX


def _core_events(after_id: int = 0) -> list[dict]:
    with psycopg.connect(f"{BASE}/{PREFIX}_core", row_factory=psycopg.rows.dict_row) as conn:
        return conn.execute(
            "select event_id, kind, ref_id, label_ids, payload from domain_event where event_id > %s order by event_id",
            (after_id,),
        ).fetchall()


def _max_event_id() -> int:
    with psycopg.connect(f"{BASE}/{PREFIX}_core") as conn:
        return int(conn.execute("select coalesce(max(event_id), 0) from domain_event").fetchone()[0])


@pytest.mark.asyncio
async def test_seed_reports_only_new_and_modified_records_and_documents(stack, tmp_path, monkeypatch):
    # Re-running the seed on identical data emits nothing.
    seed_dir = tmp_path / "seed"
    (seed_dir / "docs").mkdir(parents=True)
    rec_id = f"rec-change-{uuid.uuid4().hex[:6]}"
    doc_id = f"doc-change-{uuid.uuid4().hex[:6]}"
    secret_body = "CONFIDENTIAL_BODY_NEVER_IN_EVENT"
    secret_doc = "CONFIDENTIAL_DOC_TEXT_NEVER_IN_EVENT"

    (seed_dir / "store1.json").write_text(
        json.dumps(
            {
                "records": [
                    {
                        "record_id": rec_id,
                        "kind": "exposure",
                        "title": "Northwind Logistics term loan",
                        "body": {"issuer": "Northwind Logistics", "headroom": 12.4, "summary": secret_body},
                        "label": {"all_of": ["credit"], "any_of": []},
                    }
                ]
            }
        )
    )
    (seed_dir / "docs" / f"{doc_id}.md").write_text(
        f"---\ndoc_id: {doc_id}\ntitle: Northwind Credit Update\nsource: credit-research\n"
        f'label: {{"all_of": ["credit"], "any_of": []}}\n---\n{secret_doc}\n'
    )
    monkeypatch.setenv("CONCLAVE_SEED_DIR", str(seed_dir))

    targets = Targets(
        stack["session"].url,
        stack["policy"].url,
        BASE,
        f"{PREFIX}_store1",
        f"{PREFIX}_docs",
        f"{PREFIX}_actions",
    )
    before = _max_event_id()
    try:
        with httpx.Client(headers=_headers(), timeout=30) as cli:
            seed_store1(targets, cli)
            seed_docs(targets, cli)

        evs = _core_events(before)
        assert secret_body not in json.dumps(evs)
        assert secret_doc not in json.dumps(evs)
        rec_ev = next(e for e in evs if e["ref_id"] == rec_id)
        assert rec_ev["kind"] == "data.changed"
        assert rec_ev["payload"] == {"store": "store1", "kind": "exposure", "op": "added"}
        assert len(rec_ev["label_ids"]) == 1
        doc_ev = next(e for e in evs if e["ref_id"] == doc_id)
        assert doc_ev["kind"] == "document.added"
        assert doc_ev["label_ids"] == rec_ev["label_ids"]

        # Second identical run emits zero new events.
        after_first = _max_event_id()
        with httpx.Client(headers=_headers(), timeout=30) as cli:
            seed_store1(targets, cli)
            seed_docs(targets, cli)
        assert _core_events(after_first) == []

        # Modifying both emits 'changed' and 'document.changed'.
        (seed_dir / "store1.json").write_text(
            json.dumps(
                {
                    "records": [
                        {
                            "record_id": rec_id,
                            "kind": "exposure",
                            "title": "Northwind Logistics term loan",
                            "body": {"issuer": "Northwind Logistics", "headroom": 9.1, "summary": secret_body},
                            "label": {"all_of": ["credit"], "any_of": []},
                        }
                    ]
                }
            )
        )
        (seed_dir / "docs" / f"{doc_id}.md").write_text(
            f"---\ndoc_id: {doc_id}\ntitle: Northwind Credit Update\nsource: credit-research\n"
            f'label: {{"all_of": ["credit"], "any_of": []}}\n---\n{secret_doc} updated headroom 9.1%\n'
        )
        with httpx.Client(headers=_headers(), timeout=30) as cli:
            seed_store1(targets, cli)
            seed_docs(targets, cli)
        evs2 = _core_events(after_first)
        assert any(
            e["kind"] == "data.changed"
            and e["ref_id"] == rec_id
            and e["payload"] == {"store": "store1", "kind": "exposure", "op": "changed"}
            for e in evs2
        )
        assert any(e["kind"] == "document.changed" and e["ref_id"] == doc_id for e in evs2)
    finally:
        with psycopg.connect(f"{BASE}/{PREFIX}_store1", autocommit=True) as conn:
            conn.execute("delete from record_history where record_id = %s", (rec_id,))
            conn.execute("delete from record where record_id = %s", (rec_id,))
        with psycopg.connect(f"{BASE}/{PREFIX}_docs", autocommit=True) as conn:
            conn.execute("delete from document where doc_id = %s", (doc_id,))


def test_a_seed_that_cannot_reach_core_stores_nothing_and_reports_it_all_next_time(stack, tmp_path, monkeypatch):
    seed_dir = tmp_path / "seed"
    (seed_dir / "docs").mkdir(parents=True)
    tag = uuid.uuid4().hex[:6]
    rec_id, doc_id = f"rec-late-{tag}", f"doc-late-{tag}"
    label = {"all_of": ["credit"], "any_of": []}
    record = {"record_id": rec_id, "kind": "exposure", "title": "Late loan", "body": {"issuer": "Late Co"}, "label": label}
    (seed_dir / "store1.json").write_text(json.dumps({"records": [record]}))
    (seed_dir / "docs" / f"{doc_id}.md").write_text(
        f"---\ndoc_id: {doc_id}\ntitle: Late note\nsource: credit-research\nlabel: {json.dumps(label)}\n---\nLate text\n"
    )
    monkeypatch.setenv("CONCLAVE_SEED_DIR", str(seed_dir))
    dbs = (BASE, f"{PREFIX}_store1", f"{PREFIX}_docs", f"{PREFIX}_actions")
    away = Targets("http://127.0.0.1:9", stack["policy"].url, *dbs)
    here = Targets(stack["session"].url, stack["policy"].url, *dbs)
    before = _max_event_id()
    try:
        with httpx.Client(headers=_headers(), timeout=30) as cli:
            for load in (seed_store1, seed_docs):
                with pytest.raises(httpx.ConnectError):
                    load(away, cli)
            assert _core_events(before) == []
            for load in (seed_store1, seed_docs):
                load(here, cli)
        assert {e["ref_id"] for e in _core_events(before)} == {rec_id, doc_id}
    finally:
        with psycopg.connect(f"{BASE}/{PREFIX}_store1", autocommit=True) as conn:
            conn.execute("delete from record where record_id = %s", (rec_id,))
            conn.execute("delete from record_history where record_id = %s", (rec_id,))
        with psycopg.connect(f"{BASE}/{PREFIX}_docs", autocommit=True) as conn:
            conn.execute("delete from document where doc_id = %s", (doc_id,))


@pytest.mark.asyncio
async def test_direct_sql_changes_in_store1_and_docs_are_polled_without_content(stack, core):
    s1_core = CoreClient("store1", session_url=stack["session"].url, policy_url=stack["policy"].url)
    docs_core = CoreClient("docs", session_url=stack["session"].url, policy_url=stack["policy"].url)
    credit_label = await s1_core.intern_label(all_of=["credit"])
    consumer_tag = uuid.uuid4().hex[:6]

    # First poll initializes cursors at the tail without replaying historic seed rows.
    assert await poll_store1_changes(s1_core, os.environ["STORE1_URL"], consumer=f"s1-{consumer_tag}") == 0
    assert await poll_docs_changes(docs_core, os.environ["DOCS_URL"], consumer=f"docs-{consumer_tag}") == 0

    before = _max_event_id()
    rec_id = f"rec-sql-{consumer_tag}"
    doc_id = f"doc-sql-{consumer_tag}"
    canary = "DIRECT_SQL_CANARY_DO_NOT_LEAK"

    try:
        with psycopg.connect(f"{BASE}/{PREFIX}_store1", autocommit=True) as conn:
            conn.execute(
                """
                insert into record (record_id, kind, title, body, acg_all_of, acg_any_of, label_id)
                values (%s, 'exposure', %s, %s::jsonb, array['credit'], '{}', %s)
                """,
                (rec_id, canary, json.dumps({"issuer": "Northwind", "headroom": 8.5, "secret": canary}), credit_label),
            )
            conn.execute(
                "update record set body = %s::jsonb where record_id = %s",
                (json.dumps({"issuer": "Northwind", "headroom": 8.2, "secret": canary}), rec_id),
            )

        with psycopg.connect(f"{BASE}/{PREFIX}_docs", autocommit=True) as conn:
            conn.execute(
                """
                insert into document (doc_id, title, source, uri, acg_all_of, acg_any_of, label_id)
                values (%s, %s, 'credit-research', 'direct://test', array['credit'], '{}', %s)
                """,
                (doc_id, canary, credit_label),
            )
            vec = "[" + ",".join(["0.0"] * 256) + "]"
            conn.execute(
                "insert into chunk (chunk_id, doc_id, ord, text, embedding, label_id) values (%s, %s, 0, %s, %s::vector, %s)",
                (f"{doc_id}#0", doc_id, canary, vec, credit_label),
            )

        assert await poll_store1_changes(s1_core, os.environ["STORE1_URL"], consumer=f"s1-{consumer_tag}") == 1
        assert await poll_docs_changes(docs_core, os.environ["DOCS_URL"], consumer=f"docs-{consumer_tag}") == 1

        # Polling again with no new changes emits nothing.
        assert await poll_store1_changes(s1_core, os.environ["STORE1_URL"], consumer=f"s1-{consumer_tag}") == 0
        assert await poll_docs_changes(docs_core, os.environ["DOCS_URL"], consumer=f"docs-{consumer_tag}") == 0

        evs = _core_events(before)
        assert canary not in json.dumps(evs)
        assert any(
            e["kind"] == "data.changed"
            and e["ref_id"] == rec_id
            and e["label_ids"] == [credit_label]
            and e["payload"] == {"store": "store1", "kind": "exposure", "op": "added"}
            for e in evs
        )
        assert any(
            e["kind"] == "document.added"
            and e["ref_id"] == doc_id
            and e["label_ids"] == [credit_label]
            for e in evs
        )

        # Updating a chunk triggers document.changed.
        after_add = _max_event_id()
        with psycopg.connect(f"{BASE}/{PREFIX}_docs", autocommit=True) as conn:
            conn.execute("update chunk set text = 'revised passage' where chunk_id = %s", (f"{doc_id}#0",))
        assert await poll_docs_changes(docs_core, os.environ["DOCS_URL"], consumer=f"docs-{consumer_tag}") == 1
        evs_chunk = _core_events(after_add)
        assert any(e["kind"] == "document.changed" and e["ref_id"] == doc_id for e in evs_chunk)
    finally:
        with psycopg.connect(f"{BASE}/{PREFIX}_store1", autocommit=True) as conn:
            conn.execute("delete from record_history where record_id = %s", (rec_id,))
            conn.execute("delete from record where record_id = %s", (rec_id,))
        with psycopg.connect(f"{BASE}/{PREFIX}_docs", autocommit=True) as conn:
            conn.execute("delete from document where doc_id = %s", (doc_id,))


@pytest.mark.asyncio
async def test_crm_change_watcher_reports_added_and_modified_notes_without_content(stack, tmp_path, monkeypatch):
    crm_file = tmp_path / "crm.json"
    canary = "PRIVATE_CRM_NOTE_TEXT"
    initial = {
        "notes": [
            {
                "id": "crm-existing",
                "client": "Northwind",
                "title": "Old call",
                "date": "2026-10-01",
                "body": canary,
                "acl": ["ada"],
            }
        ]
    }
    crm_file.write_text(json.dumps(initial))
    monkeypatch.setenv("CRM_DATA", str(crm_file))

    crm_client = CrmClient(base=stack["crm-mock"].url)
    # /api/changes never exposes titles or bodies.
    meta = await crm_client.list_changes()
    assert canary not in json.dumps(meta)
    assert [m["id"] for m in meta] == ["crm-existing"]

    crm_core = CoreClient("crm", session_url=stack["session"].url, policy_url=stack["policy"].url)
    watcher = CrmChangeWatcher(crm_core, crm_client)
    assert await watcher.poll() == 0  # baseline snapshot

    before = _max_event_id()
    updated = {
        "notes": [
            {**initial["notes"][0], "body": f"{canary} revised"},
            {
                "id": "crm-new-desk",
                "client": "Northwind",
                "title": "Desk call",
                "date": "2026-12-20",
                "body": f"{canary} desk",
                "groups": ["credit"],
            },
        ]
    }
    crm_file.write_text(json.dumps(updated))
    assert await watcher.poll() == 2
    assert await watcher.poll() == 0

    evs = _core_events(before)
    assert canary not in json.dumps(evs)
    by_ref = {e["ref_id"]: e for e in evs}
    assert by_ref["crm-existing"]["payload"] == {"store": "crm", "kind": "note", "op": "changed"}
    assert by_ref["crm-new-desk"]["payload"] == {"store": "crm", "kind": "note", "op": "added"}
    assert len(by_ref["crm-existing"]["label_ids"]) == 1
    assert len(by_ref["crm-new-desk"]["label_ids"]) == 1


@pytest.mark.asyncio
async def test_data_events_wake_only_authorized_monitors(stack, core):
    """End-to-end: a document.added from docs-mcp queues a check for a permitted space and skips an unpermitted one."""
    docs_core = CoreClient("docs", session_url=stack["session"].url, policy_url=stack["policy"].url)
    tag = uuid.uuid4().hex[:6]
    credit_label = await docs_core.intern_label(all_of=["credit"])
    equities_label = await docs_core.intern_label(all_of=["equities"])

    # Drain any events from earlier tests/seeding before creating the two test monitors.
    from session_svc.app import db as core_db
    from session_svc.jobs import run_job

    run_job(core_db, "monitor-events")
    assert await poll_docs_changes(docs_core, os.environ["DOCS_URL"], consumer=f"e2e-{tag}") == 0

    # Create a monitor in div-credit (has credit label) and div-equities (lacks credit label).
    sess = stack["session"].url
    m_credit = core.post(
        f"{sess}/v1/spaces/div-credit/monitors",
        json={
            "created_by": "ana",
            "name": f"Credit docs watch {tag}",
            "subjects": ["Northwind Logistics"],
            "figures": [],
            "conditions": [{"type": "new_document"}],
            "on_changes": ["documents"],
        },
    )
    assert m_credit.status_code == 201, m_credit.text
    mc_id = m_credit.json()["monitor_id"]

    m_eq = core.post(
        f"{sess}/v1/spaces/div-equities/monitors",
        json={
            "created_by": "chloe",
            "name": f"Equities docs watch {tag}",
            "subjects": ["Northwind Logistics"],
            "figures": [],
            "conditions": [{"type": "new_document"}],
            "on_changes": ["documents"],
        },
    )
    assert m_eq.status_code == 201, m_eq.text
    me_id = m_eq.json()["monitor_id"]

    # Insert a credit-only document directly into docs DB and poll.

    doc_id = f"doc-e2e-{tag}"
    try:
        with psycopg.connect(f"{BASE}/{PREFIX}_docs", autocommit=True) as conn:
            conn.execute(
                """
                insert into document (doc_id, title, source, uri, acg_all_of, acg_any_of, label_id)
                values (%s, 'Northwind flash note', 'credit-research', 'direct://e2e', array['credit'], '{}', %s)
                """,
                (doc_id, credit_label),
            )
        assert await poll_docs_changes(docs_core, os.environ["DOCS_URL"], consumer=f"e2e-{tag}") == 1
        run_job(core_db, "monitor-events")

        with psycopg.connect(f"{BASE}/{PREFIX}_core", row_factory=psycopg.rows.dict_row) as conn:
            mc = conn.execute("select pending, event_due_at from monitor where monitor_id = %s", (mc_id,)).fetchone()
            me = conn.execute("select pending, event_due_at from monitor where monitor_id = %s", (me_id,)).fetchone()
        assert mc["event_due_at"] is not None
        assert any(p["doc_id"] == doc_id for p in mc["pending"])
        assert me["event_due_at"] is None
        assert me["pending"] == []
        assert equities_label != credit_label
    finally:
        with psycopg.connect(f"{BASE}/{PREFIX}_docs", autocommit=True) as conn:
            conn.execute("delete from document where doc_id = %s", (doc_id,))


@pytest.mark.asyncio
async def test_store1_change_poller_handles_slow_concurrent_transaction(core, stack):
    """Commit-ordered polling (txid < pg_snapshot_xmin) must never skip a slower concurrent writer."""
    tag = uuid.uuid4().hex[:6]
    credit_lid = core.post(
        f"{stack['policy'].url}/v1/labels:intern", json={"all_of": ["credit"], "any_of": []}
    ).json()["label_id"]

    core_client = CoreClient("store1-mcp")
    store1_admin_url = f"{BASE}/{PREFIX}_store1"
    store1_reader_url = os.environ["STORE1_URL"]
    consumer = f"test_s1_{tag}"
    await poll_store1_changes(core_client, store1_reader_url, consumer=consumer)
    before_ev = _max_event_id()

    slow_rec, fast_rec = f"rec-slow-{tag}", f"rec-fast-{tag}"
    try:
        with psycopg.connect(store1_admin_url) as slow, psycopg.connect(store1_admin_url) as fast:
            slow.execute(
                "insert into record (record_id, kind, title, body, label_id) values (%s, 'exposure', 'Slow', '{}', %s)",
                (slow_rec, credit_lid),
            )
            fast.execute(
                "insert into record (record_id, kind, title, body, label_id) values (%s, 'exposure', 'Fast', '{}', %s)",
                (fast_rec, credit_lid),
            )
            fast.commit()

            # Poller runs while `slow` is still uncommitted: must hold back behind xmin rather than skipping `slow`.
            await poll_store1_changes(core_client, store1_reader_url, consumer=consumer)

            slow.commit()
            await poll_store1_changes(core_client, store1_reader_url, consumer=consumer)

        seen_store1 = {e["ref_id"] for e in _core_events(before_ev) if e["kind"] == "data.changed"}
        assert {slow_rec, fast_rec} <= seen_store1
        # A subsequent poll emits nothing again.
        assert await poll_store1_changes(core_client, store1_reader_url, consumer=consumer) == 0
    finally:
        with psycopg.connect(store1_admin_url, autocommit=True) as conn:
            conn.execute("delete from record where record_id = any(%s)", ([slow_rec, fast_rec],))


@pytest.mark.asyncio
async def test_docs_change_poller_handles_slow_concurrent_transaction(core, stack):
    """Commit-ordered polling for docs must never skip a slower concurrent document insert."""
    tag = uuid.uuid4().hex[:6]
    credit_lid = core.post(
        f"{stack['policy'].url}/v1/labels:intern", json={"all_of": ["credit"], "any_of": []}
    ).json()["label_id"]

    core_client = CoreClient("docs-mcp")
    docs_admin_url = f"{BASE}/{PREFIX}_docs"
    docs_reader_url = os.environ["DOCS_URL"]
    consumer = f"test_docs_{tag}"
    await poll_docs_changes(core_client, docs_reader_url, consumer=consumer)
    before_ev = _max_event_id()

    slow_doc, fast_doc = f"doc-slow-{tag}", f"doc-fast-{tag}"
    try:
        with psycopg.connect(docs_admin_url) as slow, psycopg.connect(docs_admin_url) as fast:
            slow.execute(
                "insert into document (doc_id, title, source, label_id) values (%s, 'Slow doc', 'research', %s)",
                (slow_doc, credit_lid),
            )
            fast.execute(
                "insert into document (doc_id, title, source, label_id) values (%s, 'Fast doc', 'research', %s)",
                (fast_doc, credit_lid),
            )
            fast.commit()

            await poll_docs_changes(core_client, docs_reader_url, consumer=consumer)

            slow.commit()
            await poll_docs_changes(core_client, docs_reader_url, consumer=consumer)

        seen_docs = {e["ref_id"] for e in _core_events(before_ev) if e["kind"] == "document.added"}
        assert {slow_doc, fast_doc} <= seen_docs
        assert await poll_docs_changes(core_client, docs_reader_url, consumer=consumer) == 0
    finally:
        with psycopg.connect(docs_admin_url, autocommit=True) as conn:
            conn.execute("delete from document where doc_id = any(%s)", ([slow_doc, fast_doc],))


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
            conn.execute("create table if not exists schema_migration (name text primary key, applied_at timestamptz default now())")
            for f in files:
                if f.name >= stop_before:
                    break
                sql = f.read_text().replace("{reader}", "conclave_mcp_reader").replace("{ingest}", "conclave_ingest")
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

        # 1. Apply pre-upgrade migrations only (before 0006 / 0005 txid migration).
        _apply_upto(s1_admin, "store1_mcp", "0006_")
        _apply_upto(d_admin, "docs_mcp", "0005_")

        # 2. Populate pre-upgrade rows: row 1 already handled by cursor, row 2 still pending!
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

        # 3. Run normal upgrade migrations + insert post-upgrade rows.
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

        # 4. Poll with the pre-upgrade consumers: pending + after are emitted once; done is NEVER sent twice!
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
async def test_crm_change_watcher_persists_across_restarts_and_deduplicates_replicas(stack, tmp_path, monkeypatch):
    """CRM watcher persists seen digests in Postgres so restarts catch downtime edits and two replicas never double-emit."""
    import asyncio

    tag = uuid.uuid4().hex[:6]
    consumer = f"crm-persist-{tag}"
    crm_file = tmp_path / "crm.json"
    n1 = {"id": f"crm-r1-{tag}", "client": "Northwind", "title": "Init", "date": "2026-10-01", "body": "v1", "groups": ["credit"]}
    crm_file.write_text(json.dumps({"notes": [n1]}))
    monkeypatch.setenv("CRM_DATA", str(crm_file))

    crm_client = CrmClient(base=stack["crm-mock"].url)
    crm_core = CoreClient("crm", session_url=stack["session"].url, policy_url=stack["policy"].url)

    # Replica 1 takes the initial baseline, then stops (simulating restart).
    w1 = CrmChangeWatcher(crm_core, crm_client, consumer=consumer)
    assert await w1.poll() == 0

    # Edit happens while no watcher is running; brand-new watcher instance starts up and MUST catch it.
    before = _max_event_id()
    n1_v2 = {**n1, "body": "v2 during restart"}
    n2 = {"id": f"crm-r2-{tag}", "client": "Northwind", "title": "New", "date": "2026-12-01", "body": "new", "groups": ["credit"]}
    crm_file.write_text(json.dumps({"notes": [n1_v2, n2]}))

    w2 = CrmChangeWatcher(crm_core, crm_client, consumer=consumer)
    assert await w2.poll() == 2
    evs = [e for e in _core_events(before) if e["ref_id"] in (n1["id"], n2["id"])]
    by_ref = {e["ref_id"]: e["payload"]["op"] for e in evs}
    assert by_ref == {n1["id"]: "changed", n2["id"]: "added"}

    # Two replicas polling concurrently on a fresh edit must emit exactly once total (never twice).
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
async def test_a18_a_bulk_load_is_passed_on_in_one_round_and_old_rows_go(core, stack):
    """One round takes every waiting batch; rows passed on over two weeks ago are removed, others never."""
    from docs_mcp.changes import prune_changes as prune_docs
    from store1_mcp.changes import prune_changes as prune_store1

    tag = uuid.uuid4().hex[:6]
    lid = core.post(f"{stack['policy'].url}/v1/labels:intern", json={"all_of": ["credit"], "any_of": []}).json()["label_id"]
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
            conn.execute("update record_change_log set changed_at = now() - interval '15 days' where record_id like %s", mine)
            conn.execute("insert into record_change_cursor (consumer, last_seq) values (%s, 0)", (f"behind_{tag}",))
            assert await prune_store1(reader) == 0  # somebody hasn't read them yet
            conn.execute("delete from record_change_cursor where last_txid < (select max(last_txid) from record_change_cursor)")
            await prune_store1(reader)
            assert conn.execute(count, mine).fetchone()[0] == 0
        assert await prune_docs(os.environ["DOCS_URL"]) == 0
    finally:
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute("delete from record where record_id like %s", (f"bulk-{tag}-%",))
            conn.execute("delete from record_change_cursor where consumer in (%s, %s)", (consumer, f"behind_{tag}"))
