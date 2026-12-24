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
