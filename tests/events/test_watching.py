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
async def test_direct_sql_changes_in_store1_and_docs_are_polled_without_content(stack, core):
    s1_core = CoreClient("store1", session_url=stack["session"].url, policy_url=stack["policy"].url)
    docs_core = CoreClient("docs", session_url=stack["session"].url, policy_url=stack["policy"].url)
    credit_label = await s1_core.intern_label(all_of=["credit"])
    consumer_tag = uuid.uuid4().hex[:6]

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
                (
                    rec_id,
                    canary,
                    json.dumps({"issuer": "Northwind", "headroom": 8.5, "secret": canary}),
                    credit_label,
                ),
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

        assert (
            await poll_store1_changes(s1_core, os.environ["STORE1_URL"], consumer=f"s1-{consumer_tag}") == 1
        )
        assert (
            await poll_docs_changes(docs_core, os.environ["DOCS_URL"], consumer=f"docs-{consumer_tag}") == 1
        )

        assert (
            await poll_store1_changes(s1_core, os.environ["STORE1_URL"], consumer=f"s1-{consumer_tag}") == 0
        )
        assert (
            await poll_docs_changes(docs_core, os.environ["DOCS_URL"], consumer=f"docs-{consumer_tag}") == 0
        )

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
            e["kind"] == "document.added" and e["ref_id"] == doc_id and e["label_ids"] == [credit_label]
            for e in evs
        )

        after_add = _max_event_id()
        with psycopg.connect(f"{BASE}/{PREFIX}_docs", autocommit=True) as conn:
            conn.execute("update chunk set text = 'revised passage' where chunk_id = %s", (f"{doc_id}#0",))
        assert (
            await poll_docs_changes(docs_core, os.environ["DOCS_URL"], consumer=f"docs-{consumer_tag}") == 1
        )
        evs_chunk = _core_events(after_add)
        assert any(e["kind"] == "document.changed" and e["ref_id"] == doc_id for e in evs_chunk)
    finally:
        with psycopg.connect(f"{BASE}/{PREFIX}_store1", autocommit=True) as conn:
            conn.execute("delete from record_history where record_id = %s", (rec_id,))
            conn.execute("delete from record where record_id = %s", (rec_id,))
        with psycopg.connect(f"{BASE}/{PREFIX}_docs", autocommit=True) as conn:
            conn.execute("delete from document where doc_id = %s", (doc_id,))


@pytest.mark.asyncio
async def test_crm_change_watcher_reports_added_and_modified_notes_without_content(
    stack, tmp_path, monkeypatch
):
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
    meta = await crm_client.list_changes()
    assert canary not in json.dumps(meta)
    assert [m["id"] for m in meta] == ["crm-existing"]

    crm_core = CoreClient("crm", session_url=stack["session"].url, policy_url=stack["policy"].url)
    watcher = CrmChangeWatcher(crm_core, crm_client)
    assert await watcher.poll() == 0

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

    from session_svc.app import db as core_db
    from session_svc.automation.jobs import run_job

    run_job(core_db, "monitor-events")
    assert await poll_docs_changes(docs_core, os.environ["DOCS_URL"], consumer=f"e2e-{tag}") == 0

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
            mc = conn.execute(
                "select pending, event_due_at from monitor where monitor_id = %s", (mc_id,)
            ).fetchone()
            me = conn.execute(
                "select pending, event_due_at from monitor where monitor_id = %s", (me_id,)
            ).fetchone()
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

            await poll_store1_changes(core_client, store1_reader_url, consumer=consumer)

            slow.commit()
            await poll_store1_changes(core_client, store1_reader_url, consumer=consumer)

        seen_store1 = {e["ref_id"] for e in _core_events(before_ev) if e["kind"] == "data.changed"}
        assert {slow_rec, fast_rec} <= seen_store1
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
