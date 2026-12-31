from __future__ import annotations

import json
import uuid

import httpx
import psycopg
import pytest
from conclave_seed.connections import _headers
from conclave_seed.docs import seed_docs
from conclave_seed.settings import Targets
from conclave_seed.store1 import seed_store1

from tests.conftest import BASE, PREFIX
from tests.events.helpers import _core_events, _max_event_id


@pytest.mark.asyncio
async def test_seed_reports_only_new_and_modified_records_and_documents(stack, tmp_path, monkeypatch):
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

        after_first = _max_event_id()
        with httpx.Client(headers=_headers(), timeout=30) as cli:
            seed_store1(targets, cli)
            seed_docs(targets, cli)
        assert _core_events(after_first) == []

        (seed_dir / "store1.json").write_text(
            json.dumps(
                {
                    "records": [
                        {
                            "record_id": rec_id,
                            "kind": "exposure",
                            "title": "Northwind Logistics term loan",
                            "body": {
                                "issuer": "Northwind Logistics",
                                "headroom": 9.1,
                                "summary": secret_body,
                            },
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


def test_a_seed_that_cannot_reach_core_stores_nothing_and_reports_it_all_next_time(
    stack, tmp_path, monkeypatch
):
    seed_dir = tmp_path / "seed"
    (seed_dir / "docs").mkdir(parents=True)
    tag = uuid.uuid4().hex[:6]
    rec_id, doc_id = f"rec-late-{tag}", f"doc-late-{tag}"
    label = {"all_of": ["credit"], "any_of": []}
    record = {
        "record_id": rec_id,
        "kind": "exposure",
        "title": "Late loan",
        "body": {"issuer": "Late Co"},
        "label": label,
    }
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
