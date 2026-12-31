from __future__ import annotations

from tests.access.data_plane.helpers import CANARIES, body, call, text


async def test_data_tools_record_click_to_verify_evidence(core, stack, room, new_task):
    s = stack["session"].url
    t = new_task("nw", "ben")

    exp = await call(core, stack, t, "store1.search", {"query": "Northwind"})
    assert not exp.is_error and body(exp)["items"]
    exp_ref = body(exp)["items"][0]["id"]
    agg = await call(
        core,
        stack,
        t,
        "store1.aggregate",
        {"kind": "position", "sum_field": "notional", "group_by": "issuer"},
    )
    assert not agg.is_error

    docs_res = await call(core, stack, t, "docs.search", {"query": "Northwind covenant"})
    assert not docs_res.is_error and body(docs_res)["items"]
    doc_ref = body(docs_res)["items"][0]["id"]

    crm_res = await call(core, stack, t, "crm.search", {"query": "Northwind"})
    assert not crm_res.is_error and body(crm_res)["items"]
    crm_ref = body(crm_res)["items"][0]["id"]

    c_sql = core.get(f"{s}/v1/citations/store1/{exp_ref}", params={"viewer": "ben", "task_id": t})
    assert c_sql.status_code == 200, c_sql.text
    assert c_sql.json()["kind"] == "sql_row"
    assert "Northwind" in c_sql.json()["evidence"]["fields"]["issuer"]

    c_agg = core.get(
        f"{s}/v1/citations/store1/agg:position:notional:by:issuer", params={"viewer": "ben", "task_id": t}
    )
    assert c_agg.status_code == 200, c_agg.text
    assert c_agg.json()["kind"] == "sql_aggregate"
    assert "label_id = ANY($permitted)" in c_agg.json()["evidence"]["sql"]
    assert "GROUP BY" in c_agg.json()["evidence"]["sql"]

    from urllib.parse import quote

    c_doc = core.get(
        f"{s}/v1/citations/docs/{quote(doc_ref, safe='')}", params={"viewer": "ben", "task_id": t}
    )
    assert c_doc.status_code == 200, c_doc.text
    assert c_doc.json()["kind"] == "passage"
    assert "query" not in c_doc.json()["evidence"], (
        "H2: agent-authored query must never be stored under lower label"
    )
    assert c_doc.json()["evidence"]["text"]

    c_crm = core.get(
        f"{s}/v1/citations/crm/{quote(crm_ref, safe='')}", params={"viewer": "ben", "task_id": t}
    )
    assert c_crm.status_code == 200, c_crm.text
    assert c_crm.json()["kind"] == "crm_note"
    assert "query" not in c_crm.json()["evidence"]
    assert c_crm.json()["evidence"]["text"]

    assert (
        core.get(
            f"{s}/v1/citations/docs/{quote(doc_ref, safe='')}", params={"viewer": "chloe", "task_id": t}
        ).status_code
        == 404
    )


async def test_seed_pdf_ingestion_page_citations_and_canary_isolation(
    core, stack, room, new_task, tmp_path, monkeypatch
):
    """Multi-page synthetic PDFs ingest with 1-indexed page numbers, surface page in Click-to-Verify citations,
    and obey exact RLS / any_of / canary isolation."""
    from urllib.parse import quote

    from conclave_seed.connections import _headers
    from conclave_seed.settings import Targets

    s = stack["session"].url
    t = new_task("nw", "ben")

    res = await call(
        core, stack, t, "docs.search", {"query": "Northwind IC memo covenant leverage revolver", "k": 25}
    )
    assert not res.is_error
    pdf_items = [i for i in body(res)["items"] if i["doc_id"] == "pdf-northwind-ic-memo"]
    assert pdf_items, "expected pdf-northwind-ic-memo chunks in shared credit room"
    assert all(isinstance(i.get("page"), int) and i["page"] >= 1 for i in pdf_items)
    assert not any(c in text(res) for c in CANARIES)
    assert not (
        {i["doc_id"] for i in body(res)["items"]}
        & {"pdf-falcon-board-pack", "pdf-harrow-wealth-q4", "pdf-equities-q1-2027"}
    )

    pdf_ref = pdf_items[0]["id"]
    c_pdf = core.get(
        f"{s}/v1/citations/docs/{quote(pdf_ref, safe='')}", params={"viewer": "ben", "task_id": t}
    )
    assert c_pdf.status_code == 200, c_pdf.text
    assert c_pdf.json()["kind"] == "passage"
    assert c_pdf.json()["evidence"]["page"] == pdf_items[0]["page"]
    assert (
        core.get(
            f"{s}/v1/citations/docs/{quote(pdf_ref, safe='')}", params={"viewer": "chloe", "task_id": t}
        ).status_code
        == 404
    )

    full = await call(core, stack, t, "docs.read", {"doc_id": "pdf-northwind-ic-memo"})
    assert not full.is_error
    doc_item = body(full)["items"][0]
    assert doc_item["pages"] == 3
    assert (
        "Executive Summary" in doc_item["text"]
        and "Interest Rate Sensitivity" in doc_item["text"]
        and "Page 3 of 3" in doc_item["text"]
    )

    for blocked_id in ("pdf-falcon-board-pack", "pdf-harrow-wealth-q4", "pdf-equities-q1-2027"):
        r_blk = await call(core, stack, t, "docs.read", {"doc_id": blocked_id})
        assert r_blk.is_error, f"{blocked_id} must be withheld from Ana+Ben room"

    t_ana = new_task("personal_ana", "ana")
    falcon_pdf = await call(core, stack, t_ana, "docs.read", {"doc_id": "pdf-falcon-board-pack"})
    assert not falcon_pdf.is_error and "CANARY-FALCON-7731" in text(falcon_pdf)
    assert (await call(core, stack, t_ana, "docs.read", {"doc_id": "pdf-harrow-wealth-q4"})).is_error

    t_ben = new_task("personal_ben", "ben")
    harrow_pdf = await call(core, stack, t_ben, "docs.read", {"doc_id": "pdf-harrow-wealth-q4"})
    assert not harrow_pdf.is_error and "CANARY-WEALTH-4410" in text(harrow_pdf)
    assert (await call(core, stack, t_ben, "docs.read", {"doc_id": "pdf-falcon-board-pack"})).is_error

    dual_ok = await call(core, stack, t, "docs.read", {"doc_id": "pdf-regional-banks-dual"})
    assert not dual_ok.is_error and body(dual_ok)["items"][0]["pages"] == 2
    core.post(
        f"{s}/v1/spaces",
        json={
            "kind": "private",
            "name": "PDF With Chloe",
            "created_by": "ana",
            "members": ["ben", "chloe"],
            "space_id": "nw-pdf-chloe",
        },
    ).raise_for_status()
    t_chloe = new_task("nw-pdf-chloe", "ana")
    assert (await call(core, stack, t_chloe, "docs.read", {"doc_id": "pdf-regional-banks-dual"})).is_error

    tok_file = tmp_path / "sa-token"
    tok_file.write_text("k8s-projected-jwt-test\n")
    monkeypatch.setenv("CONCLAVE_SERVICE_AUTH", "k8s")
    monkeypatch.setenv("CONCLAVE_PROJECTED_TOKEN", str(tok_file))
    assert _headers()["Authorization"] == "Bearer k8s-projected-jwt-test"
    assert (
        Targets("http://s", "http://p", "postgresql://conclave_admin:s3cr3t@rds:5432").has_admin_password()
        is True
    )
    assert (
        Targets("http://s", "http://p", "postgresql://postgres@localhost:5432").has_admin_password() is False
    )


async def test_seed_office_docs_end_to_end_and_rls(core, stack, room, new_task, tmp_path, monkeypatch):
    """End-to-end test ingesting real .docx, .xlsx, and .pptx files via the seeding command into Postgres
    docs-mcp and verifying search, read, evaluated formulas, reflowable Word page=None, and RLS isolation."""
    import json

    import httpx
    from conclave_seed.connections import _headers
    from conclave_seed.docs import seed_docs
    from conclave_seed.settings import Targets

    from tests.conftest import BASE, PREFIX
    from tests.docs.test_office_ingest import _sample_docx, _sample_pptx, _sample_xlsx

    seed_dir = tmp_path / "seed"
    docs_dir = seed_dir / "docs"
    docs_dir.mkdir(parents=True)
    (docs_dir / "credit-brief.docx").write_bytes(_sample_docx())
    (docs_dir / "credit-model.xlsx").write_bytes(_sample_xlsx())
    (docs_dir / "falcon-deck.pptx").write_bytes(_sample_pptx())
    (docs_dir / "labels.json").write_text(
        json.dumps(
            {
                "credit-brief.docx": {
                    "doc_id": "off-credit-docx",
                    "title": "Credit Brief DOCX",
                    "source": "office-docx",
                    "label": {"all_of": ["credit"]},
                },
                "credit-model.xlsx": {
                    "doc_id": "off-credit-xlsx",
                    "title": "Credit Model XLSX",
                    "source": "office-xlsx",
                    "label": {"all_of": ["credit"]},
                },
                "falcon-deck.pptx": {
                    "doc_id": "off-falcon-pptx",
                    "title": "Falcon Restricted Deck PPTX",
                    "source": "office-pptx",
                    "label": {"all_of": ["credit", "deal-falcon"]},
                },
            }
        )
    )
    monkeypatch.setenv("CONCLAVE_SEED_DIR", str(seed_dir))
    t_cfg = Targets(
        session_url=stack["session"].url,
        policy_url=stack["policy"].url,
        admin_url=BASE,
        docs_db=f"{PREFIX}_docs",
    )
    with httpx.Client(headers=_headers(), timeout=30) as cli:
        ingested = seed_docs(t_cfg, cli)
    assert ingested == 3

    t_room = new_task("nw", "ben")
    doc_read = await call(core, stack, t_room, "docs.read", {"doc_id": "off-credit-docx"})
    assert not doc_read.is_error and "4.25x" in text(doc_read)
    xl_read = await call(core, stack, t_room, "docs.read", {"doc_id": "off-credit-xlsx"})
    assert not xl_read.is_error and "Net Exposure | 15" in text(xl_read)
    forb_ppt = await call(core, stack, t_room, "docs.read", {"doc_id": "off-falcon-pptx"})
    assert forb_ppt.is_error

    t_ana = new_task("personal_ana", "ana")
    ok_ppt = await call(core, stack, t_ana, "docs.read", {"doc_id": "off-falcon-pptx"})
    assert not ok_ppt.is_error and body(ok_ppt)["items"][0]["pages"] == 2
    assert "Northwind Q4 IC Overview" in text(ok_ppt)
