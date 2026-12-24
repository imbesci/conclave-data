"""Tests for High-ROI Quick Wins in conclave-data:
1. docs-mcp `chunk_text` splits single-newline PDF/Excel/PPTX pages with sliding overlap
2. store1-mcp FTS indexes sector, rating, book, desk, currency, client
3. crm-mcp desk/group-shared notes in division spaces (strictly excluding per-user ACL-only notes) + parallel pagination
4. actions-mcp outbound DLP scanning + relay send-time epoch/DLP re-check and bounded exponential retry backoff
"""

from __future__ import annotations

import json
import os

import psycopg

from tests.test_data_plane import body, call, text


def test_docs_chunk_text_splits_single_newline_blocks_with_overlap():
    from docs_mcp.embed import chunk_text

    # 1. Single-newline PDF/Excel page > max_chars MUST split into <= max_chars chunks with overlap!
    lines = [f"Row {i:03d} | Northwind Logistics | Facility TLB | Amount ${i * 10}M" for i in range(60)]
    big_single_nl = "\n".join(lines)
    chunks = chunk_text(big_single_nl, max_chars=400, overlap=80)
    assert len(chunks) >= 6
    assert all(len(c) <= 400 for c in chunks)
    assert "Row 000" in chunks[0]
    assert "Row 059" in chunks[-1]
    # Adjacent chunks carry overlapping context so cross-boundary facts are not severed.
    assert any(chunks[i][-40:] in chunks[i + 1] or any(ln in chunks[i + 1] for ln in chunks[i].splitlines()[-2:]) for i in range(len(chunks) - 1))

    # 2. Short paragraph list preserves non-duplicating packing semantics.
    short = "\n\n".join(f"Paragraph {i}." for i in range(6))
    packed = chunk_text(short, max_chars=120)
    assert "".join(packed).count("Paragraph") == 6


async def test_store1_fts_indexes_sector_rating_book_desk(core, stack, new_task):
    t = new_task("personal_ana", "ana")
    # Search by sector ("Transport") and book ("HY-1") — previously omitted from record.tsv!
    by_sector = await call(core, stack, t, "store1.search", {"query": "Transport", "limit": 25})
    assert not by_sector.is_error
    items = body(by_sector)["items"]
    assert any(
        (i.get("data") or {}).get("sector") == "Transport"
        or (i.get("data") or {}).get("issuer") == "Northwind Logistics"
        for i in items
    )
    by_book = await call(core, stack, t, "store1.search", {"query": "HY-1", "limit": 25})
    assert not by_book.is_error
    assert any((i.get("data") or {}).get("book") == "HY-1" for i in body(by_book)["items"])


async def test_crm_desk_shared_notes_in_division_and_acl_isolation(core, stack, new_task, tmp_path, monkeypatch):
    # Write a temp CRM dataset with:
    # - 125 shared private notes between ana & ben (tests pagination past old 100-row cap!)
    # - 1 per-user ACL-only note for ana (MUST NEVER appear in div-credit!)
    # - 1 desk-shared credit note (`groups: ["credit"]`) -> MUST appear in div-credit, NEVER in div-equities!
    notes = [
        {
            "id": f"crm-pad-{i:03d}",
            "client": "Pad Corp",
            "date": "2026-11-01",
            "title": f"Filler note {i:03d}",
            "body": "Routine check-in",
            "acl": ["ana"],
        }
        for i in range(115)
    ]
    notes.extend(
        [
            {
                "id": "crm-shared-tail",
                "client": "Northwind Logistics",
                "date": "2026-12-10",
                "title": "Late paginated note",
                "body": "Both ana and ben attended this meeting",
                "acl": ["ana", "ben"],
            },
            {
                "id": "crm-ana-private-only",
                "client": "Falcon Secret",
                "date": "2026-12-11",
                "title": "Private ACL note",
                "body": "CANARY-CRM-PRIVATE-ACL-ONLY",
                "acl": ["ana"],
            },
            {
                "id": "crm-desk-credit-1",
                "client": "Northwind Logistics",
                "date": "2026-12-12",
                "title": "Credit Desk Shared Coverage Note",
                "body": "Credit committee agreed on 4.0x leverage target",
                "groups": ["credit"],
                "acl": ["ana", "ben"],
            },
        ]
    )
    crm_file = tmp_path / "crm_test.json"
    crm_file.write_text(json.dumps({"notes": notes}))
    monkeypatch.setenv("CRM_DATA", str(crm_file))

    # 1. Shared private room (ana + ben) finds the 116th note past the old 100-row cap AND matches by client/date!
    s = stack["session"].url
    room = core.post(
        f"{s}/v1/spaces",
        json={"kind": "private", "name": "CRM Paginated Room", "created_by": "ana", "members": ["ben"]},
    ).json()["space_id"]
    t_priv = new_task(room, "ana")
    found_tail = await call(core, stack, t_priv, "crm.search", {"query": "", "limit": 20})
    assert not found_tail.is_error
    ids_priv = {n["id"] for n in body(found_tail)["items"]}
    assert "crm-shared-tail" in ids_priv
    assert "crm-ana-private-only" not in ids_priv

    by_client = await call(core, stack, t_priv, "crm.search", {"query": "Northwind", "limit": 10})
    assert "crm-shared-tail" in {n["id"] for n in body(by_client)["items"]}

    # 2. Division space (div-credit) sees desk-shared credit note, NEVER sees per-user ACL-only note!
    t_div_cr = new_task("div-credit", "ana")
    div_res = await call(core, stack, t_div_cr, "crm.search", {"query": "", "limit": 20})
    assert not div_res.is_error
    div_ids = {n["id"] for n in body(div_res)["items"]}
    assert "crm-desk-credit-1" in div_ids
    assert "crm-ana-private-only" not in div_ids
    assert "CANARY-CRM-PRIVATE-ACL-ONLY" not in text(div_res)

    # Direct crm.get in div-credit works for desk-shared credit note, denies ACL-only note!
    g_ok = await call(core, stack, t_div_cr, "crm.get", {"note_id": "crm-desk-credit-1"})
    assert not g_ok.is_error and "4.0x leverage target" in text(g_ok)
    g_no = await call(core, stack, t_div_cr, "crm.get", {"note_id": "crm-ana-private-only"})
    assert g_no.is_error

    # 3. Another division space (equities) with crm.* enabled STILL does NOT see credit-group desk note!
    eq_div_sp = core.post(
        f"{s}/v1/spaces",
        json={
            "kind": "division",
            "name": "Equities CRM Test Desk",
            "created_by": "chloe",
            "admission": [["equities"]],
        },
    ).json()["space_id"]
    t_div_eq = new_task(eq_div_sp, "chloe")
    eq_res = await call(core, stack, t_div_eq, "crm.search", {"query": "Northwind", "limit": 20})
    assert not eq_res.is_error
    assert "crm-desk-credit-1" not in {n["id"] for n in body(eq_res)["items"]}


async def test_actions_dlp_and_relay_epoch_recheck_and_backoff(core, stack, new_task, monkeypatch):
    from actions_mcp.relay import RETRY_HOURS, relay_once

    s = stack["session"].url
    t = new_task("personal_ana", "ana")

    # 1. Outbound DLP blocks AWS key / PEM private key directly on actions.email_send!
    dlp_res = await call(
        core,
        stack,
        t,
        "actions.email_send",
        {
            "to": ["ben"],
            "subject": "Key leak",
            "body": "Here is AKIAIOSFODNN7EXAMPLE for prod",
        },
    )
    assert dlp_res.is_error
    assert "dlp" in text(dlp_res).lower() or "blocked" in text(dlp_res).lower()

    # 2. Queue a clean email, approve it, then cancel the task BEFORE relay -> relay marks 'blocked'!
    t_cancel = new_task("personal_ana", "ana")
    req_res = await call(
        core,
        stack,
        t_cancel,
        "actions.email_send",
        {"to": ["ben"], "subject": "Will cancel", "body": "Clean summary"},
    )
    aid = body(req_res)["approval_id"]
    core.post(f"{s}/v1/approvals/{aid}/decide", json={"principal_id": "ana", "allow": True}).raise_for_status()
    queued = await call(
        core,
        stack,
        t_cancel,
        "actions.email_send",
        {"to": ["ben"], "subject": "Will cancel", "body": "Clean summary"},
    )
    outbox_id = body(queued)["outbox_id"]
    # Cancel task before relay runs!
    core.post(f"{s}/v1/tasks/{t_cancel}/status", json={"status": "cancelled"}).raise_for_status()
    relay_once(os.environ["ACTIONS_URL"])
    with psycopg.connect(os.environ["ACTIONS_URL"]) as conn:
        row = conn.execute("select status, error from outbox where outbox_id = %s", (outbox_id,)).fetchone()
        assert row is not None and row[0] == "blocked"
        assert "cancelled" in (row[1] or "").lower()

    # 3. Transient send error retries with exponential backoff (remains 'queued' with attempts=1 & next_attempt_at),
    #    and gives up only after the retry window, not after a handful of tries.
    t_retry = new_task("personal_ana", "ana")
    req2 = await call(
        core,
        stack,
        t_retry,
        "actions.email_send",
        {"to": ["ben"], "subject": "Retry test", "body": "Normal text"},
    )
    aid2 = body(req2)["approval_id"]
    core.post(f"{s}/v1/approvals/{aid2}/decide", json={"principal_id": "ana", "allow": True}).raise_for_status()
    queued2 = await call(
        core,
        stack,
        t_retry,
        "actions.email_send",
        {"to": ["ben"], "subject": "Retry test", "body": "Normal text"},
    )
    outbox_id2 = body(queued2)["outbox_id"]

    import actions_mcp.relay as relay_mod

    def _boom(_item):
        raise OSError("temporary SMTP outage")

    monkeypatch.setattr(relay_mod, "_send_local", _boom)
    relay_once(os.environ["ACTIONS_URL"])
    with psycopg.connect(os.environ["ACTIONS_URL"]) as conn:
        r1 = conn.execute(
            "select status, attempts, next_attempt_at, error from outbox where outbox_id = %s",
            (outbox_id2,),
        ).fetchone()
        assert r1[0] == "queued" and r1[1] == 1 and r1[2] is not None
        assert "temporary SMTP outage" in (r1[3] or "")
        conn.execute("update outbox set attempts = 50, next_attempt_at = null where outbox_id = %s", (outbox_id2,))
        conn.commit()
        relay_once(os.environ["ACTIONS_URL"])
        assert conn.execute("select status from outbox where outbox_id = %s", (outbox_id2,)).fetchone()[0] == "queued"
        conn.execute(
            "update outbox set next_attempt_at = null, first_failed_at = now() - make_interval(hours => %s) where outbox_id = %s",
            (int(RETRY_HOURS), outbox_id2),
        )
        conn.commit()
    relay_once(os.environ["ACTIONS_URL"])
    with psycopg.connect(os.environ["ACTIONS_URL"]) as conn:
        r2 = conn.execute("select status, attempts from outbox where outbox_id = %s", (outbox_id2,)).fetchone()
        assert r2[0] == "failed" and r2[1] == 52
