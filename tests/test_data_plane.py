"""The data plane end to end: broker tokens, MCP over HTTP, row-level security, per-user ACLs and approvals.

The worked example: Ana holds research, credit and deal-falcon; Ben holds research, credit and wealth-clients.
In a room together their agents may use research and credit data only. Canary strings mark every record the
room must never see.
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path

import httpx2
import pytest
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

CANARIES = ("CANARY-FALCON-7731", "CANARY-WEALTH-4410", "CANARY-EQ-2209")


async def _mcp(url: str, token: str | None, tool: str, args: dict):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    async with (
        httpx2.AsyncClient(headers=headers, timeout=30) as http,
        Client(streamable_http_client(f"{url}/mcp", http_client=http)) as client,
    ):
        return await client.call_tool(tool, args)


async def _http_status(url: str, token: str | None) -> int:
    """Status of a bare MCP request, to see what the auth layer does before any tool runs."""
    headers = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    async with httpx2.AsyncClient(timeout=30) as http:
        r = await http.post(f"{url}/mcp", headers=headers, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        return r.status_code


def mint(core, stack, task_id: str, tool: str) -> str:
    r = core.post(f"{stack['broker'].url}/v1/task-tokens", json={"task_id": task_id, "tool": tool})
    assert r.status_code == 200, r.text
    return r.json()["token"]


async def call(core, stack, task_id: str, tool: str, args: dict):
    server, _, name = tool.partition(".")
    return await _mcp(stack[server].url, mint(core, stack, task_id, tool), name, args)


def body(result) -> dict:
    return json.loads(result.content[0].text)


def meta(result) -> dict:
    return (result.meta or {}).get("conclave", {})


def text(result) -> str:
    return "".join(getattr(c, "text", "") for c in result.content)


@pytest.fixture(scope="module")
def room(core, stack):
    r = core.post(f"{stack['session'].url}/v1/spaces",
                  json={"kind": "private", "name": "Northwind review", "created_by": "ana", "members": ["ben"], "space_id": "nw"})
    r.raise_for_status()
    return r.json()


async def test_shared_room_sees_only_common_data(core, stack, room, new_task):
    task = new_task("nw", "ana")
    found = await call(core, stack, task, "store1.search", {"query": "Northwind", "limit": 50})
    ids = {i["id"] for i in body(found)["items"]}
    assert {"exp-northwind", "pos-cr-001", "memo-northwind-cc", "note-logistics"} <= ids
    assert "pos-wm-001" not in ids, "Ben's wealth client holding is not Ana's to see"
    assert not any(c in text(found) for c in CANARIES)
    assert meta(found)["label_ids"] and meta(found)["task_id"] == task

    everything = await call(core, stack, task, "store1.search", {"query": "", "limit": 50})
    assert not any(c in text(everything) for c in CANARIES)
    assert "exp-meridian" not in {i["id"] for i in body(everything)["items"]}


async def test_personal_space_sees_own_data(core, stack, new_task):
    task = new_task("personal_ana", "ana")
    found = await call(core, stack, task, "store1.search", {"query": "Falcon", "limit": 50})
    ids = {i["id"] for i in body(found)["items"]}
    assert "deal-falcon-val" in ids and "CANARY-FALCON-7731" in text(found)
    assert "CANARY-WEALTH-4410" not in text(found)


async def test_get_hides_withheld_records_like_missing_ones(core, stack, room, new_task):
    task = new_task("nw", "ben")
    hidden = await call(core, stack, task, "store1.get", {"record_id": "deal-falcon-val"})
    missing = await call(core, stack, task, "store1.get", {"record_id": "does-not-exist"})
    assert hidden.is_error and missing.is_error and text(hidden) == text(missing)


async def test_aggregate_uses_only_permitted_rows(core, stack, room, new_task):
    task = new_task("nw", "ana")
    agg = await call(core, stack, task, "store1.aggregate", {"kind": "position", "sum_field": "notional", "group_by": "issuer"})
    groups = {g["group"]: g for g in body(agg)["items"]}
    # Credit book only: 25m bonds - 10m CDS. The wealth client's 8m is excluded.
    assert groups["Northwind Logistics"]["total"] == 15_000_000
    assert "Meridian Foods" not in groups
    ledger = core.get(f"{stack['session'].url}/v1/tasks/{task}/label-set").json()["label_ids"]
    assert set(meta(agg)["label_ids"]) <= set(ledger)


async def test_docs_semantic_search_respects_labels(core, stack, room, new_task):
    task = new_task("nw", "ben")
    found = await call(core, stack, task, "docs.search", {"query": "Northwind leverage covenant headroom", "k": 25})
    docs = {i["doc_id"] for i in body(found)["items"]}
    assert "doc-northwind-review" in docs
    assert not docs & {"doc-falcon-board", "doc-harrow-review", "doc-eq-rotation"}
    assert not any(c in text(found) for c in CANARIES)
    top = body(found)["items"][0]
    assert top["doc_id"] in {"doc-northwind-review", "doc-logistics-sector", "pdf-northwind-ic-memo"}

    read = await call(core, stack, task, "docs.read", {"doc_id": "doc-harrow-review"})
    assert read.is_error, "Ben can read it alone, but not in a room with Ana"


async def test_crm_keeps_only_notes_everyone_can_see(core, stack, room, new_task):
    task = new_task("nw", "ana")
    found = await call(core, stack, task, "crm.search", {"query": "", "limit": 50})
    ids = {i["id"] for i in body(found)["items"]}
    assert ids == {"crm-001", "crm-004"}
    assert "dividend recap" not in text(found), "a note only Ben can see stays out of the room"
    assert not any(c in text(found) for c in CANARIES)

    alone = new_task("personal_ben", "ben")
    mine = await call(core, stack, alone, "crm.search", {"query": "", "limit": 50})
    assert {"crm-001", "crm-002", "crm-004", "crm-005"} == {i["id"] for i in body(mine)["items"]}


async def test_crm_notes_never_reach_division_spaces(core, stack, new_task):
    core.post(f"{stack['session'].url}/v1/spaces/div-credit/members", json={"principal_id": "ana", "added_by": "ana"}).raise_for_status()
    task = new_task("div-credit", "ana")
    found = await call(core, stack, task, "crm.search", {"query": "", "limit": 50})
    assert body(found)["items"] == [], "per-user ACLs can't be guaranteed for an audience declared by policy"
    credit = await call(core, stack, task, "store1.search", {"query": "Harbor", "limit": 50})
    assert "exp-harbor" in {i["id"] for i in body(credit)["items"]}


async def test_tokens_are_bound_to_one_server_and_one_tool(core, stack, room, new_task):
    task = new_task("nw", "ana")
    token = mint(core, stack, task, "store1.search")
    assert await _http_status(stack["docs"].url, token) == 401, "a store1 token is refused by docs"
    other_tool = await _mcp(stack["store1"].url, token, "get", {"record_id": "exp-harbor"})
    assert other_tool.is_error and "does not allow" in text(other_tool)
    assert await _http_status(stack["store1"].url, None) == 401
    assert await _http_status(stack["store1"].url, token + "x") == 401, "a tampered token is refused"

    narrow = new_task("nw", "ana", role="reader")
    r = core.post(f"{stack['broker'].url}/v1/task-tokens", json={"task_id": narrow, "tool": "crm.search"})
    assert r.status_code == 403, "the reader role was never given CRM access"


async def test_export_creates_labeled_artifact(core, stack, room, new_task):
    task = new_task("nw", "ana")
    out = await call(core, stack, task, "store1.export", {"query": "", "kind": "exposure", "name": "exposures.csv"})
    [artifact_id] = meta(out)["artifact_ids"]
    art = core.get(f"{stack['session'].url}/v1/artifacts/{artifact_id}").json()
    assert art["space_id"] == "nw" and art["label_ids"]
    from conclave_mcp_kit import ArtifactStore

    csv_text = (await ArtifactStore().get(art["uri"])).decode()
    assert "Northwind" in csv_text and not any(c in csv_text for c in CANARIES)


async def test_revocation_stops_calls_at_once(core, stack, new_task):
    core.post(f"{stack['session'].url}/v1/spaces",
              json={"kind": "private", "name": "Revocation", "created_by": "ana", "members": ["ben"], "space_id": "rev"}).raise_for_status()
    task = new_task("rev", "ana")
    token = mint(core, stack, task, "store1.search")
    ok = await _mcp(stack["store1"].url, token, "search", {"query": "Harbor"})
    assert not ok.is_error
    core.post(f"{stack['session'].url}/v1/entitlements/events",
              json={"principal_id": "ben", "group_id": "credit", "op": "remove"}).raise_for_status()
    stopped = await _mcp(stack["store1"].url, token, "search", {"query": "Harbor"})
    assert stopped.is_error and "access changed" in text(stopped)
    core.post(f"{stack['session'].url}/v1/entitlements/events",
              json={"principal_id": "ben", "group_id": "credit", "op": "add"}).raise_for_status()


async def test_email_needs_flow_check_and_approval(core, stack, new_task):
    from actions_mcp.relay import relay_once

    core.post(f"{stack['session'].url}/v1/spaces",
              json={"kind": "private", "name": "Email", "created_by": "ana", "members": ["ben"], "space_id": "mail"}).raise_for_status()
    task = new_task("mail", "ben")
    await call(core, stack, task, "store1.search", {"query": "Northwind"})
    args = {"to": ["chloe"], "subject": "Northwind", "body": "Exposure summary attached."}
    blocked = await call(core, stack, task, "actions.email_send", args)
    assert blocked.is_error and meta(blocked)["status"] == "declined", "Chloe can't read credit data"
    assert "credit" not in text(blocked).lower(), "the refusal never names what she can't see"

    args["to"] = ["ana"]
    first = await call(core, stack, task, "actions.email_send", args)
    assert meta(first)["status"] == "approval_required"
    approval_id = meta(first)["approval_id"]
    again = await call(core, stack, task, "actions.email_send", args)
    assert meta(again)["approval_id"] == approval_id, "the same call maps to the same approval"

    s = stack["session"].url
    assert core.post(f"{s}/v1/approvals/{approval_id}/decide", json={"principal_id": "ana", "allow": True}).status_code == 403
    assert core.post(f"{s}/v1/approvals/{approval_id}/decide", json={"principal_id": "ben", "allow": True}).json()["status"] == "approved"

    sent = await call(core, stack, task, "actions.email_send", args)
    assert body_status(sent) == "queued"
    repeat = await call(core, stack, task, "actions.email_send", args)
    assert body_status(repeat).startswith("already"), "an approved call is queued once"
    assert relay_once() == 1
    mailbox = await asyncio.to_thread(Path(os.environ["CONCLAVE_MAILBOX"]).read_text)
    assert '"to": ["ana"]' in mailbox


async def test_any_of_dual_entitled_record_usable_in_shared_room(core, stack, room, new_task):
    """Per-person rule: any_of [deal-falcon, wealth-clients] is readable by both Ana and Ben, so usable in A+B."""
    task = new_task("nw", "ana")
    found = await call(core, stack, task, "store1.search", {"query": "regional banks", "limit": 20})
    ids = {i["id"] for i in body(found)["items"]}
    assert "note-dual-entitled" in ids

    # Chloe holds neither deal-falcon nor wealth-clients, so in a room with Chloe it disappears.
    core.post(
        f"{stack['session'].url}/v1/spaces",
        json={"kind": "private", "name": "With Chloe", "created_by": "ana", "members": ["ben", "chloe"], "space_id": "nw-chloe"},
    ).raise_for_status()
    t2 = new_task("nw-chloe", "ana")
    found2 = await call(core, stack, t2, "store1.search", {"query": "regional banks", "limit": 20})
    assert "note-dual-entitled" not in {i["id"] for i in body(found2)["items"]}


async def test_division_revocation_stops_existing_token_immediately(core, stack, new_task):
    """Revoking a user's division entitlement cancels their task and blocks their already-minted token at once."""
    core.post(f"{stack['session'].url}/v1/spaces/div-credit/members", json={"principal_id": "ben", "added_by": "ben"}).raise_for_status()
    task = new_task("div-credit", "ben")
    token = mint(core, stack, task, "store1.search")
    ok = await _mcp(stack["store1"].url, token, "search", {"query": "Harbor"})
    assert not ok.is_error
    core.post(f"{stack['session'].url}/v1/entitlements/events", json={"principal_id": "ben", "group_id": "credit", "op": "remove"}).raise_for_status()
    stopped = await _mcp(stack["store1"].url, token, "search", {"query": "Harbor"})
    assert stopped.is_error and "stopped" in text(stopped)
    core.post(f"{stack['session'].url}/v1/entitlements/events", json={"principal_id": "ben", "group_id": "credit", "op": "add"}).raise_for_status()


async def test_email_approval_includes_full_body_and_integrity_flag(core, stack, room, new_task):
    task = new_task("nw", "ben")
    await call(core, stack, task, "store1.search", {"query": "Northwind"})
    long_body = ("A" * 350) + " HIDDEN_TAIL_PAYLOAD"
    first = await call(core, stack, task, "actions.email_send", {"to": ["ana"], "subject": "Full", "body": long_body})
    apr_id = meta(first)["approval_id"]
    apr = core.get(f"{stack['session'].url}/v1/approvals/{apr_id}").json()
    assert apr["summary"]["body"] == long_body
    assert apr["summary"]["integrity"] == "untrusted_data_read"


def body_status(result) -> str:
    return json.loads(text(result))["status"]


async def test_kill_switch_blocks_already_minted_token_and_direct_actions_enforces_multistage_policy(
    core, stack, room, new_task, monkeypatch
):
    from actions_mcp.relay import relay_once

    s = stack["session"].url
    # 1. Mint an actions.email_send token BEFORE flipping actions_frozen -> live Guard still refuses it!
    t = new_task("nw", "ben")
    token = mint(core, stack, t, "actions.email_send")
    core.post(
        f"{s}/v1/config/platform",
        json={"actor": "frank", "reason": "emergency freeze", "actions_frozen": True},
    ).raise_for_status()
    try:
        await asyncio.sleep(2.2)  # let 2s runtime_config cache expire
        blocked = await _mcp(
            stack["actions"].url, token, "email_send", {"to": ["ana"], "subject": "Hi", "body": "frozen"}
        )
        assert blocked.is_error and "frozen" in text(blocked)
        monkeypatch.setenv("CONCLAVE_SESSION_URL", s)
        assert relay_once(os.environ.get("ACTIONS_URL")) == 0
    finally:
        core.post(
            f"{s}/v1/config/platform",
            json={"actor": "frank", "reason": "unfreeze", "actions_frozen": False},
        ).raise_for_status()
        await asyncio.sleep(2.2)

    # 2. Direct actions-mcp call enforces a declarative 2-stage policy server-side (cannot downgrade to 1-stage!).
    pol = core.post(
        f"{s}/v1/approval-policies",
        json={
            "actor": "elena",
            "name": "Server-side dual email policy",
            "owner_tier": "compliance",
            "tool_pattern": "actions.email_send",
            "stages": [{"role": "requester"}, {"role": "compliance"}],
            "enabled": True,
        },
    ).json()
    try:
        t2 = new_task("nw", "ben")
        res = await call(
            core, stack, t2, "actions.email_send", {"to": ["ana"], "subject": "Dual", "body": "check"}
        )
        assert meta(res)["status"] == "approval_required"
        apr_id = meta(res)["approval_id"]
        # Stage 1 (requester ben) keeps status='pending' for Stage 2 (elena)!
        st1 = core.post(
            f"{s}/v1/approvals/{apr_id}/decide", json={"principal_id": "ben", "allow": True}
        ).json()
        assert st1["status"] == "pending" and st1["current_stage"] == 1
        st2 = core.post(
            f"{s}/v1/approvals/{apr_id}/decide", json={"principal_id": "elena", "allow": True}
        ).json()
        assert st2["status"] == "approved"
    finally:
        core.patch(
            f"{s}/v1/approval-policies/{pol['policy_id']}", json={"actor": "elena", "enabled": False}
        ).raise_for_status()


async def test_relay_fails_closed_and_guard_enforces_live_connector_disablement(
    core, stack, room, new_task, monkeypatch
):
    from actions_mcp.relay import _actions_frozen, relay_once

    s = stack["session"].url
    # H6: Unset CONCLAVE_SESSION_URL MUST fail closed (pause relay, never drain)!
    monkeypatch.delenv("CONCLAVE_SESSION_URL", raising=False)
    assert _actions_frozen() is True
    assert relay_once(os.environ.get("ACTIONS_URL")) == 0

    # H6: Disabling actions server/tool/connector pauses relay fail-closed!
    monkeypatch.setenv("CONCLAVE_SESSION_URL", s)
    assert _actions_frozen() is False
    core.post(
        f"{s}/v1/connectors",
        json={"actor": "frank", "server_id": "actions", "display_name": "Actions", "enabled": False},
    ).raise_for_status()
    try:
        assert _actions_frozen() is True
        # H7: Guard.check() immediately blocks already-minted actions token when connector is disabled!
        t = new_task("nw", "ben")
        # Re-enable briefly to mint token, then disable connector and call with the already-minted token!
        core.post(
            f"{s}/v1/connectors",
            json={"actor": "frank", "server_id": "actions", "display_name": "Actions", "enabled": True},
        ).raise_for_status()
        tok = mint(core, stack, t, "actions.email_send")
        core.post(
            f"{s}/v1/connectors",
            json={"actor": "frank", "server_id": "actions", "display_name": "Actions", "enabled": False},
        ).raise_for_status()
        blocked = await _mcp(
            stack["actions"].url, tok, "email_send", {"to": ["ana"], "subject": "Hi", "body": "disabled"}
        )
        assert blocked.is_error and "disabled" in text(blocked)
    finally:
        core.post(
            f"{s}/v1/connectors",
            json={"actor": "frank", "server_id": "actions", "display_name": "Actions", "enabled": True},
        ).raise_for_status()


async def test_data_tools_record_click_to_verify_evidence(core, stack, room, new_task):
    s = stack["session"].url
    t = new_task("nw", "ben")

    # 1. SQL row evidence (store1.search) + SQL aggregate evidence (store1.aggregate)
    exp = await call(core, stack, t, "store1.search", {"query": "Northwind"})
    assert not exp.is_error and body(exp)["items"]
    exp_ref = body(exp)["items"][0]["id"]
    agg = await call(core, stack, t, "store1.aggregate", {"kind": "position", "sum_field": "notional", "group_by": "issuer"})
    assert not agg.is_error

    # 2. Document highlighted passage evidence (docs.search)
    docs_res = await call(core, stack, t, "docs.search", {"query": "Northwind covenant"})
    assert not docs_res.is_error and body(docs_res)["items"]
    doc_ref = body(docs_res)["items"][0]["id"]

    # 3. CRM client note evidence (crm.search)
    crm_res = await call(core, stack, t, "crm.search", {"query": "Northwind"})
    assert not crm_res.is_error and body(crm_res)["items"]
    crm_ref = body(crm_res)["items"][0]["id"]

    # Every tool recorded structured evidence retrievable live via /v1/citations/{server}/{object_ref}!
    c_sql = core.get(f"{s}/v1/citations/store1/{exp_ref}", params={"viewer": "ben", "task_id": t})
    assert c_sql.status_code == 200, c_sql.text
    assert c_sql.json()["kind"] == "sql_row"
    assert "Northwind" in c_sql.json()["evidence"]["fields"]["issuer"]

    c_agg = core.get(f"{s}/v1/citations/store1/agg:position:notional:by:issuer", params={"viewer": "ben", "task_id": t})
    assert c_agg.status_code == 200, c_agg.text
    assert c_agg.json()["kind"] == "sql_aggregate"
    assert "label_id = ANY($permitted)" in c_agg.json()["evidence"]["sql"]
    assert "GROUP BY" in c_agg.json()["evidence"]["sql"]

    from urllib.parse import quote

    c_doc = core.get(f"{s}/v1/citations/docs/{quote(doc_ref, safe='')}", params={"viewer": "ben", "task_id": t})
    assert c_doc.status_code == 200, c_doc.text
    assert c_doc.json()["kind"] == "passage"
    assert "query" not in c_doc.json()["evidence"], "H2: agent-authored query must never be stored under lower label"
    assert c_doc.json()["evidence"]["text"]

    c_crm = core.get(f"{s}/v1/citations/crm/{quote(crm_ref, safe='')}", params={"viewer": "ben", "task_id": t})
    assert c_crm.status_code == 200, c_crm.text
    assert c_crm.json()["kind"] == "crm_note"
    assert "query" not in c_crm.json()["evidence"]
    assert c_crm.json()["evidence"]["text"]

    # Outsider (chloe) cannot inspect any of the room's citations!
    assert (
        core.get(f"{s}/v1/citations/docs/{quote(doc_ref, safe='')}", params={"viewer": "chloe", "task_id": t}).status_code
        == 404
    )


async def test_seed_pdf_ingestion_page_citations_and_canary_isolation(core, stack, room, new_task, tmp_path, monkeypatch):
    """Multi-page synthetic PDFs ingest with 1-indexed page numbers, surface page in Click-to-Verify citations,
    and obey exact RLS / any_of / canary isolation."""
    from urllib.parse import quote

    from conclave_seed import Targets, _headers

    s = stack["session"].url
    t = new_task("nw", "ben")

    # 1. Authorized multi-page PDF search returns 1-indexed page numbers & Click-to-Verify evidence.page.
    res = await call(core, stack, t, "docs.search", {"query": "Northwind IC memo covenant leverage revolver", "k": 25})
    assert not res.is_error
    pdf_items = [i for i in body(res)["items"] if i["doc_id"] == "pdf-northwind-ic-memo"]
    assert pdf_items, "expected pdf-northwind-ic-memo chunks in shared credit room"
    assert all(isinstance(i.get("page"), int) and i["page"] >= 1 for i in pdf_items)
    assert not any(c in text(res) for c in CANARIES)
    assert not ({i["doc_id"] for i in body(res)["items"]} & {"pdf-falcon-board-pack", "pdf-harrow-wealth-q4", "pdf-equities-q1-2027"})

    pdf_ref = pdf_items[0]["id"]
    c_pdf = core.get(f"{s}/v1/citations/docs/{quote(pdf_ref, safe='')}", params={"viewer": "ben", "task_id": t})
    assert c_pdf.status_code == 200, c_pdf.text
    assert c_pdf.json()["kind"] == "passage"
    assert c_pdf.json()["evidence"]["page"] == pdf_items[0]["page"]
    assert core.get(f"{s}/v1/citations/docs/{quote(pdf_ref, safe='')}", params={"viewer": "chloe", "task_id": t}).status_code == 404

    # 2. docs.read on a 3-page PDF exposes pages == 3 and content from all 3 pages.
    full = await call(core, stack, t, "docs.read", {"doc_id": "pdf-northwind-ic-memo"})
    assert not full.is_error
    doc_item = body(full)["items"][0]
    assert doc_item["pages"] == 3
    assert (
        "Executive Summary" in doc_item["text"]
        and "Interest Rate Sensitivity" in doc_item["text"]
        and "Page 3 of 3" in doc_item["text"]
    )

    # 3. Withheld PDFs return error in shared room, but are readable in their respective personal spaces.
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

    # 4. any_of dual-entitled PDF works in Ana+Ben and disappears when Chloe joins.
    dual_ok = await call(core, stack, t, "docs.read", {"doc_id": "pdf-regional-banks-dual"})
    assert not dual_ok.is_error and body(dual_ok)["items"][0]["pages"] == 2
    core.post(
        f"{s}/v1/spaces",
        json={"kind": "private", "name": "PDF With Chloe", "created_by": "ana", "members": ["ben", "chloe"], "space_id": "nw-pdf-chloe"},
    ).raise_for_status()
    t_chloe = new_task("nw-pdf-chloe", "ana")
    assert (await call(core, stack, t_chloe, "docs.read", {"doc_id": "pdf-regional-banks-dual"})).is_error

    # 5. EKS seed auth & RDS password-URL detection helpers.
    tok_file = tmp_path / "sa-token"
    tok_file.write_text("k8s-projected-jwt-test\n")
    monkeypatch.setenv("CONCLAVE_SERVICE_AUTH", "k8s")
    monkeypatch.setenv("CONCLAVE_PROJECTED_TOKEN", str(tok_file))
    assert _headers()["Authorization"] == "Bearer k8s-projected-jwt-test"
    assert Targets("http://s", "http://p", "postgresql://conclave_admin:s3cr3t@rds:5432").has_admin_password() is True
    assert Targets("http://s", "http://p", "postgresql://postgres@localhost:5432").has_admin_password() is False


async def test_seed_office_docs_end_to_end_and_rls(core, stack, room, new_task, tmp_path, monkeypatch):
    """End-to-end test ingesting real .docx, .xlsx, and .pptx files via conclave_seed.seed_docs into Postgres
    docs-mcp and verifying search, read, evaluated formulas, reflowable Word page=None, and RLS isolation."""
    import json

    import httpx
    from conclave_seed import Targets, _headers, seed_docs

    from tests.conftest import BASE, PREFIX
    from tests.test_office_ingest import _sample_docx, _sample_pptx, _sample_xlsx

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

    # Shared credit room (Ana + Ben): sees credit DOCX & XLSX, NEVER sees restricted deal-falcon PPTX!
    t_room = new_task("nw", "ben")
    doc_read = await call(core, stack, t_room, "docs.read", {"doc_id": "off-credit-docx"})
    assert not doc_read.is_error and "4.25x" in text(doc_read)
    xl_read = await call(core, stack, t_room, "docs.read", {"doc_id": "off-credit-xlsx"})
    assert not xl_read.is_error and "Net Exposure | 15" in text(xl_read)
    forb_ppt = await call(core, stack, t_room, "docs.read", {"doc_id": "off-falcon-pptx"})
    assert forb_ppt.is_error

    # Ana's personal space (entitled to deal-falcon): sees the PPTX with 2 slides!
    t_ana = new_task("personal_ana", "ana")
    ok_ppt = await call(core, stack, t_ana, "docs.read", {"doc_id": "off-falcon-pptx"})
    assert not ok_ppt.is_error and body(ok_ppt)["items"][0]["pages"] == 2
    assert "Northwind Q4 IC Overview" in text(ok_ppt)
