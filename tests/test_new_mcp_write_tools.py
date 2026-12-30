"""Integration tests for extended MCP write tools: actions.email_send (with attachments),
actions.teams_send, crm.create_note, and docs.publish (including Temporal approval & unpromote flow).
"""

from __future__ import annotations

import json

import httpx
import httpx2
import pytest
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

TOKEN = "test-token"


def _hdrs() -> dict[str, str]:
    return {"Authorization": f"Bearer {TOKEN}", "X-Conclave-Service": "core:conclave-core"}


async def _call_mcp(url: str, token: str, tool: str, args: dict):
    async with (
        httpx2.AsyncClient(headers={"Authorization": f"Bearer {token}"}, timeout=30) as http,
        Client(streamable_http_client(url, http_client=http)) as client,
    ):
        return await client.call_tool(tool, args)


@pytest.mark.asyncio
async def test_actions_email_attachments_teams_crm_note_and_docs_publish(stack, tmp_path):
    s_url = stack["session"].url
    b_url = stack["broker"].url
    c = httpx.Client(headers=_hdrs(), timeout=15)

    # Register full lead definition including the new MCP write tools
    r = c.post(
        f"{s_url}/v1/agent-definitions",
        json={
            "role": "mcp_write_tester",
            "version": 1,
            "description": "test",
            "tools": [
                "actions.email_send",
                "actions.teams_send",
                "crm.search",
                "crm.get",
                "crm.create_note",
                "docs.search",
                "docs.read",
                "docs.publish",
            ],
            "delegates": [],
            "model_tier": "lead",
            "instructions": "test",
            "max_turns": 10,
        },
    )
    assert r.status_code < 300, r.text

    c.post(f"{s_url}/v1/groups", json={"group_id": "desk_credit", "display_name": "Credit Desk"})
    c.post(f"{s_url}/v1/groups", json={"group_id": "deal_secret", "display_name": "Secret Deal"})
    c.post(f"{s_url}/v1/principals", json={"principal_id": "w_admin", "display_name": "Admin", "groups": ["desk_credit"]})
    c.post(f"{s_url}/v1/roles", json={"principal_id": "w_admin", "role": "platform_admin", "scope_id": "*"})
    c.post(f"{s_url}/v1/principals", json={"principal_id": "w_alice", "display_name": "Alice", "groups": ["desk_credit", "deal_secret"]})
    c.post(f"{s_url}/v1/principals", json={"principal_id": "w_bob", "display_name": "Bob", "groups": ["desk_credit"]})

    sp = c.post(f"{s_url}/v1/spaces", json={"kind": "personal", "name": "Alice Work", "created_by": "w_alice"}).json()
    space_id = sp["space_id"]
    task = c.post(f"{s_url}/v1/tasks", json={"space_id": space_id, "requested_by": "w_alice", "agent_role": "mcp_write_tester"}).json()
    tid = task["task_id"]

    def mint(tool: str) -> str:
        res = c.post(f"{b_url}/v1/task-tokens", json={"task_id": tid, "tool": tool})
        assert res.status_code == 200, res.text
        return res.json()["token"]

    # 1. actions.email_send with an attached artifact carrying deal_secret label -> blocked from w_bob!
    secret_lid = c.post(f"{stack['policy'].url}/v1/labels:intern", json={"all_of": ["deal_secret"]}).json()["label_id"]
    p_secret = tmp_path / "secret.md"
    p_secret.write_text("Top secret", encoding="utf-8")
    art_secret = c.post(
        f"{s_url}/v1/artifacts",
        json={
            "space_id": space_id,
            "epoch": 1,
            "task_id": tid,
            "label_ids": [secret_lid],
            "uri": f"file://{p_secret}",
            "title": "Secret Memo",
            "name": "secret.md",
            "kind": "markdown",
            "render_mode": "markdown",
            "size_bytes": len(p_secret.read_bytes()),
        },
    ).json()
    p_clean = tmp_path / "public.md"
    p_clean.write_text("Hello Bob", encoding="utf-8")
    art_clean = c.post(
        f"{s_url}/v1/artifacts",
        json={
            "space_id": space_id,
            "epoch": 1,
            "task_id": tid,
            "label_ids": [],
            "uri": f"file://{p_clean}",
            "title": "Public Summary",
            "name": "public.md",
            "kind": "markdown",
            "render_mode": "markdown",
            "size_bytes": len(p_clean.read_bytes()),
        },
    ).json()

    res_blocked = await _call_mcp(
        f"{stack['actions'].url}/mcp",
        mint("actions.email_send"),
        "email_send",
        {"to": ["w_bob"], "subject": "Update", "body": "See attached", "attachments": [art_secret["artifact_id"]]},
    )
    assert res_blocked.is_error is True

    # With clean attachment -> parks for approval first, then queues once approved
    res_wait = await _call_mcp(
        f"{stack['actions'].url}/mcp",
        mint("actions.email_send"),
        "email_send",
        {"to": ["w_bob"], "subject": "Clean Update", "body": "See attached", "attachments": [art_clean["artifact_id"]]},
    )
    body_wait = json.loads(res_wait.content[0].text)
    assert body_wait["status"] == "approval_required"
    apr_id = body_wait["approval_id"]
    dec_r = c.post(f"{s_url}/v1/approvals/{apr_id}/decide", json={"principal_id": "w_alice", "allow": True})
    assert dec_r.status_code == 200, dec_r.text
    res_sent = await _call_mcp(
        f"{stack['actions'].url}/mcp",
        mint("actions.email_send"),
        "email_send",
        {"to": ["w_bob"], "subject": "Clean Update", "body": "See attached", "attachments": [art_clean["artifact_id"]]},
    )
    assert json.loads(res_sent.content[0].text)["status"] == "queued"

    # 2. actions.teams_send: default requires approval -> after unpromote executes immediately!
    res_t_wait = await _call_mcp(
        f"{stack['actions'].url}/mcp",
        mint("actions.teams_send"),
        "teams_send",
        {"target": "w_bob", "message": "Quick ping from Conclave"},
    )
    assert json.loads(res_t_wait.content[0].text)["status"] == "approval_required"

    # Unpromote actions.teams_send to "none" -> queues immediately without pausing!
    c.put(f"{s_url}/v1/tool-approvals/actions.teams_send", json={"actor": "w_admin", "mode": "none"})
    try:
        res_t_auto = await _call_mcp(
            f"{stack['actions'].url}/mcp",
            mint("actions.teams_send"),
            "teams_send",
            {"target": "w_bob", "message": "Unpromoted ping"},
        )
        assert json.loads(res_t_auto.content[0].text)["status"] == "queued"
    finally:
        c.delete(f"{s_url}/v1/tool-approvals/actions.teams_send", params={"actor": "w_admin"})

    # Drain both queued actions (email with attachment + Teams message) via relay_once()
    from actions_mcp.relay import relay_once

    assert relay_once() == 2

    # 3. crm.create_note: default pauses for approval; unpromoted creates note immediately and is searchable!
    res_crm_wait = await _call_mcp(
        f"{stack['crm'].url}/mcp",
        mint("crm.create_note"),
        "create_note",
        {"client": "Northwind Capital", "title": "Q4 IC Call", "body": "Discussed refinancing timeline."},
    )
    assert json.loads(res_crm_wait.content[0].text)["status"] == "approval_required"

    c.put(f"{s_url}/v1/tool-approvals/crm.create_note", json={"actor": "w_admin", "mode": "none"})
    try:
        # DLP blocks secrets even when unpromoted
        res_crm_dlp = await _call_mcp(
            f"{stack['crm'].url}/mcp",
            mint("crm.create_note"),
            "create_note",
            {"client": "Northwind", "title": "Bad", "body": "AKIAIOSFODNN7EXAMPLE"},
        )
        assert res_crm_dlp.is_error is True

        res_crm_ok = await _call_mcp(
            f"{stack['crm'].url}/mcp",
            mint("crm.create_note"),
            "create_note",
            {"client": "Northwind Capital", "title": "Q4 Follow-up", "body": "Confirmed facility size $250m."},
        )
        created_note = json.loads(res_crm_ok.content[0].text)
        assert created_note["ok"] is True and created_note["note_id"].startswith("crm_")

        # Immediately searchable via crm.search!
        res_crm_search = await _call_mcp(
            f"{stack['crm'].url}/mcp",
            mint("crm.search"),
            "search",
            {"query": "Q4 Follow-up"},
        )
        assert "Q4 Follow-up" in res_crm_search.content[0].text
    finally:
        c.delete(f"{s_url}/v1/tool-approvals/crm.create_note", params={"actor": "w_admin"})

    # 4. docs.publish: C2 blocks publishing from `tid` (now tainted by Alice's private user:w_alice CRM note)
    # to the wider desk_credit group!
    res_doc_priv_taint = await _call_mcp(
        f"{stack['docs'].url}/mcp",
        mint("docs.publish"),
        "publish",
        {"title": "Blocked Private Leak", "body": "Notes from private CRM search", "label_groups": ["desk_credit"]},
    )
    assert res_doc_priv_taint.is_error is True

    # On a clean untainted task: default pauses for approval; unpromoted publishes & becomes searchable via docs.search!
    task_docs = c.post(f"{s_url}/v1/tasks", json={"space_id": space_id, "requested_by": "w_alice", "agent_role": "mcp_write_tester"}).json()
    tid_docs = task_docs["task_id"]

    def mint_docs(tool: str) -> str:
        res = c.post(f"{b_url}/v1/task-tokens", json={"task_id": tid_docs, "tool": tool})
        assert res.status_code == 200, res.text
        return res.json()["token"]

    res_doc_wait = await _call_mcp(
        f"{stack['docs'].url}/mcp",
        mint_docs("docs.publish"),
        "publish",
        {"title": "Credit Desk Outlook", "body": "Senior secured spreads tightened 25 bps.", "label_groups": ["desk_credit"]},
    )
    assert json.loads(res_doc_wait.content[0].text)["status"] == "approval_required"

    c.put(f"{s_url}/v1/tool-approvals/docs.publish", json={"actor": "w_admin", "mode": "none"})
    try:
        res_doc_ok = await _call_mcp(
            f"{stack['docs'].url}/mcp",
            mint_docs("docs.publish"),
            "publish",
            {"title": "Credit Desk Outlook Q4", "body": "Senior secured spreads tightened 25 bps across European CLOs.", "label_groups": ["desk_credit"], "call_id": "doc_call_1"},
        )
        pub = json.loads(res_doc_ok.content[0].text)
        assert pub["ok"] is True and pub["doc_id"].startswith("doc_") and pub["chunks"] >= 1

        # M1: Replaying the same call_id is idempotent and returns the same doc_id
        res_doc_dup = await _call_mcp(
            f"{stack['docs'].url}/mcp",
            mint_docs("docs.publish"),
            "publish",
            {"title": "Credit Desk Outlook Q4", "body": "Senior secured spreads tightened 25 bps across European CLOs.", "label_groups": ["desk_credit"], "call_id": "doc_call_1"},
        )
        pub_dup = json.loads(res_doc_dup.content[0].text)
        assert pub_dup["doc_id"] == pub["doc_id"]

        res_doc_read = await _call_mcp(
            f"{stack['docs'].url}/mcp",
            mint_docs("docs.read"),
            "read",
            {"doc_id": pub["doc_id"]},
        )
        assert "European CLOs" in res_doc_read.content[0].text

        # C2: Taint the task with deal_secret -> attempting to publish with only ["desk_credit"] MUST be declined (no label downgrade)!
        c.post(
            f"{s_url}/v1/tasks/{tid_docs}/reads",
            json={"server": "docs", "items": [{"object_ref": "secret_memo_1", "label_id": secret_lid}]},
        ).raise_for_status()
        res_downgrade_doc = await _call_mcp(
            f"{stack['docs'].url}/mcp",
            mint_docs("docs.publish"),
            "publish",
            {"title": "Downgraded", "body": "Secret deal data", "label_groups": ["desk_credit"], "call_id": "doc_down_1"},
        )
        assert res_downgrade_doc.is_error is True

        # C2: crm.create_note also blocks label downgrade (groups=["desk_credit"]) AND blocks groups+acl leaking to w_bob!
        c.put(f"{s_url}/v1/tool-approvals/crm.create_note", json={"actor": "w_admin", "mode": "none"})
        try:
            res_downgrade_crm = await _call_mcp(
                f"{stack['crm'].url}/mcp",
                mint_docs("crm.create_note"),
                "create_note",
                {"client": "Northwind", "title": "Down", "body": "Secret", "groups": ["desk_credit"], "call_id": "crm_down_1"},
            )
            assert res_downgrade_crm.is_error is True

            res_acl_leak_crm = await _call_mcp(
                f"{stack['crm'].url}/mcp",
                mint_docs("crm.create_note"),
                "create_note",
                {"client": "Northwind", "title": "Leak", "body": "Secret", "groups": ["desk_credit", "deal_secret"], "acl": ["w_bob"], "call_id": "crm_down_2"},
            )
            assert res_acl_leak_crm.is_error is True

            # M1: Valid call_id replay on crm.create_note is idempotent
            res_crm_id1 = await _call_mcp(
                f"{stack['crm'].url}/mcp",
                mint_docs("crm.create_note"),
                "create_note",
                {"client": "Northwind", "title": "Secret Valid", "body": "Covered", "groups": ["desk_credit", "deal_secret"], "call_id": "crm_idem_1"},
            )
            res_crm_id2 = await _call_mcp(
                f"{stack['crm'].url}/mcp",
                mint_docs("crm.create_note"),
                "create_note",
                {"client": "Northwind", "title": "Secret Valid", "body": "Covered", "groups": ["desk_credit", "deal_secret"], "call_id": "crm_idem_1"},
            )
            assert json.loads(res_crm_id1.content[0].text)["note_id"] == json.loads(res_crm_id2.content[0].text)["note_id"]
        finally:
            c.delete(f"{s_url}/v1/tool-approvals/crm.create_note", params={"actor": "w_admin"})
    finally:
        c.delete(f"{s_url}/v1/tool-approvals/docs.publish", params={"actor": "w_admin"})

    # H7: Email attachment containing a secret AWS key is blocked by DLP before approval
    p_dlp = tmp_path / "creds.txt"
    p_dlp.write_text("key=AKIAIOSFODNN7EXAMPLE", encoding="utf-8")
    art_dlp = c.post(
        f"{s_url}/v1/artifacts",
        json={
            "space_id": space_id,
            "epoch": 1,
            "task_id": tid,
            "label_ids": [],
            "uri": f"file://{p_dlp}",
            "title": "Creds",
            "name": "creds.txt",
            "kind": "markdown",
            "render_mode": "markdown",
            "size_bytes": len(p_dlp.read_bytes()),
        },
    ).json()
    res_att_dlp = await _call_mcp(
        f"{stack['actions'].url}/mcp",
        mint("actions.email_send"),
        "email_send",
        {"to": ["w_alice"], "subject": "Clean", "body": "Clean", "attachments": [art_dlp["artifact_id"]]},
    )
    assert res_att_dlp.is_error is True
    assert "DLP" in res_att_dlp.content[0].text or "AWS" in res_att_dlp.content[0].text or "blocked" in res_att_dlp.content[0].text.lower()

    # H8: Teams rejects both target + binding_id, and rejects bogus binding_id
    res_t_both = await _call_mcp(
        f"{stack['actions'].url}/mcp",
        mint("actions.teams_send"),
        "teams_send",
        {"target": "w_alice", "binding_id": "bnd_fake", "message": "Hi"},
    )
    assert res_t_both.is_error is True
    res_t_bad_bind = await _call_mcp(
        f"{stack['actions'].url}/mcp",
        mint("actions.teams_send"),
        "teams_send",
        {"binding_id": "bnd_nonexistent", "message": "Hi"},
    )
    assert res_t_bad_bind.is_error is True

    # H8: Production relay fails closed for Teams when CONCLAVE_TEAMS_OUTBOUND_URL is unset
    from actions_mcp.relay import NotAccepted, _send_teams_production

    with pytest.raises(NotAccepted):
        _send_teams_production({"outbox_id": "out_test", "payload": {"target": "w_alice", "message": "Hi"}})

    # H-3: Normal harness flow (check-tool-approval BEFORE actions.email_send) binds attachment SHA-256 on card & sends cleanly!
    task_h3 = c.post(f"{s_url}/v1/tasks", json={"space_id": space_id, "requested_by": "w_alice", "agent_role": "mcp_write_tester"}).json()
    tid_h3 = task_h3["task_id"]
    p_h3 = tmp_path / "memo_h3.txt"
    p_h3.write_text("Quarterly summary for Bob.", encoding="utf-8")
    art_h3 = c.post(
        f"{s_url}/v1/artifacts",
        json={
            "space_id": space_id,
            "epoch": 1,
            "task_id": tid_h3,
            "label_ids": [],
            "uri": f"file://{p_h3}",
            "title": "Quarterly Summary",
            "name": "memo_h3.txt",
            "kind": "markdown",
            "render_mode": "markdown",
            "size_bytes": len(p_h3.read_bytes()),
        },
    ).json()
    h3_args = {"to": ["w_bob"], "subject": "Harness Attached Email", "body": "Please see attached.", "attachments": [art_h3["artifact_id"]]}
    chk_h3 = c.post(f"{s_url}/v1/tasks/check-tool-approval", json={"task_id": tid_h3, "tool": "actions.email_send", "args": h3_args}).json()
    assert chk_h3["status"] == "approval_required", chk_h3
    apr_h3_row = c.get(f"{s_url}/v1/approvals/{chk_h3['approval_id']}").json()
    assert apr_h3_row["summary"]["attachments"][0]["sha256"]
    c.post(f"{s_url}/v1/approvals/{chk_h3['approval_id']}/decide", json={"principal_id": "w_alice", "allow": True}).raise_for_status()
    tok_h3 = c.post(f"{b_url}/v1/task-tokens", json={"task_id": tid_h3, "tool": "actions.email_send"}).json()["token"]
    res_h3_send = await _call_mcp(f"{stack['actions'].url}/mcp", tok_h3, "email_send", h3_args)
    assert json.loads(res_h3_send.content[0].text)["status"] == "queued"
    assert relay_once() == 1

    # M-7: Secret hidden inside a compressed .docx ZIP XML attachment is blocked by DLP!
    import zipfile

    p_docx = tmp_path / "secret.docx"
    with zipfile.ZipFile(p_docx, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("word/document.xml", "<w:document><w:p>Token AKIAIOSFODNN7EXAMPLE inside docx</w:p></w:document>")
    art_docx = c.post(
        f"{s_url}/v1/artifacts",
        json={
            "space_id": space_id,
            "epoch": 1,
            "task_id": tid_h3,
            "label_ids": [],
            "uri": f"file://{p_docx}",
            "title": "Hidden Secret Docx",
            "name": "secret.docx",
            "kind": "docx",
            "render_mode": "office",
            "size_bytes": len(p_docx.read_bytes()),
        },
    ).json()
    res_docx_dlp = await _call_mcp(
        f"{stack['actions'].url}/mcp",
        c.post(f"{b_url}/v1/task-tokens", json={"task_id": tid_h3, "tool": "actions.email_send"}).json()["token"],
        "email_send",
        {"to": ["w_bob"], "subject": "Clean", "body": "Clean", "attachments": [art_docx["artifact_id"]]},
    )
    assert res_docx_dlp.is_error is True

    # L-3: Email subject with newline is rejected upfront
    res_nl = await _call_mcp(
        f"{stack['actions'].url}/mcp",
        c.post(f"{b_url}/v1/task-tokens", json={"task_id": tid_h3, "tool": "actions.email_send"}).json()["token"],
        "email_send",
        {"to": ["w_bob"], "subject": "Bad\nHeader", "body": "Hi"},
    )
    assert res_nl.is_error is True

    # M-5: docs.publish refuses implicit firm-wide publishing when no label_groups or audience='firm_wide' is passed
    res_doc_implicit = await _call_mcp(
        f"{stack['docs'].url}/mcp",
        c.post(f"{b_url}/v1/task-tokens", json={"task_id": tid_h3, "tool": "docs.publish"}).json()["token"],
        "publish",
        {"title": "Implicit Wide", "body": "Should require explicit audience"},
    )
    assert res_doc_implicit.is_error is True

    # Pass 3 #5/#6: Promoted MCP reads bind args_digest + single-use jti inside the MCP server guard!
    c.put(f"{s_url}/v1/tool-approvals/docs.search", json={"actor": "w_admin", "mode": "required"}).raise_for_status()
    try:
        chk_ds = c.post(
            f"{s_url}/v1/tasks/check-tool-approval",
            json={"task_id": tid_h3, "tool": "docs.search", "args": {"query": "Acme"}, "call_id": "mcp_ds_1"},
        ).json()
        assert chk_ds["status"] == "approval_required", chk_ds
        c.post(f"{s_url}/v1/approvals/{chk_ds['approval_id']}/decide", json={"principal_id": "w_alice", "allow": True}).raise_for_status()
        tok_ds = c.post(
            f"{b_url}/v1/task-tokens",
            json={
                "task_id": tid_h3,
                "tool": "docs.search",
                "approval_id": chk_ds["approval_id"],
                "call_id": "mcp_ds_1",
                "args": {"query": "Acme"},
            },
        )
        assert tok_ds.status_code == 200, tok_ds.text
        bound_tok = tok_ds.json()["token"]
        # Wrong query argument with the valid token -> MUST be refused by MCP guard!
        res_wrong = await _call_mcp(f"{stack['docs'].url}/mcp", bound_tok, "search", {"query": "DifferentSecretQuery"})
        assert res_wrong.is_error is True
        # Exact approved query -> succeeds once!
        res_right = await _call_mcp(f"{stack['docs'].url}/mcp", bound_tok, "search", {"query": "Acme"})
        assert res_right.is_error is False
        # Replaying the exact same promoted token -> refused (single-use jti)!
        res_replay = await _call_mcp(f"{stack['docs'].url}/mcp", bound_tok, "search", {"query": "Acme"})
        assert res_replay.is_error is True
    finally:
        c.delete(f"{s_url}/v1/tool-approvals/docs.search", params={"actor": "w_admin"}).raise_for_status()

    # Pass 3 #11: Deep fail-closed attachment DLP in actions-mcp catches split-run docx, UTF-16, embedded xlsx, >10MB, and corrupt zip
    import io

    from actions_mcp.server import scan_attachment_bytes_dlp

    buf_split = io.BytesIO()
    with zipfile.ZipFile(buf_split, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("word/document.xml", "<w:p><w:r><w:t>AKIAIOSFODN</w:t></w:r><w:r><w:t>N7EXAMPLE</w:t></w:r></w:p>")
    assert scan_attachment_bytes_dlp("split.docx", buf_split.getvalue()) is not None
    assert scan_attachment_bytes_dlp("u16.txt", "Key AKIAIOSFODNN7EXAMPLE".encode("utf-16")) is not None
    buf_inner = io.BytesIO()
    with zipfile.ZipFile(buf_inner, "w", compression=zipfile.ZIP_DEFLATED) as izf:
        izf.writestr("xl/sharedStrings.xml", "<sst><si><t>AKIAIOSFODNN7EXAMPLE</t></si></sst>")
    buf_outer = io.BytesIO()
    with zipfile.ZipFile(buf_outer, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("word/document.xml", "<w:p>Clean</w:p>")
        zf.writestr("word/embeddings/sheet.xlsx", buf_inner.getvalue())
    assert scan_attachment_bytes_dlp("nested.docx", buf_outer.getvalue()) is not None
    assert scan_attachment_bytes_dlp("big.txt", (b"x" * 10_500_000) + b"\nAKIAIOSFODNN7EXAMPLE\n") is not None
    assert scan_attachment_bytes_dlp("corrupt.docx", b"PK\x03\x04not-a-valid-zip") is not None

    # Reset in-memory crm-mock notes so subsequent tests in the same session see a clean mock store
    from crm_mock import app as crm_mock_app

    with crm_mock_app._NOTES_LOCK:
        crm_mock_app._CREATED_NOTES.clear()


@pytest.mark.asyncio
async def test_parameterized_mcp_responses_and_missing_param_hints(stack):
    """All MCP servers return structured parameter IDs and actionable lookup_tools hints on missing/invalid params."""
    s_url = stack["session"].url
    b_url = stack["broker"].url
    c = httpx.Client(headers=_hdrs(), timeout=15)

    c.post(
        f"{s_url}/v1/agent-definitions",
        json={
            "role": "mcp_param_tester",
            "version": 1,
            "description": "test",
            "tools": [
                "store1.search",
                "store1.get",
                "store1.aggregate",
                "docs.search",
                "docs.read",
                "docs.publish",
                "crm.search",
                "crm.get",
                "crm.create_note",
                "actions.email_send",
                "actions.teams_send",
            ],
            "delegates": [],
            "model_tier": "lead",
            "instructions": "test",
            "max_turns": 10,
        },
    ).raise_for_status()
    c.post(f"{s_url}/v1/groups", json={"group_id": "param_desk", "display_name": "Param Desk"})
    c.post(f"{s_url}/v1/principals", json={"principal_id": "p_alice", "display_name": "Alice P", "groups": ["param_desk"]})
    sp = c.post(f"{s_url}/v1/spaces", json={"kind": "personal", "name": "Alice Param", "created_by": "p_alice"}).json()
    tid = c.post(
        f"{s_url}/v1/tasks",
        json={"space_id": sp["space_id"], "requested_by": "p_alice", "agent_role": "mcp_param_tester"},
    ).json()["task_id"]

    def mint(tool: str) -> str:
        res = c.post(f"{b_url}/v1/task-tokens", json={"task_id": tid, "tool": tool})
        assert res.status_code == 200, res.text
        return res.json()["token"]

    # 1. actions.email_send missing recipients -> structured JSON pointing to conclave__list_people
    res_no_to = await _call_mcp(
        f"{stack['actions'].url}/mcp", mint("actions.email_send"), "email_send", {"to": [], "subject": "Hi", "body": "Body"}
    )
    assert res_no_to.is_error is True
    err_no_to = json.loads(res_no_to.content[0].text)
    assert "to" in err_no_to["missing_parameters"]
    assert "conclave__list_people" in err_no_to["lookup_tools"]

    # 2. actions.teams_send missing both target and binding_id -> points to list_people & list_channels
    res_no_teams = await _call_mcp(
        f"{stack['actions'].url}/mcp", mint("actions.teams_send"), "teams_send", {"message": "Hello"}
    )
    assert res_no_teams.is_error is True
    err_no_teams = json.loads(res_no_teams.content[0].text)
    assert "conclave__list_people" in err_no_teams["lookup_tools"]
    assert "conclave__list_channels" in err_no_teams["lookup_tools"]

    # 3. docs.publish missing label_groups/audience -> points to conclave__list_groups
    res_doc_hint = await _call_mcp(
        f"{stack['docs'].url}/mcp", mint("docs.publish"), "publish", {"title": "Memo", "body": "Details"}
    )
    assert res_doc_hint.is_error is True
    err_doc_hint = json.loads(res_doc_hint.content[0].text)
    assert "conclave__list_groups" in err_doc_hint["lookup_tools"]

    # 4. docs.read unknown doc -> uniform error pointing to docs__search
    res_doc_miss = await _call_mcp(
        f"{stack['docs'].url}/mcp", mint("docs.read"), "read", {"doc_id": "doc_missing_xyz"}
    )
    assert res_doc_miss.is_error is True
    err_doc_miss = json.loads(res_doc_miss.content[0].text)
    assert err_doc_miss["error"] == "no such document"
    assert "docs__search" in err_doc_miss["lookup_tools"]

    # 5. crm.get unknown note -> uniform error pointing to crm__search
    res_crm_miss = await _call_mcp(
        f"{stack['crm'].url}/mcp", mint("crm.get"), "get", {"note_id": "note_missing_xyz"}
    )
    assert res_crm_miss.is_error is True
    err_crm_miss = json.loads(res_crm_miss.content[0].text)
    assert err_crm_miss["error"] == "no such note"
    assert "crm__search" in err_crm_miss["lookup_tools"]

    # 6. store1.get unknown record & store1.aggregate bad field -> structured JSON hints
    res_s1_miss = await _call_mcp(
        f"{stack['store1'].url}/mcp", mint("store1.get"), "get", {"record_id": "rec_missing_xyz"}
    )
    assert res_s1_miss.is_error is True
    err_s1_miss = json.loads(res_s1_miss.content[0].text)
    assert err_s1_miss["error"] == "no such record"
    assert "store1__search" in err_s1_miss["lookup_tools"]

    res_s1_agg = await _call_mcp(
        f"{stack['store1'].url}/mcp",
        mint("store1.aggregate"),
        "aggregate",
        {"kind": "exposure", "sum_field": "bad_col", "group_by": "sector"},
    )
    assert res_s1_agg.is_error is True
    err_s1_agg = json.loads(res_s1_agg.content[0].text)
    assert "sum_field" in err_s1_agg["invalid_parameters"]
    assert "exposure" in err_s1_agg["allowed_sum_fields"]

    # 7. L10: docs.publish returns audience & label_groups on BOTH initial publish and idempotent replay
    doc_args = {
        "title": "Param Replay Memo",
        "body": "Idempotent memo content.",
        "label_groups": ["param_desk"],
        "call_id": "l10_replay_1",
    }
    res_p1 = await _call_mcp(f"{stack['docs'].url}/mcp", mint("docs.publish"), "publish", doc_args)
    p1 = json.loads(res_p1.content[0].text)
    assert p1["status"] == "approval_required"
    c.post(f"{s_url}/v1/approvals/{p1['approval_id']}/decide", json={"principal_id": "p_alice", "allow": True}).raise_for_status()
    res_p2 = await _call_mcp(f"{stack['docs'].url}/mcp", mint("docs.publish"), "publish", doc_args)
    p2 = json.loads(res_p2.content[0].text)
    assert p2["ok"] is True and p2["label_groups"] == ["param_desk"] and "param_desk" in p2["audience"]
    res_p3 = await _call_mcp(f"{stack['docs'].url}/mcp", mint("docs.publish"), "publish", doc_args)
    p3 = json.loads(res_p3.content[0].text)
    assert p3["ok"] is True and p3.get("idempotent") is True
    assert p3["label_groups"] == ["param_desk"] and p3["audience"] == p2["audience"]
