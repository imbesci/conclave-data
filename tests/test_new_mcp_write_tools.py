"""Integration tests for extended MCP write tools: actions.email_send (with attachments),
actions.teams_send, crm.create_note, and docs.publish (including Temporal approval & unpromote flow).
"""

from __future__ import annotations

import json
import os
from pathlib import Path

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
async def test_actions_email_attachments_teams_crm_note_and_docs_publish(stack):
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
    art_secret = c.post(
        f"{s_url}/v1/artifacts",
        json={
            "space_id": space_id,
            "epoch": 1,
            "task_id": tid,
            "label_ids": [secret_lid],
            "uri": "inline://secret.md",
            "title": "Secret Memo",
            "name": "secret.md",
            "kind": "markdown",
            "render_mode": "markdown",
            "size_bytes": 10,
            "inline_content": "Top secret",
        },
    ).json()
    art_clean = c.post(
        f"{s_url}/v1/artifacts",
        json={
            "space_id": space_id,
            "epoch": 1,
            "task_id": tid,
            "label_ids": [],
            "uri": "inline://public.md",
            "title": "Public Summary",
            "name": "public.md",
            "kind": "markdown",
            "render_mode": "markdown",
            "size_bytes": 9,
            "inline_content": "Hello Bob",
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

    # 4. docs.publish: default pauses for approval; unpromoted publishes & becomes searchable via docs.search!
    res_doc_wait = await _call_mcp(
        f"{stack['docs'].url}/mcp",
        mint("docs.publish"),
        "publish",
        {"title": "Credit Desk Outlook", "body": "Senior secured spreads tightened 25 bps.", "label_groups": ["desk_credit"]},
    )
    assert json.loads(res_doc_wait.content[0].text)["status"] == "approval_required"

    c.put(f"{s_url}/v1/tool-approvals/docs.publish", json={"actor": "w_admin", "mode": "none"})
    try:
        res_doc_ok = await _call_mcp(
            f"{stack['docs'].url}/mcp",
            mint("docs.publish"),
            "publish",
            {"title": "Credit Desk Outlook Q4", "body": "Senior secured spreads tightened 25 bps across European CLOs.", "label_groups": ["desk_credit"]},
        )
        pub = json.loads(res_doc_ok.content[0].text)
        assert pub["ok"] is True and pub["doc_id"].startswith("doc_") and pub["chunks"] >= 1

        res_doc_read = await _call_mcp(
            f"{stack['docs'].url}/mcp",
            mint("docs.read"),
            "read",
            {"doc_id": pub["doc_id"]},
        )
        assert "European CLOs" in res_doc_read.content[0].text
    finally:
        c.delete(f"{s_url}/v1/tool-approvals/docs.publish", params={"actor": "w_admin"})
