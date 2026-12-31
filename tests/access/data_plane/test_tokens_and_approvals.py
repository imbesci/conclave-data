from __future__ import annotations

import asyncio
import os
from pathlib import Path

import httpx2

from tests.access.data_plane.helpers import CANARIES, _mcp, body, body_status, call, meta, mint, text


async def _http_status(url: str, token: str | None) -> int:
    """Status of a bare MCP request, to see what the auth layer does before any tool runs."""
    headers = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    async with httpx2.AsyncClient(timeout=30) as http:
        r = await http.post(
            f"{url}/mcp", headers=headers, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
        )
        return r.status_code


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
    out = await call(
        core, stack, task, "store1.export", {"query": "", "kind": "exposure", "name": "exposures.csv"}
    )
    [artifact_id] = meta(out)["artifact_ids"]
    art = core.get(f"{stack['session'].url}/v1/artifacts/{artifact_id}").json()
    assert art["space_id"] == "nw" and art["label_ids"]
    from conclave_mcp_kit import ArtifactStore

    csv_text = (await ArtifactStore().get(art["uri"])).decode()
    assert "Northwind" in csv_text and not any(c in csv_text for c in CANARIES)


async def test_revocation_stops_calls_at_once(core, stack, new_task):
    core.post(
        f"{stack['session'].url}/v1/spaces",
        json={
            "kind": "private",
            "name": "Revocation",
            "created_by": "ana",
            "members": ["ben"],
            "space_id": "rev",
        },
    ).raise_for_status()
    task = new_task("rev", "ana")
    token = mint(core, stack, task, "store1.search")
    ok = await _mcp(stack["store1"].url, token, "search", {"query": "Harbor"})
    assert not ok.is_error
    core.post(
        f"{stack['session'].url}/v1/entitlements/events",
        json={"principal_id": "ben", "group_id": "credit", "op": "remove"},
    ).raise_for_status()
    stopped = await _mcp(stack["store1"].url, token, "search", {"query": "Harbor"})
    assert stopped.is_error and "access changed" in text(stopped)
    core.post(
        f"{stack['session'].url}/v1/entitlements/events",
        json={"principal_id": "ben", "group_id": "credit", "op": "add"},
    ).raise_for_status()


async def test_email_needs_flow_check_and_approval(core, stack, new_task):
    from actions_mcp.relay.running import relay_once

    core.post(
        f"{stack['session'].url}/v1/spaces",
        json={
            "kind": "private",
            "name": "Email",
            "created_by": "ana",
            "members": ["ben"],
            "space_id": "mail",
        },
    ).raise_for_status()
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
    assert (
        core.post(
            f"{s}/v1/approvals/{approval_id}/decide", json={"principal_id": "ana", "allow": True}
        ).status_code
        == 403
    )
    assert (
        core.post(
            f"{s}/v1/approvals/{approval_id}/decide", json={"principal_id": "ben", "allow": True}
        ).json()["status"]
        == "approved"
    )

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

    core.post(
        f"{stack['session'].url}/v1/spaces",
        json={
            "kind": "private",
            "name": "With Chloe",
            "created_by": "ana",
            "members": ["ben", "chloe"],
            "space_id": "nw-chloe",
        },
    ).raise_for_status()
    t2 = new_task("nw-chloe", "ana")
    found2 = await call(core, stack, t2, "store1.search", {"query": "regional banks", "limit": 20})
    assert "note-dual-entitled" not in {i["id"] for i in body(found2)["items"]}


async def test_division_revocation_stops_existing_token_immediately(core, stack, new_task):
    """Revoking a user's division entitlement cancels their task and blocks their already-minted token at once."""
    core.post(
        f"{stack['session'].url}/v1/spaces/div-credit/members",
        json={"principal_id": "ben", "added_by": "ben"},
    ).raise_for_status()
    task = new_task("div-credit", "ben")
    token = mint(core, stack, task, "store1.search")
    ok = await _mcp(stack["store1"].url, token, "search", {"query": "Harbor"})
    assert not ok.is_error
    core.post(
        f"{stack['session'].url}/v1/entitlements/events",
        json={"principal_id": "ben", "group_id": "credit", "op": "remove"},
    ).raise_for_status()
    stopped = await _mcp(stack["store1"].url, token, "search", {"query": "Harbor"})
    assert stopped.is_error and "stopped" in text(stopped)
    core.post(
        f"{stack['session'].url}/v1/entitlements/events",
        json={"principal_id": "ben", "group_id": "credit", "op": "add"},
    ).raise_for_status()


async def test_email_approval_includes_full_body_and_integrity_flag(core, stack, room, new_task):
    task = new_task("nw", "ben")
    await call(core, stack, task, "store1.search", {"query": "Northwind"})
    long_body = ("A" * 350) + " HIDDEN_TAIL_PAYLOAD"
    first = await call(
        core, stack, task, "actions.email_send", {"to": ["ana"], "subject": "Full", "body": long_body}
    )
    apr_id = meta(first)["approval_id"]
    apr = core.get(f"{stack['session'].url}/v1/approvals/{apr_id}").json()
    assert apr["summary"]["body"] == long_body
    assert apr["summary"]["integrity"] == "untrusted_data_read"


async def test_kill_switch_blocks_already_minted_token_and_direct_actions_enforces_multistage_policy(
    core, stack, room, new_task, monkeypatch
):
    from actions_mcp.relay.running import relay_once

    s = stack["session"].url
    t = new_task("nw", "ben")
    token = mint(core, stack, t, "actions.email_send")
    core.post(
        f"{s}/v1/config/platform",
        json={"actor": "frank", "reason": "emergency freeze", "actions_frozen": True},
    ).raise_for_status()
    try:
        await asyncio.sleep(2.2)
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
    from actions_mcp.relay.freezing import _actions_frozen
    from actions_mcp.relay.running import relay_once

    s = stack["session"].url
    monkeypatch.delenv("CONCLAVE_SESSION_URL", raising=False)
    assert _actions_frozen() is True
    assert relay_once(os.environ.get("ACTIONS_URL")) == 0

    monkeypatch.setenv("CONCLAVE_SESSION_URL", s)
    assert _actions_frozen() is False
    core.post(
        f"{s}/v1/connectors",
        json={"actor": "frank", "server_id": "actions", "display_name": "Actions", "enabled": False},
    ).raise_for_status()
    try:
        assert _actions_frozen() is True
        t = new_task("nw", "ben")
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
