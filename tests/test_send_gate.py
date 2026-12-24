"""Outgoing email in a room where everything must be checked first, from the tool call to the relay."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import psycopg

from tests.test_data_plane import body_status, call, meta

GOOD = "Northwind Logistics exposure is $182M against a limit of $250M, with leverage of 4.1x after the Q3 acquisition."


def _gate(core, url, approval_id, until):
    for _ in range(100):
        seen = core.get(f"{url}/v1/send-checks/approval/{approval_id}", params={"viewer": "ben"}).json()
        if seen["check"]["status"] in until:
            return seen
        time.sleep(0.1)
    raise AssertionError(seen)


async def test_an_email_is_checked_against_what_the_task_read_and_the_relay_sends_only_that(core, stack, new_task):
    from actions_mcp.relay import relay_once

    s = stack["session"].url
    core.post(f"{s}/v1/spaces", json={"kind": "private", "name": "Checked", "created_by": "ben", "members": ["ana"],
                                      "space_id": "checked"}).raise_for_status()  # fmt: skip
    core.put(f"{s}/v1/spaces/checked/verification-setting", json={"principal_id": "ben", "mode": "required"}).raise_for_status()
    task = new_task("checked", "ben")
    await call(core, stack, task, "store1.search", {"query": "Northwind"})
    decide = lambda apr: core.post(f"{s}/v1/approvals/{apr}/decide", json={"principal_id": "ben", "allow": True})

    wrong = {"to": ["ana"], "subject": "Northwind", "body": "Northwind leverage is 9.9x."}
    apr = meta(await call(core, stack, task, "actions.email_send", wrong))["approval_id"]
    _gate(core, s, apr, {"checking"})  # the rules can't find it, so it waits for an agent
    refused = decide(apr)
    assert refused.status_code == 409 and refused.json()["detail"]["error"] == "check_required"
    assert meta(await call(core, stack, task, "actions.email_send", wrong))["status"] == "approval_required"

    good = {"to": ["ana"], "subject": "Northwind", "body": GOOD}
    apr = meta(await call(core, stack, task, "actions.email_send", good))["approval_id"]
    seen = _gate(core, s, apr, {"done"})
    assert (seen["state"], seen["check"]["passed"]) == ("passed", 1)
    assert decide(apr).json()["status"] == "approved"
    assert body_status(await call(core, stack, task, "actions.email_send", good)) == "queued"

    # Someone changes what is queued: the relay asks core about exactly these words, and doesn't send them.
    owner = os.environ["ACTIONS_URL"].replace("conclave_actions_writer@", "postgres@")
    with psycopg.connect(owner) as conn:
        conn.execute("update outbox set payload = payload || %s where approval_id = %s", (json.dumps({"body": "Pay 9M"}), apr))
    relay_once()
    with psycopg.connect(owner) as conn:
        status, error = conn.execute("select status, error from outbox where approval_id = %s", (apr,)).fetchone()
        assert (status, error) == ("blocked", "blocked: the content is not what was approved")
        conn.execute("update outbox set status = 'queued', error = null, payload = %s where approval_id = %s", (json.dumps(good), apr))
    relay_once()
    assert GOOD in Path(os.environ["CONCLAVE_MAILBOX"]).read_text() and "Pay 9M" not in Path(os.environ["CONCLAVE_MAILBOX"]).read_text()


async def test_relay_blocks_queued_email_when_room_verification_turned_required_after_approval(core, stack, new_task):
    """If verification becomes 'required' after an email was approved & queued, relay_once must block delivery."""
    from actions_mcp.relay import relay_once

    s = stack["session"].url
    core.post(
        f"{s}/v1/spaces",
        json={"kind": "private", "name": "FlipRequired", "created_by": "ben", "members": ["ana"], "space_id": "flip_req"},
    ).raise_for_status()

    task = new_task("flip_req", "ben")
    fabricated = {"to": ["ana"], "subject": "Northwind", "body": "Northwind leverage is 9.9x."}
    apr = meta(await call(core, stack, task, "actions.email_send", fabricated))["approval_id"]

    # Approved and enqueued while verification is OFF.
    core.post(f"{s}/v1/approvals/{apr}/decide", json={"principal_id": "ben", "allow": True}).raise_for_status()
    assert body_status(await call(core, stack, task, "actions.email_send", fabricated)) == "queued"

    # Room owner turns verification to REQUIRED before the relay drains the outbox.
    core.put(
        f"{s}/v1/spaces/flip_req/verification-setting",
        json={"principal_id": "ben", "mode": "required"},
    ).raise_for_status()

    mailbox = Path(os.environ["CONCLAVE_MAILBOX"])
    before = mailbox.read_text() if mailbox.exists() else ""
    relay_once()
    after = mailbox.read_text() if mailbox.exists() else ""

    owner = os.environ["ACTIONS_URL"].replace("conclave_actions_writer@", "postgres@")
    with psycopg.connect(owner) as conn:
        status, error = conn.execute("select status, error from outbox where approval_id = %s", (apr,)).fetchone()
    assert status == "blocked" and "9.9x" not in after[len(before) :], (
        f"relay_once sent unverified email after room switched to verification=required! outbox=({status!r}, {error!r})"
    )
