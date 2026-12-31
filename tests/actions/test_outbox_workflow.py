"""One workflow per outgoing email, on a real Temporal dev server. Needs the `temporal` command, like conclave-agents' tests.

``CONCLAVE_RECORD_HISTORIES=1 uv run pytest tests/actions/test_outbox_workflow.py`` writes ``tests/actions/histories/``. Keep the old
recordings when the workflow changes: emails that wait at that moment go on with the new code.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from actions_mcp.outbox_workflow import AttendEmail
from actions_mcp.relay import clients, delivering, errors, freezing, running
from actions_mcp.relay import settings as relay_settings
from temporalio.client import WorkflowHistory
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer

from tests.actions.test_relay_delivery import _sender

HISTORIES = Path(__file__).parent / "histories"
needs_temporal = pytest.mark.skipif(
    not shutil.which("temporal"), reason="the temporal command is not installed"
)


@asynccontextmanager
async def _relay():
    """The relay as it runs, on a server of its own."""
    async with await WorkflowEnvironment.start_local(
        dev_server_existing_path=shutil.which("temporal"), identity="recorder"
    ) as env:
        with pytest.MonkeyPatch.context() as patch:
            patch.setenv("TEMPORAL_ADDRESS", env.client.service_client.config.target_host)
            patch.delenv("TEMPORAL_NAMESPACE", raising=False)
            client = await asyncio.wait_for(running._connect(), timeout=10)
        queue = f"emails-{uuid.uuid4().hex[:8]}"
        starter = running.Starter(client, queue)
        with ThreadPoolExecutor(relay_settings.SENDERS) as threads:
            async with running.email_worker(client, threads, queue):
                yield starter


async def _until(check, seconds: float = 20):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if check():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("it did not happen in time")


@needs_temporal
async def test_each_email_is_seen_through_and_none_holds_up_another(outbox, monkeypatch):
    monkeypatch.setattr(delivering, "_pause", lambda attempts: 0.3)
    told = []
    monkeypatch.setenv("CONCLAVE_SESSION_URL", "http://core.test")
    monkeypatch.setattr(
        clients.httpx,
        "post",
        lambda url, **kw: (
            told.append(kw["json"]) or clients.httpx.Response(200, request=clients.httpx.Request("POST", url))
        ),
    )
    stuck, late, refused, fine = outbox(), outbox(), outbox(), outbox()
    handed = []

    def send(row):
        handed.append(row["outbox_id"])
        if row["outbox_id"] == refused:
            raise errors.NotAccepted("MessageRejected: ben@corp.test")
        if row["outbox_id"] == stuck or (row["outbox_id"] == late and handed.count(late) < 3):
            raise OSError("ben@corp.test: mail is down")

    monkeypatch.setattr(delivering, "_send_local", send)
    async with _relay() as starter:
        await starter.round()
        monkeypatch.setattr(running, "RECHECK_SECONDS", 0.0)
        last = outbox()
        await starter.round()
        await _until(lambda: outbox.row(last)["status"] == "sent")
        await _until(
            lambda: (
                outbox.row(late)["status"] == outbox.row(fine)["status"] == "sent"
                and outbox.row(refused)["reported_at"]
            )
        )
        assert outbox.row(stuck)["status"] == "queued" and handed.count(stuck) >= 2
        assert (handed.count(late), handed.count(refused), handed.count(fine)) == (3, 1, 1)
        assert told == [{"status": "failed", "outbox_id": refused, "reason": relay_settings.NOTE_REFUSED}]

        for oid in (stuck, late, fine):
            assert (
                len([w async for w in starter.client.list_workflows(f"WorkflowId = 'conclave-email-{oid}'")])
                == 1
            )

        workflow = starter.client.get_workflow_handle(f"conclave-email-{late}")
        assert await workflow.result() == "sent"
        history = json.loads((await workflow.fetch_history()).to_json())
        assert "corp.test" not in json.dumps(history)
        if os.environ.get("CONCLAVE_RECORD_HISTORIES"):
            HISTORIES.mkdir(exist_ok=True)
            text = json.dumps(history, indent=1).replace(late, "out_recorded")
            (HISTORIES / "attend-email-v1.json").write_text(text + "\n")


@needs_temporal
async def test_an_error_keeps_its_words_out_of_temporal_and_a_lost_workflow_is_started_again(
    outbox, monkeypatch
):
    oid = outbox()
    handed = _sender(monkeypatch)
    real, failures = delivering.attend, iter([True])

    def flaky(outbox_id, url=None):
        if next(failures, False):
            raise RuntimeError("could not store: To ben@corp.test")
        return real(outbox_id, url)

    monkeypatch.setattr(running, "attend", flaky)
    monkeypatch.setattr(delivering, "_is_frozen_for_tool", lambda cfg, tool: True)
    monkeypatch.setattr(freezing, "_is_frozen_for_tool", lambda cfg, tool: True)
    async with _relay() as starter:
        await starter.round()
        workflow = starter.client.get_workflow_handle(f"conclave-email-{oid}")

        async def looked() -> bool:
            return any(
                e.HasField("timer_started_event_attributes") for e in (await workflow.fetch_history()).events
            )

        for _ in range(200):
            if await looked():
                break
            await asyncio.sleep(0.05)
        assert await looked() and not handed
        assert "corp.test" not in (await workflow.fetch_history()).to_json()

        await workflow.terminate()
        monkeypatch.setattr(delivering, "_is_frozen_for_tool", lambda cfg, tool: False)
        monkeypatch.setattr(freezing, "_is_frozen_for_tool", lambda cfg, tool: False)
        monkeypatch.setattr(running, "RECHECK_SECONDS", 0.0)
        await starter.round()
        await _until(lambda: outbox.row(oid)["status"] == "sent")
        assert handed == [oid]


async def test_emails_that_wait_while_we_update_go_on_with_the_new_code():
    recordings = sorted(HISTORIES.glob("*.json"))
    assert recordings
    for path in recordings:
        await Replayer(workflows=[AttendEmail]).replay_workflow(
            WorkflowHistory.from_json("conclave-email-out_recorded", path.read_text())
        )
