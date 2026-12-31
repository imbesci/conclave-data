"""What the relay does when sending goes wrong: keep trying, never send twice, and tell core what did not go out."""

from __future__ import annotations

import json
import uuid

import httpx
import psycopg
import pytest
from actions_mcp.relay import clients, delivering, freezing, rows, running, senders
from actions_mcp.relay import errors as relay_errors
from actions_mcp.relay import settings as relay_settings
from psycopg.rows import dict_row

OK_CONFIG = {"actions_frozen": False, "disabled_servers": [], "disabled_tools": [], "connectors": []}


@pytest.fixture
def outbox(stack, monkeypatch):
    """The real outbox with nothing in it but the test's rows; core says yes to everything."""
    import os

    url = os.environ["ACTIONS_URL"]
    monkeypatch.setattr(delivering, "_fetch_runtime_config", lambda: OK_CONFIG)
    monkeypatch.setattr(freezing, "_fetch_runtime_config", lambda: OK_CONFIG)
    monkeypatch.setattr(delivering, "_reverify_send_allowed", lambda row, cfg: None)
    owner = url.replace("conclave_actions_writer@", "postgres@")
    with psycopg.connect(owner, row_factory=dict_row, autocommit=True) as conn:
        conn.execute("update outbox set next_attempt_at = now() + interval '1 day' where status = 'queued'")
        conn.execute("update outbox set reported_at = now() where reported_at is null")
        ids: list[str] = []

        def add(**columns) -> str:
            oid = f"out_{uuid.uuid4().hex[:12]}"
            ids.append(oid)
            conn.execute(
                """insert into outbox (outbox_id, approval_id, task_id, space_id, requested_by, kind, payload, label_ids)
                   values (%s, %s, 't', 's', 'ana', 'email', %s, '{}')""",
                (oid, f"apr_{oid}", json.dumps({"to": ["ben"], "subject": "Hi", "body": "There"})),
            )
            for name, value in columns.items():
                conn.execute(f"update outbox set {name} = {value} where outbox_id = %s", (oid,))
            return oid

        add.url = url
        add.set = lambda oid, assignment: conn.execute(
            f"update outbox set {assignment} where outbox_id = %s", (oid,)
        )
        add.row = lambda oid: conn.execute("select * from outbox where outbox_id = %s", (oid,)).fetchone()
        yield add
        conn.execute("delete from outbox where outbox_id = any(%s)", (ids,))


def _sender(monkeypatch, *outcomes):
    """The mail service: raise or accept, in turn. Returns what it was handed."""
    handed: list[str] = []
    turns = iter(outcomes)

    def send(row):
        handed.append(row["outbox_id"])
        outcome = next(turns, None)
        if outcome:
            raise outcome

    monkeypatch.setattr(delivering, "_send_local", send)
    return handed


def test_a_mail_outage_is_waited_out(outbox, monkeypatch):
    oid = outbox()
    handed = _sender(monkeypatch, *[OSError("mail is down")] * 12)
    for _ in range(12):
        assert running.relay_once(outbox.url) == 0
        outbox.set(oid, "next_attempt_at = null")
    assert outbox.row(oid)["status"] == "queued"
    assert running.relay_once(outbox.url) == 1
    row = outbox.row(oid)
    assert (row["status"], row["attempts"], row["error"], len(handed)) == ("sent", 13, None, 13)


def test_trouble_reaching_core_does_not_use_up_the_attempts_to_send(outbox, monkeypatch):
    oid = outbox()
    _sender(monkeypatch)

    def away(row, cfg):
        raise httpx.ConnectError("core is away")

    monkeypatch.setattr(delivering, "_reverify_send_allowed", away)
    for _ in range(8):
        running.relay_once(outbox.url)
        outbox.set(oid, "next_attempt_at = null")
    row = outbox.row(oid)
    assert (row["status"], row["attempts"], row["verify_attempts"]) == ("queued", 0, 8)
    monkeypatch.setattr(delivering, "_reverify_send_allowed", lambda row, cfg: None)
    assert running.relay_once(outbox.url) == 1
    assert outbox.row(oid)["verify_attempts"] == 0


def test_an_email_that_may_have_gone_out_is_never_sent_again(outbox, monkeypatch):
    lost, crashed, busy = outbox(), None, None
    handed = _sender(monkeypatch, relay_errors.MaybeSent("no answer in time"))
    assert running.relay_once(outbox.url) == 0
    assert outbox.row(lost)["status"] == "unconfirmed"

    crashed = outbox(status="'sending'", claimed_at="now() - interval '10 minutes'")
    busy = outbox(status="'sending'", claimed_at="now()")
    running.relay_once(outbox.url)
    assert outbox.row(crashed)["status"] == "unconfirmed" and "may or may not" in outbox.row(crashed)["note"]
    assert outbox.row(busy)["status"] == "sending"
    assert handed == [lost]


def test_the_row_is_claimed_before_the_mail_service_is_called(outbox, monkeypatch):
    """Whatever happens to the relay or its database connection after the hand-over, the row is no longer queued."""
    oid = outbox()
    seen = []
    monkeypatch.setattr(delivering, "_send_local", lambda row: seen.append(outbox.row(oid)["status"]))
    real, failures = clients.connect_sync, iter([True])

    def flaky(url, **kw):
        if seen and next(failures, False):
            raise psycopg.OperationalError("the database went away")
        return real(url, **kw)

    monkeypatch.setattr(clients, "connect_sync", flaky)
    monkeypatch.setattr(delivering, "connect_sync", flaky)
    monkeypatch.setattr(delivering.time, "sleep", lambda s: None)
    assert running.relay_once(outbox.url) == 1
    assert seen == ["sending"] and outbox.row(oid)["status"] == "sent"

    second = outbox()
    seen.clear()
    failures = iter([True] * 9)
    with pytest.raises(psycopg.OperationalError):
        running.relay_once(outbox.url)
    failures = iter([])
    running.relay_once(outbox.url)
    assert len(seen) == 1 and outbox.row(second)["status"] == "sending"


def test_a_refused_email_fails_at_once_and_core_is_told_until_it_listens(outbox, monkeypatch):
    oid = outbox()
    _sender(monkeypatch, relay_errors.NotAccepted("MessageRejected: ben@corp.test"))
    calls, answers = [], iter([404, 200])

    def post(url, **kw):
        calls.append((url, kw["json"]))
        return httpx.Response(next(answers), request=httpx.Request("POST", url))

    monkeypatch.setenv("CONCLAVE_SESSION_URL", "http://core.test")
    monkeypatch.setattr(clients.httpx, "post", post)
    running.relay_once(outbox.url)
    assert outbox.row(oid)["status"] == "failed" and len(calls) == 1
    assert outbox.row(oid)["report_next_at"] and outbox.row(oid)["reported_at"] is None
    assert delivering.attend(oid, outbox.url).again_in > 50 and len(calls) == 1
    outbox.set(oid, "report_next_at = null")
    assert delivering.attend(oid, outbox.url) == ("failed", None) == delivering.attend(oid, outbox.url)
    assert oid not in rows.open_rows(outbox.url)
    said = {"status": "failed", "outbox_id": oid, "reason": relay_settings.NOTE_REFUSED}
    assert calls == [(f"http://core.test/v1/approvals/apr_{oid}/delivery", said)] * 2


@pytest.mark.parametrize(
    ("raised", "expected"),
    [
        ("read", relay_errors.MaybeSent),
        ("closed", relay_errors.MaybeSent),
        ("rejected", relay_errors.NotAccepted),
        ("throttled", None),
        ("connect", None),
    ],
)
def test_what_a_mail_service_error_means(monkeypatch, raised, expected):
    import boto3
    from botocore import exceptions as aws

    errors = {
        "read": aws.ReadTimeoutError(endpoint_url="https://mail.test"),
        "closed": aws.ConnectionClosedError(endpoint_url="https://mail.test"),
        "connect": aws.ConnectTimeoutError(endpoint_url="https://mail.test"),
        "rejected": aws.ClientError({"Error": {"Code": "MessageRejected", "Message": "no"}}, "SendEmail"),
        "throttled": aws.ClientError(
            {"Error": {"Code": "TooManyRequestsException", "Message": "slow"}}, "SendEmail"
        ),
    }
    options = {}

    class Mail:
        def send_email(self, **kw):
            raise errors[raised]

    monkeypatch.setattr(boto3, "client", lambda name, config: options.update(config.retries) or Mail())
    monkeypatch.setenv("CONCLAVE_EMAIL_DOMAIN", "corp.test")
    monkeypatch.setenv("CONCLAVE_EMAIL_FROM", "conclave@corp.test")
    with pytest.raises(expected or type(errors[raised])):
        senders._send_ses({"payload": {"to": ["ben"], "subject": "Hi", "body": "There"}})
    assert options == {"total_max_attempts": 1}
