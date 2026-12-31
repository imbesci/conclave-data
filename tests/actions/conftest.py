from __future__ import annotations

import json
import uuid

import psycopg
import pytest
from actions_mcp.relay import delivering, freezing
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
