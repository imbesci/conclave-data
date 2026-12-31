"""Integration harness: a real core (session, policy, broker) and every data server, each on its own port.

Needs Postgres (CONCLAVE_TEST_PG, default postgresql://postgres@localhost:5432) with pgvector, and conclave-core
checked out next to this repo. Databases are created fresh with an ``conclave_data_test`` prefix.
"""

from __future__ import annotations

import os
import socket
import tempfile
import threading
import time
from collections.abc import Callable

import httpx
import psycopg
import pytest
import uvicorn

BASE = os.environ.get("CONCLAVE_TEST_PG", "postgresql://postgres@localhost:5432")
PREFIX = "conclave_data_test"
TOKEN = "test-token"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Served:
    def __init__(self, app, name: str) -> None:
        self.port = _free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.server = uvicorn.Server(
            uvicorn.Config(app, host="127.0.0.1", port=self.port, log_level="warning")
        )
        self.thread = threading.Thread(target=self.server.run, name=name, daemon=True)
        self.thread.start()
        deadline = time.time() + 15
        while not self.server.started:
            if time.time() > deadline:
                raise RuntimeError(f"{name} did not start")
            time.sleep(0.02)

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=5)


def _fresh_db(name: str) -> str:
    with psycopg.connect(f"{BASE}/postgres", autocommit=True) as conn:
        conn.execute(f"drop database if exists {name} with (force)")
        conn.execute(f"create database {name}")
    return f"{BASE}/{name}"


@pytest.fixture(scope="session")
def stack():
    core_url = _fresh_db(f"{PREFIX}_core")
    for suffix in ("store1", "docs", "actions"):
        _fresh_db(f"{PREFIX}_{suffix}")
    host = BASE.split("@", 1)[-1]
    os.environ.update(
        CONCLAVE_APP_DB_URL=core_url,
        CONCLAVE_SERVICE_AUTH="static",
        CONCLAVE_SERVICE_TOKEN=TOKEN,
        CONCLAVE_BROKER_KEY_FILE=os.path.join(tempfile.mkdtemp(), "broker.pem"),
        CONCLAVE_MCP_AUDIENCE_BASE="https://mcp.conclave.test/",
        CONCLAVE_BROKER_ISSUER="https://broker.conclave.test",
        STORE1_URL=f"postgresql://conclave_mcp_reader@{host}/{PREFIX}_store1",
        DOCS_URL=f"postgresql://conclave_mcp_reader@{host}/{PREFIX}_docs",
        ACTIONS_URL=f"postgresql://conclave_actions_writer@{host}/{PREFIX}_actions",
        CONCLAVE_ARTIFACT_BASE=f"file://{tempfile.mkdtemp()}",
        CONCLAVE_MAILBOX=os.path.join(tempfile.mkdtemp(), "mailbox.jsonl"),
    )

    from conclave_db import apply_migrations

    apply_migrations(core_url)

    from broker_svc.app import app as broker_app
    from policy_svc.app import app as policy_app
    from session_svc.app import app as session_app

    served = {
        "session": Served(session_app, "session"),
        "policy": Served(policy_app, "policy"),
        "broker": Served(broker_app, "broker"),
    }
    os.environ.update(
        CONCLAVE_SESSION_URL=served["session"].url,
        CONCLAVE_POLICY_URL=served["policy"].url,
        CONCLAVE_BROKER_JWKS_URL=f"{served['broker'].url}/.well-known/jwks.json",
    )

    from conclave_seed.command import run
    from conclave_seed.settings import Targets

    run(
        Targets(
            served["session"].url,
            served["policy"].url,
            BASE,
            f"{PREFIX}_store1",
            f"{PREFIX}_docs",
            f"{PREFIX}_actions",
        )
    )

    from crm_mock.app import app as crm_mock_app

    served["crm-mock"] = Served(crm_mock_app, "crm-mock")
    os.environ["CRM_URL"] = served["crm-mock"].url

    from actions_mcp.server import create as actions
    from conclave_mcp_kit.server import http_app
    from crm_mcp.server import create as crm
    from docs_mcp.server import create as docs
    from store1_mcp.server import create as store1

    for name, factory in {"store1": store1, "docs": docs, "crm": crm, "actions": actions}.items():
        served[name] = Served(http_app(factory()), name)

    yield served
    for s in served.values():
        s.stop()


@pytest.fixture(scope="session")
def core(stack) -> httpx.Client:
    return httpx.Client(
        headers={"Authorization": f"Bearer {TOKEN}", "X-Conclave-Service": "tests"}, timeout=30
    )


@pytest.fixture(scope="session")
def agents(core, stack) -> None:
    for role, tools in {
        "lead": ["store1.*", "docs.*", "crm.*", "actions.email_send"],
        "reader": ["store1.search", "docs.search"],
    }.items():
        core.post(
            f"{stack['session'].url}/v1/agent-definitions", json={"role": role, "version": 1, "tools": tools}
        ).raise_for_status()


@pytest.fixture(scope="session")
def new_task(core, stack, agents) -> Callable[..., str]:
    def make(space_id: str, requested_by: str, role: str = "lead") -> str:
        r = core.post(
            f"{stack['session'].url}/v1/tasks",
            json={"space_id": space_id, "requested_by": requested_by, "agent_role": role},
        )
        r.raise_for_status()
        return r.json()["task_id"]

    return make
