"""Observability tests for conclave-data: W3C traceparent on crm-mock, MCP HTTP middleware, and outbox persistence."""

from __future__ import annotations

from conclave_mcp_kit.server import build_server, http_app
from crm_mock.app import app as crm_mock_app
from fastapi.testclient import TestClient


def test_crm_mock_propagates_w3c_traceparent_and_echoes_headers():
    tid = "6952be2411223344556677889900aabb"
    tp = f"00-{tid}-0102030405060708-01"
    client = TestClient(crm_mock_app)
    r = client.get("/healthz", headers={"traceparent": tp})
    assert r.status_code == 200
    assert r.headers["x-trace-id"] == tid


def test_mcp_kit_http_app_extracts_traceparent_and_echoes_headers():
    tid = "6952be24fedcba9876543210fedcba98"
    tp = f"00-{tid}-8877665544332211-01"
    srv = build_server("obs-test", "test", jwks={"keys": []})
    client = TestClient(http_app(srv))
    r = client.get("/healthz", headers={"traceparent": tp})
    assert r.status_code == 200
    assert r.headers["x-trace-id"] == tid
