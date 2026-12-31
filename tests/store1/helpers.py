"""Integration tests for Store 1 analytical queries: filters, measures, ratios, history, citations, and governance."""

from __future__ import annotations

import json

import httpx2
from mcp import Client
from mcp.client.streamable_http import streamable_http_client


async def _call(core, stack, task_id: str, args: dict):
    r = core.post(f"{stack['broker'].url}/v1/task-tokens", json={"task_id": task_id, "tool": "store1.query"})
    assert r.status_code == 200, r.text
    token = r.json()["token"]
    async with (
        httpx2.AsyncClient(headers={"Authorization": f"Bearer {token}"}, timeout=30) as http,
        Client(streamable_http_client(f"{stack['store1'].url}/mcp", http_client=http)) as client,
    ):
        return await client.call_tool("query", args)


def _body(res) -> dict:
    return json.loads(res.content[0].text)


def _text(res) -> str:
    return "".join(getattr(c, "text", "") for c in res.content)
