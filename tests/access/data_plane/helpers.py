"""The data plane end to end: broker tokens, MCP over HTTP, row-level security, per-user ACLs and approvals.

The worked example: Ana holds research, credit and deal-falcon; Ben holds research, credit and wealth-clients.
In a room together their agents may use research and credit data only. Canary strings mark every record the
room must never see.
"""

from __future__ import annotations

import json

import httpx2
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

CANARIES = ("CANARY-FALCON-7731", "CANARY-WEALTH-4410", "CANARY-EQ-2209")


async def _mcp(url: str, token: str | None, tool: str, args: dict):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    async with (
        httpx2.AsyncClient(headers=headers, timeout=30) as http,
        Client(streamable_http_client(f"{url}/mcp", http_client=http)) as client,
    ):
        return await client.call_tool(tool, args)


def mint(core, stack, task_id: str, tool: str) -> str:
    r = core.post(f"{stack['broker'].url}/v1/task-tokens", json={"task_id": task_id, "tool": tool})
    assert r.status_code == 200, r.text
    return r.json()["token"]


async def call(core, stack, task_id: str, tool: str, args: dict):
    server, _, name = tool.partition(".")
    return await _mcp(stack[server].url, mint(core, stack, task_id, tool), name, args)


def body(result) -> dict:
    return json.loads(result.content[0].text)


def meta(result) -> dict:
    return (result.meta or {}).get("conclave", {})


def text(result) -> str:
    return "".join(getattr(c, "text", "") for c in result.content)


def body_status(result) -> str:
    return json.loads(text(result))["status"]
