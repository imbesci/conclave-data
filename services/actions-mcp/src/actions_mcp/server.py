"""Actions MCP server: anything that leaves Conclave goes through here.

Every write is checked three ways before it is queued:
1. the token names this tool (the broker already ran Cedar, which keeps barrier-bound people from writing out);
2. the flow check: everything the task has read must be readable by every recipient;
3. an approval by the person whose request started the work, keyed by a digest of the exact arguments.

An approved call is written to the outbox once (the approval id is the idempotency key); the relay sends it.
"""

from __future__ import annotations

from conclave_mcp_kit import CoreClient, Guard, build_server, serve
from conclave_mcp_kit.stores import connect_sync

from actions_mcp.settings import SERVER, outbox_url
from actions_mcp.tools.email import add_email_tools
from actions_mcp.tools.teams import add_teams_tools


def create(core: CoreClient | None = None, jwks: dict | None = None):
    core = core or CoreClient(SERVER)
    guard = Guard(SERVER, core)
    server = build_server(
        SERVER,
        "Actions that leave Conclave. Each one needs the requester's approval; if the result says approval_required, "
        "wait for the approval and make the same call again.",
        jwks=jwks,
        ready=lambda: connect_sync(outbox_url()).close(),
    )
    add_email_tools(server, core, guard)
    add_teams_tools(server, core, guard)
    return server


def main() -> None:
    serve(create(), 8204)
