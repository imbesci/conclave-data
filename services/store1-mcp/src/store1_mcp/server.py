"""Store 1 MCP server: the structured warehouse.

Every query runs on a fresh connection as the reader role with the epoch's permitted labels set, so Postgres
row-level security decides what comes back. Aggregates carry the labels of every row that went into them.
"""

from __future__ import annotations

from conclave_mcp_kit import ArtifactStore, CoreClient, Guard, build_server, serve
from conclave_mcp_kit.stores import connect_sync

from store1_mcp.settings import SERVER, store_url
from store1_mcp.tools.aggregating import add_aggregating_tools
from store1_mcp.tools.exporting import add_exporting_tools
from store1_mcp.tools.querying import add_querying_tools
from store1_mcp.tools.reading import add_reading_tools
from store1_mcp.tools.searching import add_searching_tools


def create(core: CoreClient | None = None, artifacts: ArtifactStore | None = None, jwks: dict | None = None):
    core = core or CoreClient(SERVER)
    artifacts = artifacts or ArtifactStore()
    guard = Guard(SERVER, core)
    server = build_server(
        SERVER,
        "Structured warehouse: credit exposures, positions, deals and committee memos. Results are filtered to "
        "what everyone in the space may see.",
        jwks=jwks,
        ready=lambda: connect_sync(store_url()).close(),
    )
    add_searching_tools(server, core, guard)
    add_reading_tools(server, core, guard)
    add_aggregating_tools(server, core, guard)
    add_querying_tools(server, core, guard)
    add_exporting_tools(server, core, artifacts, guard)
    return server


def main() -> None:
    from store1_mcp.changes import start_change_watcher

    core = CoreClient(SERVER)
    watcher_core = CoreClient(SERVER)
    stop = start_change_watcher(watcher_core, store_url)
    try:
        serve(create(core=core), 8201)
    finally:
        stop.set()
