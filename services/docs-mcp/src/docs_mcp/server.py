"""Store 2 MCP server: semantic search over documents (pgvector), filtered by row-level security."""

from __future__ import annotations

from conclave_mcp_kit import ArtifactStore, CoreClient, Guard, build_server, serve
from conclave_mcp_kit.stores import connect_sync

from docs_mcp.embed import embedder
from docs_mcp.settings import SERVER, store_url
from docs_mcp.tools.exporting import add_exporting_tools
from docs_mcp.tools.publishing import add_publishing_tools
from docs_mcp.tools.reading import add_reading_tools
from docs_mcp.tools.searching import add_searching_tools


def create(core: CoreClient | None = None, artifacts: ArtifactStore | None = None, jwks: dict | None = None):
    core = core or CoreClient(SERVER)
    artifacts = artifacts or ArtifactStore()
    guard = Guard(SERVER, core)
    emb = embedder()
    server = build_server(
        SERVER,
        "Research and credit documents. search finds passages by meaning; read returns a whole document. Results are "
        "filtered to what everyone in the space may see.",
        jwks=jwks,
        ready=lambda: connect_sync(store_url()).close(),
    )
    add_searching_tools(server, core, emb, guard)
    add_reading_tools(server, core, guard)
    add_exporting_tools(server, core, artifacts, guard)
    add_publishing_tools(server, core, emb, guard)
    return server


def main() -> None:
    from docs_mcp.changes import start_change_watcher

    core = CoreClient(SERVER)
    watcher_core = CoreClient(SERVER)
    stop = start_change_watcher(watcher_core, store_url)
    try:
        serve(create(core=core), 8202)
    finally:
        stop.set()
