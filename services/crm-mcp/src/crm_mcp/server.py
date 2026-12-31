"""Store 3 MCP server: the client-relationship system, supporting per-user ACLs and desk/group-shared notes.

For personal and private rooms, this server queries the CRM in parallel for every participant (paginating past
the old 100-row cap before intersecting so shared notes are never silently dropped), interns each note's ACL as
``any_of: [user:<id>, ...]`` (or ``all_of: groups`` for desk-shared notes), and returns only notes whose label is
in the epoch's permitted set.

In division spaces, the audience is declared by policy rather than by individuals: per-user ACL-only notes NEVER
qualify there, while explicitly desk/group-shared notes (carrying non-empty ``groups``) are interned as
``all_of: groups`` and strictly filtered against the division epoch's ``permitted_label_ids``.
"""

from __future__ import annotations

from conclave_mcp_kit import CoreClient, Guard, build_server, serve

from crm_mcp.client import CrmClient
from crm_mcp.settings import SERVER
from crm_mcp.tools.creating import add_creating_tools
from crm_mcp.tools.reading import add_reading_tools
from crm_mcp.tools.searching import add_searching_tools


def create(core: CoreClient | None = None, crm: CrmClient | None = None, jwks: dict | None = None):
    core = core or CoreClient(SERVER)
    crm = crm or CrmClient()
    guard = Guard(SERVER, core)
    user_label_cache: dict[tuple[tuple[str, ...], tuple[str, ...]], tuple[int, float]] = {}
    group_label_cache: dict[tuple[tuple[str, ...], tuple[str, ...]], tuple[int, float]] = {}
    server = build_server(
        SERVER,
        "Client relationship notes (calls, meetings). Only notes every participant (or division policy for desk-shared notes) can see are returned.",
        jwks=jwks,
    )
    add_searching_tools(server, core, crm, group_label_cache, guard, user_label_cache)
    add_reading_tools(server, core, crm, group_label_cache, guard, user_label_cache)
    add_creating_tools(server, core, crm, guard)
    return server


def main() -> None:
    from crm_mcp.changes.watcher import start_change_watcher

    core = CoreClient(SERVER)
    watcher_core = CoreClient(SERVER)
    crm = CrmClient()
    stop = start_change_watcher(watcher_core, crm)
    try:
        serve(create(core=core, crm=crm), 8203)
    finally:
        stop.set()
