from __future__ import annotations

from conclave_mcp_kit.migrate import apply_migrations, ensure_database

from conclave_seed.settings import Targets


def seed_actions(t: Targets) -> None:
    ensure_database(f"{t.admin_url}/postgres", t.actions_db)
    apply_migrations(t.db(t.actions_db), "actions_mcp")
