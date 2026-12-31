from __future__ import annotations

import os

SERVER = "store1"


ALLOWED_FIELDS = {"notional", "pnl", "exposure", "limit"}


ALLOWED_GROUPS = {"issuer", "book", "sector", "desk", "rating"}


def store_url() -> str:
    return os.environ.get("STORE1_URL", "postgresql://conclave_mcp_reader@localhost:5432/conclave_store1")
