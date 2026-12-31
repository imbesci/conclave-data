"""Watch the CRM metadata feed for new or edited client notes and report ``data.changed`` to core."""

from __future__ import annotations

import logging
import os

log = logging.getLogger("conclave.crm.changes")


DEFAULT_POLL_SECONDS = 30.0


DEFAULT_LEASE_SECONDS = 60.0


_LABEL_INTERN_CONCURRENCY = 16


def state_url() -> str:
    return (
        os.environ.get("CRM_STATE_URL")
        or os.environ.get("STORE1_URL")
        or "postgresql://conclave_mcp_reader@localhost:5432/conclave_store1"
    )
