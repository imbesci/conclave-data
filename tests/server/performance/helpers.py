"""Pure unit tests (no Postgres stack) verifying root-cause performance optimizations across conclave-data."""

from __future__ import annotations

import time

from conclave_contracts import TaskTokenClaims


def _fake_claims(
    tool: str, *, task_id: str = "task-1", space: str = "sp-1", epoch: int = 1
) -> TaskTokenClaims:
    return TaskTokenClaims(
        sub=task_id,
        aud=f"https://mcp.conclave.test/{tool.split('.')[0]}",
        iss="https://broker.conclave.test",
        jti="jti-1",
        exp=int(time.time()) + 300,
        iat=int(time.time()),
        root_task=task_id,
        space=space,
        epoch=epoch,
        requested_by="ana",
        agent="lead",
        scope=tool,
        plabels_hash="h",
    )
