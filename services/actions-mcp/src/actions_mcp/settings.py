from __future__ import annotations

import hashlib
import json
import os

SERVER = "actions"


def outbox_url() -> str:
    return os.environ.get(
        "ACTIONS_URL", "postgresql://conclave_actions_writer@localhost:5432/conclave_actions"
    )


def digest(args: dict) -> str:
    return (
        "sha256:"
        + hashlib.sha256(json.dumps(args, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    )
