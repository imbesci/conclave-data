from __future__ import annotations

import pytest


@pytest.fixture(scope="module")
def shared_room(core, stack):
    r = core.post(
        f"{stack['session'].url}/v1/spaces",
        json={
            "kind": "private",
            "name": "Warehouse Query Room",
            "created_by": "ana",
            "members": ["ben"],
            "space_id": "wq-room",
        },
    )
    if r.status_code != 409:
        r.raise_for_status()
    return "wq-room"
