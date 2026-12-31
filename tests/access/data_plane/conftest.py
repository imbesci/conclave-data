from __future__ import annotations

import pytest


@pytest.fixture(scope="session")
def room(core, stack):
    r = core.post(
        f"{stack['session'].url}/v1/spaces",
        json={
            "kind": "private",
            "name": "Northwind review",
            "created_by": "ana",
            "members": ["ben"],
            "space_id": "nw",
        },
    )
    r.raise_for_status()
    return r.json()
