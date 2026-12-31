from __future__ import annotations

import httpx

from conclave_seed.settings import Targets


def _intern(client: httpx.Client, t: Targets, label: dict) -> int:
    r = client.post(
        f"{t.policy_url}/v1/labels:intern",
        json={"all_of": label.get("all_of", []), "any_of": label.get("any_of", [])},
    )
    r.raise_for_status()
    return r.json()["label_id"]
