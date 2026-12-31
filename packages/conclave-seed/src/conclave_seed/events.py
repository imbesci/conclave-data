from __future__ import annotations

import httpx

from conclave_seed.settings import Targets


def _emit_events(client: httpx.Client, t: Targets, events: list[dict]) -> int:
    """Report newly ingested or modified ids and labels to core's event stream."""
    recorded = 0
    for i in range(0, len(events), 500):
        r = client.post(f"{t.session_url}/v1/events", json={"events": events[i : i + 500]})
        r.raise_for_status()
        recorded += int(r.json().get("recorded", 0))
    return recorded
