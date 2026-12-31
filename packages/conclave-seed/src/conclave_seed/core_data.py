from __future__ import annotations

import json

import httpx

from conclave_seed.settings import Targets, _seed_dir


def seed_core(t: Targets, client: httpx.Client) -> None:
    world = json.loads((_seed_dir() / "world.json").read_text())
    for g in world["groups"]:
        client.post(f"{t.session_url}/v1/groups", json=g).raise_for_status()
    for p in world["people"]:
        client.post(f"{t.session_url}/v1/principals", json=p).raise_for_status()
    for d in world.get("divisions", []):
        client.post(f"{t.session_url}/v1/divisions", json=d).raise_for_status()
    for r in world.get("roles", []):
        client.post(f"{t.session_url}/v1/roles", json=r).raise_for_status()
    for s in world["spaces"]:
        if client.get(f"{t.session_url}/v1/spaces/{s['space_id']}").status_code == 404:
            client.post(f"{t.session_url}/v1/spaces", json=s).raise_for_status()
    for c in world.get("connectors", []):
        client.post(f"{t.session_url}/v1/connectors", json=c).raise_for_status()
    for ap in world.get("approval_policies", []):
        client.post(f"{t.session_url}/v1/approval-policies", json=ap).raise_for_status()
    existing_playbooks = {
        (pb.get("division_id"), pb["slug"]) for pb in client.get(f"{t.session_url}/v1/playbooks").json()
    }
    for pb in world.get("playbooks", []):
        if (pb.get("division_id"), pb["slug"]) not in existing_playbooks:
            client.post(f"{t.session_url}/v1/playbooks", json=pb).raise_for_status()
