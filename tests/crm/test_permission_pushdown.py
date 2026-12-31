"""Tests for CRM server-side intersection pushdown, OBO fallback truncation notice, and none_of labels."""

from __future__ import annotations

import json

import httpx
from crm_mcp import access_lists
from crm_mcp import client as server_client
from crm_mcp.client import CrmClient
from crm_mcp.tools import searching

from tests.access.data_plane.helpers import body, call, text


async def test_crm_participants_pushdown_scales_past_2500_solo_notes(
    core, stack, new_task, tmp_path, monkeypatch
):
    """Shared notes buried past MAX_SCAN_PER_PARTICIPANT solo notes are found via server-side pushdown."""
    notes = [
        {
            "id": f"solo-{i:04d}",
            "client": "Noise Corp",
            "date": "2026-10-01",
            "title": f"Solo note {i:04d}",
            "body": "Only ana can see this",
            "acl": ["ana"],
        }
        for i in range(2505)
    ]
    notes.extend(
        [
            {
                "id": "shared-deep-2506",
                "client": "Deep Target LLC",
                "date": "2026-12-20",
                "title": "Deep shared call note",
                "body": "Both ana and ben reviewed Deep Target LLC terms",
                "acl": ["ana", "ben"],
            },
            {
                "id": "excluded-group-note",
                "client": "Deep Target LLC",
                "date": "2026-12-21",
                "title": "Conflicted note",
                "body": "CANARY-EXCLUDED-DEAL-FALCON",
                "acl": ["ana", "ben"],
                "excluded_groups": ["deal-falcon"],
            },
        ]
    )
    crm_file = tmp_path / "crm_scale.json"
    crm_file.write_text(json.dumps({"notes": notes}))
    monkeypatch.setenv("CRM_DATA", str(crm_file))

    s = stack["session"].url
    room = core.post(
        f"{s}/v1/spaces",
        json={"kind": "private", "name": "CRM Pushdown Scale Room", "created_by": "ana", "members": ["ben"]},
    ).json()["space_id"]
    t_priv = new_task(room, "ana")

    res = await call(core, stack, t_priv, "crm.search", {"query": "", "limit": 20})
    assert not res.is_error
    ids = {n["id"] for n in body(res)["items"]}
    assert "shared-deep-2506" in ids
    assert "solo-0000" not in ids
    assert "excluded-group-note" not in ids
    assert "CANARY-EXCLUDED-DEAL-FALCON" not in text(res)

    got_ok = await call(core, stack, t_priv, "crm.get", {"note_id": "shared-deep-2506"})
    assert not got_ok.is_error and "Deep Target LLC terms" in text(got_ok)
    got_solo = await call(core, stack, t_priv, "crm.get", {"note_id": "solo-0000"})
    assert got_solo.is_error
    got_excl = await call(core, stack, t_priv, "crm.get", {"note_id": "excluded-group-note"})
    assert got_excl.is_error


async def test_crm_obo_fallback_flags_truncation_instead_of_silently_dropping(monkeypatch):
    """When an upstream CRM lacks pushdown support and hits MAX_SCAN_PER_PARTICIPANT, search_shared reports truncated=True."""
    monkeypatch.setattr(server_client, "MAX_SCAN_PER_PARTICIPANT", 4)
    monkeypatch.setattr(searching, "MAX_SCAN_PER_PARTICIPANT", 4)
    monkeypatch.setattr(server_client, "PAGE_SIZE", 2)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("scope") == "shared":
            return httpx.Response(400, json={"detail": "unsupported scope"})
        user = request.headers.get("X-On-Behalf-Of")
        offset = int(request.url.params.get("offset", "0"))
        batch = [
            {"id": f"n-{offset + i}", "title": f"N{offset + i}", "body": "b", "acl": ["ana", "ben"]}
            for i in range(2)
        ]
        return httpx.Response(
            200, json={"notes": batch if user else [], "total": 10, "has_more": (offset + 2) < 10}
        )

    client = CrmClient(base="http://mock-crm.local", key="k", transport=httpx.MockTransport(handler))
    notes, truncated = await client.search_shared(["ana", "ben"], "")
    assert len(notes) == 4
    assert truncated is True


async def test_crm_drops_unacld_and_malformed_excluded_notes_and_preserves_comma_ids(monkeypatch):
    """M13 + Low: notes lacking ACL or having malformed excluded_groups fail closed, comma IDs don't split, and truncated stays valid JSON."""
    seen_participants: list[list[str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("scope") == "shared":
            seen_participants.append(request.url.params.get_list("participants"))
            return httpx.Response(
                200,
                json={
                    "intersection_pushdown": True,
                    "has_more": False,
                    "notes": [
                        {"id": "no-acl", "title": "Leak", "body": "CANARY-NO-ACL"},
                        {
                            "id": "valid-comma",
                            "title": "Safe",
                            "body": "Comma ok",
                            "acl": ["doe,jane", "ben"],
                        },
                    ],
                },
            )
        return httpx.Response(400)

    client = CrmClient(base="http://mock-crm.local", key="k", transport=httpx.MockTransport(handler))
    notes, truncated = await client.search_shared(["doe,jane", "ben"], "")
    assert truncated is False
    assert seen_participants == [["ben", "doe,jane"]]
    assert [n["id"] for n in notes] == ["valid-comma"]

    assert access_lists._clean_group_list("deal-falcon") is None
    assert access_lists._clean_group_list(["bad group with spaces"]) is None
    assert access_lists._clean_group_list(["deal-falcon"]) == ["deal-falcon"]


async def test_crm_change_watcher_skips_bad_notes_without_stalling_cursor():
    """Covers P2-N13: malformed excluded_groups or 400 from policy-svc skips only the bad note."""
    from crm_mcp.changes.watcher import CrmChangeWatcher

    class _FakeCore:
        async def intern_label(self, *, all_of=None, any_of=None, none_of=None):
            if none_of and "unknown_grp" in none_of:
                req = httpx.Request("POST", "http://policy/v1/labels:intern")
                resp = httpx.Response(400, request=req, json={"detail": "unknown group"})
                raise httpx.HTTPStatusError("400", request=req, response=resp)
            return 42

    w = CrmChangeWatcher(core=_FakeCore(), crm=None)
    assert await w._label_for({"id": "bad_str", "acl": ["ana"], "excluded_groups": "deal-falcon"}) is None
    assert await w._label_for({"id": "bad_unk", "acl": ["ana"], "excluded_groups": ["unknown_grp"]}) is None
    assert (
        await w._label_for({"id": "good_note", "acl": ["ana", "ben"], "excluded_groups": ["deal-falcon"]})
        == 42
    )
