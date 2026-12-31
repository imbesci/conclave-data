from __future__ import annotations

from tests.access.data_plane.helpers import CANARIES, body, call, meta, text


async def test_shared_room_sees_only_common_data(core, stack, room, new_task):
    task = new_task("nw", "ana")
    found = await call(core, stack, task, "store1.search", {"query": "Northwind", "limit": 50})
    ids = {i["id"] for i in body(found)["items"]}
    assert {"exp-northwind", "pos-cr-001", "memo-northwind-cc", "note-logistics"} <= ids
    assert "pos-wm-001" not in ids, "Ben's wealth client holding is not Ana's to see"
    assert not any(c in text(found) for c in CANARIES)
    assert meta(found)["label_ids"] and meta(found)["task_id"] == task

    everything = await call(core, stack, task, "store1.search", {"query": "", "limit": 50})
    assert not any(c in text(everything) for c in CANARIES)
    assert "exp-meridian" not in {i["id"] for i in body(everything)["items"]}


async def test_personal_space_sees_own_data(core, stack, new_task):
    task = new_task("personal_ana", "ana")
    found = await call(core, stack, task, "store1.search", {"query": "Falcon", "limit": 50})
    ids = {i["id"] for i in body(found)["items"]}
    assert "deal-falcon-val" in ids and "CANARY-FALCON-7731" in text(found)
    assert "CANARY-WEALTH-4410" not in text(found)


async def test_get_hides_withheld_records_like_missing_ones(core, stack, room, new_task):
    task = new_task("nw", "ben")
    hidden = await call(core, stack, task, "store1.get", {"record_id": "deal-falcon-val"})
    missing = await call(core, stack, task, "store1.get", {"record_id": "does-not-exist"})
    assert hidden.is_error and missing.is_error and text(hidden) == text(missing)


async def test_aggregate_uses_only_permitted_rows(core, stack, room, new_task):
    task = new_task("nw", "ana")
    agg = await call(
        core,
        stack,
        task,
        "store1.aggregate",
        {"kind": "position", "sum_field": "notional", "group_by": "issuer"},
    )
    groups = {g["group"]: g for g in body(agg)["items"]}
    assert groups["Northwind Logistics"]["total"] == 15_000_000
    assert "Meridian Foods" not in groups
    ledger = core.get(f"{stack['session'].url}/v1/tasks/{task}/label-set").json()["label_ids"]
    assert set(meta(agg)["label_ids"]) <= set(ledger)


async def test_docs_semantic_search_respects_labels(core, stack, room, new_task):
    task = new_task("nw", "ben")
    found = await call(
        core, stack, task, "docs.search", {"query": "Northwind leverage covenant headroom", "k": 25}
    )
    docs = {i["doc_id"] for i in body(found)["items"]}
    assert "doc-northwind-review" in docs
    assert not docs & {"doc-falcon-board", "doc-harrow-review", "doc-eq-rotation"}
    assert not any(c in text(found) for c in CANARIES)
    top = body(found)["items"][0]
    assert top["doc_id"] in {"doc-northwind-review", "doc-logistics-sector", "pdf-northwind-ic-memo"}

    read = await call(core, stack, task, "docs.read", {"doc_id": "doc-harrow-review"})
    assert read.is_error, "Ben can read it alone, but not in a room with Ana"


async def test_crm_keeps_only_notes_everyone_can_see(core, stack, room, new_task):
    task = new_task("nw", "ana")
    found = await call(core, stack, task, "crm.search", {"query": "", "limit": 50})
    ids = {i["id"] for i in body(found)["items"]}
    assert ids == {"crm-001", "crm-004"}
    assert "dividend recap" not in text(found), "a note only Ben can see stays out of the room"
    assert not any(c in text(found) for c in CANARIES)

    alone = new_task("personal_ben", "ben")
    mine = await call(core, stack, alone, "crm.search", {"query": "", "limit": 50})
    assert {"crm-001", "crm-002", "crm-004", "crm-005"} == {i["id"] for i in body(mine)["items"]}


async def test_crm_notes_never_reach_division_spaces(core, stack, new_task):
    core.post(
        f"{stack['session'].url}/v1/spaces/div-credit/members",
        json={"principal_id": "ana", "added_by": "ana"},
    ).raise_for_status()
    task = new_task("div-credit", "ana")
    found = await call(core, stack, task, "crm.search", {"query": "", "limit": 50})
    assert body(found)["items"] == [], "per-user ACLs can't be guaranteed for an audience declared by policy"
    credit = await call(core, stack, task, "store1.search", {"query": "Harbor", "limit": 50})
    assert "exp-harbor" in {i["id"] for i in body(credit)["items"]}
