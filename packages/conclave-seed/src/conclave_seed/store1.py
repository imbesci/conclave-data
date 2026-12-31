from __future__ import annotations

import json

import httpx
from conclave_mcp_kit.migrate import apply_migrations, ensure_database

from conclave_seed.connections import _ingest_conn
from conclave_seed.events import _emit_events
from conclave_seed.labels import _intern
from conclave_seed.settings import Targets, _seed_dir


def seed_store1(t: Targets, client: httpx.Client) -> int:
    ensure_database(f"{t.admin_url}/postgres", t.store1_db)
    apply_migrations(t.db(t.store1_db), "store1_mcp")
    raw = json.loads((_seed_dir() / "store1.json").read_text())
    records = raw["records"]
    history = raw.get("history", [])
    events: list[dict] = []
    with _ingest_conn(t, t.store1_db) as conn, conn.transaction():
        conn.execute("select set_config('conclave.suppress_change_log', '1', true)")
        existing = {
            row[0]: (row[1], row[2], row[3], row[4])
            for row in conn.execute("select record_id, kind, title, body, label_id from record").fetchall()
        }
        for r in records:
            label_id = _intern(client, t, r["label"])
            as_of = r.get("as_of", "2026-12-31")
            prev = existing.get(r["record_id"])
            conn.execute(
                """
                insert into record (record_id, kind, title, body, acg_all_of, acg_any_of, label_id, as_of)
                values (%s, %s, %s, %s, %s, %s, %s, %s)
                on conflict (record_id) do update set kind = excluded.kind, title = excluded.title, body = excluded.body,
                  acg_all_of = excluded.acg_all_of, acg_any_of = excluded.acg_any_of, label_id = excluded.label_id,
                  as_of = excluded.as_of, updated_at = now()
                """,
                (
                    r["record_id"],
                    r["kind"],
                    r["title"],
                    json.dumps(r["body"]),
                    r["label"].get("all_of", []),
                    r["label"].get("any_of", []),
                    label_id,
                    as_of,
                ),
            )
            conn.execute(
                """
                insert into record_history (record_id, as_of, kind, title, body, acg_all_of, acg_any_of, label_id)
                values (%s, %s, %s, %s, %s, %s, %s, %s)
                on conflict (record_id, as_of) do update set kind = excluded.kind, title = excluded.title, body = excluded.body,
                  acg_all_of = excluded.acg_all_of, acg_any_of = excluded.acg_any_of, label_id = excluded.label_id
                """,
                (
                    r["record_id"],
                    as_of,
                    r["kind"],
                    r["title"],
                    json.dumps(r["body"]),
                    r["label"].get("all_of", []),
                    r["label"].get("any_of", []),
                    label_id,
                ),
            )
            if prev is None:
                op = "added"
            elif prev != (r["kind"], r["title"], r["body"], label_id):
                op = "changed"
            else:
                op = None
            if op:
                events.append(
                    {
                        "kind": "data.changed",
                        "ref_id": r["record_id"],
                        "label_ids": [label_id],
                        "payload": {"store": "store1", "kind": r["kind"], "op": op},
                    }
                )
        for h in history:
            label_id = _intern(client, t, h["label"])
            conn.execute(
                """
                insert into record_history (record_id, as_of, kind, title, body, acg_all_of, acg_any_of, label_id)
                values (%s, %s, %s, %s, %s, %s, %s, %s)
                on conflict (record_id, as_of) do update set kind = excluded.kind, title = excluded.title, body = excluded.body,
                  acg_all_of = excluded.acg_all_of, acg_any_of = excluded.acg_any_of, label_id = excluded.label_id
                """,
                (
                    h["record_id"],
                    h["as_of"],
                    h["kind"],
                    h["title"],
                    json.dumps(h["body"]),
                    h["label"].get("all_of", []),
                    h["label"].get("any_of", []),
                    label_id,
                ),
            )
        if events:
            _emit_events(client, t, events)
    return len(records)
