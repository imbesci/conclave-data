"""Change-event reporting from conclave-data (seed jobs, store1, docs, CRM) into core's domain_event stream."""

from __future__ import annotations

import psycopg

from tests.conftest import BASE, PREFIX


def _core_events(after_id: int = 0) -> list[dict]:
    with psycopg.connect(f"{BASE}/{PREFIX}_core", row_factory=psycopg.rows.dict_row) as conn:
        return conn.execute(
            "select event_id, kind, ref_id, label_ids, payload from domain_event where event_id > %s order by event_id",
            (after_id,),
        ).fetchall()


def _max_event_id() -> int:
    with psycopg.connect(f"{BASE}/{PREFIX}_core") as conn:
        return int(conn.execute("select coalesce(max(event_id), 0) from domain_event").fetchone()[0])
