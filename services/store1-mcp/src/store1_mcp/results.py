from __future__ import annotations


def _item(row: dict, *, query: str = "") -> dict:
    return {
        "id": row["record_id"],
        "record_id": row["record_id"],
        "label_id": row["label_id"],
        "kind": row["kind"],
        "title": row["title"],
        "data": row["body"],
        "_evidence": {
            "kind": "sql_row",
            "table": "record",
            "record_id": row["record_id"],
            "record_kind": row["kind"],
            "title": row["title"],
            "fields": row["body"],
        },
    }
