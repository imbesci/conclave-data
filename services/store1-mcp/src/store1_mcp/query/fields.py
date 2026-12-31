from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from store1_mcp.query.numbers import num_json


@dataclass(frozen=True)
class FieldSpec:
    name: str
    kind: Literal["text", "number", "date"]
    sql_expr: str
    label: str
    groupable: bool = True


CATALOG: dict[str, FieldSpec] = {
    "record_id": FieldSpec("record_id", "text", "record_id", "Record ID"),
    "title": FieldSpec("title", "text", "title", "Title"),
    "issuer": FieldSpec("issuer", "text", "body->>'issuer'", "Issuer"),
    "book": FieldSpec("book", "text", "body->>'book'", "Book"),
    "sector": FieldSpec("sector", "text", "body->>'sector'", "Sector"),
    "desk": FieldSpec("desk", "text", "body->>'desk'", "Desk"),
    "rating": FieldSpec("rating", "text", "body->>'rating'", "Rating"),
    "summary": FieldSpec("summary", "text", "body->>'summary'", "Summary", groupable=False),
    "exposure": FieldSpec("exposure", "number", num_json("exposure"), "Exposure", groupable=False),
    "limit": FieldSpec("limit", "number", num_json("limit"), "Limit", groupable=False),
    "notional": FieldSpec("notional", "number", num_json("notional"), "Notional", groupable=False),
    "pnl": FieldSpec("pnl", "number", num_json("pnl"), "P&L", groupable=False),
    "as_of": FieldSpec("as_of", "date", "as_of", "As of"),
}


NUMERIC_FIELDS = sorted(k for k, v in CATALOG.items() if v.kind == "number")


GROUP_FIELDS = sorted(k for k, v in CATALOG.items() if v.groupable)


ALL_FIELDS = sorted(CATALOG)
