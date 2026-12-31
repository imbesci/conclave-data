from __future__ import annotations

import datetime as dt
import math
from typing import Any

from store1_mcp.query.errors import QueryError
from store1_mcp.query.fields import ALL_FIELDS, CATALOG, FieldSpec
from store1_mcp.query.limits import MAX_IN_VALUES
from store1_mcp.query.specs import FilterSpec


def _parse_date(raw: Any, label: str) -> dt.date:
    if not isinstance(raw, str):
        raise QueryError(f"{label} must be an ISO date like '2026-12-31'")
    try:
        return dt.date.fromisoformat(raw.strip())
    except ValueError:
        raise QueryError(f"{label} must be an ISO date like '2026-12-31', not {raw!r}") from None


def _parse_number(raw: Any, label: str) -> float:
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise QueryError(f"{label} must be a number")
    try:
        val = float(raw)
    except OverflowError:
        raise QueryError(f"{label} is too large") from None
    if not math.isfinite(val):
        raise QueryError(f"{label} must be a finite number")
    return val


def _parse_text(raw: Any, label: str) -> str:
    if not isinstance(raw, str):
        raise QueryError(f"{label} must be text")
    if len(raw) > 200:
        raise QueryError(f"{label} is longer than 200 characters")
    return raw


def _parse_typed(spec: FieldSpec, raw: Any, label: str) -> Any:
    if spec.kind == "number":
        return _parse_number(raw, label)
    if spec.kind == "date":
        return _parse_date(raw, label)
    return _parse_text(raw, label)


def _escape_like(text: str) -> str:
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _compile_filter(flt: FilterSpec, params: dict[str, Any], prefix: str) -> str:
    fs = CATALOG.get(flt.field)
    if not fs:
        raise QueryError(f"filter field {flt.field!r} is not supported; choose from {ALL_FIELDS}")
    expr = fs.sql_expr
    op = flt.op

    if op == "is_empty":
        if not isinstance(flt.value, bool):
            raise QueryError(f"filter {flt.field} is_empty requires true or false")
        if fs.kind == "text":
            return (
                f"({expr} is null or {expr} = '')" if flt.value else f"({expr} is not null and {expr} <> '')"
            )
        return f"({expr} is null)" if flt.value else f"({expr} is not null)"

    if op == "contains":
        if fs.kind != "text":
            raise QueryError(f"filter {flt.field}: contains is only valid on text fields")
        needle = _parse_text(flt.value, f"filter {flt.field}")
        k = f"{prefix}_like"
        params[k] = f"%{_escape_like(needle)}%"
        return f"({expr} ilike %({k})s escape '\\')"

    if op in ("in", "not_in"):
        if not isinstance(flt.value, list) or not (1 <= len(flt.value) <= MAX_IN_VALUES):
            raise QueryError(f"filter {flt.field} {op} requires a list of 1..{MAX_IN_VALUES} values")
        vals = [_parse_typed(fs, v, f"filter {flt.field}") for v in flt.value]
        k = f"{prefix}_in"
        params[k] = vals
        cast = {"number": "numeric[]", "date": "date[]", "text": "text[]"}[fs.kind]
        if op == "in":
            return f"({expr} = any(%({k})s::{cast}))"
        return f"({expr} is null or not ({expr} = any(%({k})s::{cast})))"

    if op == "between":
        if fs.kind not in ("number", "date"):
            raise QueryError(f"filter {flt.field}: between is only valid on number or date fields")
        if not isinstance(flt.value, list) or len(flt.value) != 2:
            raise QueryError(f"filter {flt.field} between requires [low, high]")
        lo = _parse_typed(fs, flt.value[0], f"filter {flt.field} low")
        hi = _parse_typed(fs, flt.value[1], f"filter {flt.field} high")
        if lo > hi:
            raise QueryError(f"filter {flt.field} between: low must be <= high")
        k1, k2 = f"{prefix}_lo", f"{prefix}_hi"
        params[k1], params[k2] = lo, hi
        return f"({expr} >= %({k1})s and {expr} <= %({k2})s)"

    if op in ("gt", "gte", "lt", "lte"):
        if fs.kind not in ("number", "date"):
            raise QueryError(f"filter {flt.field}: {op} is only valid on number or date fields")
        sym = {"gt": ">", "gte": ">=", "lt": "<", "lte": "<="}[op]
        k = f"{prefix}_v"
        params[k] = _parse_typed(fs, flt.value, f"filter {flt.field}")
        return f"({expr} {sym} %({k})s)"

    k = f"{prefix}_v"
    params[k] = _parse_typed(fs, flt.value, f"filter {flt.field}")
    if op == "eq":
        return f"({expr} = %({k})s)"
    return f"({expr} is distinct from %({k})s)"
