from __future__ import annotations

import re
from typing import Any

from pydantic import ValidationError

from store1_mcp.query.errors import QueryError
from store1_mcp.query.fields import ALL_FIELDS, CATALOG, GROUP_FIELDS, NUMERIC_FIELDS
from store1_mcp.query.limits import ALLOWED_KINDS
from store1_mcp.query.specs import QuerySpec
from store1_mcp.query.where_sql import _compile_filter, _parse_date, _parse_number

_IDENT_RE = re.compile(r"^[a-z][a-z0-9_]{0,39}$")


def _reject_nul(value: Any, depth: int = 0) -> None:
    if depth > 24:
        raise QueryError("query is nested too deeply")
    if isinstance(value, str):
        if "\x00" in value:
            raise QueryError("query contains disallowed NUL bytes")
    elif isinstance(value, dict):
        for k, v in value.items():
            _reject_nul(k, depth + 1)
            _reject_nul(v, depth + 1)
    elif isinstance(value, list):
        for item in value:
            _reject_nul(item, depth + 1)


def _check_measures_and_filters(spec, seen_groups: set[str]) -> None:
    reserved = set(seen_groups) | {"period", "row_count", "label_ids"}
    measure_names: set[str] = set()
    for m in spec.measures:
        if not _IDENT_RE.fullmatch(m.name) or m.name in reserved or m.name in measure_names:
            raise QueryError(f"invalid or duplicate measure name {m.name!r}")
        measure_names.add(m.name)
        if m.op == "count":
            if m.field is not None and m.field not in CATALOG:
                raise QueryError(f"measure {m.name}: unknown field {m.field!r}")
        elif m.op == "count_distinct":
            if not m.field or m.field not in CATALOG:
                raise QueryError(f"measure {m.name}: count_distinct requires a field from {ALL_FIELDS}")
        elif m.op == "weighted_avg":
            f_spec = CATALOG.get(m.field or "")
            w_spec = CATALOG.get(m.weight_field or "")
            if not f_spec or f_spec.kind != "number":
                raise QueryError(
                    f"measure {m.name}: weighted_avg requires numeric field from {NUMERIC_FIELDS}"
                )
            if not w_spec or w_spec.kind != "number":
                raise QueryError(
                    f"measure {m.name}: weighted_avg requires numeric weight_field from {NUMERIC_FIELDS}"
                )
        else:
            f_spec = CATALOG.get(m.field or "")
            if not f_spec or f_spec.kind != "number":
                raise QueryError(f"measure {m.name}: {m.op} requires numeric field from {NUMERIC_FIELDS}")

    ratio_names: set[str] = set()
    for r in spec.ratios:
        if (
            not _IDENT_RE.fullmatch(r.name)
            or r.name in reserved
            or r.name in measure_names
            or r.name in ratio_names
        ):
            raise QueryError(f"invalid or duplicate ratio name {r.name!r}")
        if r.numerator not in measure_names:
            raise QueryError(f"ratio {r.name}: unknown numerator measure {r.numerator!r}")
        if r.denominator not in measure_names:
            raise QueryError(f"ratio {r.name}: unknown denominator measure {r.denominator!r}")
        ratio_names.add(r.name)

    share_names: set[str] = set()
    for s_m in spec.share_of_total:
        if s_m not in measure_names:
            raise QueryError(f"share_of_total: unknown measure {s_m!r}")
        col = f"{s_m}_share"
        if col in share_names or col in measure_names or col in ratio_names or col in reserved:
            raise QueryError(f"share_of_total: duplicate or colliding column {col!r}")
        share_names.add(col)

    computed_cols = measure_names | ratio_names | share_names
    compare_cols: set[str] = set()
    if spec.compare_to:
        existing_cols = reserved | computed_cols
        for base in measure_names | ratio_names:
            for suffix in ("_prior", "_change", "_pct_change"):
                gen = f"{base}{suffix}"
                if gen in existing_cols or gen in compare_cols:
                    raise QueryError(f"compare_to: column name collision on {gen!r}")
                compare_cols.add(gen)
    having_cols = computed_cols | compare_cols
    for h in spec.having:
        if h.measure not in having_cols:
            raise QueryError(
                f"having: unknown measure/ratio/share {h.measure!r}; available: {sorted(having_cols)}"
            )
        if h.op == "between":
            if not isinstance(h.value, list) or len(h.value) != 2:
                raise QueryError(f"having {h.measure}: between requires [low, high]")
            lo, hi = _parse_number(h.value[0], "having low"), _parse_number(h.value[1], "having high")
            if lo > hi:
                raise QueryError(f"having {h.measure}: low must be <= high")
        else:
            _parse_number(h.value, f"having {h.measure}")

    valid_sort = set(seen_groups) | computed_cols | compare_cols | ({"period"} if spec.series_by else set())
    for s in spec.sort_by:
        if s.field not in valid_sort:
            raise QueryError(f"sort_by: unknown field {s.field!r}; available: {sorted(valid_sort)}")


def parse_spec(raw: dict[str, Any]) -> QuerySpec:
    _reject_nul(raw)
    try:
        spec = QuerySpec.model_validate(raw)
    except ValidationError as exc:
        first = exc.errors()[0]
        loc = ".".join(str(p) for p in first["loc"])
        raise QueryError(f"{loc}: {first['msg']}" if loc else first["msg"]) from None

    if spec.kind not in ALLOWED_KINDS:
        raise QueryError(f"unsupported kind {spec.kind!r}; choose from {sorted(ALLOWED_KINDS)}")
    if spec.series_by and spec.compare_to:
        raise QueryError("series_by and compare_to cannot be combined in one query")
    if spec.series_by and spec.as_of:
        raise QueryError("use start_date/end_date with series_by instead of as_of")
    if spec.as_of:
        _parse_date(spec.as_of, "as_of")
    if spec.compare_to:
        _parse_date(spec.compare_to, "compare_to")
    if spec.start_date:
        _parse_date(spec.start_date, "start_date")
    if spec.end_date:
        _parse_date(spec.end_date, "end_date")
    if (
        spec.start_date
        and spec.end_date
        and _parse_date(spec.start_date, "start_date") > _parse_date(spec.end_date, "end_date")
    ):
        raise QueryError("start_date must be on or before end_date")

    seen_groups: set[str] = set()
    for g in spec.group_by:
        fs = CATALOG.get(g)
        if not fs or not fs.groupable:
            raise QueryError(f"unsupported group_by field {g!r}; choose from {GROUP_FIELDS}")
        if g in seen_groups:
            raise QueryError(f"duplicate group_by field {g!r}")
        seen_groups.add(g)

    _check_measures_and_filters(spec, seen_groups)

    for idx, flt in enumerate(spec.filters):
        _compile_filter(flt, {}, f"f{idx}")

    return spec
