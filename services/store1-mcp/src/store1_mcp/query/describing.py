from __future__ import annotations

import hashlib
import json

from store1_mcp.query.fields import CATALOG
from store1_mcp.query.specs import FilterSpec, QuerySpec


def _missing_words(missing: dict[str, int], records: int) -> str:
    parts = [
        f"{n} of {records} matching {'record' if records == 1 else 'records'} {'has' if n == 1 else 'have'} "
        f"no usable {CATALOG[f].label if f == 'pnl' else CATALOG[f].label.lower()} figure"
        for f, n in missing.items()
    ]
    return f" Not in the figures: {'; '.join(parts)}."


def plain_description(spec: QuerySpec) -> tuple[str, str]:
    """Return ``(title, plain_query)`` describing the query in plain analyst English."""
    kind_plural = {
        "exposure": "Exposures",
        "position": "Positions",
        "deal": "Deals",
        "memo": "Memos",
        "note": "Notes",
    }[spec.kind]
    m_words = []
    for m in spec.measures:
        if m.op == "count":
            m_words.append(f"count of {CATALOG[m.field].label.lower()}" if m.field else "record count")
        elif m.op == "count_distinct":
            m_words.append(f"distinct {CATALOG[m.field].label.lower()}")
        elif m.op == "weighted_avg":
            m_words.append(
                f"{CATALOG[m.weight_field].label.lower()}-weighted average {CATALOG[m.field].label.lower()}"
            )
        else:
            op_lbl = {
                "sum": "total",
                "avg": "average",
                "min": "minimum",
                "max": "maximum",
                "median": "median",
            }[m.op]
            m_words.append(f"{op_lbl} {CATALOG[m.field].label.lower()}")
    for r in spec.ratios:
        m_words.append(f"ratio {r.name.replace('_', ' ')} ({r.numerator} / {r.denominator})")
    for s_m in spec.share_of_total:
        m_words.append(f"share of {s_m.replace('_', ' ')}")

    title_parts = [kind_plural]
    if spec.group_by:
        title_parts.append("by " + ", ".join(CATALOG[g].label.lower() for g in spec.group_by))
    if spec.series_by:
        title_parts.append(f"over time ({spec.series_by})")
    elif spec.compare_to:
        title_parts.append(f"vs {spec.compare_to}")
    elif spec.as_of:
        title_parts.append(f"as of {spec.as_of}")
    title = " ".join(title_parts)

    parts = [kind_plural]
    if spec.as_of:
        parts.append(f"as of {spec.as_of}")
    if spec.compare_to:
        parts.append(f"compared against {spec.compare_to}")
    if spec.series_by:
        span = ""
        if spec.start_date and spec.end_date:
            span = f" from {spec.start_date} to {spec.end_date}"
        elif spec.start_date:
            span = f" from {spec.start_date}"
        elif spec.end_date:
            span = f" through {spec.end_date}"
        parts.append(f"by {spec.series_by}{span}")
    if spec.filters:
        f_txt = ", ".join(_filter_words(f) for f in spec.filters)
        parts.append(f"where {f_txt}")
    if spec.group_by:
        parts.append("grouped by " + ", ".join(CATALOG[g].label.lower() for g in spec.group_by))
    parts.append("showing " + ", ".join(m_words))
    if spec.having:
        h_txt = ", ".join(f"{h.measure} {h.op} {h.value}" for h in spec.having)
        parts.append(f"filtered on totals where {h_txt}")
    if spec.sort_by:
        s_txt = ", ".join(f"{s.field} ({s.direction})" for s in spec.sort_by)
        parts.append(f"sorted by {s_txt}")
    parts.append(f"(limit {spec.limit})")
    return title, " ".join(parts) + "."


def _filter_words(f: FilterSpec) -> str:
    lbl = CATALOG[f.field].label.lower()
    if f.op == "is_empty":
        return f"{lbl} is empty" if f.value else f"{lbl} is present"
    if f.op == "between":
        return f"{lbl} between {f.value[0]} and {f.value[1]}"
    if f.op in ("in", "not_in"):
        verb = "in" if f.op == "in" else "not in"
        return f"{lbl} {verb} ({', '.join(str(v) for v in f.value)})"
    verb = {"eq": "=", "neq": "!=", "gt": ">", "gte": ">=", "lt": "<", "lte": "<=", "contains": "contains"}[
        f.op
    ]
    return f"{lbl} {verb} {f.value}"


def output_columns(spec: QuerySpec) -> list[dict[str, str]]:
    """Key and label of each column, and ``unit`` where the number alone could be misread.

    "fraction": 0.95 is 95%. "percent": 95 is. "ratio": one total over another, which may be a share, a price or a multiple.
    """
    ratio_units = {1.0: {"unit": "ratio"}, 100.0: {"unit": "percent"}}
    cols: list[dict[str, str]] = []
    if spec.series_by:
        cols.append({"key": "period", "label": spec.series_by.capitalize()})
    for g in spec.group_by:
        cols.append({"key": g, "label": CATALOG[g].label})
    for name, unit in [(m.name, {}) for m in spec.measures] + [
        (r.name, ratio_units.get(r.multiply_by, {})) for r in spec.ratios
    ]:
        lbl = name.replace("_", " ").capitalize()
        cols.append({"key": name, "label": lbl, **unit})
        if spec.compare_to:
            cols.append({"key": f"{name}_prior", "label": f"{lbl} (prior)", **unit})
            cols.append({"key": f"{name}_change", "label": f"{lbl} change", **unit})
            cols.append({"key": f"{name}_pct_change", "label": f"{lbl} % change", "unit": "fraction"})
    for s_m in spec.share_of_total:
        cols.append(
            {
                "key": f"{s_m}_share",
                "label": f"{s_m.replace('_', ' ').capitalize()} share",
                "unit": "fraction",
            }
        )
    cols.append({"key": "row_count", "label": "Records"})
    return cols


def query_ref(spec: QuerySpec) -> str:
    canonical = json.dumps(
        spec.model_dump(mode="json", exclude_none=True), sort_keys=True, separators=(",", ":")
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:12]
    return f"query:{spec.kind}:{digest}"
