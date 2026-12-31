from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

from store1_mcp.query.limits import (
    MAX_FILTERS,
    MAX_GROUPS,
    MAX_HAVING,
    MAX_LIMIT,
    MAX_MEASURES,
    MAX_RATIOS,
    MAX_SHARES,
    MAX_SORTS,
)


class FilterSpec(BaseModel):
    field: str
    op: Literal["eq", "neq", "in", "not_in", "between", "gt", "gte", "lt", "lte", "contains", "is_empty"]
    value: Any = None


class MeasureSpec(BaseModel):
    name: str = Field(min_length=1, max_length=40)
    op: Literal["sum", "avg", "weighted_avg", "min", "max", "count", "count_distinct", "median"]
    field: str | None = None
    weight_field: str | None = None


class RatioSpec(BaseModel):
    name: str = Field(min_length=1, max_length=40)
    numerator: str = Field(min_length=1, max_length=40)
    denominator: str = Field(min_length=1, max_length=40)
    multiply_by: float = Field(default=1.0, gt=0, le=1_000_000)


class HavingSpec(BaseModel):
    measure: str = Field(min_length=1, max_length=48)
    op: Literal["eq", "neq", "gt", "gte", "lt", "lte", "between"]
    value: Any


class SortSpec(BaseModel):
    field: str = Field(min_length=1, max_length=48)
    direction: Literal["asc", "desc"] = "desc"


class QuerySpec(BaseModel):
    kind: str
    filters: list[FilterSpec] = Field(default_factory=list, max_length=MAX_FILTERS)
    group_by: list[str] = Field(default_factory=list, max_length=MAX_GROUPS)
    measures: list[MeasureSpec] = Field(min_length=1, max_length=MAX_MEASURES)
    ratios: list[RatioSpec] = Field(default_factory=list, max_length=MAX_RATIOS)
    share_of_total: list[str] = Field(default_factory=list, max_length=MAX_SHARES)
    having: list[HavingSpec] = Field(default_factory=list, max_length=MAX_HAVING)
    sort_by: list[SortSpec] = Field(default_factory=list, max_length=MAX_SORTS)
    limit: int = Field(default=50, ge=1, le=MAX_LIMIT)
    as_of: str | None = None
    series_by: Literal["day", "month", "quarter"] | None = None
    start_date: str | None = None
    end_date: str | None = None
    compare_to: str | None = None
