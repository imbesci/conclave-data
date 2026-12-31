"""Parameterised analytical query engine for Store 1 (the structured warehouse).

Supports typed filters, multiple measures (sum, avg, weighted_avg, min, max, count, count_distinct, median),
ratios of aggregated totals, share of total, HAVING conditions, sorting, row limits, statement timeout,
point-in-time `as_of`, period-end time series (`day`, `month`, `quarter`), and period-over-period comparisons
(`compare_to`).

Security & governance invariants:
* Every column, table, operator, and aggregate function comes strictly from static catalog allow-lists;
  user-supplied values are always passed as psycopg query parameters.
* Row-level label filtering (`label_id = ANY(permitted)`, reinforced by Postgres forced RLS on both `record`
  and `record_history`) is applied FIRST on every row before point-in-time deduplication, user filters,
  grouping, ratios, share-of-total, HAVING, or LIMIT.
* Contributing label IDs are unioned across EVERY visible row that entered the aggregation (before HAVING
  and LIMIT, and across both dates for `compare_to`), so rankings, shares, ratios, and empty HAVING results
  never drop taint.
* A snapshot counts only for the dates it was the record's state. `record_history.superseded_on` holds the date of the
  record's next snapshot whatever its label, so a record that moved behind a wall drops out from that date, exactly
  as it does when the current table is read, and an older open figure never stands in for a newer hidden one.
* Records without a usable number in a measured field are counted and named in the answer, never dropped in silence.
* Hidden rows never enter the query, cannot trigger type casts or divide-by-zero errors, and cannot be
  inferred by comparing filtered totals.

Production history note:
  In a real institutional warehouse (Snowflake, BigQuery, Postgres), historical queries read EOD snapshot
  tables partitioned by `as_of` or SCD Type-2 (`valid_from`, `valid_to`) tables carrying each snapshot's
  entitlement label, with live label checks applied at query time.
"""

from __future__ import annotations

ALLOWED_KINDS = frozenset({"exposure", "position", "deal", "memo", "note"})


FILTER_OPS = ("eq", "neq", "in", "not_in", "between", "gt", "gte", "lt", "lte", "contains", "is_empty")


MEASURE_OPS = ("sum", "avg", "weighted_avg", "min", "max", "count", "count_distinct", "median")


HAVING_OPS = ("eq", "neq", "gt", "gte", "lt", "lte", "between")


SERIES_GRAINS = ("day", "month", "quarter")


MAX_FILTERS = 20


MAX_GROUPS = 4


MAX_MEASURES = 12


MAX_RATIOS = 8


MAX_SHARES = 6


MAX_HAVING = 10


MAX_SORTS = 4


MAX_IN_VALUES = 50


MAX_LIMIT = 200


STATEMENT_TIMEOUT_MS = 5_000
