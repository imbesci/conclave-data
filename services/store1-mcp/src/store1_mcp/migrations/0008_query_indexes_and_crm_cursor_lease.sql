-- Composite indexes for RLS + kind + point-in-time query paths, and short-lived lease + version columns on
-- crm_change_cursor so CRM change polling never holds a DB transaction across external HTTP calls.
-- Note: store1_link_history() intentionally retains the single global advisory xact lock from
-- 0007_history_superseded_on.sql to avoid per-row lock-table exhaustion (>6,400 rows) and 40P01 deadlocks.

create index if not exists record_kind_label
  on record (kind, label_id);

create index if not exists record_history_kind_label_as_of
  on record_history (kind, label_id, as_of desc);

create index if not exists record_history_kind_as_of_superseded
  on record_history (kind, as_of, superseded_on);

alter table crm_change_cursor
  add column if not exists lease_owner text,
  add column if not exists lease_until timestamptz,
  add column if not exists cursor_version bigint not null default 0;
