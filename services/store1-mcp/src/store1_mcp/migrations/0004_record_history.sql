-- Store 1 history: as-of dates on current records and point-in-time historical snapshots.
-- In a production warehouse (Snowflake, BigQuery, Postgres), daily/EOD snapshot tables partitioned by
-- `as_of` or SCD Type-2 (`valid_from`, `valid_to`) tables supply these rows with per-row entitlement labels.
-- Forced RLS applies identically to `record_history`, so historical queries filter labels per row before any
-- point-in-time deduplication, user filter, or aggregation.

alter table record
  add column if not exists as_of date not null default current_date;

create index if not exists record_kind_as_of on record (kind, as_of desc);

create table if not exists record_history (
  record_id   text not null,
  as_of       date not null,
  kind        text not null,
  title       text not null,
  body        jsonb not null default '{}',
  acg_all_of  text[] not null default '{}',
  acg_any_of  text[] not null default '{}',
  label_id    int not null,
  primary key (record_id, as_of)
);

create index if not exists record_history_kind_date on record_history (kind, as_of desc);
create index if not exists record_history_label on record_history (label_id);

alter table record_history enable row level security;
alter table record_history force row level security;

drop policy if exists labeled_read on record_history;
create policy labeled_read on record_history for select to {reader} using (label_id = any (conclave_permitted()));

drop policy if exists ingest_all on record_history;
create policy ingest_all on record_history for all to {ingest} using (true) with check (true);

grant select on record_history to {reader};
grant select, insert, update, delete on record_history to {ingest};
