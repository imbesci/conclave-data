-- Commit-ordered change reading for store1 (matching core's events.py) and persistent CRM change cursor.
-- Existing rows in record_change_log get txid = 0 while existing cursors get last_txid = 0, so rows already
-- logged before this upgrade are drained in seq order after last_seq with nothing skipped and nothing sent twice.

alter table record_change_log
  add column if not exists txid xid8 not null default '0'::xid8;
alter table record_change_log
  alter column txid set default pg_current_xact_id();
create index if not exists record_change_log_order_idx on record_change_log (txid, seq);

alter table record_change_cursor
  add column if not exists last_txid xid8 not null default '0'::xid8;

create table if not exists crm_change_cursor (
  consumer    text primary key,
  seen        jsonb not null default '{}'::jsonb,
  initialized boolean not null default false,
  updated_at  timestamptz not null default now()
);
grant select, insert, update on crm_change_cursor to {reader};

-- Rows every consumer has passed are kept for two weeks, then removed in small batches. The service may only call this.
create or replace function store1_prune_change_log() returns int
language sql
security definer
set search_path = public, pg_temp
as $$
  with gone as (
    delete from record_change_log where seq in (
      select seq from record_change_log
      where changed_at < now() - interval '14 days'
        and (txid, seq) <= (select last_txid, last_seq from record_change_cursor order by last_txid, last_seq limit 1)
      order by changed_at limit 5000
    )
    returning 1
  )
  select count(*)::int from gone;
$$;
revoke all on function store1_prune_change_log() from public;
grant execute on function store1_prune_change_log() to {reader};
