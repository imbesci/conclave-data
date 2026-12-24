-- Each snapshot knows the date the record's next snapshot replaced it, whatever label or kind that next one has.
--
-- A reader only sees the snapshots its labels allow, so it can't tell on its own that a newer one exists. Without this
-- date, a record that moved behind a wall kept showing its last open figure on every later date. With it, a snapshot
-- counts only for the dates it was really the record's state, and the record is left out afterwards, as it already is
-- when the current table is read.

alter table record_history add column if not exists superseded_on date;

comment on column record_history.superseded_on is
  'as_of of the record''s next snapshot, null for the newest. Kept by a trigger; loaders do not set it.';

-- The table owner is not always allowed past row-level security (on RDS it isn't), so lift the "force" for the backfill.
alter table record_history no force row level security;
update record_history h
   set superseded_on = n.next_as_of
  from (select record_id, as_of, lead(as_of) over (partition by record_id order by as_of) as next_as_of
          from record_history) n
 where n.record_id = h.record_id and n.as_of = h.as_of and n.next_as_of is not null;
alter table record_history force row level security;

create or replace function store1_link_history() returns trigger
language plpgsql
set search_path = public, pg_temp
as $$
declare
  changed record;
begin
  -- Two loads adding different dates of one record at once would each miss the other's row, so they take turns.
  perform pg_advisory_xact_lock(hashtext('conclave.store1.record_history'));
  for changed in
    select old.record_id as record_id, old.as_of as as_of where tg_op in ('UPDATE', 'DELETE')
    union
    select new.record_id, new.as_of where tg_op in ('INSERT', 'UPDATE')
  loop
    update record_history h
       set superseded_on = (select min(n.as_of) from record_history n where n.record_id = h.record_id and n.as_of > h.as_of)
     where h.record_id = changed.record_id
       and h.as_of in (
         changed.as_of,
         (select max(p.as_of) from record_history p where p.record_id = changed.record_id and p.as_of < changed.as_of)
       );
  end loop;
  return null;
end;
$$;

-- Runs with the loader's own rights. Its own update names neither column below, so it doesn't start itself again.
drop trigger if exists trg_store1_link_history on record_history;
create trigger trg_store1_link_history
  after insert or delete or update of record_id, as_of on record_history
  for each row execute function store1_link_history();
