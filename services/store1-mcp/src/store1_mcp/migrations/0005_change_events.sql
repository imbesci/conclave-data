-- Metadata-only change log for monitors: records ids, kind and label_id when warehouse rows arrive or change.
-- Holds no titles, bodies or figures; monitors re-read records through normal RLS when they run a check.

create table if not exists record_change_log (
  seq        bigserial primary key,
  record_id  text not null,
  kind       text not null,
  label_id   int not null,
  op         text not null check (op in ('added', 'changed')),
  changed_at timestamptz not null default now()
);
create index if not exists record_change_log_changed_at_idx on record_change_log (changed_at);

create table if not exists record_change_cursor (
  consumer   text primary key,
  last_seq   bigint not null default 0,
  updated_at timestamptz not null default now()
);

create or replace function store1_log_record_change() returns trigger
language plpgsql
security definer
set search_path = public, pg_temp
as $$
begin
  if current_setting('conclave.suppress_change_log', true) = '1' then
    return new;
  end if;
  if tg_op = 'INSERT' then
    insert into record_change_log (record_id, kind, label_id, op)
    values (new.record_id, new.kind, new.label_id, 'added');
  elsif (old.kind, old.title, old.body, old.label_id) is distinct from (new.kind, new.title, new.body, new.label_id) then
    insert into record_change_log (record_id, kind, label_id, op)
    values (new.record_id, new.kind, new.label_id, 'changed');
  end if;
  return new;
end;
$$;

drop trigger if exists trg_store1_record_change on record;
create trigger trg_store1_record_change
  after insert or update on record
  for each row execute function store1_log_record_change();

grant select on record_change_log to {reader};
grant select, insert, update on record_change_cursor to {reader};
