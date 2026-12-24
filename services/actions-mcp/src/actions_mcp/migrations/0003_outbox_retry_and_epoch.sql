-- Track epoch, retry attempts, backoff window, and send-time policy blocks on outbox rows.

alter table outbox add column if not exists epoch int;
alter table outbox add column if not exists attempts int not null default 0;
alter table outbox add column if not exists next_attempt_at timestamptz;

do $$
declare
  cname text;
begin
  select conname into cname
  from pg_constraint
  where conrelid = 'outbox'::regclass and contype = 'c' and pg_get_constraintdef(oid) like '%status%';
  if cname is not null then
    execute format('alter table outbox drop constraint %I', cname);
  end if;
  alter table outbox add constraint outbox_status_check
    check (status in ('queued', 'sent', 'failed', 'blocked'));
end $$;
