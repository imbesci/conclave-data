-- Keep trying through a mail outage, never send the same email twice, and tell people when one did not go out.
--
-- sending      claimed by a relay that is handing it to the mail service right now
-- unconfirmed  the relay stopped or lost the connection while sending: it may or may not have gone out, so it is
--              never sent again on its own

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
    check (status in ('queued', 'sending', 'sent', 'failed', 'blocked', 'unconfirmed'));
end $$;

alter table outbox
  add column if not exists claimed_at      timestamptz,
  add column if not exists first_failed_at timestamptz,             -- the first time it could not go out
  add column if not exists verify_attempts int not null default 0,  -- "could not check it with core", apart from attempts to send
  add column if not exists note            text,                    -- plain words for people; error is for operators
  add column if not exists reported_at     timestamptz,             -- core knows that it did not go out
  add column if not exists report_attempts int not null default 0,
  add column if not exists report_next_at  timestamptz;

-- What ended before this existed is old news: don't announce it now.
update outbox set reported_at = now() where status in ('failed', 'blocked');

create index if not exists outbox_open on outbox (status, created_at) where status <> 'sent';
