-- Outbound actions wait here until the relay sends them. One row per approved call: the approval id is the
-- idempotency key, so a retried tool call never sends twice.

create table outbox (
  outbox_id     text primary key,
  approval_id   text not null unique,
  task_id       text not null,
  space_id      text not null,
  requested_by  text not null,
  kind          text not null,
  payload       jsonb not null,
  label_ids     int[] not null,
  status        text not null default 'queued' check (status in ('queued', 'sent', 'failed')),
  created_at    timestamptz not null default now(),
  sent_at       timestamptz,
  error         text
);
create index outbox_queued on outbox (created_at) where status = 'queued';

do $$ begin
  if not exists (select 1 from pg_roles where rolname = 'conclave_actions_writer') then
    create role conclave_actions_writer login nobypassrls;
  end if;
end $$;
grant select, insert, update on outbox to conclave_actions_writer;
