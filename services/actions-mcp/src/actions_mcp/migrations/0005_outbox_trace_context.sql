-- 0005_outbox_trace_context.sql:
-- Persist W3C Trace Context on outbox rows so actions-relay restores the originating trace when starting
-- Temporal AttendEmail workflows and sending emails.
alter table outbox
  add column if not exists trace_id text,
  add column if not exists traceparent text;

create index if not exists outbox_trace_id_idx on outbox (trace_id) where trace_id is not null;
