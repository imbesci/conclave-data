-- Commit-ordered change reading for docs (matching core's events.py).
-- Existing rows in document_change_log get txid = 0 while existing cursors get last_txid = 0, so rows already
-- logged before this upgrade are drained in seq order after last_seq with nothing skipped and nothing sent twice.

alter table document_change_log
  add column if not exists txid xid8 not null default '0'::xid8;
alter table document_change_log
  alter column txid set default pg_current_xact_id();
create index if not exists document_change_log_order_idx on document_change_log (txid, seq);

alter table document_change_cursor
  add column if not exists last_txid xid8 not null default '0'::xid8;
