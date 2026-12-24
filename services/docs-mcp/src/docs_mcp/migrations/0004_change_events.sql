-- Metadata-only change log for monitors: records doc_id and label_id when documents or chunks arrive or change.
-- Holds no document text or titles; monitors open the document under their own space permissions when they check.

create table if not exists document_change_log (
  seq        bigserial primary key,
  doc_id     text not null,
  label_id   int not null,
  kind       text not null check (kind in ('document.added', 'document.changed')),
  changed_at timestamptz not null default now()
);
create index if not exists document_change_log_changed_at_idx on document_change_log (changed_at);

create table if not exists document_change_cursor (
  consumer   text primary key,
  last_seq   bigint not null default 0,
  updated_at timestamptz not null default now()
);

create or replace function docs_log_document_change() returns trigger
language plpgsql
security definer
set search_path = public, pg_temp
as $$
begin
  if current_setting('conclave.suppress_change_log', true) = '1' then
    return new;
  end if;
  if tg_op = 'INSERT' then
    insert into document_change_log (doc_id, label_id, kind)
    values (new.doc_id, new.label_id, 'document.added');
  elsif (old.title, old.source, old.uri, old.label_id) is distinct from (new.title, new.source, new.uri, new.label_id) then
    insert into document_change_log (doc_id, label_id, kind)
    values (new.doc_id, new.label_id, 'document.changed');
  end if;
  return new;
end;
$$;

create or replace function docs_log_chunk_change() returns trigger
language plpgsql
security definer
set search_path = public, pg_temp
as $$
declare
  rec record;
begin
  if current_setting('conclave.suppress_change_log', true) = '1' then
    return coalesce(new, old);
  end if;
  rec := coalesce(new, old);
  if tg_op = 'UPDATE' and (old.page, old.text, old.label_id) is not distinct from (new.page, new.text, new.label_id) then
    return new;
  end if;
  insert into document_change_log (doc_id, label_id, kind)
  values (rec.doc_id, rec.label_id, 'document.changed');
  return rec;
end;
$$;

drop trigger if exists trg_docs_document_change on document;
create trigger trg_docs_document_change
  after insert or update on document
  for each row execute function docs_log_document_change();

drop trigger if exists trg_docs_chunk_change on chunk;
create trigger trg_docs_chunk_change
  after insert or update or delete on chunk
  for each row execute function docs_log_chunk_change();

grant select on document_change_log to {reader};
grant select, insert, update on document_change_cursor to {reader};
