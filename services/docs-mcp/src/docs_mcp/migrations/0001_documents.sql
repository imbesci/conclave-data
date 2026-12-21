-- Store 2: research and credit documents, chunked and embedded (256 dimensions) for semantic search.
-- Chunks inherit their document's label, and both tables are filtered by row-level security.

create extension if not exists vector;

do $$ begin
  if not exists (select 1 from pg_roles where rolname = '{reader}') then
    create role {reader} login nobypassrls;
  end if;
  if not exists (select 1 from pg_roles where rolname = '{ingest}') then
    create role {ingest} login nobypassrls;
  end if;
end $$;

create or replace function conclave_permitted() returns int[]
language sql stable as $$
  select coalesce(nullif(current_setting('app.permitted_labels', true), '')::int[], '{}'::int[])
$$;

create table document (
  doc_id      text primary key,
  title       text not null,
  source      text not null,
  uri         text,
  acg_all_of  text[] not null default '{}',
  acg_any_of  text[] not null default '{}',
  label_id    int not null,
  created_at  timestamptz not null default now()
);

create table chunk (
  chunk_id   text primary key,
  doc_id     text not null references document on delete cascade,
  ord        int not null,
  text       text not null,
  embedding  vector(256) not null,
  label_id   int not null
);
create index chunk_doc on chunk (doc_id, ord);
create index chunk_label on chunk (label_id);
create index chunk_embedding on chunk using hnsw (embedding vector_cosine_ops);

alter table document enable row level security;
alter table document force row level security;
alter table chunk enable row level security;
alter table chunk force row level security;

create policy labeled_read on document for select to {reader} using (label_id = any (conclave_permitted()));
create policy labeled_read on chunk for select to {reader} using (label_id = any (conclave_permitted()));
create policy ingest_all on document for all to {ingest} using (true) with check (true);
create policy ingest_all on chunk for all to {ingest} using (true) with check (true);

grant select on document, chunk to {reader};
grant select, insert, update, delete on document, chunk to {ingest};
