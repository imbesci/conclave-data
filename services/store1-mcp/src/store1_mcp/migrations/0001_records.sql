-- Store 1: the firm's structured warehouse (exposures, positions, deals, memos).
-- Every row carries its ACG tags and the catalog label they intern to. Agents read through conclave_mcp_reader,
-- which is subject to row-level security; ingestion uses conclave_ingest.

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

create table record (
  record_id   text primary key,
  kind        text not null,
  title       text not null,
  body        jsonb not null default '{}',
  acg_all_of  text[] not null default '{}',
  acg_any_of  text[] not null default '{}',
  label_id    int not null,
  updated_at  timestamptz not null default now(),
  tsv         tsvector generated always as (
                to_tsvector('english', title || ' ' || coalesce(body->>'summary', '') || ' ' || coalesce(body->>'issuer', ''))
              ) stored
);
create index record_tsv on record using gin (tsv);
create index record_kind on record (kind);
create index record_label on record (label_id);

alter table record enable row level security;
alter table record force row level security;

-- An empty setting means an empty permitted set: a connection that forgot to set it sees nothing.
create policy labeled_read on record for select to {reader} using (label_id = any (conclave_permitted()));
create policy ingest_all on record for all to {ingest} using (true) with check (true);

grant select on record to {reader};
grant select, insert, update, delete on record to {ingest};
