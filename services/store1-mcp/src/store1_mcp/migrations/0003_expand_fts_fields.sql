-- Expand store1 full-text search index to cover financial metadata fields
-- (sector, rating, book, desk, currency, client) in addition to title, summary, and issuer.

drop index if exists record_tsv;
alter table record drop column if exists tsv;
alter table record add column tsv tsvector generated always as (
  to_tsvector(
    'english',
    title
    || ' ' || coalesce(body->>'summary', '')
    || ' ' || coalesce(body->>'issuer', '')
    || ' ' || coalesce(body->>'sector', '')
    || ' ' || coalesce(body->>'rating', '')
    || ' ' || coalesce(body->>'book', '')
    || ' ' || coalesce(body->>'desk', '')
    || ' ' || coalesce(body->>'currency', '')
    || ' ' || coalesce(body->>'client', '')
  )
) stored;
create index record_tsv on record using gin (tsv);
