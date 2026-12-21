-- Track 1-indexed page numbers on document chunks (populated for PDF documents, null for markdown/plain text).
alter table chunk add column if not exists page int;
