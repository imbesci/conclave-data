-- Speed up RLS label_id filtering and document/chunk joins on document.label_id.

create index if not exists document_label on document (label_id);
