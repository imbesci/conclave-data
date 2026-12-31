from __future__ import annotations

from collections import defaultdict
from typing import Any


def _render_export_markdown(
    docs: list[dict[str, Any]], chunks: list[dict[str, Any]]
) -> tuple[bytes, list[int]]:
    """Group ordered chunks by doc_id in O(C + D) and render one combined markdown artifact + sorted label IDs."""
    chunks_by_doc: dict[str, list[str]] = defaultdict(list)
    chunk_labels: set[int] = set()
    for c in chunks:
        chunks_by_doc[c["doc_id"]].append(c["text"])
        chunk_labels.add(int(c["label_id"]))
    parts = [
        f"# {d['title']}\n\n<!-- {d['doc_id']} -->\n\n{'\n\n'.join(chunks_by_doc[d['doc_id']])}\n"
        for d in docs
    ]
    label_ids = sorted({int(d["label_id"]) for d in docs} | chunk_labels)
    return "\n".join(parts).encode(), label_ids
