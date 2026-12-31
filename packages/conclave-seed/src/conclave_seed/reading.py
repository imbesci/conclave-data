from __future__ import annotations

import json
from pathlib import Path


def _front_matter(text: str) -> tuple[dict, str]:
    _, head, body = text.split("---", 2)
    meta = {}
    for line in head.strip().splitlines():
        key, _, value = line.partition(":")
        value = value.strip()
        meta[key.strip()] = json.loads(value) if value.startswith("{") else value
    return meta, body.strip()


def _extract_pdf_pages(path: Path) -> list[tuple[int, str]]:
    """Extract 1-indexed ``(page_number, text)`` pairs from a PDF file."""
    from pypdf import PdfReader

    reader = PdfReader(str(path))
    pages: list[tuple[int, str]] = []
    for idx, page in enumerate(reader.pages, start=1):
        text = (page.extract_text() or "").strip()
        if text:
            pages.append((idx, text))
    return pages
