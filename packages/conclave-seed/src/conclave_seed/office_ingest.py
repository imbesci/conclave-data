"""Extend-HQ Office document extractors for Conclave `docs-mcp` ingestion.

Parses Word (`.docx`, `.doc`, `.odt`), PowerPoint (`.pptx`, `.ppt`, `.odp`), and Excel
(`.xlsx`, `.xlsm`, `.xlsb`, `.xls`) into section/slide/sheet-grounded `(page_num, text)` chunks
using Extend-HQ's Rust-backed native wheels (`extend_pages`, `extend_slides`, `duke_sheets`).

Security & fidelity defaults:
- Excludes deleted revision text and reviewer margin comments from Word indexing by default so
  deleted draft material is not surfaced as current document text.
- Skips hidden Excel worksheets (`visibility != "visible"`) and hidden rows (`is_row_hidden`).
- Returns `page=None` for reflowable Word documents rather than fabricating page numbers,
  1-indexed slide numbers for PowerPoint, and 1-indexed visible sheet numbers for Excel.
"""

from __future__ import annotations

from pathlib import Path

import duke_sheets
import extend_pages
import extend_slides

WORD_EXTENSIONS = (".docx", ".doc", ".odt", ".fodt")
PPT_EXTENSIONS = (".pptx", ".ppt", ".odp", ".odg")
EXCEL_EXTENSIONS = (".xlsx", ".xlsm", ".xlsb", ".xls")
OFFICE_EXTENSIONS = WORD_EXTENSIONS + PPT_EXTENSIONS + EXCEL_EXTENSIONS


def extract_word_sections(
    data: bytes,
    *,
    include_comments: bool = False,
) -> list[tuple[int | None, str]]:
    """Extract current-text paragraphs and tables from Word via Extend-HQ `extend_pages`."""
    bundle = extend_pages.parse_bundle(data, {"includeRevisions": False})
    blocks = bundle.get("blocks") or []
    parts: list[str] = []
    for blk in blocks:
        text = str(blk.get("content") or "").strip()
        if not text:
            continue
        if blk.get("type") == "heading":
            parts.append(f"## {text}")
        else:
            parts.append(text)
    if include_comments:
        for comment in bundle.get("comments") or []:
            ctext = str(comment.get("text") or comment.get("content") or "").strip()
            if ctext:
                author = comment.get("author") or "Reviewer"
                parts.append(f"[Comment by {author}]: {ctext}")
    combined = "\n\n".join(parts).strip()
    return [(None, combined)] if combined else []


def extract_powerpoint_slides(data: bytes, *, include_notes: bool = True) -> list[tuple[int | None, str]]:
    """Extract per-slide text, tables, and optional speaker notes from visible PowerPoint slides via Extend-HQ `extend_slides`."""
    bundle = extend_slides.parse_bundle(data, {"includeNotes": include_notes})
    hidden_indices = {
        int(s.get("slideIndex", i))
        for i, s in enumerate(bundle.get("slides") or [])
        if s.get("hidden")
    }
    by_slide: dict[int, list[str]] = {}
    for blk in bundle.get("blocks") or []:
        text = str(blk.get("content") or "").strip()
        if not text:
            continue
        srefs = blk.get("sourceRefs") or [{}]
        s_idx = int((srefs[0] if srefs else {}).get("slideIndex", 0))
        if s_idx in hidden_indices:
            continue
        story = (srefs[0] if srefs else {}).get("story")
        prefix = "[Speaker Notes] " if story == "notes" else ""
        by_slide.setdefault(s_idx + 1, []).append(f"{prefix}{text}")
    return [(slide_num, "\n".join(lines)) for slide_num, lines in sorted(by_slide.items()) if lines]


def extract_excel_sheets(data: bytes, *, max_rows: int = 500, max_cols: int = 40) -> list[tuple[int | None, str]]:
    """Extract evaluated visible worksheets, rows, and columns from Excel via Extend-HQ `duke_sheets`."""
    wb = duke_sheets.Workbook.from_bytes(data)
    wb.calculate()
    out: list[tuple[int | None, str]] = []
    visible_idx = 0
    for sname in wb.sheet_names:
        ws = wb.get_sheet(sname)
        if str(ws.visibility).lower() != "visible":
            continue
        visible_idx += 1
        ur = ws.used_range
        if ur is None:
            continue
        r0, c0, r1, c1 = ur
        visible_cols = [c for c in range(c0, min(c1 + 1, c0 + max_cols)) if not ws.is_column_hidden(c)]
        if not visible_cols:
            continue
        lines: list[str] = [f"Worksheet: {sname}"]
        for r in range(r0, min(r1 + 1, r0 + max_rows)):
            if ws.is_row_hidden(r):
                continue
            row_vals: list[str] = []
            for c in visible_cols:
                v = ws.get_formatted_value_at(r, c)
                if not v:
                    cv = ws.get_calculated_value_at(r, c)
                    py_v = cv.to_python() if not cv.is_empty else None
                    v = "" if py_v is None else str(py_v)
                row_vals.append(v.strip())
            if any(row_vals):
                lines.append(" | ".join(row_vals))
        if len(lines) > 1:
            out.append((visible_idx, "\n".join(lines)))
    return out


def extract_office_pages(path_or_bytes: Path | bytes, filename: str | None = None) -> list[tuple[int | None, str]]:
    """Dispatch any Office file to its Extend-HQ Rust extractor and return `(page_or_slide_or_sheet, text)` pairs."""
    if isinstance(path_or_bytes, Path):
        data = path_or_bytes.read_bytes()
        name = filename or path_or_bytes.name
    else:
        data = path_or_bytes
        name = filename or ""
    ext = Path(name).suffix.lower()
    if ext in WORD_EXTENSIONS:
        return extract_word_sections(data)
    if ext in PPT_EXTENSIONS:
        return extract_powerpoint_slides(data)
    if ext in EXCEL_EXTENSIONS:
        return extract_excel_sheets(data)
    raise ValueError(f"unsupported Office document extension: {ext or name}")
