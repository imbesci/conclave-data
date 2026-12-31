"""Deterministic multi-page PDF 1.4 generator for the Conclave POC synthetic document pack.

Produces realistic, standards-compliant multi-page PDFs (WinAnsiEncoding, styled headers, bullet sections,
tables, and per-page classification footers) that parse cleanly with `pypdf`, Preview, Chrome, and Acrobat.
"""

from __future__ import annotations

import io
from typing import Any


def _pdf_escape(s: str) -> str:
    raw = s.encode("cp1252", errors="replace")
    out: list[str] = []
    for b in raw:
        if b in (0x5C, 0x28, 0x29):
            out.append("\\" + chr(b))
        elif 0x20 <= b <= 0x7E:
            out.append(chr(b))
        else:
            out.append(f"\\{b:03o}")
    return "".join(out)


def _wrap(text: str, width: int = 86) -> list[str]:
    words = text.split()
    lines: list[str] = []
    cur = ""
    for w in words:
        if cur and len(cur) + 1 + len(w) > width:
            lines.append(cur)
            cur = w
        else:
            cur = f"{cur} {w}" if cur else w
    if cur:
        lines.append(cur)
    return lines or [""]


def _build_page_objects(
    title: str,
    subtitle: str,
    classification: str,
    pages: list[dict[str, Any]],
    total_pages,
    page_streams: list[bytes],
) -> list[bytes]:
    for p_idx, page in enumerate(pages, start=1):
        cmds: list[str] = []
        if p_idx == 1:
            cmds.append("0.118 0.247 0.620 rg 0 712 612 80 re f")
            cmds.append(f"1 1 1 rg BT /F2 17 Tf 40 755 Td ({_pdf_escape(title[:82])}) Tj ET")
            cmds.append(f"0.84 0.89 0.98 rg BT /F1 10 Tf 40 732 Td ({_pdf_escape(subtitle[:104])}) Tj ET")
            y = 684
        else:
            cmds.append("0.118 0.247 0.620 rg 0 756 612 36 re f")
            cmds.append(f"1 1 1 rg BT /F2 11 Tf 40 770 Td ({_pdf_escape(title[:84])} - Page {p_idx}) Tj ET")
            y = 730

        for sec in page.get("sections") or []:
            heading = str(sec.get("heading") or "")
            if heading:
                cmds.append(
                    f"0.118 0.247 0.620 rg BT /F2 12 Tf 40 {y} Td ({_pdf_escape(heading[:90])}) Tj ET"
                )
                y -= 17
            for para in sec.get("paragraphs") or []:
                for ln in _wrap(str(para), 88):
                    cmds.append(f"0.14 0.15 0.18 rg BT /F1 10 Tf 42 {y} Td ({_pdf_escape(ln)}) Tj ET")
                    y -= 13
                y -= 5
            for bullet in sec.get("bullets") or []:
                for idx, ln in enumerate(_wrap(str(bullet), 84)):
                    prefix = "- " if idx == 0 else "  "
                    cmds.append(
                        f"0.14 0.15 0.18 rg BT /F1 10 Tf 48 {y} Td ({_pdf_escape(prefix + ln)}) Tj ET"
                    )
                    y -= 13
            if sec.get("table"):
                tbl = sec["table"]
                cols = " | ".join(str(c) for c in tbl.get("columns") or [])
                cmds.append(f"0.118 0.247 0.620 rg BT /F2 9 Tf 44 {y} Td ({_pdf_escape(cols[:102])}) Tj ET")
                y -= 13
                for row in tbl.get("rows") or []:
                    line = " | ".join(str(x) for x in row)
                    cmds.append(f"0.14 0.15 0.18 rg BT /F1 9 Tf 44 {y} Td ({_pdf_escape(line[:102])}) Tj ET")
                    y -= 12
                y -= 6
            y -= 8

        cmds.append("0.93 0.95 0.98 rg 36 28 540 32 re f")
        cmds.append(f"0.118 0.247 0.620 rg BT /F2 8 Tf 44 46 Td ({_pdf_escape(classification[:104])}) Tj ET")
        cmds.append(
            f"0.35 0.38 0.42 rg BT /F1 8 Tf 44 34 Td "
            f"({_pdf_escape(f'Page {p_idx} of {total_pages} · Synthetic POC Document · Conclave Compliance Envelope')}) Tj ET"
        )
        page_streams.append("\n".join(cmds).encode("ascii"))

    page_obj_ids = [5 + 2 * i for i in range(total_pages)]
    kids_ref = " ".join(f"{pid} 0 R" for pid in page_obj_ids)
    objs: list[bytes] = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        f"<< /Type /Pages /Kids [{kids_ref}] /Count {total_pages} >>".encode("ascii"),
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold /Encoding /WinAnsiEncoding >>",
    ]
    for i, stream in enumerate(page_streams):
        content_id = 6 + 2 * i
        objs.append(
            f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
            f"/Resources << /Font << /F1 3 0 R /F2 4 0 R >> >> /Contents {content_id} 0 R >>".encode("ascii")
        )
        objs.append(
            b"<< /Length " + str(len(stream)).encode("ascii") + b" >>\nstream\n" + stream + b"\nendstream"
        )
    return objs


def build_multipage_pdf(
    *,
    title: str,
    subtitle: str,
    classification: str,
    pages: list[dict[str, Any]],
) -> bytes:
    """Build a multi-page PDF 1.4 with explicit page breaks so each page has distinct verifiable content."""
    total_pages = len(pages)
    page_streams: list[bytes] = []

    objs = _build_page_objects(title, subtitle, classification, pages, total_pages, page_streams)

    info_id = len(objs) + 1
    objs.append(
        (
            f"<< /Title ({_pdf_escape(title)}) "
            f"/Author (Conclave POC Research Desk) "
            f"/Subject ({_pdf_escape(classification)}) "
            f"/Producer (Conclave Seed PDF Pack) >>"
        ).encode("ascii")
    )

    out = io.BytesIO()
    out.write(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets: list[int] = [0]
    for i, obj in enumerate(objs, start=1):
        offsets.append(out.tell())
        out.write(f"{i} 0 obj\n".encode("ascii"))
        out.write(obj)
        out.write(b"\nendobj\n")
    xref_pos = out.tell()
    out.write(f"xref\n0 {len(objs) + 1}\n".encode("ascii"))
    out.write(b"0000000000 65535 f \n")
    for off in offsets[1:]:
        out.write(f"{off:010d} 00000 n \n".encode("ascii"))
    out.write(
        f"trailer\n<< /Size {len(objs) + 1} /Root 1 0 R /Info {info_id} 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n".encode(
            "ascii"
        )
    )
    return out.getvalue()
