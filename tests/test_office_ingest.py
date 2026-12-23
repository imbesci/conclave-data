"""Tests for Extend-HQ Office document extraction & ingestion (`extend-pages`, `extend-slides`, `duke-sheets`)."""

from __future__ import annotations

import io
import os
import tempfile
import zipfile

import duke_sheets
from conclave_seed.office_ingest import extract_office_pages


def _sample_docx() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "[Content_Types].xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            '<Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>'
            "</Types>",
        )
        zf.writestr(
            "_rels/.rels",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/>'
            "</Relationships>",
        )
        zf.writestr(
            "word/document.xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body>'
            "<w:p><w:r><w:t>Northwind Senior Secured Credit Review</w:t></w:r></w:p>"
            "<w:p><w:r><w:t>Covenant leverage ceiling is 4.25x with 4.5% liquidity headroom.</w:t></w:r></w:p>"
            "</w:body></w:document>",
        )
    return buf.getvalue()


def _sample_xlsx() -> bytes:
    wb = duke_sheets.Workbook()
    idx = wb.add_sheet("Exposures")
    ws = wb.get_sheet(idx)
    ws.set_cell("A1", "Issuer")
    ws.set_cell("B1", "Notional")
    ws.set_cell("A2", "Northwind Logistics")
    ws.set_cell("B2", 25.0)
    ws.set_cell("A3", "CDS Hedge")
    ws.set_cell("B3", -10.0)
    ws.set_cell("A4", "Net Exposure")
    ws.set_formula("B4", "=SUM(B2:B3)")
    wb.remove_sheet(0)
    wb.calculate()
    with tempfile.TemporaryDirectory() as td:
        p = os.path.join(td, "exp.xlsx")
        wb.save(p)
        return open(p, "rb").read()


def _sample_pptx() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "[Content_Types].xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            '<Override PartName="/ppt/presentation.xml" ContentType="application/vnd.openxmlformats-officedocument.presentationml.presentation.main+xml"/>'
            '<Override PartName="/ppt/slides/slide1.xml" ContentType="application/vnd.openxmlformats-officedocument.presentationml.slide+xml"/>'
            '<Override PartName="/ppt/slides/slide2.xml" ContentType="application/vnd.openxmlformats-officedocument.presentationml.slide+xml"/>'
            "</Types>",
        )
        zf.writestr(
            "_rels/.rels",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="ppt/presentation.xml"/>'
            "</Relationships>",
        )
        zf.writestr(
            "ppt/presentation.xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<p:presentation xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main" '
            'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships" '
            'xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main">'
            '<p:sldIdLst><p:sldId id="256" r:id="rId1"/><p:sldId id="257" r:id="rId2"/></p:sldIdLst>'
            '<p:sldSz cx="9144000" cy="6858000"/></p:presentation>',
        )
        zf.writestr(
            "ppt/_rels/presentation.xml.rels",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/slide" Target="slides/slide1.xml"/>'
            '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/slide" Target="slides/slide2.xml"/>'
            "</Relationships>",
        )
        for idx, body in ((1, "Northwind Q4 IC Overview"), (2, "Liquidity covenant headroom 4.5%")):
            zf.writestr(
                f"ppt/slides/slide{idx}.xml",
                '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                '<p:sld xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main" '
                'xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main"><p:cSld><p:spTree>'
                '<p:nvGrpSpPr><p:cNvPr id="1" name=""/><p:cNvGrpSpPr/><p:nvPr/></p:nvGrpSpPr>'
                '<p:grpSpPr/>'
                '<p:sp><p:nvSpPr><p:cNvPr id="2" name="Title"/><p:cNvSpPr txBox="1"/><p:nvPr/></p:nvSpPr>'
                f'<p:spPr/><p:txBody><a:bodyPr/><a:lstStyle/><a:p><a:r><a:t>{body}</a:t></a:r></a:p></p:txBody></p:sp>'
                "</p:spTree></p:cSld></p:sld>",
            )
    return buf.getvalue()


def test_extract_word_excel_and_powerpoint_with_extend_hq():
    word_pages = extract_office_pages(_sample_docx(), "review.docx")
    assert len(word_pages) == 1 and word_pages[0][0] is None
    assert "Northwind Senior Secured Credit Review" in word_pages[0][1]
    assert "4.25x" in word_pages[0][1]

    excel_pages = extract_office_pages(_sample_xlsx(), "model.xlsx")
    assert len(excel_pages) == 1 and excel_pages[0][0] == 1
    assert "Worksheet: Exposures" in excel_pages[0][1]
    # DukeSheets calculated =SUM(B2:B3) => 15!
    assert "Net Exposure | 15" in excel_pages[0][1]

    ppt_pages = extract_office_pages(_sample_pptx(), "deck.pptx")
    assert [p for p, _ in ppt_pages] == [1, 2]
    assert "Northwind Q4 IC Overview" in ppt_pages[0][1]
    assert "headroom 4.5%" in ppt_pages[1][1]


def test_ingest_excludes_deleted_word_revisions_and_hidden_excel_sheets_and_rows():
    # Word document containing a tracked deletion (<w:del>) that must NOT leak into search index!
    buf = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(_sample_docx()), "r") as zin, zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            raw = zin.read(item.filename)
            if item.filename == "word/document.xml":
                raw = (
                    b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                    b'<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body>'
                    b'<w:p><w:r><w:t>Approved public sentence.</w:t></w:r>'
                    b'<w:del w:id="1" w:author="Ana" w:date="2026-01-01T00:00:00Z"><w:r><w:delText>DELETED-DRAFT-SECRET</w:delText></w:r></w:del>'
                    b'</w:p></w:body></w:document>'
                )
            zout.writestr(item, raw)
    word_pages = extract_office_pages(buf.getvalue(), "redlined.docx")
    joined_word = "\n".join(t for _, t in word_pages)
    assert "Approved public sentence." in joined_word
    assert "DELETED-DRAFT-SECRET" not in joined_word

    # Excel workbook with a hidden sheet and a hidden row — neither should be indexed!
    xl_base = _sample_xlsx()
    xl_buf = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(xl_base), "r") as zin, zipfile.ZipFile(xl_buf, "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            raw = zin.read(item.filename)
            if item.filename == "xl/worksheets/sheet1.xml":
                raw = raw.replace(b'<row r="3">', b'<row r="3" hidden="1">')
            zout.writestr(item, raw)
    # Also add a hidden worksheet via duke_sheets + XML visibility="hidden"
    wb2 = duke_sheets.Workbook.from_bytes(xl_buf.getvalue())
    h_idx = wb2.add_sheet("SecretScratch")
    hws = wb2.get_sheet(h_idx)
    hws.set_cell("A1", "HIDDEN-SHEET-SECRET-999")
    with tempfile.TemporaryDirectory() as td:
        p = os.path.join(td, "hidden.xlsx")
        wb2.save(p)
        with open(p, "rb") as fh:
            raw_hidden = fh.read()
    xl_buf2 = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(raw_hidden), "r") as zin, zipfile.ZipFile(xl_buf2, "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            raw = zin.read(item.filename)
            if item.filename == "xl/workbook.xml":
                raw = raw.replace(b'name="SecretScratch"', b'name="SecretScratch" state="hidden"')
            elif item.filename == "xl/worksheets/sheet1.xml":
                raw = raw.replace(b'<row r="3">', b'<row r="3" hidden="1">')
                raw = raw.replace(b"<sheetData>", b'<cols><col min="2" max="2" width="12" hidden="1"/></cols><sheetData>')
            zout.writestr(item, raw)
    xl_pages = extract_office_pages(xl_buf2.getvalue(), "hidden.xlsx")
    joined_xl = "\n".join(t for _, t in xl_pages)
    assert "Northwind Logistics" in joined_xl
    assert "CDS Hedge" not in joined_xl, "hidden row must not be indexed"
    assert "25" not in joined_xl, "hidden column must not be indexed"
    assert "HIDDEN-SHEET-SECRET-999" not in joined_xl, "hidden worksheet must not be indexed"


def test_ingest_excludes_hidden_powerpoint_slides():
    """Hidden PowerPoint slides (`show=\"0\"`) must not be indexed into docs-mcp."""
    ppt_buf = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(_sample_pptx()), "r") as zin, zipfile.ZipFile(ppt_buf, "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            raw = zin.read(item.filename)
            if item.filename == "ppt/slides/slide2.xml":
                raw = raw.replace(b"<p:sld ", b'<p:sld show="0" ')
            zout.writestr(item, raw)
    ppt_pages = extract_office_pages(ppt_buf.getvalue(), "hidden_slide.pptx")
    joined_ppt = "\n".join(t for _, t in ppt_pages)
    assert "Northwind Q4 IC Overview" in joined_ppt
    assert "headroom 4.5%" not in joined_ppt, "hidden slide must not be indexed"
