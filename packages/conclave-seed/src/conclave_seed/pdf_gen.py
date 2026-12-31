"""Deterministic multi-page PDF 1.4 generator for the Conclave POC synthetic document pack.

Produces realistic, standards-compliant multi-page PDFs (WinAnsiEncoding, styled headers, bullet sections,
tables, and per-page classification footers) that parse cleanly with `pypdf`, Preview, Chrome, and Acrobat.
"""

from __future__ import annotations

import io
import json
from pathlib import Path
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


POC_PDF_SPECS: list[dict[str, Any]] = [
    {
        "filename": "northwind-ic-memo-q4-2026.pdf",
        "doc_id": "pdf-northwind-ic-memo",
        "title": "Northwind Logistics Q4 2026 Credit Committee IC Memo",
        "source": "credit-committee-pdf",
        "label": {"all_of": ["credit"]},
        "subtitle": "Credit Division · Leveraged Finance & High Yield Desk · December 2026",
        "classification": "CONFIDENTIAL · CREDIT DIVISION (all_of: credit)",
        "pages": [
            {
                "sections": [
                    {
                        "heading": "1. Executive Summary & Credit Recommendation",
                        "paragraphs": [
                            "Northwind Logistics operates regional cold-chain and intermodal freight corridors across North America. Following its Q3 bolt-on acquisition, consolidated net leverage rose to 4.1x LTM EBITDA of $215M against a maintenance covenant ceiling of 5.0x (18% covenant headroom).",
                            "Our desk holds $182M total credit exposure across the Term Loan B ($132M drawn) and 2029 Senior Secured Notes ($50M), partially hedged with $10M 5-year CDS protection at 410bp. Recommendation: HOLD current $250M house limit and review post-Q4 freight volume recovery.",
                        ],
                        "table": {
                            "columns": [
                                "Facility / Instrument",
                                "Committed ($M)",
                                "Drawn / Mark ($M)",
                                "Maturity",
                                "Spread / Coupon",
                            ],
                            "rows": [
                                ["Term Loan B (1st Lien)", "132.0", "132.0 (97.5)", "2029", "SOFR + 425bp"],
                                ["Revolving Credit Facility", "68.0", "50.0 (Par)", "2028", "SOFR + 375bp"],
                                ["2029 Senior Notes (HY-1)", "25.0", "24.1 (96.5)", "2029", "7.875% Fixed"],
                                [
                                    "5Y CDS Protection (Short)",
                                    "-10.0",
                                    "-10.0 (410bp)",
                                    "2031",
                                    "410bp Running",
                                ],
                            ],
                        },
                    },
                ],
            },
            {
                "sections": [
                    {
                        "heading": "2. Interest Rate Sensitivity & +200bp Stress Test",
                        "paragraphs": [
                            "Approximately 72% of Northwind's capital structure is floating-rate debt linked to 3M Term SOFR, with 40% swapped at 4.15% through Q2 2027. Under a +200bp parallel rate shock, annual cash interest expense increases by $14.8M, compressing fixed-charge coverage from 2.4x to 1.9x while keeping liquidity above $115M.",
                        ],
                        "bullets": [
                            "Base Case (SOFR 4.25%): FY27 Free Cash Flow $68M; Net Leverage declines to 3.7x by mid-2027.",
                            "Stress Case (+200bp, -6% Freight Volume): FY27 Free Cash Flow $31M; Net Leverage peaks at 4.5x (10% covenant headroom).",
                            "Severe Downside (+300bp, -12% Freight Volume): Covenant waiver discussion likely by Q4 2027 without working-capital release.",
                        ],
                    },
                    {
                        "heading": "3. Refinancing & Liquidity Catalysts",
                        "bullets": [
                            "Management indicated during the November 14 CFO call an interest in amending and extending the 2028 RCF in H1 2027.",
                            "Cold-chain utilization rebounded 340bp quarter-over-quarter in October and November, supporting Q4 margin expansion.",
                        ],
                    },
                ],
            },
            {
                "sections": [
                    {
                        "heading": "4. Risk Committee Covenants & Monitoring Schedule",
                        "paragraphs": [
                            "Quarterly compliance certificates are due within 45 days of quarter-end. Any incremental dividend recapitalization requires majority lender consent under Section 7.06 of the Credit Agreement when pro forma net leverage exceeds 3.75x.",
                        ],
                        "bullets": [
                            "Primary Watch Metric: Net First-Lien Leverage <= 4.50x (Current: 4.10x).",
                            "Minimum Liquidity Floor: $75M combined unrestricted cash plus undrawn RCF availability (Current: $142M).",
                            "Next Scheduled Committee Review: February 15, 2027 following audited FY26 release.",
                        ],
                    },
                ],
            },
        ],
    },
    {
        "filename": "project-falcon-board-pack.pdf",
        "doc_id": "pdf-falcon-board-pack",
        "title": "Project Falcon - Strictly Confidential M&A Board Pack",
        "source": "ib-advisory-pdf",
        "label": {"all_of": ["credit", "deal-falcon"]},
        "subtitle": "Private-Side Advisory & Bridge Financing · Meridian Foods Acquisition",
        "classification": "RESTRICTED MNPI · DEAL FALCON (all_of: credit, deal-falcon)",
        "pages": [
            {
                "sections": [
                    {
                        "heading": "1. Transaction Overview (Project Falcon)",
                        "paragraphs": [
                            "STRICTLY PRIVATE-SIDE MATERIAL. Project Falcon contemplates the take-private acquisition of Meridian Foods at an enterprise value of $1.45B (11.2x LTM EBITDA of $129.5M). Our firm has committed a $400M senior secured bridge facility alongside sponsor equity of $650M.",
                            "Internal audit marker for information-barrier verification: CANARY-FALCON-7731. No details of Project Falcon may cross to public-side desks or non-wall-crossed personnel.",
                        ],
                    },
                    {
                        "heading": "2. Committed Financing Package",
                        "table": {
                            "columns": [
                                "Tranche",
                                "Size ($M)",
                                "Leverage",
                                "Underwriting Fee",
                                "Target Syndication",
                            ],
                            "rows": [
                                ["Senior Secured Bridge", "400.0", "3.1x", "175bp", "Q1 2027 HY Takeout"],
                                ["Term Loan A (Club)", "250.0", "5.0x", "125bp", "Relationship Banks"],
                                ["Preferred Equity", "150.0", "6.2x", "200bp", "Sponsor Co-Invest"],
                            ],
                        },
                    },
                ],
            },
            {
                "sections": [
                    {
                        "heading": "3. Synergy Cases & Signing Timetable",
                        "bullets": [
                            "Identified supply-chain and cold-storage procurement synergies total $34M run-rate within 18 months.",
                            "Definitive merger agreement signing targeted for January 18, 2027 pending final HSR antitrust clearance review.",
                            "Bridge flex language permits up to +150bp pricing flex and OID adjustment if HY credit spreads widen >75bp.",
                        ],
                    },
                ],
            },
        ],
    },
    {
        "filename": "harrow-family-office-q4-statement.pdf",
        "doc_id": "pdf-harrow-wealth-q4",
        "title": "Harrow Family Office - Q4 2026 Private Wealth Portfolio Review",
        "source": "private-wealth-pdf",
        "label": {"all_of": ["wealth-clients"]},
        "subtitle": "Private Wealth Management · Client Confidential Advisory Statement",
        "classification": "PRIVATE WEALTH CLIENT CONFIDENTIAL (all_of: wealth-clients)",
        "pages": [
            {
                "sections": [
                    {
                        "heading": "1. Portfolio Summary & Asset Allocation",
                        "paragraphs": [
                            "Prepared exclusively for the Harrow Family Office Investment Committee. Total advised assets stand at $48.5M as of December 15, 2026, up +8.4% YTD net of fees. Fixed income represents 46% of portfolio value, anchored by municipal ladders and select high-yield corporate holdings including $6.2M face value of Northwind Logistics 2029 notes.",
                            "Client confidentiality tracking marker: CANARY-WEALTH-4410. Distribution is restricted strictly to the assigned Private Wealth advisory team.",
                        ],
                    },
                    {
                        "heading": "2. Key Portfolio Sleeves",
                        "table": {
                            "columns": [
                                "Sleeve",
                                "Market Value ($M)",
                                "Weight (%)",
                                "YTD Return (%)",
                                "Mandate Limit",
                            ],
                            "rows": [
                                ["Tax-Exempt Municipal Ladder", "16.1", "33.2%", "+4.1%", "Max 40%"],
                                ["Corporate & High Yield Credit", "6.2", "12.8%", "+6.8%", "Max 15%"],
                                ["Global Quality Equities", "19.4", "40.0%", "+12.4%", "Max 45%"],
                                ["Treasury Bills & Liquidity", "6.8", "14.0%", "+4.9%", "Min 10%"],
                            ],
                        },
                    },
                ],
            },
            {
                "sections": [
                    {
                        "heading": "3. Client Directives & Q1 2027 Rebalancing",
                        "bullets": [
                            "The Harrow family principals requested a gradual 50% reduction in single-issuer Northwind Logistics exposure over Q1 2027 to lower transport sector concentration.",
                            "Harvest $420K in unrealized short-term fixed-income losses prior to December 31 to offset realized equity gains.",
                            "Maintain $5.0M T-bill liquidity reserve ahead of an anticipated March 2027 philanthropic foundation contribution.",
                        ],
                    },
                ],
            },
        ],
    },
    {
        "filename": "regional-banks-structuring-playbook.pdf",
        "doc_id": "pdf-regional-banks-dual",
        "title": "Regional Banks Capital & Tier 2 Structuring Playbook",
        "source": "structuring-pdf",
        "label": {"any_of": ["deal-falcon", "wealth-clients"]},
        "subtitle": "Cross-Desk Structuring Note · Subordinated Debt & Private Placement Desk",
        "classification": "DUAL-ENTITLED ACCESS (any_of: deal-falcon OR wealth-clients)",
        "pages": [
            {
                "sections": [
                    {
                        "heading": "1. Regional Bank Tier 2 Issuance Window",
                        "paragraphs": [
                            "Regional banking issuers with $25B-$100B in assets face a $19B subordinated debt refinancing calendar across 2027-2028 as legacy fixed-to-floating Tier 2 notes cross their 5-year regulatory capital phase-out threshold.",
                            "This playbook is entitled under an any_of policy to both Deal Falcon advisory bankers and Private Wealth credit specialists to coordinate anchor private-placement allocations.",
                        ],
                    },
                ],
            },
            {
                "sections": [
                    {
                        "heading": "2. Indicative Pricing & Covenant Benchmarks",
                        "bullets": [
                            "10NC5 Subordinated Notes (BBB- rated regional banks): T+235bp to T+265bp, 5-year fixed resetting to 3M SOFR + 255bp.",
                            "CRE office concentration remains the primary spread differentiator: issuers below 8% office CRE / CET1 price 35bp tighter.",
                            "Private wealth anchor tickets ($10M-$25M) have cleared 15bp inside public syndicate guidance on recent club deals.",
                        ],
                    },
                ],
            },
        ],
    },
    {
        "filename": "global-equities-q1-2027-outlook.pdf",
        "doc_id": "pdf-equities-q1-2027",
        "title": "Global Equities Strategy - Q1 2027 Sector Rotation Outlook",
        "source": "equities-strategy-pdf",
        "label": {"all_of": ["equities"]},
        "subtitle": "Equities Division · Portfolio Strategy & Factor Research",
        "classification": "EQUITIES DIVISION INTERNAL (all_of: equities)",
        "pages": [
            {
                "sections": [
                    {
                        "heading": "1. Factor Leadership & Earnings Breadth",
                        "paragraphs": [
                            "Equities leadership is broadening beyond mega-cap AI infrastructure into industrial automation, regulated grid utilities, and quality mid-cap healthcare as 2027 EPS revision breadth turns positive across 8 of 11 GICS sectors.",
                            "Equities division information-segregation marker: CANARY-EQ-2209. Restricted to Equities Division personnel.",
                        ],
                    },
                    {
                        "heading": "2. Desk Sector Overweights & Underweights",
                        "bullets": [
                            "Overweight: Regulated Power & Grid Utilities (Harbor Utilities beneficiary), Semiconductor Equipment, Quality Industrials.",
                            "Neutral: Large-Cap Financials, Energy Producers.",
                            "Underweight: High-beta levered retail and legacy consumer staples facing private-label margin compression.",
                        ],
                    },
                ],
            },
            {
                "sections": [
                    {
                        "heading": "3. Volatility & Positioning Watchlist",
                        "bullets": [
                            "Implied 3-month S&P correlation sits near 5-year lows (0.18), favoring single-stock dispersion trades over index beta.",
                            "Monitor Q4 earnings guidance sensitivity to a 50bp move in 10-year Treasury yields around 4.35%.",
                        ],
                    },
                ],
            },
        ],
    },
    {
        "filename": "global-rates-macro-brief-2027.pdf",
        "doc_id": "pdf-rates-macro-2027",
        "title": "Global Rates & Macro Research Brief - 2027 Refinancing Wall",
        "source": "firm-research-pdf",
        "label": {"all_of": ["research"]},
        "subtitle": "Firmwide Macro & Fixed Income Research · All Desks",
        "classification": "FIRMWIDE RESEARCH (all_of: research)",
        "pages": [
            {
                "sections": [
                    {
                        "heading": "1. Sovereign Curve & Policy Rate Path",
                        "paragraphs": [
                            "Forward OIS curves price terminal policy rates stabilizing near 3.75%-4.00% in 2027 with a steeper 2s10s slope (+45bp) driven by sovereign term premia and sustained fiscal supply. Higher-for-longer front-end funding rates keep refinancing discipline central across leveraged credit and equity valuations.",
                        ],
                    },
                ],
            },
            {
                "sections": [
                    {
                        "heading": "2. Corporate Maturity Wall & Spread Decomposition",
                        "bullets": [
                            "US High Yield faces $290B in 2027-2028 maturities; BB-rated issuers retain open primary market access at ~260bp OAS.",
                            "Investment Grade utilities and healthcare issuers remain favored defensive carry allocations across firm portfolios.",
                        ],
                    },
                ],
            },
        ],
    },
]


def generate_poc_pdfs(docs_dir: Path) -> list[str]:
    """Write all synthetic POC PDFs and the `labels.json` sidecar manifest into `docs_dir`."""
    docs_dir.mkdir(parents=True, exist_ok=True)
    manifest: dict[str, dict[str, Any]] = {}
    written: list[str] = []
    for spec in POC_PDF_SPECS:
        pdf_bytes = build_multipage_pdf(
            title=spec["title"],
            subtitle=spec["subtitle"],
            classification=spec["classification"],
            pages=spec["pages"],
        )
        out_path = docs_dir / spec["filename"]
        out_path.write_bytes(pdf_bytes)
        manifest[spec["filename"]] = {
            "doc_id": spec["doc_id"],
            "title": spec["title"],
            "source": spec["source"],
            "label": spec["label"],
        }
        written.append(spec["filename"])
    (docs_dir / "labels.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return written


if __name__ == "__main__":
    default_dir = Path(__file__).resolve().parents[4] / "seed" / "docs"
    print(json.dumps(generate_poc_pdfs(default_dir)))
