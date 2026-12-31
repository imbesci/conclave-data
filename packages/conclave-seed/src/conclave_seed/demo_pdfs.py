from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from conclave_seed.demo_pdf_texts import POC_PDF_SPECS
from conclave_seed.pdf_writer import build_multipage_pdf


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
