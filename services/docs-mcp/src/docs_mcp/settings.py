from __future__ import annotations

import os

SERVER = "docs"


def store_url() -> str:
    return os.environ.get("DOCS_URL", "postgresql://conclave_mcp_reader@localhost:5432/conclave_docs")


def write_url() -> str:
    explicit = os.environ.get("DOCS_WRITE_URL") or os.environ.get("DOCS_INGEST_URL")
    if explicit:
        return explicit
    url = store_url()
    if "conclave_mcp_reader" in url:
        return url.replace("conclave_mcp_reader", "conclave_ingest", 1)
    return url
