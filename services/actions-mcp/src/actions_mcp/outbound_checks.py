from __future__ import annotations

import base64
import json
import os
import re

_AWS_KEY_RE = re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")


_PEM_KEY_RE = re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")


_JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\b")


def _has_jwt(text: str) -> bool:
    for m in _JWT_RE.finditer(text):
        hdr = m.group(0).split(".", 1)[0]
        try:
            pad = "=" * ((4 - len(hdr) % 4) % 4)
            decoded = json.loads(base64.urlsafe_b64decode(hdr + pad))
            if isinstance(decoded, dict) and ("alg" in decoded or "typ" in decoded):
                return True
        except ValueError:
            continue
    return False


def scan_outbound_dlp(text: str, deny_regex: str = "") -> str | None:
    """Scan outbound text for embedded credentials/tokens or platform export_deny_regex."""
    if not text:
        return None
    if _AWS_KEY_RE.search(text):
        return "outbound content blocked by DLP: contains AWS access key"
    if _PEM_KEY_RE.search(text):
        return "outbound content blocked by DLP: contains private key material"
    if _has_jwt(text):
        return "outbound content blocked by DLP: contains bearer token / JWT"
    extra = (deny_regex or "").strip() or os.environ.get("CONCLAVE_EXPORT_DENY_REGEX", "").strip()
    if extra:
        try:
            if re.search(extra, text, re.IGNORECASE):
                return "outbound content blocked by platform DLP policy"
        except re.error:
            return "outbound content blocked: invalid platform export_deny_regex"
    return None
