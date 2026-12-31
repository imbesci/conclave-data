from __future__ import annotations

import base64
import json
import os
import re

_GROUP_ID_RE = re.compile(r"^[A-Za-z0-9_.:/@-]{1,120}$")


_AWS_KEY_RE = re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")


_PEM_KEY_RE = re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")


_JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\b")


def _scan_write_dlp(text: str, deny_regex: str = "") -> str | None:
    if not text:
        return None
    if _AWS_KEY_RE.search(text):
        return "blocked by DLP: contains AWS access key"
    if _PEM_KEY_RE.search(text):
        return "blocked by DLP: contains private key material"
    for m in _JWT_RE.finditer(text):
        hdr = m.group(0).split(".", 1)[0]
        try:
            pad = "=" * ((4 - len(hdr) % 4) % 4)
            decoded = json.loads(base64.urlsafe_b64decode(hdr + pad))
            if isinstance(decoded, dict) and ("alg" in decoded or "typ" in decoded):
                return "blocked by DLP: contains bearer token / JWT"
        except ValueError:
            continue
    extra = (deny_regex or "").strip() or os.environ.get("CONCLAVE_EXPORT_DENY_REGEX", "").strip()
    if extra:
        try:
            if re.search(extra, text, re.IGNORECASE):
                return "blocked by platform DLP policy"
        except re.error:
            return "blocked: invalid platform export_deny_regex"
    return None
