"""The firm's own export pattern on outgoing messages."""

from __future__ import annotations

from actions_mcp.server import scan_outbound_dlp


def test_the_firm_pattern_ignores_capital_letters():
    for text in ("Project Falcon closes today", "about PROJECT FALCON"):
        assert "platform DLP policy" in (scan_outbound_dlp(text, "project falcon") or "")
    assert scan_outbound_dlp("Project Heron\nFalcon 9", "project.*falcon") is None  # a dot stays on its line
    assert scan_outbound_dlp("Project Heron closes today", "project falcon") is None
