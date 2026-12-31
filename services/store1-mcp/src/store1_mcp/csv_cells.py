from __future__ import annotations

import math
import re
from decimal import Decimal
from typing import Any

_CSV_FORMULA_TRIGGERS = ("=", "+", "-", "@")


_CSV_PLAIN_NUMBER_RE = re.compile(r"^-?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?$")


def _csv_cell(val: Any) -> Any:
    """Neutralize spreadsheet formula triggers in CSV cells while keeping real numbers (including negatives) as numbers."""
    if val is None:
        return ""
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float, Decimal)):
        return val if math.isfinite(val) else f"'{val}"
    text = str(val)
    if not text:
        return ""
    if _CSV_PLAIN_NUMBER_RE.fullmatch(text):
        return text
    if text.startswith(("\t", "\r", "\n")) or text.lstrip(" \t\r\n").startswith(_CSV_FORMULA_TRIGGERS):
        return "'" + text
    return text
