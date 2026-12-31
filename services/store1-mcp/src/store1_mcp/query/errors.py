from __future__ import annotations


class QueryError(ValueError):
    """Invalid query specification; message is safe and actionable for the caller."""
