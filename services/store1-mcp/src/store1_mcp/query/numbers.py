from __future__ import annotations

_NUMBER_TEXT = r"^ *[+-]?[0-9]{1,40}(\.[0-9]{1,40})?([eE][+-]?[0-9]{1,2})? *$"


def num_json(key: str) -> str:
    """SQL for a figure in ``body``: its number, or null when it is missing or not a number. ``key`` is allow-listed."""
    return (
        f"(case jsonb_typeof(body->'{key}') when 'number' then (body->>'{key}')::numeric "
        f"when 'string' then case when body->>'{key}' ~ '{_NUMBER_TEXT}' then (body->>'{key}')::numeric end end)"
    )
