from __future__ import annotations

from crm_mcp.write_checks import _GROUP_ID_RE


def _clean_group_list(raw: object) -> list[str] | None:
    """Parse a group list strictly; returns None if malformed so callers fail closed."""
    if raw is None:
        return []
    if not isinstance(raw, list):
        return None
    out: list[str] = []
    for item in raw:
        if not isinstance(item, str):
            return None
        s = item.strip()
        if not s or not _GROUP_ID_RE.fullmatch(s):
            return None
        out.append(s)
    return sorted(set(out))


def _clean_user_acl(raw: object) -> list[str] | None:
    if raw is None:
        return []
    if not isinstance(raw, list):
        return None
    out: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip():
            return None
        out.append(item.strip())
    return sorted(set(out))


def _shared_query_params(
    q: str, users: list[str], *, limit: int | None = None, offset: int | None = None
) -> list[tuple[str, str]]:
    params: list[tuple[str, str]] = [
        ("scope", "shared"),
        ("participants_encoding", "repeated"),
    ]
    if q or limit is not None:
        params.append(("q", q))
    for u in users:
        params.append(("participants", u))
    if limit is not None:
        params.append(("limit", str(limit)))
    if offset is not None:
        params.append(("offset", str(offset)))
    return params
