"""A stand-in for store 3: an outside client-relationship system with its own per-user ACLs.

It knows nothing about ACG groups or labels. It answers one question, "what can this user see?", for a
service account that is allowed to ask on behalf of any user. That is how many vendor systems work.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import threading
from pathlib import Path
from typing import Annotated

from conclave_telemetry import instrument_asgi_app, setup_telemetry
from fastapi import Depends, FastAPI, Header, HTTPException, Query

_CRM_MOCK_SERVICE = os.environ.get("OTEL_SERVICE_NAME") or "conclave-crm-mock"
setup_telemetry(_CRM_MOCK_SERVICE, instrument_psycopg=False, instrument_botocore=False)
app = FastAPI(
    title="crm-mock",
    telemetry={"tracing": False, "operation_spans": False, "logs": False, "metrics": False},
)
instrument_asgi_app(app, service_name=_CRM_MOCK_SERVICE)
_NOTES_LOCK = threading.Lock()
_NOTES_CACHE: tuple[str, int, int, list[dict], list[dict] | None] | None = None


def _notes_snapshot() -> tuple[tuple[str, int, int], list[dict], list[dict] | None]:
    global _NOTES_CACHE
    default = Path(__file__).resolve().parents[4] / "seed" / "crm.json"
    path = Path(os.environ.get("CRM_DATA", str(default)))
    st = path.stat()
    key = (str(path), st.st_mtime_ns, st.st_size)
    with _NOTES_LOCK:
        cached = _NOTES_CACHE
        if cached is not None and cached[:3] == key:
            return key, cached[3], cached[4]
    loaded = json.loads(path.read_text())["notes"]
    with _NOTES_LOCK:
        cached = _NOTES_CACHE
        if cached is not None and cached[:3] == key:
            return key, cached[3], cached[4]
        _NOTES_CACHE = (*key, loaded, None)
        return key, loaded, None


def _notes() -> list[dict]:
    _, notes, _ = _notes_snapshot()
    return notes


def _change_items() -> list[dict]:
    global _NOTES_CACHE
    key, notes, cached_items = _notes_snapshot()
    if cached_items is not None:
        return cached_items
    items = [
        {
            "id": n["id"],
            "digest": hashlib.sha256(json.dumps(n, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest(),
            "acl": list(n.get("acl") or []),
            "groups": list(n.get("groups") or []),
            "excluded_groups": list(n.get("excluded_groups") or []),
        }
        for n in notes
    ]
    with _NOTES_LOCK:
        if _NOTES_CACHE is not None and _NOTES_CACHE[:3] == key and _NOTES_CACHE[4] is None:
            _NOTES_CACHE = (*key, _NOTES_CACHE[3], items)
    return items


def _service(authorization: str = Header(default="")) -> None:
    expected = os.environ.get("CRM_API_KEY", "dev-crm-key")
    if not secrets.compare_digest(authorization.removeprefix("Bearer "), expected):
        raise HTTPException(401, "bad service credentials")


def _visible(note: dict, user: str) -> bool:
    return user in note.get("acl", [])


def _matches_query(note: dict, words: list[str]) -> bool:
    if not words:
        return True
    haystack = " ".join(
        str(note.get(k) or "") for k in ("title", "body", "client", "date")
    ).lower()
    return any(w in haystack for w in words)


@app.get("/healthz")
def healthz() -> dict:
    return {"ok": True}


@app.get("/api/changes", dependencies=[Depends(_service)])
def list_changes() -> dict:
    """Metadata-only digest list for change detection (never returns note titles or bodies)."""
    return {"notes": _change_items()}


def _parse_participants(participants: list[str] | None, encoding: str = "auto") -> list[str]:
    if not participants:
        return []
    raw: list[str] = []
    if encoding == "repeated" or len(participants) > 1:
        raw = [u.strip() for u in participants if u and u.strip()]
    else:
        raw = [u.strip() for u in participants[0].split(",") if u.strip()]
    return sorted(set(raw))


@app.get("/api/notes", dependencies=[Depends(_service)])
def search(
    q: str = "",
    limit: int = 20,
    offset: int = 0,
    scope: str = "user",
    participants: Annotated[list[str] | None, Query()] = None,
    participants_encoding: str = "auto",
    x_on_behalf_of: str | None = Header(default=None),
) -> dict:
    words = [w for w in q.lower().split() if w]
    lim = max(1, min(limit, 500))
    off = max(0, offset)
    if scope == "desk":
        # Desk/group-shared notes ONLY (explicit non-empty `groups` tag; never per-user ACL-only notes).
        hits = [
            n for n in _notes()
            if n.get("groups") and _matches_query(n, words)
        ]
        page = hits[off : off + lim]
        return {"notes": page, "total": len(hits), "has_more": (off + lim) < len(hits)}
    if scope == "shared" or participants is not None:
        users = _parse_participants(participants, participants_encoding)
        if not users:
            raise HTTPException(400, "participants query parameter required for shared scope")
        hits = [
            n for n in _notes()
            if all(_visible(n, u) for u in users) and _matches_query(n, words)
        ]
        page = hits[off : off + lim]
        return {
            "notes": page,
            "total": len(hits),
            "has_more": (off + lim) < len(hits),
            "intersection_pushdown": True,
        }
    if not x_on_behalf_of:
        raise HTTPException(400, "X-On-Behalf-Of header required")
    hits = [
        n for n in _notes()
        if _visible(n, x_on_behalf_of) and _matches_query(n, words)
    ]
    page = hits[off : off + lim]
    return {"notes": page, "total": len(hits), "has_more": (off + lim) < len(hits)}


@app.get("/api/notes/{note_id}", dependencies=[Depends(_service)])
def get(
    note_id: str,
    scope: str = "user",
    participants: Annotated[list[str] | None, Query()] = None,
    participants_encoding: str = "auto",
    x_on_behalf_of: str | None = Header(default=None),
) -> dict:
    users: list[str] | None = None
    if scope == "shared" or participants is not None:
        users = _parse_participants(participants, participants_encoding)
        if not users:
            raise HTTPException(400, "participants query parameter required for shared scope")
    for n in _notes():
        if n["id"] != note_id:
            continue
        if scope == "desk":
            if n.get("groups"):
                return n
            break
        if users is not None:
            if all(_visible(n, u) for u in users):
                return n
            break
        if not x_on_behalf_of:
            raise HTTPException(400, "X-On-Behalf-Of header required")
        if _visible(n, x_on_behalf_of):
            return n
    raise HTTPException(404, "not found")


def main() -> None:
    import uvicorn

    uvicorn.run(
        app,
        host=os.environ.get("HOST", "127.0.0.1"),
        port=int(os.environ.get("PORT", "8290")),
        log_config=None,
    )
