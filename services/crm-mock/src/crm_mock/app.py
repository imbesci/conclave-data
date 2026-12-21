"""A stand-in for store 3: an outside client-relationship system with its own per-user ACLs.

It knows nothing about ACG groups or labels. It answers one question, "what can this user see?", for a
service account that is allowed to ask on behalf of any user. That is how many vendor systems work.
"""

from __future__ import annotations

import json
import os
import secrets
from pathlib import Path

from fastapi import Depends, FastAPI, Header, HTTPException

app = FastAPI(title="crm-mock")


def _notes() -> list[dict]:
    default = Path(__file__).resolve().parents[4] / "seed" / "crm.json"
    path = Path(os.environ.get("CRM_DATA", str(default)))
    return json.loads(path.read_text())["notes"]


def _service(authorization: str = Header(default="")) -> None:
    expected = os.environ.get("CRM_API_KEY", "dev-crm-key")
    if not secrets.compare_digest(authorization.removeprefix("Bearer "), expected):
        raise HTTPException(401, "bad service credentials")


def _visible(note: dict, user: str) -> bool:
    return user in note["acl"]


@app.get("/healthz")
def healthz() -> dict:
    return {"ok": True}


@app.get("/api/notes", dependencies=[Depends(_service)])
def search(q: str = "", limit: int = 20, x_on_behalf_of: str = Header(...)) -> dict:
    words = [w for w in q.lower().split() if w]
    hits = [
        n for n in _notes()
        if _visible(n, x_on_behalf_of) and (not words or any(w in (n["title"] + " " + n["body"]).lower() for w in words))
    ]
    return {"notes": hits[: max(1, min(limit, 100))]}


@app.get("/api/notes/{note_id}", dependencies=[Depends(_service)])
def get(note_id: str, x_on_behalf_of: str = Header(...)) -> dict:
    for n in _notes():
        if n["id"] == note_id and _visible(n, x_on_behalf_of):
            return n
    raise HTTPException(404, "not found")


def main() -> None:
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8290")))
