from __future__ import annotations

import os
from contextlib import contextmanager
from pathlib import Path

import psycopg
from psycopg import sql

from conclave_seed.settings import Targets


@contextmanager
def _ingest_conn(t: Targets, db_name: str):
    """Open a connection running as ``t.ingest_role``.

    Locally (trust auth, no password in ``admin_url``) we connect directly as ``conclave_ingest``.
    On RDS (password-authenticated ``ADMIN_URL`` secret), we connect as the admin user and switch
    roles via ``SET LOCAL ROLE conclave_ingest`` inside the transaction so forced RLS ingest policies
    apply without needing a separate password for ``conclave_ingest``.
    """
    if t.has_admin_password():
        with psycopg.connect(t.db(db_name)) as conn, conn.transaction():
            try:
                with conn.transaction():
                    conn.execute(sql.SQL("set local role {}").format(sql.Identifier(t.ingest_role)))
            except psycopg.errors.InsufficientPrivilege:
                conn.execute(sql.SQL("grant {} to current_user").format(sql.Identifier(t.ingest_role)))
                conn.execute(sql.SQL("set local role {}").format(sql.Identifier(t.ingest_role)))
            yield conn
    else:
        with psycopg.connect(t.ingest(db_name)) as conn:
            yield conn


def _headers() -> dict[str, str]:
    token_path = os.environ.get("CONCLAVE_PROJECTED_TOKEN", "/var/run/secrets/conclave/token")
    if os.environ.get("CONCLAVE_SERVICE_AUTH") == "k8s":
        token = Path(token_path).read_text().strip()
    else:
        token = os.environ.get("CONCLAVE_SERVICE_TOKEN", "dev-service-token")
    return {"Authorization": f"Bearer {token}", "X-Conclave-Service": "seed"}
