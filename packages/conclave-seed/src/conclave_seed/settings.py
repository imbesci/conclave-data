"""Seed the demo firm: groups, people and division spaces in core; labeled data in stores 1 and 2.

Store 3 (the CRM mock) reads ``seed/crm.json`` directly. Every step is idempotent, so the seed can run on
every ``make up`` or via opt-in EKS Helm seed Jobs (``--only core`` under ``conclave-core`` and ``--only stores``
under ``conclave-data``).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

DEFAULT_SEED_DIR = Path(__file__).resolve().parents[4] / "seed"


def _seed_dir() -> Path:
    return Path(os.environ.get("CONCLAVE_SEED_DIR", str(DEFAULT_SEED_DIR)))


@dataclass
class Targets:
    session_url: str
    policy_url: str
    admin_url: str
    store1_db: str = "conclave_store1"
    docs_db: str = "conclave_docs"
    actions_db: str = "conclave_actions"
    ingest_role: str = "conclave_ingest"

    @classmethod
    def from_env(cls) -> Targets:
        return cls(
            session_url=os.environ.get("CONCLAVE_SESSION_URL", "http://localhost:8101"),
            policy_url=os.environ.get("CONCLAVE_POLICY_URL", "http://localhost:8102"),
            admin_url=os.environ.get("CONCLAVE_STORE_ADMIN_URL", "postgresql://postgres@localhost:5432"),
            store1_db=os.environ.get("CONCLAVE_STORE1_DB", "conclave_store1"),
            docs_db=os.environ.get("CONCLAVE_DOCS_DB", "conclave_docs"),
            actions_db=os.environ.get("CONCLAVE_ACTIONS_DB", "conclave_actions"),
        )

    def db(self, name: str) -> str:
        return f"{self.admin_url.rstrip('/')}/{name}"

    def ingest(self, name: str) -> str:
        base = self.admin_url.rstrip("/")
        scheme, rest = base.split("://", 1)
        host = rest.split("@", 1)[-1]
        return f"{scheme}://{self.ingest_role}@{host}/{name}"

    def has_admin_password(self) -> bool:
        return bool(urlsplit(self.admin_url).password)
