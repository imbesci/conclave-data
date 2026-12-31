from __future__ import annotations

import argparse
import json

import httpx

from conclave_seed.actions import seed_actions
from conclave_seed.connections import _headers
from conclave_seed.core_data import seed_core
from conclave_seed.docs import seed_docs
from conclave_seed.settings import Targets
from conclave_seed.store1 import seed_store1


def run(t: Targets | None = None, *, only: str = "all") -> dict:
    t = t or Targets.from_env()
    out: dict[str, int | bool] = {}
    with httpx.Client(headers=_headers(), timeout=30) as client:
        if only in ("all", "core"):
            seed_core(t, client)
            out["core_seeded"] = True
        if only in ("all", "stores"):
            out["store1_records"] = seed_store1(t, client)
            out["documents"] = seed_docs(t, client)
    if only in ("all", "stores"):
        seed_actions(t)
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description="Seed the Conclave demo firm")
    ap.add_argument(
        "--only",
        choices=("all", "core", "stores"),
        default="all",
        help="Seed both core and data stores (default), or only one half (for split EKS Helm Jobs).",
    )
    args = ap.parse_args()
    print(json.dumps(run(only=args.only)))
