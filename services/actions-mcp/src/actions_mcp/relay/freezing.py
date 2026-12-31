from __future__ import annotations

import os

from conclave_contracts import tool_matches
from conclave_mcp_kit import service_headers

from actions_mcp.relay.clients import _http_get
from actions_mcp.relay.settings import _KIND_TO_TOOL


def _tool_for_kind(kind: str) -> str:
    return _KIND_TO_TOOL.get(kind, f"actions.{kind}")


def _relay_headers() -> dict[str, str]:
    return service_headers("actions-relay")


def _fetch_runtime_config() -> dict | None:
    session_url = os.environ.get("CONCLAVE_SESSION_URL", "").strip().rstrip("/")
    if not session_url:
        return None
    try:
        r = _http_get(f"{session_url}/v1/config/runtime", headers=_relay_headers(), timeout=5)
        r.raise_for_status()
        return r.json()
    except Exception:
        return None


def _is_frozen_for_tool(cfg: dict | None, tool: str) -> bool:
    if cfg is None:
        return True
    if cfg.get("actions_frozen", False):
        return True
    if "actions" in (cfg.get("disabled_servers") or []):
        return True
    if any(tool_matches(p, tool) for p in (cfg.get("disabled_tools") or [])):
        return True
    for cc in cfg.get("connectors") or []:
        if cc.get("server_id") == "actions" and not cc.get("enabled", True):
            return True
    return False


def _actions_frozen(tool: str = "actions.email_send") -> bool:
    """Fail-closed kill-switch check: pauses outbox drain if core is unreachable or the tool is disabled."""
    return _is_frozen_for_tool(_fetch_runtime_config(), tool)
