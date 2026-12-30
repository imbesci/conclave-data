"""Watch the CRM metadata feed for new or edited client notes and report ``data.changed`` to core."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import threading
import uuid
from typing import Any

import httpx
from conclave_mcp_kit import CoreClient, start_poll_loop
from conclave_mcp_kit.stores import connect

from .server import _clean_group_list, _clean_user_acl

log = logging.getLogger("conclave.crm.changes")
DEFAULT_POLL_SECONDS = 30.0
DEFAULT_LEASE_SECONDS = 60.0
_LABEL_INTERN_CONCURRENCY = 16


def state_url() -> str:
    return (
        os.environ.get("CRM_STATE_URL")
        or os.environ.get("STORE1_URL")
        or "postgresql://conclave_mcp_reader@localhost:5432/conclave_store1"
    )


class CrmChangeWatcher:
    """Polls CRM note ids, digests and ACLs (never note content) and reports additions/changes to core.

    Persists its last-seen digest map in Postgres (``crm_change_cursor``) using a short-lived lease and
    cursor-versioned idempotency keys so restarts never miss edits made during downtime, concurrent or crashed
    replicas avoid duplicate events, and Postgres locks/transactions are never held across external HTTP calls.
    """

    def __init__(
        self,
        core: CoreClient,
        crm: Any,
        *,
        db_url: str | None = None,
        consumer: str = "crm-mcp",
        lease_seconds: float = DEFAULT_LEASE_SECONDS,
    ) -> None:
        self.core = core
        self.crm = crm
        self.db_url = db_url
        self.consumer = consumer
        self.lease_seconds = max(5.0, lease_seconds)
        self._user_labels: dict[tuple[tuple[str, ...], tuple[str, ...]], int] = {}
        self._group_labels: dict[tuple[tuple[str, ...], tuple[str, ...]], int] = {}

    @staticmethod
    def _label_spec(item: dict[str, Any]) -> tuple[str, tuple[tuple[str, ...], tuple[str, ...]]] | None:
        nid = str(item.get("id") or "")
        excluded_list = _clean_group_list(item.get("excluded_groups"))
        groups_list = _clean_group_list(item.get("groups"))
        users_list = _clean_user_acl(item.get("acl"))
        if excluded_list is None or groups_list is None or users_list is None:
            log.warning("skipping CRM change for note %s: malformed groups/excluded_groups/acl", nid)
            return None
        excluded = tuple(excluded_list)
        if groups_list:
            return ("group", (tuple(groups_list), excluded))
        if not users_list:
            return None
        return ("user", (tuple(users_list), excluded))

    async def _intern_spec(self, kind: str, key: tuple[tuple[str, ...], tuple[str, ...]], nid: str = "") -> int | None:
        try:
            if kind == "group":
                if key not in self._group_labels:
                    groups, excluded = key
                    self._group_labels[key] = await self.core.intern_label(all_of=list(groups), none_of=list(excluded))
                return self._group_labels[key]
            if key not in self._user_labels:
                users, excluded = key
                self._user_labels[key] = await self.core.intern_label(
                    any_of=[f"user:{u}" for u in users], none_of=list(excluded)
                )
            return self._user_labels[key]
        except httpx.HTTPStatusError as exc:
            # P2-N13: A single note with unknown/rejected groups must not abort the poll or stall crm_change_cursor.
            if exc.response is not None and exc.response.status_code in (400, 422):
                log.warning(
                    "skipping CRM change for note %s: policy-svc rejected label (%s)",
                    nid,
                    exc.response.status_code,
                )
                return None
            raise

    async def _label_for(self, item: dict[str, Any]) -> int | None:
        spec = self._label_spec(item)
        if spec is None:
            return None
        kind, key = spec
        return await self._intern_spec(kind, key, str(item.get("id") or ""))

    async def _resolve_changed_labels(self, changed: list[tuple[dict[str, Any], str | None]]) -> list[tuple[dict[str, Any], str | None, int]]:
        """Deduplicate label specs across changed notes and intern uncached labels concurrently."""
        parsed: list[tuple[dict[str, Any], str | None, str, tuple[tuple[str, ...], tuple[str, ...]]]] = []
        missing: list[tuple[str, tuple[tuple[str, ...], tuple[str, ...]], str]] = []
        seen_missing: set[tuple[str, tuple[tuple[str, ...], tuple[str, ...]]]] = set()

        for it, prev in changed:
            spec = self._label_spec(it)
            if spec is None:
                continue
            kind, key = spec
            parsed.append((it, prev, kind, key))
            cache = self._group_labels if kind == "group" else self._user_labels
            if key not in cache and (kind, key) not in seen_missing:
                seen_missing.add((kind, key))
                missing.append((kind, key, str(it.get("id") or "")))

        if missing:
            sem = asyncio.Semaphore(_LABEL_INTERN_CONCURRENCY)

            async def _run(kind: str, key: tuple[tuple[str, ...], tuple[str, ...]], nid: str) -> None:
                async with sem:
                    await self._intern_spec(kind, key, nid)

            await asyncio.gather(*(_run(k, key, nid) for k, key, nid in missing))

        out: list[tuple[dict[str, Any], str | None, int]] = []
        for it, prev, kind, key in parsed:
            lid = self._group_labels.get(key) if kind == "group" else self._user_labels.get(key)
            if lid is not None:
                out.append((it, prev, lid))
        return out

    async def _renew_lease_loop(self, db_url: str, token: str) -> None:
        interval = max(1.0, self.lease_seconds / 2.0)
        while True:
            await asyncio.sleep(interval)
            try:
                async with (
                    await connect(db_url, application_name="crm-change-watcher") as conn,
                    conn.transaction(),
                ):
                    cur = await conn.execute(
                        """
                        update crm_change_cursor
                        set lease_until = now() + make_interval(secs => %s)
                        where consumer = %s and lease_owner = %s
                        """,
                        (self.lease_seconds, self.consumer, token),
                    )
                    if getattr(cur, "rowcount", None) == 0:
                        log.warning("crm_change_cursor lease lost during renewal for %s", self.consumer)
                        return
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - best-effort renewal; phase 3 verifies ownership
                log.warning("failed to renew crm_change_cursor lease for %s: %s", self.consumer, exc)

    async def _release_lease(self, db_url: str, token: str) -> None:
        try:
            async with (
                await connect(db_url, application_name="crm-change-watcher") as conn,
                conn.transaction(),
            ):
                await conn.execute(
                    """
                    update crm_change_cursor
                    set lease_owner = null, lease_until = null
                    where consumer = %s and lease_owner = %s
                    """,
                    (self.consumer, token),
                )
        except Exception as exc:  # noqa: BLE001 - best-effort lease cleanup; lease also expires automatically
            log.warning("failed to release crm_change_cursor lease for %s: %s", self.consumer, exc)

    async def poll(self) -> int:
        """Fetch current note digests and report any added or modified notes.

        The first poll for a consumer establishes the persisted baseline without emitting historic notes.
        If another replica holds a live lease on the cursor row, this poll returns 0 immediately.
        External HTTP calls run strictly outside any Postgres transaction or row lock.
        """
        db_url = self.db_url or state_url()
        token = uuid.uuid4().hex

        # Phase 1: short atomic transaction to claim the cursor lease and read persisted state.
        async with (
            await connect(db_url, application_name="crm-change-watcher") as conn,
            conn.transaction(),
        ):
            await conn.execute(
                """
                insert into crm_change_cursor (consumer)
                values (%s)
                on conflict (consumer) do nothing
                """,
                (self.consumer,),
            )
            cur = await (
                await conn.execute(
                    """
                    update crm_change_cursor
                    set lease_owner = %s,
                        lease_until = now() + make_interval(secs => %s)
                    where consumer = %s
                      and (lease_until is null or lease_until <= now())
                    returning seen, initialized, cursor_version
                    """,
                    (token, self.lease_seconds, self.consumer),
                )
            ).fetchone()
        if not cur:
            return 0

        # Phase 2: external HTTP calls with zero DB connections or locks held.
        # Keep the lease alive in the background if CRM/policy calls run long; cancel before Phase 3.
        initialized = bool(cur["initialized"])
        seen: dict[str, str] = dict(cur["seen"] or {})
        cursor_version = int(cur.get("cursor_version") or 0)
        renew_task = asyncio.create_task(self._renew_lease_loop(db_url, token))
        try:
            items = await self.crm.list_changes()
            current = {str(it["id"]): str(it["digest"]) for it in items}
            if not initialized:
                recorded = 0
            else:
                changed: list[tuple[dict[str, Any], str | None]] = []
                for it in items:
                    nid = str(it["id"])
                    digest = str(it["digest"])
                    prev = seen.get(nid)
                    if prev != digest:
                        changed.append((it, prev))
                resolved = await self._resolve_changed_labels(changed) if changed else []
                events = []
                for it, prev, label_id in resolved:
                    # Include cursor_version so A->B->A edits get distinct keys while crash/lease-loss retries deduplicate.
                    # Hash long id+digest pairs so >115-char note IDs never truncate the digest.
                    raw_key = f"crm:{self.consumer}:{cursor_version}:{it['id']}:{it['digest']}"
                    if len(raw_key) > 200:
                        pair_hash = hashlib.sha256(f"{it['id']}:{it['digest']}".encode()).hexdigest()[:40]
                        idemp_key = f"crm:{self.consumer}:{cursor_version}:h:{pair_hash}"[:200]
                    else:
                        idemp_key = raw_key
                    events.append(
                        {
                            "kind": "data.changed",
                            "ref_id": str(it["id"]),
                            "label_ids": [label_id],
                            "idempotency_key": idemp_key,
                            "payload": {"store": "crm", "kind": "note", "op": "added" if prev is None else "changed"},
                        }
                    )
                recorded = await self.core.emit_events(events) if events else 0
        except BaseException:
            renew_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await renew_task
            await self._release_lease(db_url, token)
            raise
        else:
            renew_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await renew_task

        # Phase 3: short atomic transaction to advance the cursor (only if changed) and release the lease.
        async with (
            await connect(db_url, application_name="crm-change-watcher") as conn,
            conn.transaction(),
        ):
            if not initialized:
                res = await conn.execute(
                    """
                    update crm_change_cursor
                    set seen = %s::jsonb, initialized = true, cursor_version = cursor_version + 1,
                        updated_at = now(), lease_owner = null, lease_until = null
                    where consumer = %s and lease_owner = %s
                    """,
                    (json.dumps(current), self.consumer, token),
                )
            elif current != seen:
                res = await conn.execute(
                    """
                    update crm_change_cursor
                    set seen = %s::jsonb, cursor_version = cursor_version + 1,
                        updated_at = now(), lease_owner = null, lease_until = null
                    where consumer = %s and lease_owner = %s
                    """,
                    (json.dumps(current), self.consumer, token),
                )
            else:
                res = await conn.execute(
                    """
                    update crm_change_cursor
                    set lease_owner = null, lease_until = null
                    where consumer = %s and lease_owner = %s
                    """,
                    (self.consumer, token),
                )
            if getattr(res, "rowcount", None) == 0:
                log.warning(
                    "crm_change_cursor lease lost before phase 3 commit for consumer %s (token=%s)",
                    self.consumer,
                    token[:8],
                )
        return recorded


def start_change_watcher(core: CoreClient, crm: Any) -> threading.Event:
    """Run ``CrmChangeWatcher.poll`` on a light background interval while crm-mcp runs."""
    watcher = CrmChangeWatcher(core, crm)
    return start_poll_loop(
        "crm-change-watcher",
        watcher.poll,
        default_interval=DEFAULT_POLL_SECONDS,
        logger=log,
    )
