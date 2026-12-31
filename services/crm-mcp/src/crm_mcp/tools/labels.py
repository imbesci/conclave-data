from __future__ import annotations

import asyncio
import logging
import time

import httpx
from conclave_mcp_kit import CoreClient

from crm_mcp.access_lists import _clean_group_list, _clean_user_acl
from crm_mcp.results import _format_note

log = logging.getLogger("conclave.crm")

_LABEL_INTERN_CONCURRENCY = 16


async def _label_and_filter(
    core: CoreClient | None,
    group_label_cache,
    user_label_cache,
    notes: list[dict],
    call,
    *,
    guard_started: float = 0.0,
) -> list[dict]:
    return await _intern_and_filter(
        core, group_label_cache, user_label_cache, notes, call, desk_only=False, guard_started=guard_started
    )


async def shared_desk(
    core: CoreClient | None,
    group_label_cache,
    user_label_cache,
    notes: list[dict],
    call,
    *,
    guard_started: float = 0.0,
) -> list[dict]:
    return await _intern_and_filter(
        core, group_label_cache, user_label_cache, notes, call, desk_only=True, guard_started=guard_started
    )


async def _intern_missing_principals(
    core: CoreClient | None,
    group_label_cache,
    user_label_cache,
    missing_groups: list[tuple[tuple[str, ...], tuple[str, ...]]],
    missing_users: list[tuple[tuple[str, ...], tuple[str, ...]]],
):
    interned_any = False
    if missing_groups or missing_users:
        sem = asyncio.Semaphore(_LABEL_INTERN_CONCURRENCY)

        async def _intern_group(key: tuple[tuple[str, ...], tuple[str, ...]]) -> bool:
            g_key, n_key = key
            async with sem:
                try:
                    lid = await core.intern_label(all_of=list(g_key), none_of=list(n_key))
                except httpx.HTTPStatusError as exc:
                    if exc.response.status_code in (400, 422):
                        log.warning(
                            "crm-mcp: dropping notes after policy-svc rejected group label (%s)",
                            exc.response.status_code,
                        )
                        return False
                    raise
                group_label_cache[key] = (lid, time.monotonic())
                return True

        async def _intern_user(key: tuple[tuple[str, ...], tuple[str, ...]]) -> bool:
            u_key, n_key = key
            async with sem:
                try:
                    lid = await core.intern_label(any_of=[f"user:{u}" for u in u_key], none_of=list(n_key))
                except httpx.HTTPStatusError as exc:
                    if exc.response.status_code in (400, 422):
                        log.warning(
                            "crm-mcp: dropping notes after policy-svc rejected user label (%s)",
                            exc.response.status_code,
                        )
                        return False
                    raise
                user_label_cache[key] = (lid, time.monotonic())
                return True

        results = await asyncio.gather(
            *(_intern_group(k) for k in missing_groups),
            *(_intern_user(k) for k in missing_users),
        )
        interned_any = any(results)
    return interned_any


async def _intern_and_filter(
    core: CoreClient | None,
    group_label_cache,
    user_label_cache,
    notes: list[dict],
    call,
    *,
    desk_only: bool,
    guard_started: float,
) -> list[dict]:
    if not notes:
        return []
    parsed: list[tuple[dict, str, tuple[tuple[str, ...], tuple[str, ...]]]] = []
    missing_groups: list[tuple[tuple[str, ...], tuple[str, ...]]] = []
    seen_mg: set[tuple[tuple[str, ...], tuple[str, ...]]] = set()
    missing_users: list[tuple[tuple[str, ...], tuple[str, ...]]] = []
    seen_mu: set[tuple[tuple[str, ...], tuple[str, ...]]] = set()

    for n in notes:
        excluded = _clean_group_list(n.get("excluded_groups"))
        if excluded is None:
            log.warning("crm-mcp: dropping note %r with malformed excluded_groups", n.get("id"))
            continue
        groups = _clean_group_list(n.get("groups"))
        if desk_only:
            if not groups:
                continue
            key = (tuple(groups), tuple(excluded))
            parsed.append((n, "group", key))
            if key not in group_label_cache and key not in seen_mg:
                seen_mg.add(key)
                missing_groups.append(key)
            continue
        acl = _clean_user_acl(n.get("acl"))
        if groups is None or acl is None:
            log.warning("crm-mcp: dropping note %r with malformed groups/acl", n.get("id"))
            continue
        if not groups and not acl:
            log.warning("crm-mcp: dropping note %r missing both groups and acl (fail-closed)", n.get("id"))
            continue
        if groups:
            key = (tuple(groups), tuple(excluded))
            parsed.append((n, "group", key))
            if key not in group_label_cache and key not in seen_mg:
                seen_mg.add(key)
                missing_groups.append(key)
        else:
            key = (tuple(acl), tuple(excluded))
            parsed.append((n, "user", key))
            if key not in user_label_cache and key not in seen_mu:
                seen_mu.add(key)
                missing_users.append(key)

    if not parsed:
        return []

    interned_any = await _intern_missing_principals(
        core, group_label_cache, user_label_cache, missing_groups, missing_users
    )

    labeled: list[tuple[dict, int, float]] = []
    for n, kind, key in parsed:
        entry = group_label_cache.get(key) if kind == "group" else user_label_cache.get(key)
        if entry is not None:
            labeled.append((n, entry[0], entry[1]))
    if not labeled:
        return []

    if interned_any or any(cached_at >= guard_started for _n, _lid, cached_at in labeled):
        permitted = set(
            (await core.epoch(call.claims.space, call.claims.epoch, max_age=0)).permitted_label_ids
        )
    else:
        permitted = set(call.permitted)
    return [_format_note(n, lid) for n, lid, _ts in labeled if lid in permitted]
