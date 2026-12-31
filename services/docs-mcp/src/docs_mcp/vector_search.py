from __future__ import annotations

_vector_version: tuple[int, ...] | None = None


async def _ensure_vector_version(conn) -> tuple[int, ...]:
    global _vector_version
    if _vector_version is None:
        row = await (
            await conn.execute("select extversion from pg_extension where extname = 'vector'")
        ).fetchone()
        _vector_version = tuple(int(x) for x in row["extversion"].split(".")[:2]) if row else (0, 0)
    return _vector_version


def _tune_ann_sql(version: tuple[int, ...]) -> str:
    if version >= (0, 8):
        return "select set_config('hnsw.ef_search', '200', true), set_config('hnsw.iterative_scan', 'relaxed_order', true)"
    return "select set_config('hnsw.ef_search', '200', true)"


async def _tune_ann(conn) -> None:
    """Row-level security filters after the index scan. pgvector 0.8+ keeps scanning until it has enough rows;
    older versions get a wider candidate list instead."""
    ver = await _ensure_vector_version(conn)
    await conn.execute(_tune_ann_sql(ver))
