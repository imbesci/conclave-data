from __future__ import annotations

import re


def _chunk_text(body: str, max_chars: int = 1500) -> list[str]:
    paras = [p.strip() for p in re.split(r"\n\s*\n+", body.strip()) if p.strip()]
    if not paras:
        return [body.strip()]
    chunks: list[str] = []
    cur = ""
    for p in paras:
        if cur and len(cur) + len(p) + 2 > max_chars:
            chunks.append(cur)
            cur = p
        else:
            cur = f"{cur}\n\n{p}" if cur else p
        while len(cur) > max_chars:
            chunks.append(cur[:max_chars])
            cur = cur[max_chars:].strip()
    if cur:
        chunks.append(cur)
    return chunks
