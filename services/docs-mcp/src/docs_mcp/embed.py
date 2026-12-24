"""Embeddings for store 2.

Locally a deterministic feature-hashing embedder stands in, so tests and the demo need no model. On AWS,
Titan Text Embeddings V2 through Bedrock gives 256-dimension normalized vectors of the same shape.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import math
import os
import re
from typing import Protocol

DIM = 256
_WORD = re.compile(r"[a-z0-9]+")


class Embedder(Protocol):
    def embed(self, texts: list[str]) -> list[list[float]]: ...


class HashingEmbedder:
    """Words and word pairs hashed into 256 signed buckets, then normalized. Good enough to rank by overlap."""

    def embed(self, texts: list[str]) -> list[list[float]]:
        return [self._one(t) for t in texts]

    def _one(self, text: str) -> list[float]:
        words = _WORD.findall(text.lower())
        features = words + [f"{a} {b}" for a, b in itertools.pairwise(words)]
        vec = [0.0] * DIM
        for f in features:
            h = hashlib.blake2b(f.encode(), digest_size=8).digest()
            idx = int.from_bytes(h[:4], "little") % DIM
            vec[idx] += 1.0 if h[4] & 1 else -1.0
        norm = math.sqrt(sum(v * v for v in vec)) or 1.0
        return [v / norm for v in vec]


class BedrockTitanEmbedder:
    def __init__(self, model_id: str = "amazon.titan-embed-text-v2:0") -> None:
        import boto3

        self.model_id = model_id
        self.client = boto3.client("bedrock-runtime")

    def embed(self, texts: list[str]) -> list[list[float]]:
        out = []
        for t in texts:
            resp = self.client.invoke_model(
                modelId=self.model_id,
                body=json.dumps({"inputText": t[:30000], "dimensions": DIM, "normalize": True}),
            )
            out.append(json.loads(resp["body"].read())["embedding"])
        return out


def embedder() -> Embedder:
    return BedrockTitanEmbedder() if os.environ.get("CONCLAVE_EMBEDDER") == "bedrock" else HashingEmbedder()


def to_pgvector(vec: list[float]) -> str:
    return "[" + ",".join(f"{v:.6f}" for v in vec) + "]"


def _split_long_block(block: str, max_chars: int, overlap: int) -> list[str]:
    """Split an oversized single-newline or dense block (e.g. PDF page, Excel sheet, PPTX slide) into chunks <= max_chars."""
    eff_overlap = max(0, min(overlap, max_chars // 3))
    lines = [ln.strip() for ln in block.splitlines() if ln.strip()]
    if not lines:
        return []

    # First ensure no individual line exceeds max_chars by breaking on word/char boundaries.
    pieces: list[str] = []
    for ln in lines:
        if len(ln) <= max_chars:
            pieces.append(ln)
            continue
        start = 0
        n = len(ln)
        while start < n:
            end = min(start + max_chars, n)
            if end < n:
                cut = ln.rfind(" ", start + max_chars // 2, end)
                if cut > start:
                    end = cut
            seg = ln[start:end].strip()
            if seg:
                pieces.append(seg)
            if end >= n:
                break
            nxt = max(start + 1, end - eff_overlap) if eff_overlap else end
            start = nxt

    out: list[str] = []
    cur = ""
    for piece in pieces:
        if cur and len(cur) + len(piece) + 1 > max_chars:
            out.append(cur)
            if eff_overlap:
                tail = cur[-eff_overlap:].lstrip()
                if tail and len(tail) + len(piece) + 1 <= max_chars:
                    cur = f"{tail}\n{piece}"
                else:
                    cur = piece
            else:
                cur = piece
        else:
            cur = f"{cur}\n{piece}" if cur else piece
    if cur:
        out.append(cur)
    return out


def chunk_text(text: str, max_chars: int = 900, overlap: int | None = None) -> list[str]:
    """Split on paragraphs, packing them into chunks of at most ``max_chars``.

    Oversized blocks (such as single-newline PDF pages, Excel sheets, or PPTX slides) are further split on
    single newlines and word boundaries with sliding-window overlap so every chunk fits within ``max_chars``.
    """
    max_chars = max(64, max_chars)
    block_overlap = min(120, max_chars // 4) if overlap is None else max(0, overlap)
    paras = [p.strip() for p in text.split("\n\n") if p.strip()]
    chunks: list[str] = []
    cur = ""
    for p in paras:
        if len(p) > max_chars:
            if cur:
                chunks.append(cur)
                cur = ""
            chunks.extend(_split_long_block(p, max_chars, block_overlap))
            continue
        if cur and len(cur) + len(p) + 2 > max_chars:
            chunks.append(cur)
            cur = p
        else:
            cur = f"{cur}\n\n{p}" if cur else p
    if cur:
        chunks.append(cur)
    return chunks
