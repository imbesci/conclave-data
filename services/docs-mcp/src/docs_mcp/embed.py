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


def chunk_text(text: str, max_chars: int = 900) -> list[str]:
    """Split on paragraphs, packing them into chunks of at most ``max_chars``."""
    paras = [p.strip() for p in text.split("\n\n") if p.strip()]
    chunks: list[str] = []
    cur = ""
    for p in paras:
        if cur and len(cur) + len(p) + 2 > max_chars:
            chunks.append(cur)
            cur = p
        else:
            cur = f"{cur}\n\n{p}" if cur else p
    if cur:
        chunks.append(cur)
    return chunks
