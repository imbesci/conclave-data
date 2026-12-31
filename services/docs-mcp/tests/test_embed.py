import math

from docs_mcp.embed import DIM, HashingEmbedder, chunk_text


def cosine(a, b):
    return sum(x * y for x, y in zip(a, b, strict=True))


def test_vectors_are_normalized_and_deterministic():
    e = HashingEmbedder()
    [a] = e.embed(["Northwind leverage and covenant headroom"])
    [b] = e.embed(["Northwind leverage and covenant headroom"])
    assert len(a) == DIM and a == b
    assert math.isclose(sum(v * v for v in a), 1.0, rel_tol=1e-9)


def test_related_text_ranks_above_unrelated():
    e = HashingEmbedder()
    q, near, far = e.embed(
        [
            "Northwind leverage covenant",
            "Northwind net leverage 4.1x, covenant headroom 18%",
            "rates outlook for 2027",
        ]
    )
    assert cosine(q, near) > cosine(q, far)


def test_chunks_pack_paragraphs_under_the_limit():
    text = "\n\n".join(f"Paragraph {i} " + "x" * 150 for i in range(6))
    chunks = chunk_text(text, max_chars=400)
    assert all(len(c) <= 400 for c in chunks)
    assert "".join(chunks).count("Paragraph") == 6
