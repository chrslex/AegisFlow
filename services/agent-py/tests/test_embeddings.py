import math

from app.embeddings import EMBEDDING_DIM, MockEmbedder, vector_literal


def dot(a: list[float], b: list[float]) -> float:
    return sum(x * y for x, y in zip(a, b, strict=True))


async def test_mock_embedder_is_deterministic_unit_vector():
    e = MockEmbedder()
    a = await e.embed("Urgent invoice settlement for offshore consulting")
    b = await e.embed("Urgent invoice settlement for offshore consulting")
    assert len(a) == EMBEDDING_DIM
    assert math.isclose(dot(a, a), 1.0, rel_tol=1e-9)
    assert a == b


async def test_mock_embedder_similarity_tracks_word_overlap():
    e = MockEmbedder()
    base = await e.embed("structuring split payments offshore consulting invoice")
    near = await e.embed("structuring split payments offshore consulting invoice please")
    far = await e.embed("weather forecast tomorrow sunny")
    assert dot(base, near) > 0.9
    assert dot(base, far) < 0.5


async def test_empty_text_still_yields_unit_vector():
    v = await MockEmbedder().embed("")
    assert math.isclose(dot(v, v), 1.0, rel_tol=1e-9)


def test_vector_literal_format():
    assert vector_literal([0.5, -1.0]) == "[0.5,-1]"
