"""Text embedding backends for the regulatory lookup (768 dimensions)."""

from __future__ import annotations

import hashlib
import math
import re
import struct
from typing import Protocol

import aiohttp

EMBEDDING_DIM = 768

_WORD_RE = re.compile(r"[^\W_]+", re.UNICODE)


class EmbeddingError(Exception):
    pass


class Embedder(Protocol):
    async def embed(self, text: str) -> list[float]: ...

    async def aclose(self) -> None: ...


def _fnv64a(data: bytes) -> int:
    h = 0xCBF29CE484222325
    for b in data:
        h ^= b
        h = (h * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h


class MockEmbedder:
    """Deterministic offline embedder using the hashing trick.

    Every word is hashed into a signed bucket, so identical texts give identical
    vectors and texts sharing most words are close in cosine distance. Mirrors
    the gateway's mock provider (LLM_PROVIDER=mock).
    """

    async def embed(self, text: str) -> list[float]:
        vec = [0.0] * EMBEDDING_DIM
        for word in _WORD_RE.findall(text.lower()):
            h = _fnv64a(word.encode())
            vec[h % EMBEDDING_DIM] += 1.0 if (h >> 63) == 0 else -1.0

        norm = math.sqrt(sum(v * v for v in vec))
        if norm == 0:
            digest = hashlib.sha256(text.encode()).digest()
            vec = [float(struct.unpack_from(">H", digest, (i * 2) % 30)[0] - 32768) for i in range(EMBEDDING_DIM)]
            norm = math.sqrt(sum(v * v for v in vec))
        return [v / norm for v in vec]

    async def aclose(self) -> None:
        return None


class GeminiEmbedder:
    def __init__(self, api_key: str, base_url: str, model: str, timeout_seconds: float = 10.0) -> None:
        self._url = f"{base_url.rstrip('/')}/models/{model}:embedContent"
        self._model = model
        self._headers = {"x-goog-api-key": api_key, "Content-Type": "application/json"}
        self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=timeout_seconds))

    async def embed(self, text: str) -> list[float]:
        body = {
            "model": f"models/{self._model}",
            "content": {"parts": [{"text": text}]},
            "outputDimensionality": EMBEDDING_DIM,
        }
        try:
            async with self._session.post(self._url, json=body, headers=self._headers) as resp:
                if resp.status != 200:
                    detail = (await resp.text())[:300]
                    raise EmbeddingError(f"gemini embed status {resp.status}: {detail}")
                data = await resp.json()
        except aiohttp.ClientError as exc:
            raise EmbeddingError(f"gemini embed request failed: {exc}") from exc
        except TimeoutError as exc:
            raise EmbeddingError("gemini embed timed out") from exc

        values = data.get("embedding", {}).get("values")
        if not isinstance(values, list) or len(values) != EMBEDDING_DIM:
            raise EmbeddingError(f"gemini embed returned unexpected dimensions: {len(values or [])}")
        norm = math.sqrt(sum(v * v for v in values))
        if norm == 0:
            raise EmbeddingError("gemini embed returned a zero vector")
        return [v / norm for v in values]

    async def aclose(self) -> None:
        await self._session.close()


def vector_literal(vec: list[float]) -> str:
    """pgvector text input format, e.g. '[0.1,0.2]'."""
    return "[" + ",".join(f"{v:.7g}" for v in vec) + "]"
