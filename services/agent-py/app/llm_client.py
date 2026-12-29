"""Client for the Go gateway's internal LLM proxy (POST /internal/v1/llm/chat)."""

from __future__ import annotations

import aiohttp
import structlog
from pydantic import ValidationError

from app.schemas import GatewayChatResponse

log = structlog.get_logger()


class GatewayError(Exception):
    """Failure calling the gateway. `retryable` drives the consumer's retry/DLQ policy."""

    def __init__(self, message: str, *, retryable: bool, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retryable = retryable
        self.retry_after = retry_after


class GatewayClient:
    def __init__(self, base_url: str, tenant_id: str, timeout_seconds: float, bypass_cache: bool) -> None:
        self._url = f"{base_url.rstrip('/')}/internal/v1/llm/chat"
        self._tenant_id = tenant_id
        self._bypass_cache = bypass_cache
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=timeout_seconds),
            connector=aiohttp.TCPConnector(limit=100),
        )

    async def assess(self, prompt: str) -> GatewayChatResponse:
        payload = {"tenant_id": self._tenant_id, "prompt": prompt, "bypass_cache": self._bypass_cache}
        try:
            async with self._session.post(self._url, json=payload) as resp:
                body = await resp.read()
                status = resp.status
                retry_after_header = resp.headers.get("Retry-After")
        except TimeoutError as exc:
            raise GatewayError("gateway request timed out", retryable=True) from exc
        except aiohttp.ClientError as exc:
            raise GatewayError(f"gateway unreachable: {exc}", retryable=True) from exc

        if status == 200:
            try:
                return GatewayChatResponse.model_validate_json(body)
            except ValidationError as exc:
                # The gateway already validates provider output; a violation here
                # is rare and usually transient (e.g. an LLM hiccup), so retry.
                raise GatewayError(f"gateway returned an invalid response: {exc.error_count()} errors", retryable=True) from exc

        snippet = body[:200].decode(errors="replace")
        if status == 429:
            retry_after = float(retry_after_header) if retry_after_header and retry_after_header.isdigit() else None
            raise GatewayError(f"gateway rate limited: {snippet}", retryable=True, retry_after=retry_after)
        if status >= 500 or status in (408, 499):
            raise GatewayError(f"gateway error {status}: {snippet}", retryable=True)
        raise GatewayError(f"gateway rejected request ({status}): {snippet}", retryable=False)

    async def aclose(self) -> None:
        await self._session.close()
