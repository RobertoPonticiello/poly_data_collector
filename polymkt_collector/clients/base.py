"""Base async HTTP client: rate limiting + retry/backoff, shared by all REST clients.

READ-ONLY: only issues GET/POST against public, unauthenticated read endpoints.
"""

from __future__ import annotations

import asyncio
import random
from typing import Any

import httpx

from ..logging_setup import get_logger
from ..ratelimit import RateLimiter

log = get_logger("client")


class APIError(Exception):
    def __init__(self, status: int, body: str, url: str):
        self.status = status
        self.body = body
        self.url = url
        super().__init__(f"HTTP {status} for {url}: {body[:200]}")


class BaseClient:
    def __init__(
        self,
        base_url: str,
        limiter: RateLimiter,
        *,
        user_agent: str,
        timeout: float = 30.0,
        max_retries: int = 6,
        backoff_base: float = 0.5,
        backoff_max: float = 30.0,
    ):
        self.base_url = base_url.rstrip("/")
        self.limiter = limiter
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self.backoff_max = backoff_max
        self._client = httpx.AsyncClient(
            base_url=self.base_url,
            timeout=timeout,
            headers={"User-Agent": user_agent, "Accept": "application/json"},
            follow_redirects=True,
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def __aenter__(self) -> "BaseClient":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.aclose()

    def _retry_after(self, resp: httpx.Response) -> float | None:
        # Honor a Retry-After header or a retry_after_seconds field in a JSON error body.
        ra = resp.headers.get("Retry-After")
        if ra:
            try:
                return float(ra)
            except ValueError:
                pass
        try:
            data = resp.json()
            if isinstance(data, dict) and "retry_after_seconds" in data:
                return float(data["retry_after_seconds"])
        except Exception:
            pass
        return None

    async def request(
        self,
        method: str,
        path: str,
        *,
        rl_key: str,
        params: dict[str, Any] | None = None,
        json_body: Any | None = None,
        allow_status: tuple[int, ...] = (),
    ) -> httpx.Response:
        """Issue a request honoring the rate limiter, with retry/backoff on 429/5xx.

        `allow_status` lists non-2xx codes that should be returned (not retried/raised),
        e.g. 400 on prices-history for dead tokens.
        """
        attempt = 0
        while True:
            await self.limiter.acquire(rl_key)
            try:
                resp = await self._client.request(
                    method, path, params=params, json=json_body
                )
            except (httpx.TransportError, httpx.TimeoutException) as e:
                attempt += 1
                if attempt > self.max_retries:
                    raise APIError(0, f"transport error: {e}", path) from e
                await self._sleep_backoff(attempt)
                continue

            if resp.status_code < 400 or resp.status_code in allow_status:
                return resp

            if resp.status_code == 429 or 500 <= resp.status_code < 600:
                attempt += 1
                if attempt > self.max_retries:
                    raise APIError(resp.status_code, resp.text, str(resp.url))
                wait = self._retry_after(resp) or self._backoff(attempt)
                log.warning(
                    "http_retry", status=resp.status_code, url=str(resp.url),
                    attempt=attempt, wait=round(wait, 2),
                )
                await asyncio.sleep(wait)
                continue

            raise APIError(resp.status_code, resp.text, str(resp.url))

    def _backoff(self, attempt: int) -> float:
        return min(self.backoff_max, self.backoff_base * (2 ** (attempt - 1))) + random.uniform(0, 0.5)

    async def _sleep_backoff(self, attempt: int) -> None:
        await asyncio.sleep(self._backoff(attempt))

    async def get_json(self, path: str, *, rl_key: str, params: dict[str, Any] | None = None,
                       allow_status: tuple[int, ...] = ()) -> Any:
        resp = await self.request("GET", path, rl_key=rl_key, params=params, allow_status=allow_status)
        if resp.status_code in allow_status and resp.status_code >= 400:
            return None
        return resp.json()

    async def post_json(self, path: str, *, rl_key: str, json_body: Any,
                        allow_status: tuple[int, ...] = ()) -> Any:
        resp = await self.request("POST", path, rl_key=rl_key, json_body=json_body, allow_status=allow_status)
        if resp.status_code in allow_status and resp.status_code >= 400:
            return None
        return resp.json()
