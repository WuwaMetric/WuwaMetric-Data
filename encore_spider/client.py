import asyncio
import logging
from typing import Any

import httpx

API_URL = "https://api-v2.encore.moe/api/"
LEGACY_URL = "https://api.encore.moe/"
OPENAPI_URL = "https://api-v2.encore.moe/openapi.json"

logger = logging.getLogger(__name__)


class ApiError(RuntimeError):
    def __init__(self, url: str, error: Exception) -> None:
        super().__init__(f"Failed to fetch {url}: {error}")
        self.status_code = (
            error.response.status_code
            if isinstance(error, httpx.HTTPStatusError)
            else None
        )


class EncoreClient:
    def __init__(self, concurrency: int, retries: int = 4) -> None:
        limits = httpx.Limits(
            max_connections=concurrency,
            max_keepalive_connections=concurrency,
        )
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(60), limits=limits, follow_redirects=True
        )
        self._semaphore = asyncio.Semaphore(concurrency)
        self._retries = retries

    async def close(self) -> None:
        await self._client.aclose()

    async def get(self, path: str, *, legacy: bool = False) -> Any:
        base_url = LEGACY_URL if legacy else API_URL
        url = OPENAPI_URL if path == "openapi.json" else base_url + path.lstrip("/")
        params = {"ver": "latest"} if legacy else None
        last_error: Exception | None = None

        for attempt in range(1, self._retries + 1):
            try:
                async with self._semaphore:
                    response = await self._client.get(url, params=params)
                response.raise_for_status()
                return response.json()
            except httpx.HTTPStatusError as error:
                last_error = error
                retryable = (
                    error.response.status_code == 429
                    or error.response.status_code >= 500
                )
                if not retryable:
                    break
                if attempt < self._retries:
                    await asyncio.sleep(min(2 ** (attempt - 1), 4))
            except (httpx.HTTPError, ValueError) as error:
                last_error = error
                if attempt < self._retries:
                    await asyncio.sleep(2 ** (attempt - 1))

        assert last_error is not None
        raise ApiError(url, last_error) from last_error

    async def get_optional(self, path: str) -> Any | None:
        try:
            return await self.get(path)
        except ApiError as error:
            if error.status_code in {400, 404}:
                logger.warning("Skipping undocumented route %s: %s", path, error)
                return None
            raise

    async def get_detail(
        self, path: str, *, legacy: bool = False
    ) -> tuple[Any | None, int | None]:
        try:
            return await self.get(path, legacy=legacy), None
        except ApiError as error:
            if error.status_code is not None:
                return None, error.status_code
            raise
