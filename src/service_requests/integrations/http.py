"""Cliente HTTP JSON resiliente: timeouts + reintentos (tenacity) + circuit breaker."""

import logging
from typing import Any, Final

import httpx
from tenacity import (
    AsyncRetrying,
    RetryCallState,
    retry_if_exception_type,
    stop_after_attempt,
    wait_random_exponential,
)

from service_requests.config import Settings
from service_requests.integrations.circuit_breaker import CircuitBreaker
from service_requests.services.processing import IntegrationError

logger = logging.getLogger(__name__)

CONNECT_TIMEOUT_SECONDS: Final = 2.0
RETRY_MAX_WAIT_SECONDS: Final = 5.0
# Genérico: no identifica a nadie.
USER_AGENT: Final = "solicitudes-api-worker"


class _TransientHttpError(Exception):
    """Error que vale la pena reintentar (red, timeout, 5xx o 429)."""


def create_http_client(base_url: str, settings: Settings) -> httpx.AsyncClient:
    """Un `AsyncClient` por API, con timeout total y uno de conexión más corto."""
    timeout = httpx.Timeout(
        settings.http_timeout_seconds,
        connect=min(CONNECT_TIMEOUT_SECONDS, settings.http_timeout_seconds),
    )
    return httpx.AsyncClient(
        base_url=base_url, timeout=timeout, headers={"User-Agent": USER_AGENT}
    )


class JsonHttpClient:
    """Una API: timeouts (en el `AsyncClient`) + reintentos (tenacity) + breaker.

    El breaker envuelve la llamada lógica completa (con sus reintentos): una
    llamada que agota los intentos cuenta como UN fallo. Todo error sale como
    `IntegrationError`.
    """

    def __init__(
        self,
        api: str,
        client: httpx.AsyncClient,
        breaker: CircuitBreaker,
        *,
        attempts: int,
        backoff_seconds: float,
    ) -> None:
        self.api = api
        self._client = client
        self._breaker = breaker
        self._attempts = attempts
        self._backoff_seconds = backoff_seconds

    async def request_json(self, method: str, path: str, *, json: Any = None) -> Any:
        """Hace la petición y devuelve el JSON de la respuesta (None si viene vacía)."""
        return await self._breaker.call(lambda: self._with_retries(method, path, json))

    async def request_object(
        self, method: str, path: str, *, json: Any = None
    ) -> dict[str, Any]:
        """Como `request_json`, pero exige un objeto JSON."""
        data = await self.request_json(method, path, json=json)
        if not isinstance(data, dict):
            raise IntegrationError(self.api, "expected a JSON object", retryable=False)
        return data

    async def _with_retries(self, method: str, path: str, json: Any) -> Any:
        retrying = AsyncRetrying(
            stop=stop_after_attempt(self._attempts),
            # Backoff exponencial con jitter: multiplier × 2^n, al azar, hasta 5 s.
            wait=wait_random_exponential(
                multiplier=self._backoff_seconds, max=RETRY_MAX_WAIT_SECONDS
            ),
            retry=retry_if_exception_type(_TransientHttpError),
            reraise=True,
            before_sleep=self._log_retry,
        )
        try:
            return await retrying(self._send_once, method, path, json)
        except _TransientHttpError as exc:
            raise IntegrationError(self.api, str(exc), retryable=True) from exc

    async def _send_once(self, method: str, path: str, json: Any) -> Any:
        try:
            response = await self._client.request(method, path, json=json)
        except httpx.TransportError as exc:  # incluye los timeouts
            raise _TransientHttpError(type(exc).__name__) from exc
        status = response.status_code
        if status >= 500 or status == httpx.codes.TOO_MANY_REQUESTS:
            raise _TransientHttpError(f"HTTP {status}")
        if not response.is_success:
            raise IntegrationError(self.api, f"HTTP {status}", retryable=False)
        if not response.content:
            return None
        try:
            return response.json()
        except ValueError as exc:
            raise IntegrationError(
                self.api, "invalid JSON response", retryable=False
            ) from exc

    def _log_retry(self, retry_state: RetryCallState) -> None:
        error = retry_state.outcome.exception() if retry_state.outcome else None
        logger.warning(
            "http_retry",
            extra={
                "api": self.api,
                "attempt": retry_state.attempt_number,
                "error": str(error),
            },
        )
