"""Circuit breaker simple, propio (sin librerías), para las llamadas HTTP."""

import logging
import time
from collections.abc import Awaitable, Callable
from enum import StrEnum

from service_requests.services.processing import CircuitOpenError, IntegrationError

logger = logging.getLogger(__name__)


class CircuitState(StrEnum):
    CLOSED = "CLOSED"  # normal: las llamadas pasan
    OPEN = "OPEN"  # falla rápido sin llamar
    HALF_OPEN = "HALF_OPEN"  # deja pasar una llamada de prueba


class CircuitBreaker:
    """Circuit breaker simple, por proceso y por API.

    CLOSED → OPEN tras `failure_threshold` fallos seguidos. OPEN falla rápido con
    `CircuitOpenError` durante `recovery_seconds`; luego HALF_OPEN deja pasar UNA
    llamada de prueba: si sale bien → CLOSED, si falla → OPEN otra vez.

    Solo cuentan como fallo las `IntegrationError` con `retryable=True` (5xx,
    429, red, timeout). Un 4xx (`retryable=False`) significa que la API responde:
    cuenta como éxito. Un único event loop: no hace falta lock, pero el estado se
    cambia siempre antes del primer `await`.
    """

    def __init__(
        self,
        name: str,
        *,
        failure_threshold: int,
        recovery_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.name = name
        self._failure_threshold = failure_threshold
        self._recovery_seconds = recovery_seconds
        self._clock = clock
        self._state = CircuitState.CLOSED
        self._failures = 0
        self._opened_at = 0.0
        self._probe_in_flight = False

    @property
    def state(self) -> CircuitState:
        return self._state

    async def call[T](self, operation: Callable[[], Awaitable[T]]) -> T:
        """Ejecuta `operation` si el circuito lo permite; si no, `CircuitOpenError`."""
        is_probe = self._before_call()
        try:
            result = await operation()
        except IntegrationError as exc:
            if exc.retryable:
                self._on_failure(is_probe)
            else:
                self._on_success(is_probe)
            raise
        except BaseException:
            # Error inesperado o cancelación: no cuenta, pero libera la prueba.
            if is_probe:
                self._probe_in_flight = False
            raise
        self._on_success(is_probe)
        return result

    def _before_call(self) -> bool:
        """Decide si la llamada pasa. Devuelve True si es la llamada de prueba."""
        if self._state == CircuitState.OPEN:
            if self._clock() - self._opened_at < self._recovery_seconds:
                raise CircuitOpenError(self.name)
            self._state = CircuitState.HALF_OPEN
            logger.info("circuit_half_open", extra={"api": self.name})
        if self._state == CircuitState.HALF_OPEN:
            if self._probe_in_flight:
                raise CircuitOpenError(self.name)
            self._probe_in_flight = True
            return True
        return False

    def _on_failure(self, is_probe: bool) -> None:
        if is_probe:
            self._open()
        elif self._state == CircuitState.CLOSED:
            self._failures += 1
            if self._failures >= self._failure_threshold:
                self._open()

    def _on_success(self, is_probe: bool) -> None:
        if is_probe:
            self._state = CircuitState.CLOSED
            self._probe_in_flight = False
            self._failures = 0
            logger.info("circuit_closed", extra={"api": self.name})
        elif self._state == CircuitState.CLOSED:
            self._failures = 0

    def _open(self) -> None:
        self._state = CircuitState.OPEN
        self._opened_at = self._clock()
        self._failures = 0
        self._probe_in_flight = False
        logger.warning(
            "circuit_opened",
            extra={"api": self.name, "recovery_seconds": self._recovery_seconds},
        )
