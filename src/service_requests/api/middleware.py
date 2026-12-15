"""Middleware de `X-Request-ID`: correlación de logs, respuestas y eventos."""

import re
import time
from typing import Final
from uuid import uuid4

import structlog
from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

REQUEST_ID_HEADER: Final = "X-Request-ID"
# Cabe en outbox.request_id (VARCHAR(64)) y no permite inyectar texto raro en logs.
_VALID_REQUEST_ID: Final = re.compile(r"^[A-Za-z0-9._-]{1,64}$")

logger = structlog.stdlib.get_logger(__name__)


class RequestIdMiddleware:
    """Middleware ASGI puro (no `BaseHTTPMiddleware`, que no se lleva bien con
    contextvars).

    - Usa el `X-Request-ID` entrante si es válido; si no, genera un `uuid4`.
    - Lo deja en `request.state.request_id` y en los contextvars de structlog.
    - Lo devuelve en la respuesta y registra `request_completed`.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        incoming = Headers(scope=scope).get(REQUEST_ID_HEADER)
        if incoming is not None and _VALID_REQUEST_ID.fullmatch(incoming):
            request_id = incoming
        else:
            request_id = str(uuid4())
        scope.setdefault("state", {})["request_id"] = request_id

        # Se limpia al EMPEZAR, no al terminar: así el log del 500 (que ocurre
        # fuera de este middleware, en ServerErrorMiddleware) conserva el
        # request_id. Cada petición corre en su propia tarea de asyncio, con su
        # copia de contextvars: no se mezclan.
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(request_id=request_id)

        status_code = 500  # si la app lanza antes de responder
        start = time.perf_counter()

        async def send_with_request_id(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
                MutableHeaders(scope=message).append(REQUEST_ID_HEADER, request_id)
            await send(message)

        try:
            await self.app(scope, receive, send_with_request_id)
        finally:
            logger.info(
                "request_completed",
                method=scope["method"],
                path=scope["path"],
                status_code=status_code,
                duration_ms=round((time.perf_counter() - start) * 1000, 1),
            )
