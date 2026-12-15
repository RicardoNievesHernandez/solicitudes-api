"""Logs estructurados en JSON con structlog (OpenTelemetry llega el día 5).

No se llama `logging.py` para no tapar el módulo de la librería estándar.
"""

import logging
import sys
from typing import TextIO

import structlog
from structlog.typing import EventDict, Processor, WrappedLogger


class _JsonHandler(logging.StreamHandler[TextIO]):
    """Handler propio: permite reconocerlo y reemplazarlo sin tocar los ajenos.

    Escribe en el `sys.stdout` vigente en cada registro (pytest lo reemplaza
    entre pruebas y un stream guardado podría estar cerrado).
    """

    def emit(self, record: logging.LogRecord) -> None:
        self.stream = sys.stdout
        super().emit(record)


def _drop_color_message(
    logger: WrappedLogger, method_name: str, event_dict: EventDict
) -> EventDict:
    """Quita `color_message`: uvicorn lo manda en `extra=` con códigos ANSI."""
    event_dict.pop("color_message", None)
    return event_dict


def configure_logging(level: str = "INFO") -> None:
    """Logs JSON en stdout para structlog y para el logging estándar.

    Cubre uvicorn, SQLAlchemy, aio-pika y los módulos que usan `logging` (por
    ejemplo `services/`, cuyos campos van en `extra=`). Agrega a cada línea los
    contextvars de structlog (p. ej. `request_id`).

    Idempotente: se puede llamar varias veces (cada `create_app` de las pruebas)
    y solo reemplaza el handler que ella misma instaló; no toca otros handlers
    (p. ej. los de pytest).
    """
    shared: list[Processor] = [
        structlog.contextvars.merge_contextvars,  # primero: request_id, etc.
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
    ]
    structlog.configure(
        processors=[
            *shared,
            structlog.processors.StackInfoRenderer(),
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )
    formatter = structlog.stdlib.ProcessorFormatter(
        # Registros de `logging` estándar: ExtraAdder copia los campos de `extra=`.
        foreign_pre_chain=[
            *shared,
            structlog.stdlib.ExtraAdder(),
            _drop_color_message,
        ],
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
    )

    handler = _JsonHandler(sys.stdout)
    handler.setFormatter(formatter)
    root = logging.getLogger()
    for existing in [h for h in root.handlers if isinstance(h, _JsonHandler)]:
        root.removeHandler(existing)
    root.addHandler(handler)
    root.setLevel(level)

    # uvicorn y uvicorn.error: sin handlers propios; salen en JSON por el root.
    for name in ("uvicorn", "uvicorn.error"):
        uvicorn_logger = logging.getLogger(name)
        uvicorn_logger.handlers.clear()
        uvicorn_logger.propagate = True
    # uvicorn.access: desactivado; RequestIdMiddleware ya registra cada petición
    # con request_id, método, ruta, status y duración.
    access = logging.getLogger("uvicorn.access")
    access.handlers.clear()
    access.propagate = False
