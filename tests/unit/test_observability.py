"""Pruebas de `configure_logging`: JSON, idempotencia y logs de uvicorn."""

import json
import logging
from collections.abc import Iterator

import pytest
import structlog

from service_requests.observability import configure_logging


@pytest.fixture(autouse=True)
def clean_contextvars() -> Iterator[None]:
    structlog.contextvars.clear_contextvars()
    yield
    structlog.contextvars.clear_contextvars()


def _own_handlers() -> list[logging.Handler]:
    return [
        handler
        for handler in logging.getLogger().handlers
        if type(handler).__name__ == "_JsonHandler"
    ]


def test_configure_logging_outputs_json(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO")
    capsys.readouterr()  # descarta lo anterior

    structlog.contextvars.bind_contextvars(request_id="x")
    structlog.stdlib.get_logger("test.structlog").info("hello", answer=42)
    logging.getLogger("test.stdlib").warning("plain", extra={"k": "v"})

    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    hello = next(line for line in lines if line["event"] == "hello")
    plain = next(line for line in lines if line["event"] == "plain")
    assert hello["level"] == "info"
    assert hello["logger"] == "test.structlog"
    assert hello["request_id"] == "x"
    assert hello["answer"] == 42
    assert hello["timestamp"].endswith("Z")
    assert plain["level"] == "warning"
    assert plain["logger"] == "test.stdlib"
    assert plain["k"] == "v"
    assert plain["request_id"] == "x"


def test_configure_logging_is_idempotent(caplog: pytest.LogCaptureFixture) -> None:
    configure_logging("INFO")
    configure_logging("DEBUG")

    assert len(_own_handlers()) == 1
    assert caplog.handler in logging.getLogger().handlers
    assert logging.getLogger().level == logging.DEBUG
    configure_logging("INFO")


def test_configure_logging_routes_uvicorn() -> None:
    configure_logging("INFO")

    error_logger = logging.getLogger("uvicorn.error")
    access_logger = logging.getLogger("uvicorn.access")
    assert error_logger.handlers == []
    assert error_logger.propagate is True
    assert logging.getLogger("uvicorn").handlers == []
    assert access_logger.handlers == []
    assert access_logger.propagate is False
