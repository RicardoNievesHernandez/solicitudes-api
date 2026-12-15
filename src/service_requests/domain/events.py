"""Tipos de evento de dominio (se usan como routing key en RabbitMQ)."""

from typing import Final

SERVICE_REQUEST_CREATED: Final = "service_request.created"
