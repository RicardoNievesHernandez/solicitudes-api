"""Chequeo de readiness de RabbitMQ con una conexión AMQP real."""

import asyncio
from dataclasses import dataclass, field

import aio_pika
from aio_pika.exceptions import AMQPError


@dataclass(frozen=True, slots=True)
class RabbitMQCheck:
    """Abre una conexión AMQP nueva (no robusta) y la cierra.

    Cumple el Protocol `ReadinessCheck`. `url` contiene la contraseña: queda
    fuera de `repr`.
    """

    url: str = field(repr=False)
    timeout_seconds: float
    name: str = "rabbitmq"

    async def check(self) -> None:
        try:
            async with asyncio.timeout(self.timeout_seconds):
                connection = await aio_pika.connect(
                    self.url, timeout=self.timeout_seconds
                )
                await connection.close()
        except TimeoutError:
            raise
        except (AMQPError, OSError) as exc:
            raise ConnectionError("rabbitmq unavailable") from exc
