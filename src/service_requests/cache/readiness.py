"""Chequeo de readiness de Redis con un `PING` real."""

import asyncio
from dataclasses import dataclass

from redis.asyncio import Redis
from redis.exceptions import RedisError
from redis.exceptions import TimeoutError as RedisTimeoutError


@dataclass(frozen=True, slots=True)
class RedisCheck:
    """`PING` con timeout. Cumple el Protocol `ReadinessCheck`.

    Traduce los errores de redis-py a built-in para que `describe()` los entienda.
    """

    client: Redis
    timeout_seconds: float
    name: str = "redis"

    async def check(self) -> None:
        try:
            async with asyncio.timeout(self.timeout_seconds):
                await self.client.ping()
        except RedisTimeoutError as exc:
            raise TimeoutError("redis ping timed out") from exc
        except RedisError as exc:  # ConnectionError, AuthenticationError...
            raise ConnectionError("redis unavailable") from exc
