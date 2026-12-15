"""`declare_topology` y `declare_retry_topology` con un canal falso que registra."""

from typing import Any, cast

from aio_pika import ExchangeType
from aio_pika.abc import AbstractChannel

from service_requests.messaging.topology import (
    declare_retry_topology,
    declare_topology,
)


class FakeExchange:
    def __init__(self, name: str) -> None:
        self.name = name


class FakeQueue:
    def __init__(self, name: str, calls: list[tuple[Any, ...]]) -> None:
        self.name = name
        self._calls = calls

    async def bind(self, exchange: FakeExchange, routing_key: str) -> None:
        self._calls.append(("bind", self.name, exchange.name, routing_key))


class FakeChannel:
    def __init__(self) -> None:
        self.calls: list[tuple[Any, ...]] = []

    async def declare_exchange(
        self, name: str, type: ExchangeType, durable: bool
    ) -> FakeExchange:
        self.calls.append(("exchange", name, type, durable))
        return FakeExchange(name)

    async def declare_queue(
        self,
        name: str,
        durable: bool = False,
        arguments: dict[str, Any] | None = None,
        passive: bool = False,
    ) -> FakeQueue:
        if passive:
            self.calls.append(("passive_queue", name))
        else:
            self.calls.append(("queue", name, durable, arguments))
        return FakeQueue(name, self.calls)


async def test_declare_topology_order_and_arguments() -> None:
    channel = FakeChannel()

    exchange = await declare_topology(cast(AbstractChannel, channel))

    assert channel.calls == [
        ("exchange", "service_requests.dlx", ExchangeType.DIRECT, True),
        ("queue", "service_requests.process.dlq", True, None),
        (
            "bind",
            "service_requests.process.dlq",
            "service_requests.dlx",
            "service_requests.process",
        ),
        ("exchange", "service_requests", ExchangeType.TOPIC, True),
        (
            "queue",
            "service_requests.process",
            True,
            {
                "x-dead-letter-exchange": "service_requests.dlx",
                "x-dead-letter-routing-key": "service_requests.process",
            },
        ),
        (
            "bind",
            "service_requests.process",
            "service_requests",
            "service_request.created",
        ),
    ]
    assert cast(FakeExchange, exchange).name == "service_requests"


async def test_declare_retry_topology() -> None:
    channel = FakeChannel()

    exchange = await declare_retry_topology(cast(AbstractChannel, channel), 5000)

    assert channel.calls == [
        ("exchange", "service_requests.retry", ExchangeType.DIRECT, True),
        (
            "queue",
            "service_requests.process.retry",
            True,
            {
                "x-message-ttl": 5000,
                "x-dead-letter-exchange": "service_requests.retry",
                "x-dead-letter-routing-key": "service_requests.process",
            },
        ),
        (
            "bind",
            "service_requests.process.retry",
            "service_requests.retry",
            "service_requests.process.retry",
        ),
        # La cola principal no se redeclara (sin riesgo de 406): solo se enlaza.
        ("passive_queue", "service_requests.process"),
        (
            "bind",
            "service_requests.process",
            "service_requests.retry",
            "service_requests.process",
        ),
    ]
    assert cast(FakeExchange, exchange).name == "service_requests.retry"
