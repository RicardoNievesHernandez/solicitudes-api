"""Prueba de `declare_topology` con un canal falso que registra las llamadas."""

from typing import Any, cast

from aio_pika import ExchangeType
from aio_pika.abc import AbstractChannel

from service_requests.messaging.topology import declare_topology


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
        self, name: str, durable: bool, arguments: dict[str, Any] | None = None
    ) -> FakeQueue:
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
