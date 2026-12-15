"""Pruebas del caso de uso `OutboxRelay` con implementaciones falsas."""

import asyncio
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from fakes import FakePendingOutbox, RecordingPublisher, make_outbox

from service_requests.services.outbox_relay import (
    BatchResult,
    OutboxRelay,
    PendingOutboxRepository,
)


def _relay(
    outbox: FakePendingOutbox,
    publisher: RecordingPublisher,
    *,
    batch_size: int = 50,
    poll_interval: float = 0.01,
) -> OutboxRelay:
    return OutboxRelay(
        outbox.scope,
        publisher,
        batch_size=batch_size,
        poll_interval_seconds=poll_interval,
    )


async def test_relay_publishes_and_marks_all() -> None:
    messages = [make_outbox() for _ in range(3)]
    outbox = FakePendingOutbox(messages)
    publisher = RecordingPublisher()

    result = await _relay(outbox, publisher).publish_batch()

    assert result == BatchResult(3, False)
    assert publisher.published == messages
    assert outbox.published_ids == [m.id for m in messages]
    assert outbox.mark_calls == 1
    assert (outbox.commits, outbox.rollbacks) == (1, 0)


async def test_relay_stops_batch_on_failure(caplog: pytest.LogCaptureFixture) -> None:
    messages = [make_outbox() for _ in range(3)]
    outbox = FakePendingOutbox(messages)
    publisher = RecordingPublisher(fail_on=2)

    result = await _relay(outbox, publisher).publish_batch()

    assert result == BatchResult(1, True)
    assert publisher.attempts == 2  # el tercero ni se intenta
    assert outbox.published_ids == [messages[0].id]
    assert outbox.commits == 1
    [warning] = [r for r in caplog.records if r.getMessage() == "outbox_publish_failed"]
    assert warning.levelno == logging.WARNING
    assert vars(warning)["message_id"] == str(messages[1].id)


async def test_relay_empty_batch_does_not_mark() -> None:
    outbox = FakePendingOutbox()

    result = await _relay(outbox, RecordingPublisher()).publish_batch()

    assert result == BatchResult(0, False)
    assert outbox.mark_calls == 0


async def test_relay_logs_request_id_per_message(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    messages = [make_outbox("req-a"), make_outbox("req-b")]

    await _relay(FakePendingOutbox(messages), RecordingPublisher()).publish_batch()

    published = [
        r for r in caplog.records if r.getMessage() == "outbox_event_published"
    ]
    assert [(vars(r)["message_id"], vars(r)["request_id"]) for r in published] == [
        (str(m.id), m.request_id) for m in messages
    ]


async def test_relay_run_stops_on_event() -> None:
    relay = _relay(FakePendingOutbox(), RecordingPublisher(), poll_interval=0.01)
    stop = asyncio.Event()

    task = asyncio.create_task(relay.run(stop))
    await asyncio.sleep(0.05)
    stop.set()

    async with asyncio.timeout(1):
        await task


async def test_relay_run_survives_cycle_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    outbox = FakePendingOutbox([make_outbox()])
    publisher = RecordingPublisher()
    calls = 0

    @asynccontextmanager
    async def flaky_scope() -> AsyncIterator[PendingOutboxRepository]:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OSError("postgres down")
        async with outbox.scope() as repo:
            yield repo

    relay = OutboxRelay(
        flaky_scope, publisher, batch_size=10, poll_interval_seconds=0.01
    )
    stop = asyncio.Event()
    task = asyncio.create_task(relay.run(stop))
    async with asyncio.timeout(2):
        await publisher.wait_for(1)
    stop.set()
    await task

    assert len(publisher.published) == 1
    assert any(r.getMessage() == "outbox_relay_cycle_failed" for r in caplog.records)


async def test_relay_run_drains_full_batches() -> None:
    outbox = FakePendingOutbox([make_outbox() for _ in range(5)])
    publisher = RecordingPublisher()
    # poll_interval grande: si esperara entre lotes llenos, no terminaría a tiempo.
    relay = _relay(outbox, publisher, batch_size=2, poll_interval=10)
    stop = asyncio.Event()

    start = time.perf_counter()
    task = asyncio.create_task(relay.run(stop))
    async with asyncio.timeout(1):
        await publisher.wait_for(5)
    stop.set()
    await task

    assert time.perf_counter() - start < 1
    assert len(set(outbox.published_ids)) == 5
