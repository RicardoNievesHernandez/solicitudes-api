"""Caso de uso `ProcessServiceRequest` con implementaciones falsas (sin Docker)."""

import logging
import uuid

import pytest
from fakes import (
    FailingHandler,
    FakeProcessingRepository,
    FakeServiceRequestCache,
    RecordingHandler,
    make_service_request,
)

from service_requests.db.models import ServiceRequest
from service_requests.domain.service_request import ServiceRequestStatus
from service_requests.services.processing import (
    IntegrationError,
    Outcome,
    ProcessingMessage,
    ProcessServiceRequest,
    RequestHandler,
)

MESSAGE_ID = "outbox-1"


def _message(
    service_request: ServiceRequest, retry_count: int = 0
) -> ProcessingMessage:
    return ProcessingMessage(
        message_id=MESSAGE_ID,
        service_request_id=service_request.id,
        retry_count=retry_count,
        correlation_id="req-1",
    )


def _use_case(
    repository: FakeProcessingRepository,
    handler: RequestHandler,
    cache: FakeServiceRequestCache | None = None,
    *,
    type_code: str = "DOCUMENT_PROCESSING",
    max_retries: int = 3,
) -> ProcessServiceRequest:
    return ProcessServiceRequest(
        repository.scope,
        {type_code: handler},
        cache if cache is not None else FakeServiceRequestCache(),
        max_retries=max_retries,
    )


def _messages(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [record.getMessage() for record in caplog.records]


async def test_execute_completes_pending_request() -> None:
    service_request = make_service_request()
    repository = FakeProcessingRepository(service_request)
    handler = RecordingHandler({"answer": 42})
    cache = FakeServiceRequestCache()

    outcome = await _use_case(repository, handler, cache).execute(
        _message(service_request)
    )

    assert outcome == Outcome.ACK
    assert len(handler.calls) == 1
    assert service_request.status == ServiceRequestStatus.COMPLETED
    assert service_request.result == {"answer": 42}
    assert repository.inbox == {MESSAGE_ID}
    assert repository.commits == 2
    # PROCESSING y COMPLETED.
    assert cache.invalidations == 2


async def test_execute_skips_duplicate_message(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    service_request = make_service_request()
    repository = FakeProcessingRepository(service_request)
    repository.inbox.add(MESSAGE_ID)
    handler = RecordingHandler()

    outcome = await _use_case(repository, handler).execute(_message(service_request))

    assert outcome == Outcome.ACK
    assert handler.calls == []
    assert service_request.status == ServiceRequestStatus.PENDING
    assert "duplicate_message_skipped" in _messages(caplog)


@pytest.mark.parametrize(
    "status", [ServiceRequestStatus.COMPLETED, ServiceRequestStatus.FAILED]
)
async def test_execute_skips_finished_request(status: ServiceRequestStatus) -> None:
    service_request = make_service_request(status=status)
    repository = FakeProcessingRepository(service_request)
    handler = RecordingHandler()
    cache = FakeServiceRequestCache()

    outcome = await _use_case(repository, handler, cache).execute(
        _message(service_request)
    )

    assert outcome == Outcome.ACK
    assert handler.calls == []
    assert service_request.status == status
    assert repository.inbox == set()
    assert cache.invalidations == 0


async def test_execute_not_found_dead_letters() -> None:
    repository = FakeProcessingRepository()
    handler = RecordingHandler()
    message = ProcessingMessage(MESSAGE_ID, uuid.uuid4(), 0, None)

    outcome = await _use_case(repository, handler).execute(message)

    assert outcome == Outcome.DEAD_LETTER
    assert handler.calls == []
    assert repository.inbox == set()


async def test_execute_transient_error_retries(
    caplog: pytest.LogCaptureFixture,
) -> None:
    service_request = make_service_request()
    repository = FakeProcessingRepository(service_request)
    handler = FailingHandler(IntegrationError("httpbin", "HTTP 503", retryable=True))

    outcome = await _use_case(repository, handler, max_retries=3).execute(
        _message(service_request, retry_count=0)
    )

    assert outcome == Outcome.RETRY
    assert service_request.status == ServiceRequestStatus.PROCESSING
    assert repository.inbox == set()
    record = next(
        r for r in caplog.records if r.getMessage() == "processing_retry_scheduled"
    )
    assert record.__dict__["api"] == "httpbin"
    assert record.__dict__["retry_count"] == 0


async def test_execute_unexpected_error_is_transient(
    caplog: pytest.LogCaptureFixture,
) -> None:
    service_request = make_service_request()
    repository = FakeProcessingRepository(service_request)
    handler = FailingHandler(KeyError("missing"))

    outcome = await _use_case(repository, handler).execute(_message(service_request))

    assert outcome == Outcome.RETRY
    record = next(
        r for r in caplog.records if r.getMessage() == "handler_unexpected_error"
    )
    assert record.exc_info is not None


async def test_execute_exhausted_retries_fails() -> None:
    service_request = make_service_request(status=ServiceRequestStatus.PROCESSING)
    repository = FakeProcessingRepository(service_request)
    handler = FailingHandler(IntegrationError("httpbin", "HTTP 503", retryable=True))
    cache = FakeServiceRequestCache()

    outcome = await _use_case(repository, handler, cache, max_retries=3).execute(
        _message(service_request, retry_count=3)
    )

    assert outcome == Outcome.DEAD_LETTER
    assert service_request.status == ServiceRequestStatus.FAILED
    assert service_request.result == {
        "error": {
            "type": "integration_error",
            "api": "httpbin",
            "message": "HTTP 503",
            "retry_count": 3,
        }
    }
    assert repository.inbox == {MESSAGE_ID}
    assert cache.invalidations == 1


async def test_execute_permanent_error_fails_without_retry() -> None:
    service_request = make_service_request()
    repository = FakeProcessingRepository(service_request)
    handler = FailingHandler(
        IntegrationError("jsonplaceholder", "HTTP 404", retryable=False)
    )

    outcome = await _use_case(repository, handler).execute(
        _message(service_request, retry_count=0)
    )

    assert outcome == Outcome.DEAD_LETTER
    assert handler.calls == 1
    assert service_request.status == ServiceRequestStatus.FAILED
    assert service_request.result is not None
    assert service_request.result["error"]["api"] == "jsonplaceholder"


async def test_execute_missing_handler_fails() -> None:
    service_request = make_service_request(type_code="ORDER_PROCESSING")
    repository = FakeProcessingRepository(service_request)

    outcome = await _use_case(
        repository, RecordingHandler(), type_code="DOCUMENT_PROCESSING"
    ).execute(_message(service_request))

    assert outcome == Outcome.DEAD_LETTER
    assert service_request.status == ServiceRequestStatus.FAILED
    assert service_request.result is not None
    assert service_request.result["error"]["type"] == "no_handler"


async def test_execute_retry_message_continues_processing() -> None:
    service_request = make_service_request(status=ServiceRequestStatus.PROCESSING)
    repository = FakeProcessingRepository(service_request)
    handler = RecordingHandler({"ok": True})
    cache = FakeServiceRequestCache()

    outcome = await _use_case(repository, handler, cache).execute(
        _message(service_request, retry_count=1)
    )

    assert outcome == Outcome.ACK
    assert len(handler.calls) == 1
    assert service_request.status == ServiceRequestStatus.COMPLETED
    # Ya estaba en PROCESSING: solo se invalida al terminar.
    assert cache.invalidations == 1


async def test_execute_concurrent_duplicate_loses() -> None:
    service_request = make_service_request()
    repository = FakeProcessingRepository(service_request)
    repository.mark_processed_result = False

    outcome = await _use_case(repository, RecordingHandler()).execute(
        _message(service_request)
    )

    assert outcome == Outcome.ACK
    assert repository.rollbacks == 1
    assert service_request.status == ServiceRequestStatus.PROCESSING
    assert service_request.result is None


async def test_execute_cache_failure_does_not_block(
    caplog: pytest.LogCaptureFixture,
) -> None:
    service_request = make_service_request()
    repository = FakeProcessingRepository(service_request)
    cache = FakeServiceRequestCache()
    cache.fail_invalidate = True

    outcome = await _use_case(repository, RecordingHandler(), cache).execute(
        _message(service_request)
    )

    assert outcome == Outcome.ACK
    assert service_request.status == ServiceRequestStatus.COMPLETED
    assert "cache_invalidation_failed" in _messages(caplog)


async def test_execute_db_error_propagates() -> None:
    service_request = make_service_request()
    repository = FakeProcessingRepository(service_request)
    repository.fail_on_enter = True

    with pytest.raises(ConnectionError):
        await _use_case(repository, RecordingHandler()).execute(
            _message(service_request)
        )
