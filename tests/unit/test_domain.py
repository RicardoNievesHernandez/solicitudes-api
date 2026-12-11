"""Pruebas de las transiciones de estado (reglas puras de dominio)."""

import pytest

from service_requests.domain.errors import InvalidStatusTransition
from service_requests.domain.service_request import (
    ServiceRequestStatus,
    ensure_transition,
)

S = ServiceRequestStatus


@pytest.mark.parametrize(
    ("current", "new"),
    [
        (S.PENDING, S.PROCESSING),
        (S.PROCESSING, S.COMPLETED),
        (S.PROCESSING, S.FAILED),
    ],
)
def test_valid_transitions(current: S, new: S) -> None:
    ensure_transition(current, new)


@pytest.mark.parametrize(
    ("current", "new"),
    [
        (S.PENDING, S.COMPLETED),
        (S.PENDING, S.FAILED),
        (S.COMPLETED, S.PROCESSING),
        (S.FAILED, S.PENDING),
        (S.PENDING, S.PENDING),
    ],
)
def test_invalid_transitions_raise(current: S, new: S) -> None:
    with pytest.raises(InvalidStatusTransition) as exc_info:
        ensure_transition(current, new)

    assert exc_info.value.current == current
    assert exc_info.value.new == new
    assert str(exc_info.value) == f"Cannot change status from {current} to {new}"


def test_status_values_match_names() -> None:
    for member in ServiceRequestStatus:
        assert member.name == member.value
