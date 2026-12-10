"""Pruebas de `/health` y `/health/ready` con chequeos simulados."""

import asyncio
from dataclasses import dataclass

from fastapi import FastAPI
from httpx import AsyncClient

from service_requests.api.deps import get_readiness_checks
from service_requests.services.readiness import ReadinessCheck


@dataclass(frozen=True)
class FakeCheck:
    """Chequeo falso: no hace I/O; lanza `error` si se le pasa uno."""

    name: str
    error: BaseException | None = None

    async def check(self) -> None:
        if self.error is not None:
            raise self.error


@dataclass(frozen=True)
class BarrierCheck:
    """Solo termina si los demás chequeos corren al mismo tiempo."""

    name: str
    barrier: asyncio.Barrier

    async def check(self) -> None:
        async with asyncio.timeout(1):
            await self.barrier.wait()


def use_checks(app: FastAPI, checks: list[ReadinessCheck]) -> None:
    app.dependency_overrides[get_readiness_checks] = lambda: checks


async def test_liveness_returns_ok(client: AsyncClient) -> None:
    response = await client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_readiness_all_ok(app: FastAPI, client: AsyncClient) -> None:
    use_checks(app, [FakeCheck("postgres"), FakeCheck("redis"), FakeCheck("rabbitmq")])

    response = await client.get("/health/ready")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "checks": {"postgres": "ok", "redis": "ok", "rabbitmq": "ok"},
    }


async def test_readiness_unreachable_returns_503(
    app: FastAPI, client: AsyncClient
) -> None:
    use_checks(
        app,
        [
            FakeCheck("postgres"),
            FakeCheck("redis", ConnectionRefusedError("refused")),
            FakeCheck("rabbitmq"),
        ],
    )

    response = await client.get("/health/ready")

    assert response.status_code == 503
    assert response.json() == {
        "status": "unavailable",
        "checks": {"postgres": "ok", "redis": "unreachable", "rabbitmq": "ok"},
    }


async def test_readiness_timeout_returns_503(app: FastAPI, client: AsyncClient) -> None:
    use_checks(
        app,
        [
            FakeCheck("postgres"),
            FakeCheck("redis"),
            FakeCheck("rabbitmq", TimeoutError()),
        ],
    )

    response = await client.get("/health/ready")

    assert response.status_code == 503
    assert response.json()["checks"]["rabbitmq"] == "timeout"


async def test_readiness_unexpected_error(app: FastAPI, client: AsyncClient) -> None:
    use_checks(app, [FakeCheck("postgres", RuntimeError("secreto-interno-10.0.0.5"))])

    response = await client.get("/health/ready")

    assert response.status_code == 503
    assert response.json() == {"status": "unavailable", "checks": {"postgres": "error"}}
    assert "secreto-interno" not in response.text


async def test_readiness_runs_checks_in_parallel(
    app: FastAPI, client: AsyncClient
) -> None:
    # Si corrieran en serie, el primero esperaría la barrera solo y vencería su timeout.
    barrier = asyncio.Barrier(3)
    use_checks(
        app,
        [
            BarrierCheck("postgres", barrier),
            BarrierCheck("redis", barrier),
            BarrierCheck("rabbitmq", barrier),
        ],
    )

    response = await client.get("/health/ready")

    assert response.status_code == 200
    assert response.json()["status"] == "ok"


async def test_readiness_openapi_documents_503(client: AsyncClient) -> None:
    response = await client.get("/openapi.json")

    responses = response.json()["paths"]["/health/ready"]["get"]["responses"]
    assert "200" in responses
    assert "503" in responses
