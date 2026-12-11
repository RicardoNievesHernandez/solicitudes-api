"""Pruebas del router de solicitudes con el servicio sobre repositorios falsos."""

import uuid

import pytest
from httpx import AsyncClient

PROBLEM_JSON = "application/problem+json"
BODY = {
    "type_code": "DOCUMENT_PROCESSING",
    "payload": {"document_url": "https://example.com/doc.pdf"},
}


async def test_post_returns_201_with_location(api_client: AsyncClient) -> None:
    response = await api_client.post("/service-requests", json=BODY)

    assert response.status_code == 201
    body = response.json()
    assert response.headers["location"] == f"/service-requests/{body['id']}"
    assert body["status"] == "PENDING"
    assert body["type_code"] == "DOCUMENT_PROCESSING"
    assert body["payload"] == BODY["payload"]
    assert body["result"] is None


async def test_post_unknown_type_returns_problem(api_client: AsyncClient) -> None:
    response = await api_client.post(
        "/service-requests", json={"type_code": "NOPE", "payload": {}}
    )

    assert response.status_code == 422
    assert response.headers["content-type"] == PROBLEM_JSON
    assert response.json() == {
        "type": "about:blank",
        "title": "Unprocessable Content",
        "status": 422,
        "detail": "Request type 'NOPE' does not exist",
        "instance": "/service-requests",
    }


async def test_post_inactive_type_returns_problem(api_client: AsyncClient) -> None:
    response = await api_client.post(
        "/service-requests", json={"type_code": "LEGACY_IMPORT", "payload": {}}
    )

    assert response.status_code == 422
    assert response.headers["content-type"] == PROBLEM_JSON
    assert response.json()["detail"] == "Request type 'LEGACY_IMPORT' is not active"


async def test_post_missing_type_code_returns_validation_problem(
    api_client: AsyncClient,
) -> None:
    response = await api_client.post("/service-requests", json={"payload": {}})

    assert response.status_code == 422
    assert response.headers["content-type"] == PROBLEM_JSON
    body = response.json()
    assert body["detail"] == "Request validation failed"
    assert body["errors"]
    assert any("type_code" in error["loc"] for error in body["errors"])


async def test_post_extra_field_rejected(api_client: AsyncClient) -> None:
    response = await api_client.post(
        "/service-requests", json={**BODY, "status": "COMPLETED"}
    )

    assert response.status_code == 422
    assert response.headers["content-type"] == PROBLEM_JSON


async def test_get_invalid_uuid_returns_422(api_client: AsyncClient) -> None:
    response = await api_client.get("/service-requests/abc")

    assert response.status_code == 422
    assert response.headers["content-type"] == PROBLEM_JSON
    assert response.json()["errors"]


async def test_get_existing_returns_200(api_client: AsyncClient) -> None:
    created = (await api_client.post("/service-requests", json=BODY)).json()

    response = await api_client.get(f"/service-requests/{created['id']}")

    assert response.status_code == 200
    assert response.json() == created


async def test_get_missing_returns_404_problem(api_client: AsyncClient) -> None:
    missing = uuid.uuid4()

    response = await api_client.get(f"/service-requests/{missing}")

    assert response.status_code == 404
    assert response.headers["content-type"] == PROBLEM_JSON
    body = response.json()
    assert body["title"] == "Not Found"
    assert body["detail"] == f"Service request '{missing}' was not found"
    assert body["instance"] == f"/service-requests/{missing}"


@pytest.mark.parametrize(
    "query", ["size=0", "size=101", "page=0"], ids=["size0", "size101", "page0"]
)
async def test_list_rejects_invalid_pagination(
    api_client: AsyncClient, query: str
) -> None:
    response = await api_client.get(f"/service-requests?{query}")

    assert response.status_code == 422
    assert response.headers["content-type"] == PROBLEM_JSON
    assert response.json()["errors"]


async def test_list_defaults(api_client: AsyncClient) -> None:
    await api_client.post("/service-requests", json=BODY)

    response = await api_client.get("/service-requests")

    assert response.status_code == 200
    body = response.json()
    assert (body["page"], body["size"], body["total"]) == (1, 20, 1)
    assert len(body["items"]) == 1


async def test_openapi_documents_problem_responses(api_client: AsyncClient) -> None:
    paths = (await api_client.get("/openapi.json")).json()["paths"]

    post_responses = paths["/service-requests"]["post"]["responses"]
    assert "201" in post_responses
    assert "422" in post_responses
    get_responses = paths["/service-requests/{service_request_id}"]["get"]["responses"]
    assert "404" in get_responses
