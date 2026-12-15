"""Cliente de la API interna (en local, el mock de `mock_internal_api/`)."""

from typing import Any

from service_requests.db.models import ServiceRequest
from service_requests.integrations.http import JsonHttpClient


class InternalApiClient(JsonHttpClient):
    """Cumple `InternalProcessingApi`.

    Con at-least-once, la misma solicitud puede llegar más de una vez: la API
    interna real debe ser idempotente por `service_request_id`.
    """

    async def process(self, service_request: ServiceRequest) -> dict[str, Any]:
        return await self.request_object(
            "POST",
            "/internal/process",
            json={
                "service_request_id": str(service_request.id),
                "type_code": service_request.type_code,
                "payload": service_request.payload,
            },
        )
