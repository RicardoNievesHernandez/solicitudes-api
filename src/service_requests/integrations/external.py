"""Clientes de APIs externas públicas y gratuitas (URLs en `Settings`).

- JSONPlaceholder: caso feliz; enriquece el resultado con posts y usuarios.
- httpbin: errores (`/status/{code}`) y latencia (`/delay/{n}`) a pedido, para
  demostrar los reintentos y el circuit breaker.
"""

from typing import Any

from service_requests.integrations.http import JsonHttpClient


class JsonPlaceholderClient(JsonHttpClient):
    """Cumple `PostsAndUsersApi`."""

    async def get_post(self, post_id: int) -> dict[str, Any]:
        return await self.request_object("GET", f"/posts/{post_id}")

    async def get_user(self, user_id: int) -> dict[str, Any]:
        return await self.request_object("GET", f"/users/{user_id}")


class HttpbinClient(JsonHttpClient):
    """Cumple `FaultApi`. Cualquier 2xx es éxito; 5xx/429 son transitorios."""

    async def status(self, code: int) -> None:
        await self.request_json("GET", f"/status/{code}")

    async def delay(self, seconds: int) -> None:
        await self.request_json("GET", f"/delay/{seconds}")
