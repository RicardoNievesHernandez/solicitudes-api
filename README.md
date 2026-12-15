# solicitudes-api

Una API en Python que recibe **solicitudes de servicio** (por ejemplo, procesar un documento o un pedido), las guarda y responde de inmediato. Un **worker** las procesa en segundo plano: llama a APIs externas e internas y guarda el resultado. El cliente nunca espera el procesamiento; consulta el estado cuando quiera.

El proyecto se construye en una serie de **5 días** ("API en Python de cero a producción"). Cada día agrega un bloque funcional y probado: arquitectura y ambiente, PostgreSQL con migraciones, cache y eventos con el patrón Outbox, worker idempotente con reintentos, y despliegue en Azure con CI/CD.

Hoy (día 4) el ciclo de vida queda completo: un **worker** consume la cola `service_requests.process`, pasa cada solicitud de `PENDING` a `PROCESSING` y luego a `COMPLETED` o `FAILED`, llama a dos APIs externas públicas (JSONPlaceholder y httpbin) y a una **API interna simulada** con timeouts, reintentos con backoff (`tenacity`) y un **circuit breaker**, guarda el resultado e invalida el cache. Los errores transitorios pasan por una **cola de reintento con TTL** y, al agotar `MAX_RETRIES`, terminan en la DLQ; la tabla **`inbox`** hace al worker idempotente (un mensaje duplicado se procesa una sola vez). Docker Compose levanta ahora también el worker, el outbox relay y la API interna simulada.

Desde el día 3 la API guarda cada solicitud **junto con su evento** `service_request.created` en la misma transacción (patrón *Transactional Outbox*), y un proceso aparte, el **outbox relay**, lo publica en RabbitMQ con *publisher confirms* y reconexión automática. `GET /service-requests/{id}` usa **cache-aside con Redis** (header `X-Cache: HIT|MISS|BYPASS`) y, si Redis cae, sigue respondiendo desde Postgres. Los logs salen en JSON con `structlog` y el `X-Request-ID` de cada petición viaja hasta el mensaje en RabbitMQ. `/health/ready` verifica Postgres (`SELECT 1`), Redis (`PING`) y RabbitMQ (conexión AMQP) de verdad.

## Arquitectura

```mermaid
flowchart LR
    C[Cliente] -- HTTP --> API[API<br/>FastAPI]
    API -- cache-aside --> R[(Redis)]
    API -- misma transacción:<br/>solicitud + outbox --> PG[(PostgreSQL)]
    REL[Outbox relay] -- lee pendientes<br/>FOR UPDATE SKIP LOCKED --> PG
    REL -- publica<br/>publisher confirms --> MQ{{RabbitMQ<br/>exchange service_requests}}
    MQ --> Q[service_requests.process]
    Q --> W[Worker]
    W -- error --> RQ[service_requests.process.retry<br/>TTL]
    RQ -- al expirar --> Q
    W -- supera MAX_RETRIES --> DLQ[service_requests.process.dlq]
    W -- httpx + reintentos<br/>+ circuit breaker --> EXT[APIs externas]
    W --> INT[API interna]
    W -- resultado + inbox<br/>misma transacción --> PG
    W -- invalida --> R
```

El detalle de componentes, patrones (Outbox, Inbox, cache-aside, reintentos con DLQ) y organización del código está en [docs/arquitectura.md](docs/arquitectura.md).

## Stack

| Área | Herramienta |
|---|---|
| Lenguaje y paquetes | Python 3.14 + `uv` |
| API | FastAPI + Uvicorn, Pydantic v2 + pydantic-settings |
| Base de datos | PostgreSQL 16, SQLAlchemy 2.1 async (asyncpg) + Alembic |
| Cache | Redis 7 |
| Mensajería | RabbitMQ 4 + aio-pika |
| HTTP saliente | httpx + tenacity |
| Logs | structlog (JSON) |
| Pruebas y calidad | pytest, pytest-asyncio, testcontainers, ruff, mypy (strict) |
| Contenedores | Docker + Docker Compose |
| Producción | Azure Container Apps, OpenTelemetry + Application Insights, GitHub Actions |

## Requisitos

- **Python 3.14**. Si no lo tienes, `uv` lo descarga: `uv python install 3.14`.
- **[uv](https://docs.astral.sh/uv/)**.
- **Docker**: Docker Desktop (Windows, con WSL2) o Docker Engine + Compose (Linux).

## Cómo correrlo en local

1. Crea tu archivo `.env` a partir de la plantilla.

   PowerShell:

   ```powershell
   Copy-Item .env.example .env
   ```

   bash:

   ```bash
   cp .env.example .env
   ```

2. Instala las dependencias (crea `.venv` con Python 3.14):

   ```bash
   uv sync
   ```

3. Levanta la infraestructura (PostgreSQL, Redis y RabbitMQ) y espera a que esté `healthy`:

   ```bash
   docker compose up -d postgres redis rabbitmq
   docker compose ps
   ```

4. Aplica las migraciones **desde el host** (crea las tablas, el catálogo de tipos y el `inbox`):

   ```bash
   uv run alembic upgrade head
   uv run alembic current        # debe mostrar: 0004 (head)
   ```

5. Levanta el resto: el **worker**, el **outbox relay** y la **API interna simulada** (`mock-internal-api`, en <http://localhost:8081>). El primer arranque tarda más: cada contenedor instala las dependencias con `uv` (quedan en el volumen `uv-cache`).

   ```bash
   docker compose up -d
   docker compose ps                  # mock-internal-api healthy; worker y outbox-relay running
   docker compose logs -f worker      # debe aparecer worker_started
   ```

   Los tres usan la imagen oficial de `uv` con el código montado (el `Dockerfile` propio llega el día 5). Leen tu `.env`, pero Compose les fija los hosts y puertos internos (`postgres:5432`, `redis:6379`, `rabbitmq:5672`): aunque tu `.env` tenga, por ejemplo, `POSTGRES_PORT=15432`, dentro de Compose se conectan bien.

6. Arranca la API en el host:

   ```bash
   uv run uvicorn service_requests.main:app --reload
   ```

   El outbox relay ya corre en Compose: **no** lo arranques también en el host (funcionaría, porque `SKIP LOCKED` soporta varias réplicas, pero los logs confunden). Si prefieres correr el worker o el relay en el host, detén su contenedor (`docker compose stop worker`) y usa `uv run python -m service_requests.worker` o `uv run python -m service_requests.messaging.outbox_relay` (Ctrl+C los detiene limpio, también en Windows).

7. Abre:
   - Swagger: <http://localhost:8000/docs>
   - Liveness: <http://localhost:8000/health>
   - Readiness: <http://localhost:8000/health/ready> (200 si Postgres responde a `SELECT 1`, Redis a `PING` y RabbitMQ acepta una conexión AMQP; 503 con el detalle si alguno falla)
   - Consola de RabbitMQ: <http://localhost:15672> (usuario y contraseña de `.env`)

   Desde la terminal (en PowerShell usa `curl.exe`, no el alias `curl`):

   ```bash
   curl -i http://localhost:8000/health/ready
   ```

**¿Un puerto ocupado?** Cámbialo en `.env` (`POSTGRES_PORT`, `REDIS_PORT`, `RABBITMQ_PORT`, `RABBITMQ_MANAGEMENT_PORT`) y vuelve a correr `docker compose up -d`. Docker Compose, la API y Alembic leen la misma variable, así que todos se ajustan a la vez. Si en Windows tienes PostgreSQL instalado de forma nativa en el puerto 5432, la API se conectará a ese servidor y verás `password authentication failed`: usa otro puerto (por ejemplo `POSTGRES_PORT=15432`).

**¿Reiniciaste Docker Desktop y los puertos dejaron de responder?** En Windows (WSL2), tras reiniciar Docker Desktop las conexiones desde el host a veces fallan con `unexpected connection_lost()` o `WinError 10053` aunque los contenedores estén `healthy`. Es un problema del reenvío de puertos de Docker Desktop; recrear los contenedores lo resuelve (los datos están en volúmenes y se conservan):

```bash
docker compose up -d --force-recreate
```

**¿Venías de RabbitMQ 3?** Hasta el día 2 Compose usaba `rabbitmq:3-management`; desde el día 3 usa `rabbitmq:4-management`. Normalmente el contenedor arranca con el volumen existente. Si no arranca (por ejemplo, por *feature flags* de la versión anterior), recrea solo el volumen de RabbitMQ; se pierden únicamente los mensajes de prueba:

```bash
docker compose rm -sf rabbitmq
docker volume rm solicitudes-api_rabbitmq-data
docker compose up -d
```

### Variables de entorno

Todas están en `.env.example` con su valor por defecto. Las que agrega el día 4:

| Variable | Defecto | Para qué |
|---|---|---|
| `WORKER_PREFETCH_COUNT` | `10` | Mensajes sin confirmar que el worker procesa a la vez (también es su concurrencia). |
| `MAX_RETRIES` | `3` | Reintentos por cola antes de mandar el mensaje a la DLQ (intentos totales = `MAX_RETRIES + 1`). |
| `RETRY_DELAY_SECONDS` | `5` | Espera de cada reintento (TTL de la cola `service_requests.process.retry`). |
| `HTTP_TIMEOUT_SECONDS` | `5` | Timeout total de cada petición HTTP (conexión: 2 s). |
| `HTTP_RETRY_ATTEMPTS` | `3` | Intentos por llamada HTTP, incluido el primero. |
| `HTTP_RETRY_BACKOFF_SECONDS` | `0.5` | Multiplicador del backoff exponencial con jitter (máximo 5 s por espera). |
| `CIRCUIT_BREAKER_FAILURE_THRESHOLD` | `5` | Fallos seguidos que abren el circuito de una API. |
| `CIRCUIT_BREAKER_RECOVERY_SECONDS` | `30` | Segundos que el circuito permanece abierto antes de la llamada de prueba. |
| `JSONPLACEHOLDER_BASE_URL` | `https://jsonplaceholder.typicode.com` | API externa del caso feliz. |
| `HTTPBIN_BASE_URL` | `https://httpbin.org` | API externa para simular errores y latencia. |
| `INTERNAL_API_BASE_URL` | `http://localhost:8081` | API interna (desde el host; en Compose el worker usa `http://mock-internal-api:8000`). |
| `MOCK_INTERNAL_API_PORT` | `8081` | Puerto del host para la API interna simulada (solo Compose). |
| `MOCK_LATENCY_MS` | `100` | Latencia de cada respuesta del mock. |
| `MOCK_ERROR_RATE` | `0` | Proporción de respuestas con error del mock (0 a 1). |
| `MOCK_ERROR_STATUS` | `503` | Código HTTP de los errores simulados. |
| `MOCK_FAIL_FIRST_N` | `0` | Las primeras N peticiones al mock fallan (para ver los reintentos). |

Las `MOCK_*` se aplican al recrear el contenedor: `docker compose up -d mock-internal-api`.

**Cambiar `RETRY_DELAY_SECONDS`.** El TTL es un argumento de la cola de reintento, y RabbitMQ no deja redeclarar una cola con argumentos distintos: el worker fallaría al arrancar con `406 PRECONDITION_FAILED`. Borra la cola (o hazlo desde la consola web, Queues → `service_requests.process.retry` → Delete) y reinicia el worker:

```bash
docker compose exec rabbitmq rabbitmqctl delete_queue service_requests.process.retry
docker compose restart worker
```

Las que agregó el día 3:

| Variable | Defecto | Para qué |
|---|---|---|
| `CACHE_TTL_SECONDS` | `60` | Segundos que vive cada entrada del cache. |
| `REDIS_TIMEOUT_SECONDS` | `0.5` | Timeout de conexión y lectura con Redis (corto para degradar rápido). |
| `RABBITMQ_VHOST` | `/` | Virtual host de RabbitMQ (Compose lo crea). |
| `RABBITMQ_PUBLISH_TIMEOUT_SECONDS` | `5` | Tiempo máximo para que RabbitMQ confirme cada mensaje. |
| `OUTBOX_POLL_INTERVAL_SECONDS` | `1` | Cada cuánto busca el relay eventos pendientes cuando no hay atraso. |
| `OUTBOX_BATCH_SIZE` | `50` | Eventos por lote (una transacción por lote). |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING` o `ERROR`. |

`RABBITMQ_USER` y `RABBITMQ_PASSWORD` ya existían para Compose; también los usan la API (readiness), el relay y el worker.

## Endpoints

| Método y ruta | Qué hace | Respuestas |
|---|---|---|
| `POST /service-requests` | Crea una solicitud en estado `PENDING`. | 201 con header `Location`; 422 si `type_code` no existe o está inactivo, o si el cuerpo es inválido. |
| `GET /service-requests/{id}` | Devuelve una solicitud (cache-aside con Redis). | 200 con header `X-Cache`; 404 si no existe; 422 si el id no es un UUID. |
| `GET /service-requests?status=&page=&size=` | Lista paginada, de la más reciente a la más antigua. `status` es opcional; `page` empieza en 1; `size` va de 1 a 100 (20 por defecto). | 200 con `{items, total, page, size}`; 422 si los parámetros son inválidos. |

Todas las respuestas llevan `X-Request-ID`: si el cliente lo manda (letras, números, `.`, `_` o `-`, hasta 64 caracteres) se respeta; si no, la API genera un UUID. Ese id aparece en cada línea de log de la petición y viaja con el evento hasta RabbitMQ (`correlation_id` y header `x-request-id`).

Tipos de solicitud sembrados por la migración `0002`: `DOCUMENT_PROCESSING`, `ORDER_PROCESSING` y `DATA_ENRICHMENT` (activos) y `LEGACY_IMPORT` (inactivo, para probar el 422).

Los errores siguen el formato **Problem Details** (RFC 9457) con `Content-Type: application/problem+json`:

```json
{"type": "about:blank", "title": "Unprocessable Content", "status": 422,
 "detail": "Request type 'LEGACY_IMPORT' is not active", "instance": "/service-requests"}
```

La forma más simple de probarlos es Swagger (<http://localhost:8000/docs>). Desde la terminal:

bash:

```bash
curl -i -X POST http://localhost:8000/service-requests \
  -H "Content-Type: application/json" \
  -d '{"type_code": "DOCUMENT_PROCESSING", "payload": {"document_url": "https://example.com/doc.pdf"}}'
curl -i "http://localhost:8000/service-requests?status=PENDING&page=1&size=20"
```

PowerShell:

```powershell
$body = @{ type_code = "DOCUMENT_PROCESSING"; payload = @{ document_url = "https://example.com/doc.pdf" } } | ConvertTo-Json
$created = Invoke-RestMethod -Method Post -Uri http://localhost:8000/service-requests -ContentType "application/json" -Body $body
Invoke-RestMethod -Uri "http://localhost:8000/service-requests/$($created.id)"
Invoke-RestMethod -Uri "http://localhost:8000/service-requests?status=PENDING&page=1&size=20"
```

## Cache, eventos y logs (día 3)

**Cache-aside.** `GET /service-requests/{id}` busca primero en Redis (clave `service_request:{id}`, TTL `CACHE_TTL_SECONDS`):

| `X-Cache` | Significa |
|---|---|
| `MISS` | No estaba en Redis: se leyó de Postgres y se guardó en Redis. |
| `HIT` | Vino de Redis. |
| `BYPASS` | Redis no respondió: se leyó de Postgres y se registró un warning `cache_unavailable`. Nunca es un 500. |

Los 404 no se guardan en cache y no llevan `X-Cache`.

**Outbox.** `POST /service-requests` guarda la solicitud y una fila en `outbox` en la misma transacción. El relay toma las pendientes con `SELECT … FOR UPDATE SKIP LOCKED` (pueden correr varias réplicas), las publica en el exchange `service_requests` con routing key `service_request.created` (mensaje persistente, `message_id` = id del outbox, *publisher confirms*) y llena `published_at`. Si RabbitMQ está caído, los eventos esperan en la tabla y se publican cuando vuelve.

Pruébalo con la API y el relay corriendo. bash:

```bash
curl -i -X POST http://localhost:8000/service-requests \
  -H "Content-Type: application/json" -H "X-Request-ID: demo-123" \
  -d '{"type_code": "DOCUMENT_PROCESSING", "payload": {"document_url": "https://example.com/doc.pdf"}}'
curl -i http://localhost:8000/service-requests/<id>    # x-cache: MISS
curl -i http://localhost:8000/service-requests/<id>    # x-cache: HIT
```

PowerShell:

```powershell
curl.exe -i -X POST http://localhost:8000/service-requests -H "Content-Type: application/json" -H "X-Request-ID: demo-123" -d '{\"type_code\":\"DOCUMENT_PROCESSING\",\"payload\":{\"document_url\":\"https://example.com/doc.pdf\"}}'
curl.exe -i http://localhost:8000/service-requests/<id>
```

Para ver el evento:

```bash
docker compose exec postgres psql -U solicitudes -d solicitudes -c "SELECT id, event_type, request_id, published_at FROM outbox"
docker compose exec rabbitmq rabbitmqctl list_queues name messages
```

Cada mensaje lleva `message_id` (el id del outbox), `correlation_id = demo-123`, los headers `event_type` y `x-request-id` y el cuerpo `{"service_request_id": "...", "type_code": "DOCUMENT_PROCESSING"}`. Desde el día 4 el worker lo consume en cuanto llega; para verlo en la consola (<http://localhost:15672> → Queues → `service_requests.process` → Get messages) detén antes el worker (`docker compose stop worker`).

**Logs.** La API y el relay escriben una línea JSON por evento en stdout. Cada petición termina con un `request_completed` (método, ruta, status, duración y `request_id`); el relay registra `outbox_event_published` con el mismo `request_id`:

```json
{"method": "POST", "path": "/service-requests", "status_code": 201, "duration_ms": 12.4, "event": "request_completed", "request_id": "demo-123", "level": "info", "logger": "service_requests.api.middleware", "timestamp": "2026-12-10T15:04:05.123456Z"}
{"event": "outbox_event_published", "level": "info", "logger": "service_requests.services.outbox_relay", "message_id": "0b8f3e7a-...", "request_id": "demo-123", "event_type": "service_request.created", "timestamp": "2026-12-10T15:04:05.456789Z"}
```

## Worker, reintentos e idempotencia (día 4)

El worker consume `service_requests.process` con `prefetch_count = WORKER_PREFETCH_COUNT` y ack manual. Cada mensaje pasa por tres pasos: una transacción corta que lo pasa a `PROCESSING`, las llamadas HTTP del tipo de solicitud (fuera de la transacción) y otra transacción corta que guarda el estado final, el `result` y el `message_id` en la tabla `inbox`. Después de cada cambio de estado invalida la entrada del cache.

| Tipo | Llama a | `result` |
|---|---|---|
| `DOCUMENT_PROCESSING` | API interna + JSONPlaceholder `/posts/{reference_id}` | `internal` y `reference` (`id`, `title`) |
| `ORDER_PROCESSING` | JSONPlaceholder `/users/{customer_id}` + API interna | `customer` (`id`, `name`, `email`) e `internal` |
| `DATA_ENRICHMENT` | JSONPlaceholder `/users/{user_id}` + httpbin opcional | `user` y `simulated` |

Los ids del payload valen 1 por defecto. En `DATA_ENRICHMENT`, `simulate_status` (100-599) llama a httpbin `/status/{code}` y `simulate_delay_seconds` (0-10) a `/delay/{n}`: con `HTTP_TIMEOUT_SECONDS=5`, un retardo de 7 provoca timeouts.

Qué pasa ante un error:

- **Transitorio** (5xx, 429, red, timeout, circuito abierto): `tenacity` reintenta la llamada HTTP (`http_retry` en el log). Si aun así falla, el mensaje va a la cola `service_requests.process.retry` con `x-retry-count` + 1 y regresa a la cola principal tras `RETRY_DELAY_SECONDS` (`processing_retry_scheduled`). Mientras tanto la solicitud sigue en `PROCESSING`.
- **Agotó `MAX_RETRIES`** o **error permanente** (otro 4xx, payload inválido): la solicitud queda en `FAILED` con `result.error` y el mensaje termina en `service_requests.process.dlq` (`message_dead_lettered`).
- **Circuit breaker:** tras `CIRCUIT_BREAKER_FAILURE_THRESHOLD` llamadas fallidas seguidas a la misma API, el worker deja de llamarla durante `CIRCUIT_BREAKER_RECOVERY_SECONDS` (`circuit_opened`) y falla rápido. Hay un circuito por API: si httpbin cae, JSONPlaceholder sigue funcionando.

### Pruébalo

Con Compose y la API corriendo (pasos 1 a 6). PowerShell:

**Éxito.** En pocos segundos la solicitud queda en `COMPLETED` con `result.internal.accepted = true` y el título del post:

```powershell
curl.exe -s -X POST http://localhost:8000/service-requests -H "Content-Type: application/json" -H "X-Request-ID: demo-ok" -d "{\"type_code\":\"DOCUMENT_PROCESSING\",\"payload\":{\"reference_id\":3}}"
curl.exe -i http://localhost:8000/service-requests/<id>     # status COMPLETED, x-cache: MISS
docker compose logs worker | Select-String service_request_completed
```

**Error forzado → DLQ.** httpbin responde 503 siempre: tras 3 reintentos (unos 20 s) la solicitud queda en `FAILED`:

```powershell
curl.exe -s -X POST http://localhost:8000/service-requests -H "Content-Type: application/json" -H "X-Request-ID: demo-dlq" -d "{\"type_code\":\"DATA_ENRICHMENT\",\"payload\":{\"simulate_status\":503}}"
docker compose exec rabbitmq rabbitmqctl list_queues name messages   # service_requests.process.dlq 1
curl.exe -s http://localhost:8000/service-requests/<id>               # FAILED con result.error
```

En la consola de RabbitMQ (Queues → `service_requests.process.dlq` → Get messages) el mensaje conserva su `message_id` y lleva `x-retry-count = 3` y `x-death`. Si repites el POST, el circuito de httpbin se abre (`circuit_opened`) y los siguientes intentos fallan rápido. Sin internet, usa la API interna: `MOCK_ERROR_RATE=1` en `.env`, `docker compose up -d mock-internal-api` y un POST de `DOCUMENT_PROCESSING`.

**Reintento que se recupera.** `MOCK_FAIL_FIRST_N=2` en `.env` y `docker compose up -d mock-internal-api` (recrea el contenedor). Un POST de `DOCUMENT_PROCESSING` termina en `COMPLETED` y el log muestra dos `http_retry` de la API `internal`. Vuelve a dejar `MOCK_FAIL_FIRST_N=0` y recrea el contenedor al terminar.

**Duplicado procesado una sola vez.** Haz que el relay vuelva a publicar el evento de una solicitud ya completada (mismo `message_id`):

```powershell
docker compose exec postgres psql -U solicitudes -d solicitudes -c "UPDATE outbox SET published_at = NULL WHERE aggregate_id = '<id>'"
docker compose logs worker | Select-String duplicate_message_skipped
docker compose exec postgres psql -U solicitudes -d solicitudes -c "SELECT message_id, processed_at FROM inbox"
```

El worker lo encuentra en `inbox`, hace ack y no vuelve a llamar a las APIs; `updated_at` de la solicitud no cambia.

**Apagado limpio.** `docker compose stop worker` deja de consumir, espera hasta 30 s los mensajes en curso y registra `worker_stopped`; lo que no termine queda sin ack y RabbitMQ lo reentrega.

La DLQ se inspecciona desde la consola; reinyectar sus mensajes queda fuera del alcance de la serie.

### API interna simulada

`mock_internal_api/` es una mini FastAPI que simula un microservicio interno: `GET /health` y `POST /internal/process` (body `{service_request_id, type_code, payload}`), con latencia y errores configurables por `MOCK_*`. Es una herramienta de desarrollo: vive fuera de `src/` y no entra en la imagen de producción. Para correrla en el host: `uv run uvicorn mock_internal_api.main:app --port 8081`.

## Migraciones

Las migraciones viven en `migrations/versions/` y Alembic toma la URL de la base de datos de las mismas variables `POSTGRES_*` de `.env` (nunca se escribe en `alembic.ini`).

```bash
uv run alembic upgrade head       # aplica las pendientes
uv run alembic current            # revisión actual
uv run alembic check              # confirma que los modelos y las migraciones coinciden
uv run alembic downgrade base     # revierte todo
```

`downgrade base` borra primero los tipos sembrados, y eso falla (a propósito) si ya existen solicitudes que los usan. Para revertir en local con datos, vacía antes las solicitudes (`docker compose exec postgres psql -U solicitudes -d solicitudes -c "TRUNCATE service_requests"`) o empieza de cero con `docker compose down -v`.

Un cambio de esquema siempre va en una migración nueva: `uv run alembic revision --autogenerate -m "descripción"` (se formatea sola con ruff). En contenedores y CI se usa `scripts/migrate.sh`.

Para detener la infraestructura: `docker compose stop` (conserva los datos) o `docker compose down -v` (borra también los volúmenes).

## Calidad y pruebas

```bash
uv run ruff check
uv run ruff format --check
uv run mypy src
uv run mypy mock_internal_api
uv run pytest
uv run pytest -m "not integration"   # solo las pruebas que no necesitan Docker
uv run pytest -m integration         # solo las de integración (necesitan Docker)
```

Las pruebas de integración levantan contenedores desechables de PostgreSQL 16, Redis 7 y RabbitMQ 4 con [testcontainers](https://testcontainers-python.readthedocs.io/), aplican las migraciones y prueban los endpoints, el cache, el outbox relay y el worker (con handlers falsos: consumo, inbox, cola de reintento y DLQ) contra los servicios reales (RabbitMQ tarda 10-20 s en arrancar). Necesitan Docker en marcha; si Docker no responde, se marcan como `skipped` (revisa el resumen con `uv run pytest -rs`). Ninguna prueba sale a internet: las APIs externas se simulan con `httpx.MockTransport` y una fixture bloquea cualquier petición HTTP real. Si en Windows falla el contenedor auxiliar Ryuk, desactívalo:

```powershell
$env:TESTCONTAINERS_RYUK_DISABLED = "true"; uv run pytest
```

## Estructura del proyecto

```
solicitudes-api/
├── src/service_requests/
│   ├── main.py            # app factory + lifespan (engine de SQLAlchemy y cliente de Redis)
│   ├── config.py          # Settings (variables de entorno)
│   ├── observability.py   # logs JSON con structlog
│   ├── api/
│   │   ├── deps.py        # dependencias (Depends): settings, sesión, Redis, cache, servicio, chequeos
│   │   ├── errors.py      # errores en formato Problem Details (RFC 9457)
│   │   ├── middleware.py  # X-Request-ID y log de cada petición
│   │   ├── health.py      # /health y /health/ready
│   │   └── service_requests.py  # /service-requests
│   ├── schemas/           # Pydantic: salud, solicitudes, paginación, Problem Details
│   ├── domain/            # estados, transiciones, eventos y errores de negocio (puro)
│   ├── services/
│   │   ├── readiness.py   # chequeos de disponibilidad en paralelo
│   │   ├── service_requests.py  # caso de uso + Protocols (repositorios, outbox, cache)
│   │   ├── outbox_relay.py      # caso de uso del relay + Protocols (publisher, outbox)
│   │   └── processing.py        # caso de uso del worker + Protocols (inbox, handlers)
│   ├── repositories/      # implementaciones con SQLAlchemy (outbox e inbox incluidos)
│   ├── cache/             # cliente de Redis, cache-aside y chequeo PING
│   ├── messaging/         # topología (con reintento), publisher, consumidor, conexión y proceso outbox_relay
│   ├── integrations/      # httpx + tenacity + circuit breaker: JSONPlaceholder, httpbin y API interna
│   ├── worker/            # proceso del worker (__main__.py) y handlers por tipo
│   └── db/
│       ├── models.py      # RequestType, ServiceRequest, Outbox, Inbox
│       ├── session.py     # engine async y sessionmaker
│       └── readiness.py   # chequeo de Postgres (SELECT 1)
├── mock_internal_api/     # API interna simulada (solo desarrollo)
├── migrations/            # Alembic: env.py y versions/
├── scripts/migrate.sh     # alembic upgrade head (contenedores y CI)
├── tests/
│   ├── unit/              # pruebas sin Docker
│   └── integration/       # PostgreSQL, Redis y RabbitMQ reales con testcontainers
├── docs/arquitectura.md
├── docker-compose.yml     # PostgreSQL, Redis, RabbitMQ, worker, outbox relay y API interna simulada
├── alembic.ini
├── .env.example
├── pyproject.toml
└── PROGRESS.md
```

## Cómo seguir la serie

Se publica un post por día, de lunes a viernes; cada uno explica el bloque que se integró ese día. [PROGRESS.md](PROGRESS.md) muestra qué días están integrados y su resumen.
