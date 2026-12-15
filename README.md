# solicitudes-api

Una API en Python que recibe **solicitudes de servicio** (por ejemplo, procesar un documento o un pedido), las guarda y responde de inmediato. Un **worker** las procesa en segundo plano: llama a APIs externas e internas y guarda el resultado. El cliente nunca espera el procesamiento; consulta el estado cuando quiera.

El proyecto se construye en una serie de **5 días** ("API en Python de cero a producción"). Cada día agrega un bloque funcional y probado: arquitectura y ambiente, PostgreSQL con migraciones, cache y eventos con el patrón Outbox, worker idempotente con reintentos, y despliegue en Azure con CI/CD.

Hoy (día 3) la API guarda cada solicitud **junto con su evento** `service_request.created` en la misma transacción (patrón *Transactional Outbox*), y un proceso aparte, el **outbox relay**, lo publica en RabbitMQ con *publisher confirms* y reconexión automática. `GET /service-requests/{id}` usa **cache-aside con Redis** (header `X-Cache: HIT|MISS|BYPASS`) y, si Redis cae, sigue respondiendo desde Postgres. Los logs salen en JSON con `structlog` y el `X-Request-ID` de cada petición viaja hasta el mensaje en RabbitMQ. `/health/ready` verifica Postgres (`SELECT 1`), Redis (`PING`) y RabbitMQ (conexión AMQP) de verdad.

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

3. Levanta PostgreSQL, Redis y RabbitMQ y espera a que estén `healthy`:

   ```bash
   docker compose up -d
   docker compose ps
   ```

4. Aplica las migraciones (crea las tablas y el catálogo de tipos de solicitud):

   ```bash
   uv run alembic upgrade head
   uv run alembic current        # debe mostrar: 0003 (head)
   ```

5. Arranca la API (terminal 1):

   ```bash
   uv run uvicorn service_requests.main:app --reload
   ```

6. Arranca el outbox relay (terminal 2). Publica en RabbitMQ los eventos pendientes del outbox; se detiene con Ctrl+C:

   ```bash
   uv run python -m service_requests.messaging.outbox_relay
   ```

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

**¿Venías de RabbitMQ 3?** Hasta el día 2 Compose usaba `rabbitmq:3-management`; desde el día 3 usa `rabbitmq:4-management`. Normalmente el contenedor arranca con el volumen existente. Si no arranca (por ejemplo, por *feature flags* de la versión anterior), recrea solo el volumen de RabbitMQ; se pierden únicamente los mensajes de prueba:

```bash
docker compose rm -sf rabbitmq
docker volume rm solicitudes-api_rabbitmq-data
docker compose up -d
```

### Variables de entorno

Todas están en `.env.example` con su valor por defecto. Las que agrega el día 3:

| Variable | Defecto | Para qué |
|---|---|---|
| `CACHE_TTL_SECONDS` | `60` | Segundos que vive cada entrada del cache. |
| `REDIS_TIMEOUT_SECONDS` | `0.5` | Timeout de conexión y lectura con Redis (corto para degradar rápido). |
| `RABBITMQ_VHOST` | `/` | Virtual host de RabbitMQ (Compose lo crea). |
| `RABBITMQ_PUBLISH_TIMEOUT_SECONDS` | `5` | Tiempo máximo para que RabbitMQ confirme cada mensaje. |
| `OUTBOX_POLL_INTERVAL_SECONDS` | `1` | Cada cuánto busca el relay eventos pendientes cuando no hay atraso. |
| `OUTBOX_BATCH_SIZE` | `50` | Eventos por lote (una transacción por lote). |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING` o `ERROR`. |

`RABBITMQ_USER` y `RABBITMQ_PASSWORD` ya existían para Compose; ahora también los usan la API (readiness) y el relay.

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

En la consola (<http://localhost:15672> → Queues → `service_requests.process` → Get messages) se ven `message_id`, `correlation_id = demo-123`, los headers `event_type` y `x-request-id` y el cuerpo `{"service_request_id": "...", "type_code": "DOCUMENT_PROCESSING"}`. Hoy nadie consume la cola: el worker llega el día 4.

**Logs.** La API y el relay escriben una línea JSON por evento en stdout. Cada petición termina con un `request_completed` (método, ruta, status, duración y `request_id`); el relay registra `outbox_event_published` con el mismo `request_id`:

```json
{"method": "POST", "path": "/service-requests", "status_code": 201, "duration_ms": 12.4, "event": "request_completed", "request_id": "demo-123", "level": "info", "logger": "service_requests.api.middleware", "timestamp": "2026-12-10T15:04:05.123456Z"}
{"event": "outbox_event_published", "level": "info", "logger": "service_requests.services.outbox_relay", "message_id": "0b8f3e7a-...", "request_id": "demo-123", "event_type": "service_request.created", "timestamp": "2026-12-10T15:04:05.456789Z"}
```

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
uv run pytest
uv run pytest -m "not integration"   # solo las pruebas que no necesitan Docker
uv run pytest -m integration         # solo las de integración (necesitan Docker)
```

Las pruebas de integración levantan contenedores desechables de PostgreSQL 16, Redis 7 y RabbitMQ 4 con [testcontainers](https://testcontainers-python.readthedocs.io/), aplican las migraciones y prueban los endpoints, el cache y el outbox relay contra los servicios reales (RabbitMQ tarda 10-20 s en arrancar). Necesitan Docker en marcha; si Docker no responde, se marcan como `skipped` (revisa el resumen con `uv run pytest -rs`). Si en Windows falla el contenedor auxiliar Ryuk, desactívalo:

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
│   │   └── outbox_relay.py      # caso de uso del relay + Protocols (publisher, outbox)
│   ├── repositories/      # implementaciones con SQLAlchemy (incluye el outbox)
│   ├── cache/             # cliente de Redis, cache-aside y chequeo PING
│   ├── messaging/         # topología, publisher, chequeo AMQP y proceso outbox_relay
│   └── db/
│       ├── models.py      # RequestType, ServiceRequest, Outbox
│       ├── session.py     # engine async y sessionmaker
│       └── readiness.py   # chequeo de Postgres (SELECT 1)
├── migrations/            # Alembic: env.py y versions/
├── scripts/migrate.sh     # alembic upgrade head (contenedores y CI)
├── tests/
│   ├── unit/              # pruebas sin Docker
│   └── integration/       # PostgreSQL, Redis y RabbitMQ reales con testcontainers
├── docs/arquitectura.md
├── docker-compose.yml     # PostgreSQL, Redis y RabbitMQ
├── alembic.ini
├── .env.example
├── pyproject.toml
└── PROGRESS.md
```

## Cómo seguir la serie

Se publica un post por día, de lunes a viernes; cada uno explica el bloque que se integró ese día. [PROGRESS.md](PROGRESS.md) muestra qué días están integrados y su resumen.
