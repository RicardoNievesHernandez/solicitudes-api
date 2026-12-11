# solicitudes-api

Una API en Python que recibe **solicitudes de servicio** (por ejemplo, procesar un documento o un pedido), las guarda y responde de inmediato. Un **worker** las procesa en segundo plano: llama a APIs externas e internas y guarda el resultado. El cliente nunca espera el procesamiento; consulta el estado cuando quiera.

El proyecto se construye en una serie de **5 días** ("API en Python de cero a producción"). Cada día agrega un bloque funcional y probado: arquitectura y ambiente, PostgreSQL con migraciones, cache y eventos con el patrón Outbox, worker idempotente con reintentos, y despliegue en Azure con CI/CD.

Hoy (día 2) la API guarda las solicitudes en PostgreSQL (SQLAlchemy 2.1 async + migraciones con Alembic) y expone sus primeros endpoints de negocio: crear, consultar y listar solicitudes, con errores en formato Problem Details (RFC 9457). `/health/ready` ya verifica Postgres con un `SELECT 1` real.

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
| Mensajería | RabbitMQ 3 + aio-pika |
| HTTP saliente | httpx + tenacity |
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
   uv run alembic current        # debe mostrar: 0002 (head)
   ```

5. Arranca la API:

   ```bash
   uv run uvicorn service_requests.main:app --reload
   ```

6. Abre:
   - Swagger: <http://localhost:8000/docs>
   - Liveness: <http://localhost:8000/health>
   - Readiness: <http://localhost:8000/health/ready> (200 si Postgres responde a `SELECT 1` y Redis y RabbitMQ aceptan conexión; 503 con el detalle si alguno falla)
   - Consola de RabbitMQ: <http://localhost:15672> (usuario y contraseña de `.env`)

   Desde la terminal (en PowerShell usa `curl.exe`, no el alias `curl`):

   ```bash
   curl -i http://localhost:8000/health/ready
   ```

**¿Un puerto ocupado?** Cámbialo en `.env` (`POSTGRES_PORT`, `REDIS_PORT`, `RABBITMQ_PORT`, `RABBITMQ_MANAGEMENT_PORT`) y vuelve a correr `docker compose up -d`. Docker Compose, la API y Alembic leen la misma variable, así que todos se ajustan a la vez. Si en Windows tienes PostgreSQL instalado de forma nativa en el puerto 5432, la API se conectará a ese servidor y verás `password authentication failed`: usa otro puerto (por ejemplo `POSTGRES_PORT=15432`).

## Endpoints

| Método y ruta | Qué hace | Respuestas |
|---|---|---|
| `POST /service-requests` | Crea una solicitud en estado `PENDING`. | 201 con header `Location`; 422 si `type_code` no existe o está inactivo, o si el cuerpo es inválido. |
| `GET /service-requests/{id}` | Devuelve una solicitud. | 200; 404 si no existe; 422 si el id no es un UUID. |
| `GET /service-requests?status=&page=&size=` | Lista paginada, de la más reciente a la más antigua. `status` es opcional; `page` empieza en 1; `size` va de 1 a 100 (20 por defecto). | 200 con `{items, total, page, size}`; 422 si los parámetros son inválidos. |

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

Las pruebas de integración levantan un PostgreSQL 16 desechable con [testcontainers](https://testcontainers-python.readthedocs.io/), aplican las migraciones y prueban los endpoints contra la base real. Necesitan Docker en marcha; si Docker no responde, se marcan como `skipped` (revisa el resumen con `uv run pytest -rs`). Si en Windows falla el contenedor auxiliar Ryuk, desactívalo:

```powershell
$env:TESTCONTAINERS_RYUK_DISABLED = "true"; uv run pytest
```

## Estructura del proyecto

```
solicitudes-api/
├── src/service_requests/
│   ├── main.py            # app factory + lifespan (engine de SQLAlchemy)
│   ├── config.py          # Settings (variables de entorno)
│   ├── api/
│   │   ├── deps.py        # dependencias (Depends): settings, sesión por request, servicio, chequeos
│   │   ├── errors.py      # errores en formato Problem Details (RFC 9457)
│   │   ├── health.py      # /health y /health/ready
│   │   └── service_requests.py  # /service-requests
│   ├── schemas/           # Pydantic: salud, solicitudes, paginación, Problem Details
│   ├── domain/            # estados, transiciones válidas y errores de negocio (puro)
│   ├── services/
│   │   ├── readiness.py   # chequeos de disponibilidad en paralelo
│   │   └── service_requests.py  # caso de uso + Protocols de repositorios
│   ├── repositories/      # implementaciones con SQLAlchemy
│   └── db/
│       ├── models.py      # RequestType, ServiceRequest, Outbox
│       ├── session.py     # engine async y sessionmaker
│       └── readiness.py   # chequeo de Postgres (SELECT 1)
├── migrations/            # Alembic: env.py y versions/
├── scripts/migrate.sh     # alembic upgrade head (contenedores y CI)
├── tests/
│   ├── unit/              # pruebas sin Docker
│   └── integration/       # PostgreSQL real con testcontainers
├── docs/arquitectura.md
├── docker-compose.yml     # PostgreSQL, Redis y RabbitMQ
├── alembic.ini
├── .env.example
├── pyproject.toml
└── PROGRESS.md
```

## Cómo seguir la serie

Se publica un post por día, de lunes a viernes; cada uno explica el bloque que se integró ese día. [PROGRESS.md](PROGRESS.md) muestra qué días están integrados y su resumen.
