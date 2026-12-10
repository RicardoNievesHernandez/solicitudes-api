# solicitudes-api

Una API en Python que recibe **solicitudes de servicio** (por ejemplo, procesar un documento o un pedido), las guarda y responde de inmediato. Un **worker** las procesa en segundo plano: llama a APIs externas e internas y guarda el resultado. El cliente nunca espera el procesamiento; consulta el estado cuando quiera.

El proyecto se construye en una serie de **5 días** ("API en Python de cero a producción"). Cada día agrega un bloque funcional y probado: arquitectura y ambiente, PostgreSQL con migraciones, cache y eventos con el patrón Outbox, worker idempotente con reintentos, y despliegue en Azure con CI/CD.

Hoy (día 1) el repositorio tiene la base: proyecto Python 3.14 con `uv`, calidad configurada, infraestructura local con Docker Compose y una API FastAPI con endpoints de salud.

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
| Base de datos | PostgreSQL 16, SQLAlchemy 2.0 async + Alembic |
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

4. Arranca la API:

   ```bash
   uv run uvicorn service_requests.main:app --reload
   ```

5. Abre:
   - Swagger: <http://localhost:8000/docs>
   - Liveness: <http://localhost:8000/health>
   - Readiness: <http://localhost:8000/health/ready> (200 si Postgres, Redis y RabbitMQ responden; 503 con el detalle si alguno falla)
   - Consola de RabbitMQ: <http://localhost:15672> (usuario y contraseña de `.env`)

   Desde la terminal (en PowerShell usa `curl.exe`, no el alias `curl`):

   ```bash
   curl -i http://localhost:8000/health/ready
   ```

**¿Un puerto ocupado?** Cámbialo en `.env` (`POSTGRES_PORT`, `REDIS_PORT`, `RABBITMQ_PORT`, `RABBITMQ_MANAGEMENT_PORT`). Docker Compose y la API leen la misma variable, así que ambos se ajustan a la vez.

Para detener la infraestructura: `docker compose stop` (conserva los datos) o `docker compose down -v` (borra también los volúmenes).

## Calidad y pruebas

```bash
uv run ruff check
uv run ruff format --check
uv run mypy src
uv run pytest
uv run pytest -m "not integration"   # solo las pruebas que no necesitan Docker
```

## Estructura del proyecto

```
solicitudes-api/
├── src/service_requests/
│   ├── main.py            # app factory + lifespan
│   ├── config.py          # Settings (variables de entorno)
│   ├── api/
│   │   ├── deps.py        # dependencias (Depends): settings y chequeos
│   │   └── health.py      # /health y /health/ready
│   ├── schemas/
│   │   └── health.py      # respuestas de salud
│   └── services/
│       └── readiness.py   # chequeos de disponibilidad en paralelo
├── tests/unit/            # pruebas sin Docker
├── docs/arquitectura.md
├── docker-compose.yml     # PostgreSQL, Redis y RabbitMQ
├── .env.example
├── pyproject.toml
└── PROGRESS.md
```

## Cómo seguir la serie

Se publica un post por día, de lunes a viernes; cada uno explica el bloque que se integró ese día. [PROGRESS.md](PROGRESS.md) muestra qué días están integrados y su resumen.
