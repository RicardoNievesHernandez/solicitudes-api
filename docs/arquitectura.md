# Arquitectura de `solicitudes-api`

Este documento describe la arquitectura **objetivo** del proyecto: qué piezas lo forman, cómo viaja una solicitud de punta a punta, qué patrones se usan y por qué el código está organizado como está.

El proyecto se construye en 5 días. Cada sección indica en qué día aparece cada pieza; `PROGRESS.md` muestra qué está integrado hoy.

---

## 1. Qué hace el sistema

Una API recibe **solicitudes de servicio** (por ejemplo, procesar un documento o un pedido), las guarda y responde de inmediato. Un **worker** las procesa en segundo plano: llama a APIs externas e internas, y guarda el resultado.

El cliente nunca espera el procesamiento. Solo recibe el `id` de la solicitud y consulta su estado cuando quiera.

---

## 2. Componentes

| Componente | Tecnología | Responsabilidad | Día |
|---|---|---|---|
| **API** | FastAPI + Uvicorn | Recibe, valida y consulta solicitudes. Registra el evento en el outbox. | 1-2 |
| **PostgreSQL** | PostgreSQL 16, SQLAlchemy 2.1 async, Alembic | Fuente de verdad: solicitudes, catálogo de tipos, outbox e inbox. | 2 |
| **Redis** | Redis 7 (`redis.asyncio`) | Cache de lectura (cache-aside) para `GET /service-requests/{id}`. | 3 |
| **Outbox relay** | Proceso Python aparte + aio-pika | Lee eventos pendientes del outbox y los publica en RabbitMQ. | 3 |
| **RabbitMQ** | RabbitMQ 4 | Transporta eventos: cola principal, cola de reintento y DLQ. | 3 |
| **Worker** | Proceso Python aparte + aio-pika | Consume eventos, llama a las integraciones y guarda el resultado. | 4 |
| **APIs externas** | `httpx` + `tenacity` | jsonplaceholder (caso feliz) y httpbin (errores y latencia). | 4 |
| **API interna simulada** | FastAPI (`mock_internal_api/`) | Simula un microservicio interno con latencia y errores configurables. Solo para desarrollo. | 4 |

La API, el worker y el outbox relay comparten el mismo paquete Python (`service_requests`) y la misma imagen Docker; solo cambia el comando de arranque.

---

## 3. Vista general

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

---

## 4. Ciclo de vida de una solicitud

```mermaid
sequenceDiagram
    autonumber
    participant C as Cliente
    participant A as API
    participant DB as PostgreSQL
    participant RL as Outbox relay
    participant MQ as RabbitMQ
    participant W as Worker
    participant X as APIs externas/interna

    C->>A: POST /service-requests
    A->>DB: INSERT service_requests (PENDING) + INSERT outbox (una transacción)
    A-->>C: 201 Created {id, status: PENDING}
    RL->>DB: SELECT … FOR UPDATE SKIP LOCKED (outbox sin publicar)
    RL->>MQ: publish (message_id = id del outbox)
    MQ-->>RL: confirm
    RL->>DB: UPDATE outbox SET published_at
    MQ->>W: entrega el mensaje
    W->>DB: tx1: ¿message_id en inbox? → si sí, ack sin reprocesar
    W->>DB: tx1: SELECT … FOR UPDATE + status = PROCESSING
    W->>X: llamadas HTTP (fuera de transacción)
    W->>DB: tx2: INSERT inbox + status = COMPLETED + result (una transacción)
    W->>MQ: ack
    C->>A: GET /service-requests/{id}
    A-->>C: {status: COMPLETED, result}
```

### Estados

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /service-requests
    PENDING --> PROCESSING: el worker toma el mensaje
    PROCESSING --> COMPLETED: integraciones OK
    PROCESSING --> FAILED: supera MAX_RETRIES o error permanente
    COMPLETED --> [*]
    FAILED --> [*]
```

Durante los reintentos la solicitud sigue en `PROCESSING`. Las transiciones válidas viven en `domain/` y cualquier otra transición lanza un error de dominio.

---

## 5. Patrones

### Transactional Outbox (día 3)

**Problema:** si la API guarda en Postgres y luego publica en RabbitMQ, una caída entre los dos pasos deja una solicitud sin evento (o un evento sin solicitud).

**Solución:** la API escribe la solicitud y el evento (tabla `outbox`) en **la misma transacción**. Un proceso aparte, el *outbox relay*, publica lo pendiente y marca `published_at`.

- `SELECT … FOR UPDATE SKIP LOCKED` permite correr varias réplicas del relay sin publicar dos veces el mismo registro al mismo tiempo.
- Si RabbitMQ está caído, los eventos esperan en la tabla y se publican cuando vuelve.
- La garantía es **al menos una vez**: un mensaje puede llegar duplicado (por ejemplo, si el relay cae después de publicar y antes de marcar `published_at`). Por eso existe el Inbox.
- El relay trabaja por lotes, uno por transacción: bloquea hasta `OUTBOX_BATCH_SIZE` filas, publica una a una esperando el *publisher confirm* y marca `published_at` de las confirmadas. Si una falla, corta el lote, hace commit de lo confirmado y lo demás queda pendiente para el siguiente ciclo.
- El evento lleva un payload mínimo (`service_request_id`, `type_code`): el worker lee el resto de Postgres. El `X-Request-ID` de la petición viaja como `correlation_id` y header `x-request-id` del mensaje.

#### Topología de RabbitMQ

```mermaid
flowchart LR
    P[relay] -- "service_request.created" --> X{{service_requests<br/>topic}}
    X -- "service_request.created" --> Q[service_requests.process<br/>DLX=service_requests.dlx]
    Q -. rechazado/expirado<br/>rk service_requests.process .-> DLX{{service_requests.dlx<br/>direct}}
    DLX -- "service_requests.process" --> DLQ[service_requests.process.dlq]
```

- `messaging/topology.py` la declara de forma idempotente; la usan el relay y el worker con argumentos idénticos: redeclarar una cola con argumentos distintos falla con `406 PRECONDITION_FAILED`.
- Las colas son *classic* (un solo nodo, didáctico). En producción, las *quorum queues* replican los mensajes entre nodos; cambiar el tipo exige borrar y recrear la cola.
- La ruta de reintento (día 4) se agrega con un exchange y una cola nuevos (`declare_retry_topology`, solo la llama el worker), sin cambiar los argumentos de estas colas. Ver "Reintentos con cola de espera y DLQ".

### Idempotent Consumer / Inbox (día 4)

**Problema:** RabbitMQ y el outbox garantizan entrega *al menos una vez*, así que el worker puede recibir el mismo mensaje dos veces.

**Solución:** el worker registra el `message_id` en la tabla `inbox` (`message_id VARCHAR(255)` PK, `processed_at`) **en la misma transacción** en que guarda el resultado final. Si el `message_id` ya existe, hace `ack` sin reprocesar.

- El inbox significa "este mensaje ya tuvo resultado final": se escribe con `COMPLETED` **y también con `FAILED`**; un reintento no lo escribe (el reintento conserva el `message_id` y debe procesarse).
- El procesamiento va en tres pasos (`services/processing.py`), con transacciones cortas y **ninguna llamada HTTP dentro de una transacción**:
  1. **tx1:** ¿está en el inbox? → ack. `SELECT … FOR UPDATE` de la solicitud; si ya está `COMPLETED|FAILED` → ack; si está `PENDING` → `PROCESSING`. Commit e invalidación del cache.
  2. **Handler** del tipo de solicitud (APIs externas e interna).
  3. **tx2:** `INSERT INTO inbox … ON CONFLICT DO NOTHING RETURNING`; sin fila = otro worker ganó → rollback y ack. Si no, estado final + `result`, commit e invalidación del cache.
- Garantía: **al menos una vez** con efectos idempotentes en Postgres. Si el worker cae entre las llamadas HTTP y tx2, o si dos copias del mismo mensaje se procesan en paralelo, las APIs se llaman otra vez, pero el resultado se guarda una sola vez. Por eso la API interna real debe ser idempotente por `service_request_id`.

### Cache-aside (día 3)

- `GET /service-requests/{id}` busca primero en Redis (`X-Cache: HIT`). Si no está, lee de Postgres y guarda en Redis con TTL (`X-Cache: MISS`).
- Cuando el worker cambia el estado, **invalida** la entrada para que la siguiente lectura traiga el dato nuevo.
- Si Redis no responde, la API lee de Postgres, registra un warning y responde con `X-Cache: BYPASS`. El cache nunca provoca un 500.
- El cliente de Redis usa timeouts cortos (`REDIS_TIMEOUT_SECONDS`, 0.5 s) y sin reintentos: con Redis caído, cada petición paga como máximo ese timeout.
- La lógica vive en `ServiceRequestService.get_cached`, que depende del Protocol `ServiceRequestCache`; el adaptador `cache/redis_cache.py` traduce los errores de Redis a `CacheUnavailable`.

### Correlación con `X-Request-ID` (día 3)

- `api/middleware.py` (middleware ASGI) acepta el `X-Request-ID` del cliente si es válido o genera un UUID, lo devuelve en la respuesta y lo deja en los contextvars de `structlog`: todas las líneas de log de la petición lo llevan.
- El mismo id se guarda en `outbox.request_id` y viaja en el mensaje; el relay lo registra al publicar. Así una petición se sigue de punta a punta en los logs.

### Reintentos con cola de espera y DLQ (día 4)

```mermaid
flowchart LR
    R[relay] -- service_request.created --> X{{service_requests<br/>topic}}
    X --> Q[service_requests.process<br/>DLX=service_requests.dlx]
    Q --> W[worker]
    W -- "error transitorio<br/>x-retry-count+1" --> RX{{service_requests.retry<br/>direct}}
    RX -- service_requests.process.retry --> RQ[service_requests.process.retry<br/>TTL = RETRY_DELAY_SECONDS<br/>DLX=service_requests.retry]
    RQ -. expira, rk service_requests.process .-> RX
    RX -- service_requests.process --> Q
    W -. "reject(requeue=False)<br/>agotó MAX_RETRIES o error permanente" .-> DLX{{service_requests.dlx}}
    DLX --> DLQ[service_requests.process.dlq]
```

- Ante un error **transitorio** (5xx, 429, red, timeout, circuito abierto o una excepción inesperada), el worker publica una copia del mensaje en el exchange `service_requests.retry` hacia la cola `service_requests.process.retry`, con `x-retry-count` + 1, y **después** del *publisher confirm* hace `ack` del original. Si la publicación falla, `nack(requeue=True)`.
- La cola de reintento tiene `x-message-ttl = RETRY_DELAY_SECONDS`: al expirar, RabbitMQ hace *dead-lettering* al mismo exchange con routing key `service_requests.process`, que está enlazado a la cola principal. Es un **retardo fijo**; el backoff exponencial vive en las llamadas HTTP.
- La copia conserva el `message_id` y los headers propios, pero no los `x-death*` del broker (describen el viaje anterior).
- Al agotar `MAX_RETRIES`, o ante un error **permanente** (otro 4xx, JSON inválido, payload inválido, tipo sin handler), la solicitud queda en `FAILED` con `result.error = {type, api, message, retry_count}` y el mensaje se rechaza (`reject(requeue=False)`): el DLX `service_requests.dlx` lo lleva a la DLQ. Los mensajes inválidos (sin `message_id`, body no JSON) y las solicitudes inexistentes van directo a la DLQ.
- Durante los reintentos la solicitud sigue en `PROCESSING`.
- El worker usa `prefetch_count = WORKER_PREFETCH_COUNT` y ack manual; crea una tarea por mensaje, así que el prefetch es también su concurrencia. Al apagarse deja de consumir y espera hasta 30 s los mensajes en curso.
- Cambiar `RETRY_DELAY_SECONDS` con la cola ya creada hace fallar el arranque con `406 PRECONDITION_FAILED`: hay que borrar la cola de reintento (ver README).

### Resiliencia en llamadas HTTP (día 4)

`integrations/http.py` define `JsonHttpClient`; hay **un cliente `httpx` y un circuit breaker por API**, así que si httpbin cae, JSONPlaceholder sigue funcionando.

- **Timeouts** explícitos: `HTTP_TIMEOUT_SECONDS` en total y 2 s para conectar.
- **Reintentos con backoff exponencial y jitter** (`tenacity`): `HTTP_RETRY_ATTEMPTS` intentos, espera `HTTP_RETRY_BACKOFF_SECONDS × 2^n` al azar (máximo 5 s), solo para errores de red, timeouts, 5xx y 429. Un 4xx no se reintenta. Cada reintento registra `http_retry`.
- **Circuit breaker propio** (`integrations/circuit_breaker.py`): envuelve la llamada lógica completa (con sus reintentos). Tras `CIRCUIT_BREAKER_FAILURE_THRESHOLD` fallos seguidos se abre (`circuit_opened`) y falla rápido con `CircuitOpenError` durante `CIRCUIT_BREAKER_RECOVERY_SECONDS`; luego deja pasar **una** llamada de prueba: si sale bien se cierra, si no se abre otra vez. Un 4xx cuenta como éxito (la API responde). Es por proceso: cada réplica del worker tiene el suyo.
- Todo error sale como `IntegrationError(api, message, retryable)`: el caso de uso solo mira `retryable` para decidir entre reintento y `FAILED`.
- En el peor caso, un mensaje hace `HTTP_RETRY_ATTEMPTS × (MAX_RETRIES + 1)` peticiones a una API (12 con los valores por defecto), menos si el circuito se abre.

### Handlers por tipo de solicitud (día 4)

`worker/handlers.py` tiene un handler por `type_code` y un registro (`build_handlers`):

| Tipo | Llama a | `result` |
|---|---|---|
| `DOCUMENT_PROCESSING` | API interna + JSONPlaceholder `/posts/{reference_id}` | `{"internal": {...}, "reference": {"id", "title"}}` |
| `ORDER_PROCESSING` | JSONPlaceholder `/users/{customer_id}` + API interna | `{"customer": {"id", "name", "email"}, "internal": {...}}` |
| `DATA_ENRICHMENT` | JSONPlaceholder `/users/{user_id}` + httpbin opcional (`simulate_status`, `simulate_delay_seconds` 0-10) | `{"user": {"id", "name", "email", "company"}, "simulated": {...} \| null}` |

Los ids del payload valen 1 por defecto. Un valor inválido es un error permanente (`FAILED` sin reintentos).

**Agregar un tipo nuevo** = una fila en `request_types` (migración de datos) + una clase handler + una línea en `build_handlers`. El consumidor y el caso de uso no cambian. Los handlers dependen de Protocols pequeños (`PostsAndUsersApi`, `FaultApi`, `InternalProcessingApi`) que implementan los clientes de `integrations/`.

---

## 6. Organización del código

### Capas

```mermaid
flowchart TB
    subgraph Entrada
        API[api/<br/>routers FastAPI]
        WK[worker/<br/>consumidor]
    end
    API --> SVC
    WK --> SVC
    SVC[services/<br/>casos de uso] --> DOM[domain/<br/>enums y reglas puras]
    SVC -. depende de Protocol .-> P((puertos))
    REPO[repositories/] -. implementa .-> P
    CACHE[cache/] -. implementa .-> P
    MSG[messaging/] -. implementa .-> P
    INTG[integrations/] -. implementa .-> P
    REPO --> DB[db/<br/>SQLAlchemy]
```

Solo `messaging/` conoce aio-pika y solo `integrations/` conoce httpx y tenacity. `services/processing.py` (el caso de uso del worker) depende de los Protocols `ProcessingRepository`, `RequestHandler` y `ServiceRequestCache`.

| Carpeta | Contiene | No debe |
|---|---|---|
| `api/` | Routers, dependencias (`Depends`), errores en formato Problem Details (RFC 9457). | Tocar SQLAlchemy ni Redis directamente. |
| `schemas/` | Modelos Pydantic de entrada y salida HTTP. | Contener reglas de negocio. |
| `domain/` | Enum de estados, transiciones válidas y errores de dominio. Funciones puras. | Importar FastAPI, SQLAlchemy, Redis ni aio-pika. |
| `services/` | Casos de uso: crear, consultar, procesar, publicar el outbox. | Depender de clases concretas de infraestructura. |
| `repositories/` | Consultas SQLAlchemy. | Contener reglas de negocio. |
| `db/` | Engine, sesión y modelos (`models.py`). | — |
| `cache/`, `messaging/`, `integrations/` | Adaptadores a Redis, RabbitMQ y APIs HTTP. | — |
| `worker/` | Punto de entrada del worker y handlers por tipo. | — |

**Nota sobre `schemas/`:** `ServiceRequestRead` funciona como **modelo de lectura compartido**: es lo que el cache guarda y devuelve, así que `services/service_requests.py` lo importa. Es la **única** dependencia permitida de `services/` hacia `schemas/`; el resto de `schemas/` sigue siendo exclusivo de la capa HTTP.

### Principios aplicados

**Arquitectura en capas con principios de Clean Architecture donde aportan valor.**

- Los servicios dependen de **`typing.Protocol`** (`ServiceRequestRepository`, `OutboxRepository`, `ServiceRequestCache`, `EventPublisher`, clientes HTTP), no de las clases concretas.
- La API inyecta las implementaciones con `Depends`; el worker y el relay las construyen en su punto de entrada.
- Con eso, las pruebas unitarias de los servicios corren con implementaciones falsas en memoria, sin Docker.
- **No** es Clean Architecture completa: los modelos de SQLAlchemy son las entidades persistidas y no se duplican en clases de dominio con mapeo. Para cuatro tablas, ese mapeo agregaría código sin beneficio real.

**SOLID, de forma pragmática.**

| Principio | Dónde se ve |
|---|---|
| Responsabilidad única | Router (HTTP), servicio (caso de uso) y repositorio (SQL) separados; relay y worker como procesos propios. |
| Abierto/cerrado | Un tipo de solicitud nuevo se agrega con un registro en `request_types` y un handler, sin tocar el consumidor. |
| Sustitución de Liskov | Cualquier implementación de un protocolo es intercambiable: la real, la falsa de pruebas o el mock. |
| Segregación de interfaces | Protocolos pequeños y específicos, no una interfaz genérica de acceso a datos. |
| Inversión de dependencias | Los servicios dependen de protocolos; las implementaciones se inyectan. |

**DDD táctico ligero.**

- `ServiceRequest` es el **agregado**. Sus invariantes (las transiciones de estado) viven en `domain/`.
- `service_request.created` es un **evento de dominio**, persistido en el outbox.
- `RequestType` es un **catálogo de referencia** (`code`, `name`, `description`, `is_active`).
- No se usa DDD estratégico (bounded contexts, context maps): es un solo servicio con un solo dominio.

### Lo que se descartó a propósito

| Descartado | Motivo |
|---|---|
| Organización por funcionalidad (vertical slices) | Solo hay dos recursos; las capas son más simples de seguir. |
| Paquetes separados o *uv workspace* por proceso | Los tres procesos comparten modelos, configuración y logging. |
| Contenedor de inyección de dependencias | `Depends` de FastAPI es suficiente. |
| Unit of Work explícito | La sesión por request (commit/rollback) cumple ese papel. |
| Value objects, factories y repositorios genéricos | Sobreingeniería para este tamaño. |
| Carpetas `core/` o `common/` | Tienden a convertirse en cajones de sastre. |

---

## 7. Estructura del repositorio

```
solicitudes-api/
├── src/service_requests/
│   ├── main.py              # proceso API: app factory + lifespan
│   ├── config.py            # Settings (variables de entorno)
│   ├── observability.py     # logs JSON con structlog (OpenTelemetry el día 5)
│   ├── api/
│   │   ├── deps.py          # dependencias Depends: settings, sesión por request, Redis, cache, servicio y chequeos
│   │   ├── errors.py        # errores en formato Problem Details (RFC 9457)
│   │   ├── middleware.py    # X-Request-ID y log de cada petición
│   │   ├── health.py        # liveness (/health) y readiness (/health/ready)
│   │   └── service_requests.py  # endpoints /service-requests
│   ├── schemas/
│   ├── domain/
│   │   ├── service_request.py   # estados y transiciones válidas
│   │   ├── events.py        # tipos de evento (service_request.created)
│   │   └── errors.py        # errores de dominio
│   ├── services/
│   │   ├── readiness.py     # chequeos de disponibilidad (Protocol) en paralelo
│   │   ├── service_requests.py  # caso de uso + Protocols (repositorios, outbox, cache)
│   │   ├── outbox_relay.py  # caso de uso del relay + Protocols (publisher, outbox pendiente)
│   │   └── processing.py    # caso de uso del worker + Protocols + IntegrationError
│   ├── repositories/
│   │   ├── request_types.py
│   │   ├── service_requests.py
│   │   ├── outbox.py        # escritura (API) y lectura con SKIP LOCKED (relay)
│   │   └── processing.py    # inbox (ON CONFLICT) y SELECT … FOR UPDATE (worker)
│   ├── db/
│   │   ├── models.py        # RequestType, ServiceRequest, Outbox, Inbox
│   │   ├── session.py       # engine async y sessionmaker
│   │   └── readiness.py     # chequeo de Postgres (SELECT 1)
│   ├── cache/
│   │   ├── redis_cache.py   # cliente de Redis y cache-aside de solicitudes
│   │   └── readiness.py     # chequeo PING
│   ├── messaging/
│   │   ├── topology.py      # exchanges, colas y bindings (incluida la ruta de reintento)
│   │   ├── publisher.py     # mensaje AMQP + publicación con confirms
│   │   ├── connection.py    # primera conexión con backoff (relay y worker)
│   │   ├── consumer.py      # ack / reintento / DLQ de cada mensaje
│   │   ├── readiness.py     # chequeo de conexión AMQP
│   │   └── outbox_relay.py  # proceso del relay (señales)
│   ├── integrations/
│   │   ├── http.py          # JsonHttpClient: timeouts + tenacity + breaker
│   │   ├── circuit_breaker.py
│   │   ├── external.py      # JSONPlaceholder y httpbin
│   │   └── internal.py      # API interna
│   └── worker/
│       ├── __main__.py      # proceso del worker (composición, consumo, señales)
│       └── handlers.py      # un handler por tipo de solicitud + registro
├── mock_internal_api/       # solo desarrollo; no va en la imagen de producción
├── migrations/              # Alembic
├── scripts/
│   └── migrate.sh           # alembic upgrade head (contenedores y CI)
├── tests/
│   ├── unit/                # sin Docker
│   └── integration/         # con testcontainers (@pytest.mark.integration)
├── docs/
└── infra/                   # Azure
```

### Procesos

| Proceso | Comando |
|---|---|
| API | `uv run uvicorn service_requests.main:app` |
| Outbox relay | `uv run python -m service_requests.messaging.outbox_relay` |
| Worker | `uv run python -m service_requests.worker` |

---

## 8. Configuración

Toda la configuración llega por **variables de entorno** a través de `Settings` (pydantic-settings). No hay secretos en el código. `.env.example` lista todas las variables. En Azure, los secretos se leen de Key Vault con Managed Identity.

---

## 9. Despliegue en Azure (día 5)

```mermaid
flowchart LR
    GH[GitHub Actions] -- OIDC --> ACR[Azure Container Registry]
    ACR --> ENV
    subgraph ENV[Container Apps Environment]
        JOB[Job: migrate]
        APIc[api<br/>ingress externo]
        WKc[worker]
        RLc[outbox-relay]
        MQc[rabbitmq<br/>interno]
    end
    APIc --> PGa[(PostgreSQL<br/>Flexible Server)]
    WKc --> PGa
    RLc --> PGa
    APIc --> RDa[(Redis administrado)]
    WKc --> RDa
    RLc --> MQc
    WKc --> MQc
    ENV -. secretos .-> KV[Key Vault]
    ENV -. telemetría .-> AI[Application Insights]
```

- Una sola imagen para `api`, `worker` y `outbox-relay`; cambia el comando.
- El job `migrate` corre `alembic upgrade head` antes de actualizar la API.
- La elección del servicio de Redis administrado se documenta en el README, según el estado vigente de la oferta de Azure.
