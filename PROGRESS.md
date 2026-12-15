# Progreso de la serie

| Día | Tema | Estado | Integración | Publicación | Resumen |
|-----|------|--------|-------------|-------------|---------|
| 01 | Arquitectura, repositorio y ambiente | ✅ | 2026-12-09 | 2026-12-09 | README con diagrama, Python 3.14 con uv, ruff/mypy/pytest, Docker Compose (Postgres, Redis, RabbitMQ) y /health + /health/ready con chequeos TCP en paralelo |
| 02 | PostgreSQL, Alembic y endpoints | ✅ | 2026-12-10 | | SQLAlchemy 2.1 async + Alembic (tablas, índices y semilla reversibles), POST/GET/listado de /service-requests en capas con Protocols, sesión por request con commit/rollback, errores Problem Details (RFC 9457), /health/ready con SELECT 1 y pruebas de integración con testcontainers |
| 03 | Cache con Redis y eventos a RabbitMQ (Outbox) | ✅ | 2026-12-10 | | Cache-aside con Redis en GET /service-requests/{id} (X-Cache HIT/MISS/BYPASS, degrada a Postgres si Redis cae), Transactional Outbox con relay aparte (FOR UPDATE SKIP LOCKED, publisher confirms y reconexión a RabbitMQ 4), logs JSON con structlog y X-Request-ID de punta a punta, /health/ready con PING y conexión AMQP reales |
| 04 | Worker, APIs externas/internas e idempotencia | ✅ | 2026-12-14 | | Worker con aio-pika (prefetch, ack manual, apagado limpio) que pasa cada solicitud a PROCESSING y luego a COMPLETED/FAILED e invalida el cache; httpx con timeouts, reintentos con tenacity y circuit breaker propio contra JSONPlaceholder, httpbin y una API interna simulada; cola de reintento con TTL y x-retry-count hasta la DLQ; tabla inbox (migración 0004) para procesar cada mensaje una sola vez; worker, outbox relay y mock en Docker Compose |
| 05 | Producción: Docker, CI/CD y Azure | ⏳ | | | |
