"""Modelos de SQLAlchemy: son las entidades persistidas (no se duplican en `domain/`).

Cualquier cambio aquí necesita una migración nueva de Alembic.
"""

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    DateTime,
    Enum,
    ForeignKey,
    Index,
    MetaData,
    String,
    Text,
    func,
    text,
    true,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from service_requests.domain.service_request import ServiceRequestStatus

# Convención de nombres: índices y constraints con nombres predecibles, iguales
# en los modelos y en las migraciones (Alembic los puede comparar y borrar).
NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)
    # Toda columna `datetime` se guarda como TIMESTAMPTZ (con zona horaria).
    type_annotation_map = {datetime: DateTime(timezone=True)}


class RequestType(Base):
    """Catálogo de tipos de solicitud (p. ej. DOCUMENT_PROCESSING)."""

    __tablename__ = "request_types"

    code: Mapped[str] = mapped_column(String(50), primary_key=True)
    name: Mapped[str] = mapped_column(String(100))
    description: Mapped[str | None] = mapped_column(Text)
    is_active: Mapped[bool] = mapped_column(server_default=true())


class ServiceRequest(Base):
    """Solicitud de servicio: el agregado principal del dominio."""

    __tablename__ = "service_requests"
    __table_args__ = (
        # Postgres no indexa las llaves foráneas automáticamente.
        Index("ix_service_requests_type_code", "type_code"),
        # Listado filtrado por estado y ordenado por fecha.
        Index("ix_service_requests_status_created_at", "status", "created_at"),
        # Listado sin filtro, ordenado por fecha.
        Index("ix_service_requests_created_at", "created_at"),
    )
    # eager_defaults: tras el INSERT/UPDATE trae created_at/updated_at con
    # RETURNING. Sin esto, leerlos dispararía una carga perezosa, que en async
    # falla con MissingGreenlet.
    __mapper_args__ = {"eager_defaults": True}

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    type_code: Mapped[str] = mapped_column(
        String(50), ForeignKey("request_types.code", ondelete="RESTRICT")
    )
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    # VARCHAR + CHECK (native_enum=False): sin tipo ENUM nativo que mantener.
    # `name` es obligatorio: la convención "ck" lo usa para nombrar el CHECK.
    status: Mapped[ServiceRequestStatus] = mapped_column(
        Enum(
            ServiceRequestStatus,
            name="service_request_status",
            native_enum=False,
            create_constraint=True,
            length=20,
        ),
        default=ServiceRequestStatus.PENDING,
        server_default=ServiceRequestStatus.PENDING.value,
    )
    result: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    # onupdate lo aplica el ORM; un UPDATE por SQL directo no lo actualiza.
    updated_at: Mapped[datetime] = mapped_column(
        server_default=func.now(), onupdate=func.now()
    )


class Outbox(Base):
    """Eventos pendientes de publicar en RabbitMQ (patrón Transactional Outbox).

    La API escribe el evento en la misma transacción que la solicitud; el outbox
    relay (proceso aparte) lo publica y llena `published_at`.
    """

    __tablename__ = "outbox"
    __table_args__ = (
        # Índice parcial: el relay solo busca los eventos sin publicar.
        Index(
            "ix_outbox_unpublished",
            "created_at",
            postgresql_where=text("published_at IS NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    aggregate_id: Mapped[uuid.UUID]
    event_type: Mapped[str] = mapped_column(String(100))
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    published_at: Mapped[datetime | None]
    # X-Request-ID de la petición que originó el evento (viaja como correlation_id).
    request_id: Mapped[str | None] = mapped_column(String(64))


class Inbox(Base):
    """Mensajes ya procesados con resultado final (patrón Idempotent Consumer).

    El worker inserta el `message_id` en la misma transacción que el resultado
    (`COMPLETED` o `FAILED`); un reintento no lo escribe. Si el mensaje llega
    otra vez, lo encuentra aquí y hace ack sin reprocesar.
    """

    __tablename__ = "inbox"

    # message_id de AMQP (hoy, el id del outbox). Texto: el inbox no depende de
    # quién publica el mensaje.
    message_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    processed_at: Mapped[datetime] = mapped_column(server_default=func.now())
