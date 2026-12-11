#!/usr/bin/env bash
# Aplica las migraciones pendientes. Pensado para contenedores y CI;
# en local usa: uv run alembic upgrade head
set -euo pipefail
cd "$(dirname "$0")/.."
exec alembic upgrade head
