#!/usr/bin/env bash
# Run the API locally from a checkout (Docker Compose is the primary path).
# Creates .venv and installs requirements when absent.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

PYTHON="${PYTHON:-python3}"
if [ ! -x .venv/bin/uvicorn ]; then
  "$PYTHON" -m venv .venv
  .venv/bin/python -m pip install --upgrade pip
  .venv/bin/pip install -r requirements.txt
fi

export STORE_DIR="${STORE_DIR:-$PWD/data/store}"
export CHUNK_SIZE="${CHUNK_SIZE:-1048576}"
export HOST="${HOST:-127.0.0.1}"
export PORT="${PORT:-8000}"

echo "Starting GSB object store on http://${HOST}:${PORT} (STORE_DIR=${STORE_DIR})"
exec .venv/bin/uvicorn app.main:app --host "$HOST" --port "$PORT"
