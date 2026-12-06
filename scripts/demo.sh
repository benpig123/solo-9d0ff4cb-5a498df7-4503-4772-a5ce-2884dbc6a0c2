#!/usr/bin/env bash
# Convenience wrapper: run the stdlib demo against a base URL.
# Usage: scripts/demo.sh [--base-url http://127.0.0.1:8000] [--big-mb 256] ...
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON="${PYTHON:-python3}"
exec "$PYTHON" "$SCRIPT_DIR/demo.py" "$@"
