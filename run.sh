#!/usr/bin/env bash
# Runs a Python script with dependencies installed: ./run.sh produce_messages.py
# Uses uv if available (recommended), otherwise falls back to venv + requirements.txt.
set -euo pipefail
cd "$(dirname "$0")"

if command -v uv >/dev/null 2>&1; then
  exec uv run --quiet "$@"
fi

if [ -f .venv/Scripts/python.exe ]; then
  PYTHON=".venv/Scripts/python.exe"
elif [ -f venv/Scripts/python.exe ]; then
  PYTHON="venv/Scripts/python.exe"
else
  echo "Python virtual environment not found."
  exit 1
fi

"$PYTHON" -m pip install -q -r requirements.txt
exec "$PYTHON" "$@"
