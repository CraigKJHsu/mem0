#!/usr/bin/env bash
set -euo pipefail

cd /Users/kj/my_agent_team/mem0/server

if [[ -f .env ]]; then
  set -a
  # shellcheck disable=SC1091
  . ./.env
  set +a
fi

export PYTHONDONTWRITEBYTECODE=1
export PYTHONUNBUFFERED=1
export PYTHONPATH=/Users/kj/my_agent_team/mem0/server

exec /Users/kj/my_agent_team/mem0/server/.venv/bin/uvicorn main:app --host 127.0.0.1 --port 8888
