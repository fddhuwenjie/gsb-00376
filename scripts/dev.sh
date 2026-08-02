#!/usr/bin/env bash
# Start backend (port 8000) and frontend dev server (port 5173) from repo root.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

(cd "$ROOT/backend" && python -m uvicorn main:app --reload --port 8000) &
BACK_PID=$!
(cd "$ROOT/frontend" && npm run dev) &
FRONT_PID=$!

trap 'kill $BACK_PID $FRONT_PID 2>/dev/null || true' EXIT
echo "Backend pid $BACK_PID (:8000), frontend pid $FRONT_PID (:5173). Ctrl-C to stop."
wait
