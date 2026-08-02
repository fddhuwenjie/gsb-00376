#!/usr/bin/env bash
# Run the full test suite (backend pytest + frontend vitest) from the repo root.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "=== Backend tests (pytest) ==="
(cd "$ROOT/backend" && python -m pytest -q)

echo
echo "=== Frontend tests (vitest) ==="
(cd "$ROOT/frontend" && npm test)

echo
echo "All tests passed."
