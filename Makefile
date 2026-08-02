# Unified entry points — run everything from the repository root.
#
#   make install   install backend + frontend dependencies
#   make test      run backend (pytest) and frontend (vitest) test suites
#   make build     build the frontend production bundle
#   make backend   start the FastAPI + WebSocket server (port 8000)
#   make frontend  start the Vite dev server (port 5173)
#
# On Windows without `make`, use the scripts/*.cmd equivalents.

PYTHON ?= python
NPM ?= npm

.PHONY: install install-backend install-frontend test test-backend test-frontend build backend frontend

install: install-backend install-frontend

install-backend:
	$(PYTHON) -m pip install -r requirements.txt

install-frontend:
	cd frontend && $(NPM) install

test: test-backend test-frontend

test-backend:
	cd backend && $(PYTHON) -m pytest -q

test-frontend:
	cd frontend && $(NPM) test

build:
	cd frontend && $(NPM) run build

backend:
	cd backend && $(PYTHON) -m uvicorn main:app --reload --port 8000

frontend:
	cd frontend && $(NPM) run dev
