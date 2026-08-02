@echo off
REM Start backend (port 8000) and frontend dev server (port 5173) from repo root.
setlocal
set ROOT=%~dp0..

REM Prefer the Python launcher (py), fall back to python on PATH.
where py >nul 2>nul && (set PY=py) || (set PY=python)

echo Starting backend on http://localhost:8000 ...
start "crdt-backend" cmd /c "cd /d %ROOT%\backend && %PY% -m uvicorn main:app --reload --port 8000"

echo Starting frontend on http://localhost:5173 ...
start "crdt-frontend" cmd /c "cd /d %ROOT%\frontend && npm run dev"

echo Both servers launched in separate windows.
