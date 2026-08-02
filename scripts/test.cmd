@echo off
REM Run the full test suite (backend pytest + frontend vitest) from the repo root.
setlocal
set ROOT=%~dp0..

REM Prefer the Python launcher (py), fall back to python on PATH.
where py >nul 2>nul && (set PY=py) || (set PY=python)

echo === Backend tests (pytest) ===
pushd "%ROOT%\backend"
%PY% -m pytest -q
set BACK=%ERRORLEVEL%
popd

echo.
echo === Frontend tests (vitest) ===
pushd "%ROOT%\frontend"
call npm test
set FRONT=%ERRORLEVEL%
popd

echo.
if %BACK% NEQ 0 ( echo Backend tests FAILED & exit /b %BACK% )
if %FRONT% NEQ 0 ( echo Frontend tests FAILED & exit /b %FRONT% )
echo All tests passed.
