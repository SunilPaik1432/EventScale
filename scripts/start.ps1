param([ValidateSet("baseline","optimized")][string]$Mode="optimized")
Set-Location (Split-Path $PSScriptRoot -Parent)
if (!(Test-Path ".venv\Scripts\python.exe")) { python -m venv .venv }
$python = ".venv\Scripts\python.exe"
& $python -m pip install -r requirements-dev.txt
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
$env:BOOKING_MODE=$Mode
if (!$env:JWT_SECRET) { $env:JWT_SECRET="local-development-only-change-this-secret" }
if (!$env:EMAIL_WORKER) { $env:EMAIL_WORKER="0" }
& $python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
