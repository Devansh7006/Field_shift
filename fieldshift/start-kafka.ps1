# Run from a checkout with Python dependencies installed and Docker Desktop running.
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
$python = if (Test-Path ".venv\Scripts\python.exe") { ".venv\Scripts\python.exe" } else { "python" }
$containers = docker ps -a --format '{{.Names}}'
if ($LASTEXITCODE -ne 0) { throw "Start Docker Desktop first." }
if ($containers -contains "fieldshift-kafka") {
    docker start fieldshift-kafka
} else {
    docker compose -f compose.kafka.yaml up -d --wait
}
if ($LASTEXITCODE -ne 0) { throw "Kafka startup failed. Check port 9092." }
$env:FIELDSHIFT_KAFKA = "1"
& $python -m uvicorn phase2_backend.monitor_app:app --host 127.0.0.1 --port 8000 --workers 1
