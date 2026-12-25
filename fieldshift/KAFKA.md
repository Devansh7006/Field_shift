# Fieldshift audit logging

Use Docker Desktop and Python 3.12 on Windows. From the repository root in PowerShell, install once.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt -r requirements-kafka.txt
```

Start the backend with the following command. Stop any previous backend or manual audit consumer first.

```powershell
& .\start-kafka.ps1
```

The script reuses the existing standalone fieldshift-kafka container if present. Otherwise it starts Compose. Use only one broker on loopback port 9092. On Linux with the same dependencies installed, run the following.

```bash
docker compose -f compose.kafka.yaml up -d --wait
FIELDSHIFT_KAFKA=1 python -m uvicorn phase2_backend.monitor_app:app --host 127.0.0.1 --port 8000 --workers 1
```

Open http://127.0.0.1:8000 and trigger a workflow. FastAPI starts the publisher and one fieldshift-audit consumer. It creates fieldshift.workflow.completed.v1 automatically with three partitions and one replica if absent. No additional terminals are required. To follow the files in a second PowerShell window, run:

```powershell
Get-Content .\logs\workflow.log -Wait
```

- workflow.log records saved run IDs, trigger, start time, duration and individual node statuses and timings. Agent 1 appears as five fetchers. Agent 3 includes agent3_rotate and agent4_ollama.
- errors.log records degraded or failed nodes, failed runs, invalid records and backend worker errors. Exceptions before a run is saved are logged locally by type. No Kafka event exists for an unsaved run.
- kafka.log records subscriptions and successful publication counts.

Logs rotate on the first write after UTC midnight with up to 30 archived files per log. Set FIELDSHIFT_LOG_DIR to change the directory. Log timestamps indicate processing time. Agent details come from the saved snapshot after the workflow ends. The Kafka key and payload contain the farmer ID. Keep the broker private.

## Recovery and replay

Use one backend worker with file-backed SQLite. First startup skips historical rows. Every three seconds the publisher checks for new completed, completed_with_errors and failed rows. It advances the .kafka-offset file alongside the database only after delivery. Keep that file with its database. On failure it retries. The consumer writes before committing offsets. Malformed records are logged by partition and offset and skipped. A crash may repeat entries. Use run ID to identify repeated runs.

For a deliberate replay of the bundled database while the backend runs, execute `.\.venv\Scripts\python.exe -m phase2_backend.kafka_lab produce`. This republishes historical runs, including any already processed. Avoid concurrent manual writers during rotation. The replay command uses data/db/fieldshift.db regardless of DATABASE_URL.

Use Ctrl+C to stop FastAPI. Stop the broker with `docker stop fieldshift-kafka` for standalone or `docker compose -f compose.kafka.yaml stop` for Compose. The single broker has no redundant storage. Removing or replacing the container can lose retained events and group offsets. The files in logs remain on the host. Starting FastAPI without FIELDSHIFT_KAFKA=1 disables this integration.
