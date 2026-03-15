# Agentic Platform Observability

Lightweight observability + RCA demo stack:

- Airflow emits task-failure events
- Kafka transports and groups failures
- RCA worker enriches with Airflow logs and runs agentic analysis via Groq

## Project Directory

```
agentic_platform_observability/
├── .env
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
│
├── airflow/
│   ├── dags/
│   │   ├── extraction_fail.py
│   │   └── failing_dag.py
│   │
│   ├── logs/
│   └── plugins/
│       └── fail_callback.py
│
├── rca_engine/
│   ├── aggregator.py
│   ├── worker.py
│   └── engine/
│       ├── agent_runner.py
│       ├── model_router.py
│       ├── playbook_executor.py
│       └── tool_executor.py
│
├── agents/
│   ├── data-agent.md
│   ├── infra-agent.md
│   └── manager.md
│
├── playbooks/
│   └── airflow-rca.md
│
└── skills/
    ├── analyzing-airflow-log.md
    ├── debugging-python-stacktrace.md
    └── debugging-sql.md
```

## Architecture Flow

1. Airflow task fails and `failure_callback` publishes event to `airflow_failures`.
2. `rca_engine/aggregator.py` consumes failures, groups by signature, emits jobs to `rca_jobs`.
3. `rca_engine/worker.py` consumes `rca_jobs`, reads Airflow log evidence, executes playbook/agents, and prints RCA result.

## Prerequisites

- macOS/Linux
- Container runtime with Compose support:
  - `podman compose` **or** `docker compose`
- Network access for Groq API

## Environment Setup

Create/update `.env` at project root:

```env
GROQ_API_KEY=<your_groq_api_key>
```

Optional variables (defaults already handled in code):

```env
AIRFLOW_LOG_BASE_URL=http://airflow-webserver:8080
AIRFLOW_USERNAME=admin
AIRFLOW_PASSWORD=admin
```

## How to Spawn (Run) This Project

From project root (`agentic_platform_observability`):

### 1) Start all services

Using Podman:

```bash
podman compose up -d --build
```

Using Docker:

```bash
docker compose up -d --build
```

### 2) Verify containers are healthy

```bash
podman compose ps
# or: docker compose ps
```

Expected services: `zookeeper`, `kafka`, `postgres`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `aggregator`, `rca_worker`.

### 3) Open Airflow UI

- URL: http://localhost:8080
- Username: `admin`
- Password: `admin`

### 4) Trigger the demo failing DAG

- DAG ID: `test_failure_dag`
- Unpause DAG if needed, then trigger a run from UI.

### 5) Watch RCA output

```bash
podman compose logs -f aggregator rca_worker
# or: docker compose logs -f aggregator rca_worker
```

Look for markers from worker logs:

- `RCA RESULT START signature=...`
- `RCA RESULT END signature=...`

## Stop / Reset

### Stop stack

```bash
podman compose down
# or: docker compose down
```

### Full reset (remove volumes)

```bash
podman compose down -v
# or: docker compose down -v
```

## Troubleshooting

- `KafkaTimeoutError` in callback:
  - Ensure `kafka` is up and healthy, then restart Airflow scheduler/webserver.
- No RCA output:
  - Confirm `aggregator` and `rca_worker` are running.
  - Check `GROQ_API_KEY` is valid.
  - Verify DAG actually failed and callback emitted event.
- Missing log evidence:
  - Ensure `airflow/logs` volume is mounted (already configured in `docker-compose.yml`).

## Notes

- Current demo DAG intentionally fails with: `ImportError: core_utils not found`.
- Skills in `skills/` are dynamically injected into prompts when relevant to the context.
