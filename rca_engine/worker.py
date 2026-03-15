from kafka import KafkaConsumer
import json
from engine.playbook_executor import run_playbook
import time
import os
from urllib.parse import urlparse, urlunparse
from pathlib import Path

import requests


MAX_LOG_CHARS = 1800
LOG_ROOTS = [Path("/opt/airflow/logs"), Path("/app/airflow_logs")]


def compress_log_text(log_text):
    if not log_text:
        return ""

    lines = log_text.splitlines()
    signal_keywords = (
        "traceback",
        "error",
        "exception",
        "failed",
        "importerror",
        "timeout",
    )

    signal_lines = []
    for line in lines:
        lowered = line.lower()
        if any(keyword in lowered for keyword in signal_keywords):
            signal_lines.append(line)

    selected = signal_lines[-30:]
    if len(selected) < 10:
        selected.extend(lines[-40:])

    return "\n".join(selected)[:MAX_LOG_CHARS]


def safe_json_deserializer(message_bytes):
    if not message_bytes:
        return None

    try:
        payload = message_bytes.decode("utf-8").strip()
        if not payload:
            return None
        return json.loads(payload)
    except Exception as exc:
        print(f"Skipping non-JSON message from topic rca_jobs: {exc}")
        return None


def build_internal_log_url(original_url):
    if not original_url:
        return None

    parsed = urlparse(original_url)
    if not parsed.scheme:
        return original_url

    base_url = os.getenv("AIRFLOW_LOG_BASE_URL", "http://airflow-webserver:8080")
    base_parsed = urlparse(base_url)

    return urlunparse(
        (
            base_parsed.scheme,
            base_parsed.netloc,
            parsed.path,
            parsed.params,
            parsed.query,
            parsed.fragment,
        )
    )


def fetch_log_text(log_url):
    internal_url = build_internal_log_url(log_url)
    if not internal_url:
        return None, "missing log_url"

    username = os.getenv("AIRFLOW_USERNAME", "admin")
    password = os.getenv("AIRFLOW_PASSWORD", "admin")

    try:
        response = requests.get(internal_url, auth=(username, password), timeout=20)
        response.raise_for_status()
        return response.text, None
    except Exception as exc:
        return None, str(exc)


def find_latest_log_file(dag_id, task_id):
    if not dag_id:
        return None

    if task_id:
        pattern = f"run_id=*/task_id={task_id}/attempt=*.log"
    else:
        pattern = "run_id=*/task_id=*/attempt=*.log"

    candidates = []
    for root in LOG_ROOTS:
        dag_root = root / f"dag_id={dag_id}"
        if dag_root.exists():
            candidates.extend(
                [file for file in dag_root.glob(pattern) if file.is_file()]
            )

    if not candidates:
        return None

    candidates.sort(key=lambda file: file.stat().st_mtime, reverse=True)
    return candidates[0]


def read_task_log_file(event_item):
    dag_id = event_item.get("dag_id")
    run_id = event_item.get("run_id")
    task_id = event_item.get("task_id")
    try_number = event_item.get("try_number") or 1

    if not dag_id or not task_id:
        return None, "missing dag_id/task_id for file log lookup"

    log_file = None
    if run_id:
        for root in LOG_ROOTS:
            candidate = (
                root
                / f"dag_id={dag_id}/run_id={run_id}/task_id={task_id}/attempt={try_number}.log"
            )
            if candidate.exists():
                log_file = candidate
                break

    if not log_file:
        log_file = find_latest_log_file(dag_id, task_id)

    if not log_file or not log_file.exists():
        fallback = find_latest_log_file(dag_id, task_id)
        if fallback and fallback.exists():
            log_file = fallback
        else:
            return None, f"log file not found under dag_id={dag_id}, task_id={task_id}"

    try:
        return log_file.read_text(), None
    except Exception as exc:
        return None, str(exc)


def enrich_with_logs(event):
    enriched_event = dict(event)

    candidates = []
    sample_event = event.get("sample_event")
    if isinstance(sample_event, dict):
        candidates.append(sample_event)

    events = event.get("events")
    if isinstance(events, list):
        for item in events[:2]:
            if isinstance(item, dict):
                candidates.append(item)

    seen = set()
    log_evidence = []

    for item in candidates:
        log_url = item.get("log_url")
        if not log_url or log_url in seen:
            continue

        seen.add(log_url)
        log_text, error = read_task_log_file(item)
        if not log_text:
            log_text, error = fetch_log_text(log_url)

        payload = {
            "execution_date": item.get("execution_date"),
            "log_url": log_url,
        }

        if error:
            payload["fetch_error"] = error
        else:
            payload["log_excerpt"] = compress_log_text(log_text)

        log_evidence.append(payload)

    enriched_event["log_evidence"] = log_evidence
    return enriched_event


while True:
    try:
        consumer = KafkaConsumer(
            "rca_jobs",
            bootstrap_servers="kafka:9092",
            value_deserializer=safe_json_deserializer,
            auto_offset_reset="earliest",
            group_id="rca_worker_group",
            enable_auto_commit=True,
        )
        print("Connected to Kafka, starting worker consumer...")
        print("Waiting for messages on 'rca_jobs' topic...")
        break
    except Exception:
        print("Kafka not ready, retrying...")
        time.sleep(5)

for msg in consumer:

    event = msg.value

    if not isinstance(event, dict):
        continue

    if "signature" not in event:
        print(f"Skipping invalid job without signature: {event}")
        continue

    try:
        enriched_event = enrich_with_logs(event)
        result = run_playbook(playbook="airflow-rca", context=enriched_event)
        print(f"RCA RESULT START signature={event['signature']}")
        print(result)
        print(f"RCA RESULT END signature={event['signature']}")
    except Exception as exc:
        print(f"RCA execution failed for signature={event['signature']}: {exc}")
