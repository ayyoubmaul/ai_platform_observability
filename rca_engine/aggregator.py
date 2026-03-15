import json
import hashlib
import time
from collections import defaultdict

from kafka import KafkaConsumer, KafkaProducer


def safe_json_deserializer(message_bytes):
    if not message_bytes:
        return None

    try:
        payload = message_bytes.decode("utf-8").strip()
        if not payload:
            return None
        return json.loads(payload)
    except Exception as exc:
        print(f"Skipping non-JSON message from topic airflow_failures: {exc}")
        return None


while True:
    try:
        consumer = KafkaConsumer(
            "airflow_failures",
            bootstrap_servers="kafka:9092",
            value_deserializer=safe_json_deserializer,
            auto_offset_reset="earliest",
            group_id="rca_aggregator_group",
            enable_auto_commit=True,
        )

        producer = KafkaProducer(
            bootstrap_servers="kafka:9092",
            value_serializer=lambda v: json.dumps(v).encode(),
        )

        print("Connected to Kafka, starting consumer...")
        print("Waiting for messages on 'airflow_failures' topic...")
        break
    except Exception:
        print("Kafka not ready, retrying...")
        time.sleep(5)

# buffer of grouped failures
buffer = defaultdict(list)

# track first event timestamp
first_seen = {}

WINDOW_SECONDS = 30


def generate_signature(event):
    """
    Simple signature generation.
    Later we can upgrade to log fingerprinting.
    """

    key = f"{event['dag_id']}::{event['task_id']}"

    return hashlib.md5(key.encode()).hexdigest()


def flush_signature(sig):

    events = buffer[sig]

    if not events:
        return

    job = {
        "signature": sig,
        "event_count": len(events),
        "sample_event": events[0],
        "events": events[:10],  # limit payload
    }

    future = producer.send("rca_jobs", job)
    future.get(timeout=30)

    print(f"RCA JOB EMITTED → signature={sig} count={len(events)}")

    buffer[sig] = []
    first_seen.pop(sig, None)


print("Aggregator started...")

while True:
    polled = consumer.poll(timeout_ms=1000, max_records=100)

    for _, messages in polled.items():
        for message in messages:

            event = message.value

            if not isinstance(event, dict):
                continue

            if "dag_id" not in event or "task_id" not in event:
                print(f"Skipping invalid event without dag_id/task_id: {event}")
                continue

            sig = generate_signature(event)

            print(
                "EVENT CONSUMED"
                f" dag_id={event.get('dag_id')}"
                f" task_id={event.get('task_id')}"
                f" run_id={event.get('run_id')}"
                f" try_number={event.get('try_number')}"
                f" signature={sig}"
            )

            buffer[sig].append(event)

            if sig not in first_seen:
                first_seen[sig] = time.time()
                print(
                    f"WINDOW STARTED signature={sig} " f"first_seen={first_seen[sig]}"
                )

            print(f"BUFFERED signature={sig} count={len(buffer[sig])}")

    now = time.time()
    expired_signatures = [
        sig
        for sig, started_at in first_seen.items()
        if now - started_at >= WINDOW_SECONDS and buffer.get(sig)
    ]

    for sig in expired_signatures:
        flush_signature(sig)
