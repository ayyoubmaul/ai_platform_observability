from kafka import KafkaProducer
from kafka.errors import KafkaTimeoutError
import json
import logging

logger = logging.getLogger(__name__)


def build_producer():
    return KafkaProducer(
        bootstrap_servers="kafka:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        retries=5,
        request_timeout_ms=60000,
        max_block_ms=60000,
    )


def failure_callback(context):

    ti = context["task_instance"]

    event = {
        "dag_id": ti.dag_id,
        "task_id": ti.task_id,
        "run_id": ti.run_id,
        "try_number": ti.try_number,
        "execution_date": str(ti.execution_date),
        "log_url": ti.log_url,
        "exception": (
            str(context.get("exception")) if context.get("exception") else None
        ),
    }

    logger.info("Failure event payload: %s", event)

    producer = build_producer()

    try:
        future = producer.send("airflow_failures", event)
        future.get(timeout=30)
    except KafkaTimeoutError:
        logger.exception("Kafka timeout while publishing failure callback event")
    except Exception:
        logger.exception("Unexpected error while publishing failure callback event")
    finally:
        producer.flush()
        producer.close()
