from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import time
import json
import logging
import random
from fail_callback import failure_callback

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Simulated complex data pipeline: API -> Validate -> Transform -> Load
# ---------------------------------------------------------------------------


def extract_from_api(**context):
    """Simulate fetching paginated data from a flaky external REST API."""
    logger.info("Starting API extraction from https://api.partner.io/v2/transactions")

    all_records = []
    for page in range(1, 6):
        logger.info(f"Fetching page {page}/5 ...")
        time.sleep(0.3)

        if page == 4:
            # Simulate intermittent API timeout on page 4
            logger.warning("API response slow — retrying page 4 (attempt 1/3)")
            time.sleep(0.5)
            logger.warning("API response slow — retrying page 4 (attempt 2/3)")
            time.sleep(0.5)
            logger.error(
                "HTTP 504 Gateway Timeout after 30 s on GET /v2/transactions?page=4"
            )
            raise ConnectionError(
                "HTTPSConnectionPool(host='api.partner.io', port=443): "
                "Read timed out. (read timeout=30) — page 4 of 5 during incremental extraction. "
                "Previous 3 pages (750 records) fetched successfully but transaction is NOT atomic."
            )

        batch = [
            {
                "txn_id": f"TXN-{page*100+i}",
                "amount": round(random.uniform(10, 5000), 2),
                "currency": random.choice(["IDR", "USD", "SGD"]),
                "status": random.choice(["settled", "pending", "failed"]),
                "created_at": f"2026-03-0{page}T{10+i}:00:00Z",
            }
            for i in range(250)
        ]
        all_records.extend(batch)
        logger.info(
            f"Page {page}: fetched {len(batch)} records (total so far: {len(all_records)})"
        )

    context["ti"].xcom_push(key="raw_records", value=all_records)
    logger.info(f"Extraction complete — {len(all_records)} records pushed to XCom")


def validate_data_quality(**context):
    """Run data-quality checks: schema, nulls, duplicates, anomaly detection."""
    records = context["ti"].xcom_pull(task_ids="extract_api_data", key="raw_records")
    logger.info(f"Starting DQ checks on {len(records)} records")

    required_fields = {"txn_id", "amount", "currency", "status", "created_at"}
    null_count = 0
    schema_errors = []
    duplicate_ids = set()
    seen_ids = set()
    anomaly_amounts = []

    for idx, rec in enumerate(records):
        missing = required_fields - set(rec.keys())
        if missing:
            schema_errors.append(f"Row {idx}: missing {missing}")

        if rec.get("amount") is None:
            null_count += 1
        elif rec["amount"] > 4500:
            anomaly_amounts.append(rec["txn_id"])

        tid = rec.get("txn_id")
        if tid in seen_ids:
            duplicate_ids.add(tid)
        seen_ids.add(tid)

    report = {
        "total_records": len(records),
        "schema_errors": len(schema_errors),
        "null_amounts": null_count,
        "duplicates": len(duplicate_ids),
        "amount_anomalies": len(anomaly_amounts),
    }
    logger.info(f"DQ report: {json.dumps(report, indent=2)}")

    # Fail if anomaly rate is too high
    anomaly_rate = len(anomaly_amounts) / len(records) if records else 0
    if anomaly_rate > 0.05:
        logger.error(f"Anomaly rate {anomaly_rate:.2%} exceeds 5 % threshold")
        logger.error(f"Sample anomalous txn_ids: {anomaly_amounts[:10]}")
        raise ValueError(
            f"Data quality gate FAILED — {len(anomaly_amounts)} amount anomalies "
            f"({anomaly_rate:.2%}) exceed the 5 % threshold. "
            f"Possible upstream pricing bug or fraud pattern. "
            f"DQ report: {json.dumps(report)}"
        )

    context["ti"].xcom_push(key="validated_records", value=records)
    logger.info("All DQ checks passed")


def transform_and_enrich(**context):
    """Currency conversion, deduplication, and business-logic enrichment."""
    records = context["ti"].xcom_pull(
        task_ids="validate_quality", key="validated_records"
    )
    logger.info(f"Transforming {len(records)} records")

    fx_rates = {"IDR": 1.0, "USD": 15850.0, "SGD": 11700.0}  # to IDR

    transformed = []
    for rec in records:
        rate = fx_rates.get(rec["currency"])
        if rate is None:
            raise KeyError(
                f"Unknown currency '{rec['currency']}' in txn {rec['txn_id']}. "
                f"fx_rates mapping only has: {list(fx_rates.keys())}. "
                f"Likely a new partner currency that was not added to the config."
            )

        rec["amount_idr"] = round(rec["amount"] * rate, 2)
        rec["fee_idr"] = round(rec["amount_idr"] * 0.029, 2)
        rec["net_idr"] = rec["amount_idr"] - rec["fee_idr"]

        # Simulate a division-by-zero in aggregation logic
        if rec["status"] == "pending":
            settled_count = sum(1 for r in transformed if r["status"] == "settled")
            pending_count = sum(1 for r in transformed if r["status"] == "pending")
            # Bug: ratio computation can divide by zero when no settled txns yet
            rec["pending_to_settled_ratio"] = pending_count / settled_count

        transformed.append(rec)

    context["ti"].xcom_push(key="enriched_records", value=transformed)
    logger.info(f"Transformation complete — {len(transformed)} enriched records")


def load_to_warehouse(**context):
    """Simulate loading data into a data warehouse (e.g., BigQuery / MaxCompute)."""
    records = context["ti"].xcom_pull(
        task_ids="transform_enrich", key="enriched_records"
    )
    logger.info(
        f"Loading {len(records)} records to warehouse table `dwh.fact_transactions`"
    )

    # Simulate batch insert
    batch_size = 500
    for i in range(0, len(records), batch_size):
        batch = records[i : i + batch_size]
        logger.info(f"Inserting batch {i // batch_size + 1} ({len(batch)} rows) ...")
        time.sleep(0.2)

        # Simulate a DB connection drop mid-load
        if i >= 500:
            logger.error("Lost connection to warehouse: connection reset by peer")
            raise ConnectionError(
                "psycopg2.OperationalError: could not send data to server: "
                "Connection reset by peer\n"
                "DETAIL: 500 rows committed, 750 rows pending — "
                "partial load may cause duplicates on retry. "
                "Table `dwh.fact_transactions` has no idempotency key."
            )

    logger.info("All records loaded successfully")


default_args = {
    "owner": "data-platform",
    "retries": 1,
    "retry_delay": timedelta(seconds=5),
    "on_failure_callback": failure_callback,
}


with DAG(
    dag_id="ai_failure_demo",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    dagrun_timeout=timedelta(minutes=5),
    tags=["demo", "ai-rca"],
    description="Complex data pipeline that simulates realistic failures for AI root-cause analysis",
) as dag:

    extract = PythonOperator(
        task_id="extract_api_data",
        python_callable=extract_from_api,
    )

    validate = PythonOperator(
        task_id="validate_quality",
        python_callable=validate_data_quality,
    )

    transform = PythonOperator(
        task_id="transform_enrich",
        python_callable=transform_and_enrich,
    )

    load = PythonOperator(
        task_id="load_warehouse",
        python_callable=load_to_warehouse,
    )

    extract >> validate >> transform >> load
