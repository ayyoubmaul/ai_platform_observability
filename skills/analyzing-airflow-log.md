# Airflow Log Analysis Skill

Analyze Airflow task and scheduler logs to produce evidence-based RCA.

Steps:

1. Identify run context
   - Capture `dag_id`, `task_id`, `run_id`, `try_number`, execution time, and operator type.

2. Extract the primary failure signal
   - Find the first `Task failed with exception` block and the final exception line.
   - Record the exact error class/message.

3. Locate fault origin
   - Prefer the first stack frame in project code (`/opt/airflow/dags/...` or custom modules).
   - Distinguish app code vs Airflow/framework internals.

4. Classify failure type
   - Code/dependency: `ImportError`, `ModuleNotFoundError`, syntax/runtime bug.
   - Data quality/contract: nulls, schema mismatch, key missing, type mismatch.
   - External system: API timeout, DB connection reset, auth/network issues.
   - Platform/scheduling: queueing delay, worker crash, executor/slot starvation.

5. Detect retry and persistence pattern
   - Compare errors across tries for same run.
   - Same error across retries => non-transient root cause.
   - Different errors across retries => unstable downstream/platform issue.

6. Correlate with surrounding components
   - Check scheduler and worker logs near failure timestamp.
   - Note callback/notification issues separately from task root cause.

7. Produce RCA output
   - Root cause (1-2 sentences).
   - Evidence (exception + key log lines + retry behavior).
   - Immediate fix (single highest-impact action).
   - Prevention (one hardening action: validation, alerting, idempotency, retry policy).

Guardrails:

- Never invent missing logs; state unknowns explicitly.
- If evidence is insufficient, return top 2 hypotheses with confidence level.
