# SQL Debugging Skill

Use this skill when logs include SQL errors, failed ETL loads, or query timeouts.

Steps:

1. Capture execution context
   - Record system and job metadata: engine (Postgres/MySQL/BigQuery/etc.), task/job id, run time, database/schema/table.

2. Extract exact SQL error
   - Save full error text, SQLSTATE/code (if present), and failing statement fragment.
   - Identify failure phase: parse, planning, execution, commit, or load.

3. Identify failing query and object
   - Isolate the specific query or batch step that failed.
   - Note referenced objects (tables, columns, partitions, temp tables, functions).

4. Classify root-cause category
   - Syntax/compatibility: invalid SQL, dialect mismatch, unsupported function.
   - Schema/contract: missing table/column, type mismatch, nullability constraint.
   - Data integrity: duplicate keys, FK violations, bad casts, malformed data.
   - Performance/resource: timeout, OOM, lock wait/deadlock, skewed join.
   - Permissions/connectivity: auth failure, revoked grants, network reset.

5. Validate with evidence
   - Quote the exact error line and relevant SQL snippet.
   - Add one supporting signal (row counts, execution duration, lock/timeout detail, retry behavior).

6. Recommend immediate fix
   - Syntax: correct statement and verify against target dialect.
   - Schema: align query with current schema or migration state.
   - Data quality: add pre-validation and quarantine invalid rows.
   - Performance: limit scan scope, optimize join/filter, add/adjust index/partitioning.
   - Access: fix credentials/roles and test with least required privilege.

7. Add prevention action
   - Add SQL lint/check in CI, schema contract tests, idempotent load keys, and query guardrails (timeouts/retries/backoff).

Output format:

- Root cause (1-2 sentences)
- Evidence (error + query/object references)
- Immediate fix (single clear next action)
- Prevention (one durable hardening action)

Guardrails:

- Never invent SQL text or schema details that are not in logs/context.
- If the failing query is missing, return top hypotheses with confidence and required next logs.
