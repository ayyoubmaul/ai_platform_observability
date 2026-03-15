# Python Stacktrace Debug Skill

Use this when logs contain `Traceback (most recent call last)` or Python exceptions.

Steps:

1. Find the final exception line
   - Read the last error line first (for example: `ImportError`, `KeyError`, `TypeError`, `ConnectionError`).

2. Locate the first app-code frame
   - In the traceback frames, find the first path that belongs to project code (not site-packages).
   - Capture file, function, and line as the likely fault location.

3. Classify failure type
   - Dependency/import: missing module, wrong package, bad PYTHONPATH.
   - Data/contract: missing key, null value, wrong schema/type.
   - Logic: divide by zero, index error, bad assumptions in branching.
   - External I/O: HTTP timeout, DB/network/auth failure.

4. Check retry behavior
   - If same exception repeats across retries, mark as non-transient.
   - If error changes across attempts, mark as unstable/downstream issue.

5. Extract evidence for RCA output
   - Exception class and message.
   - Most relevant app-code frame(s).
   - Run id, task id, try number, and log excerpt.

6. Suggest focused remediation
   - Import/dependency: add package to runtime image/requirements and verify import in container.
   - Data contract: validate inputs early and fail with explicit schema checks.
   - Logic bug: add guard clauses and unit tests for edge cases.
   - External I/O: add timeout tuning, retry/backoff, and idempotency protection.

Output format:

- Root cause (1-2 sentences)
- Evidence (bullet list from logs)
- Immediate fix (short actionable step)
- Prevention (1 hardening action)
