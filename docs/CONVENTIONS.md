# CONVENTIONS — Wikipedia Activity Lakehouse

## 1. General

- English for code, comments, commit messages, docs inside the repo.
- Small modules with a single responsibility; pure functions for logic, thin I/O wrappers.
- No dead code, no commented-out code, no TODO without an issue/ADR reference.

## 2. Python

- Python 3.11. Type hints on all public functions. `from __future__ import annotations` allowed.
- `ruff` for lint + format (line length 100). Config in root `pyproject.toml`.
- Naming: `snake_case` functions/variables, `PascalCase` classes, `UPPER_SNAKE` constants.
- Each service has `config.py` that reads env vars once into a frozen dataclass and validates them
  (fail fast with a clear message).
- Exceptions: catch narrowly; never swallow silently; log with context and re-raise or route to DLQ.
- Dependencies pinned with `==` in each `requirements.txt`.

## 3. Spark

- Transformations live in `spark/jobs/lib/transform.py` as functions `DataFrame -> DataFrame`,
  reused by streaming and batch jobs.
- Explicit schemas (`spark/jobs/lib/schemas.py`); never rely on schema inference for JSON.
- No `collect()` / `toPandas()` on large data. No Python UDFs where a built-in function exists.
- Batch writes: `mode("overwrite")` with dynamic partition overwrite, never plain append.
- Every job logs: job name, parameters, input rows, output rows, duration.

## 4. SQL / dbt

- Lowercase SQL, 4-space indent, trailing commas, CTE style (`with source as (...), renamed as (...) select ...`).
- Model prefixes: `stg_`, `int_`, `dim_`, `fct_`, `agg_`.
- Column naming: `*_id` natural ids, `*_key` surrogate keys, `is_*` booleans, `*_ts` timestamps,
  `*_date` dates, `*_pct` percentages (0–100).
- Every model documented in a `.yml` with column descriptions and tests.
- No hard-coded dates; use `var()` and macros.

## 5. Logging

JSON lines to stdout, one object per line:

```json
{"ts":"2026-12-17T10:00:00Z","level":"INFO","service":"producer","event":"throughput","received":1834,"published":1834,"errors":0}
```

Required keys: `ts`, `level`, `service`, `event`. Add metrics as flat fields.

## 6. Configuration and secrets

- All config via env vars documented in `.env.example` (with comments).
- Never commit `.env`, DuckDB files, data, checkpoints, or `producer_state/`.

## 7. Docker

- One Dockerfile per custom service; multi-stage where it reduces size.
- Non-root user where the base image allows.
- Healthchecks on every long-running service; `depends_on: condition: service_healthy`.
- Memory limits on every service (see `ARCHITECTURE.md` §3).
- Compose profiles: `core`, `orch`, `dash`, `tools`.

## 8. Testing

- `pytest`, tests next to each service in `tests/`.
- Markers: `unit` (default, no external services), `spark` (local SparkSession), `integration` (needs compose).
- CI runs `unit` + `spark` + `dbt build` on fixtures. `integration` runs locally via `make test-integration`.
- Test names describe behaviour: `test_invalid_json_goes_to_dlq`.

## 9. Git

- Conventional commits: `feat:`, `fix:`, `docs:`, `test:`, `chore:`, `refactor:`.
- One logical change per commit; each phase ends with a commit `feat(phase-N): ...`.

## 10. Documentation

- README sections: Overview · Architecture · Quickstart · What it demonstrates · Data model ·
  Design decisions (link to ADRs) · Benchmarks · Screenshots · Roadmap.
- New ADR for every non-obvious decision (template in `DECISIONS.md`).
