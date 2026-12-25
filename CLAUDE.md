# CLAUDE.md — Agent instructions

You are implementing **Wikipedia Activity Lakehouse**, a local, fully open-source
streaming + batch data platform. This file defines the rules you MUST follow.
Read it fully before writing any code.

## 1. Read these documents first (in this order)

1. `docs/SPEC.md` — what the system must do (functional + non-functional requirements)
2. `docs/ARCHITECTURE.md` — components, data flow, storage layout, ports, topics
3. `docs/DATA_CONTRACTS.md` — exact schemas for events, bronze, silver, gold
4. `docs/CONVENTIONS.md` — code style, naming, config, logging, testing
5. `docs/TASKS.md` — the phased plan with acceptance criteria (your work queue)
6. `docs/DECISIONS.md` — architecture decision records (ADRs) already made
7. `docs/PROJECT_OVERVIEW.md` — human-readable summary (context only; the docs above are binding)

These documents are the source of truth. If code and docs disagree, the docs win
unless you record a new ADR explaining why the docs were wrong.

## 2. How to work

- Work **one phase at a time**, in the order of `docs/TASKS.md`. Do not start the next
  phase until every acceptance criterion of the current phase passes.
- At the end of each phase:
  1. run the phase's verification commands and show their output,
  2. tick the completed checkboxes in `docs/TASKS.md`,
  3. add an ADR to `docs/DECISIONS.md` for every deviation or non-obvious choice,
  4. update `docs/VERSIONS.md` if you pinned or changed a version,
  5. give a short summary (what was built, how to run it, what is next) and **stop**
     so the human can review.
- Prefer small, working increments over large untested changes.
- When a requirement is ambiguous, pick the simplest option that satisfies the spec,
  record it as an ADR, and mention it in the phase summary.
- When a requirement is impossible as written (e.g. an image no longer exists), choose the
  closest alternative that keeps the architecture intact, record an ADR, and tell the human.

## 3. Hard rules (never break these)

1. **Stack is fixed.** Use only the technologies in `docs/ARCHITECTURE.md` §2.
   Do not add new services, frameworks or databases without an ADR and human approval.
2. **No MinIO.** MinIO community edition is retired (no public images since Oct 2025).
   Object storage is **SeaweedFS** (S3 gateway).
3. **No Bitnami images.** Use official images (`apache/kafka`, `apache/airflow`,
   official Spark image, `postgres`, `chrislusf/seaweedfs`, etc.).
4. **Everything runs locally** with `docker compose`. No cloud accounts, no paid services,
   no API keys.
5. **Pin every version** (images, Python packages, Spark/Hadoop jars). No `latest` tags.
   Before pinning, verify the tag/version actually exists. Record pins in `docs/VERSIONS.md`.
6. **No secrets in git.** All credentials come from `.env` (git-ignored). Keep
   `.env.example` up to date with safe local defaults.
7. **Idempotency.** Every batch job (reconcile, compaction, dbt, backfill) must produce the
   same result when run twice for the same date. Writes overwrite whole partitions;
   never blind-append in batch jobs.
8. **No data loss by design.** Bronze is append-only and is the replay source. Never delete
   bronze data in code paths other than the explicit, documented `make reset`.
9. **Never invent numbers.** Benchmarks in `docs/benchmarks.md` and README must be measured
   by scripts in `scripts/benchmark/`. If not measured yet, write `TBD`.
10. **Resource budget.** Whole stack ≤ 10 GB RAM. Set `mem_limit` / `deploy.resources`
    on every container. Must run on a 16 GB laptop.
11. **Respect the data source.** The producer must send a descriptive `User-Agent`
    (from `WIKI_USER_AGENT`), keep a single connection, back off on errors, and resume
    with `Last-Event-ID`. Fail fast at startup if `WIKI_USER_AGENT` is missing.
12. **Privacy.** IP addresses of anonymous editors are never stored beyond bronze:
    in silver they are replaced by a salted hash (see `docs/DATA_CONTRACTS.md`).

## 4. Code quality rules

- Python 3.11 everywhere (producer, Spark jobs, Airflow DAGs, dashboard, scripts).
- Format + lint with `ruff` (config in `pyproject.toml`); type hints on all public functions.
- Pure functions for parsing/validation logic so they can be unit-tested without Kafka/Spark.
- Structured JSON logging (see `docs/CONVENTIONS.md` §5). No `print` in services.
- Configuration only via environment variables, read once in a `config.py` per service.
- Tests: `pytest`. Every phase adds tests for the code it introduces.
- SQL (dbt): lowercase keywords, CTE style, one model per file, every model documented
  and tested in a `.yml` file.

## 5. Commands the human will use (keep them working)

```
make up            # start everything
make up-core       # kafka, seaweedfs, producer, spark-stream
make up-orch       # postgres + airflow
make up-dash       # dashboard
make down          # stop everything (keeps data)
make reset         # stop + delete ALL volumes/data (asks for confirmation)
make logs s=<svc>  # follow logs of one service
make status        # container health + kafka lag + row counts per layer
make test          # ruff + pytest + dbt build on fixture data
make dbt-build     # run dbt against the local warehouse
make backfill START=YYYY-MM-DD END=YYYY-MM-DD
make benchmark     # run scripts/benchmark and write docs/benchmarks.md
```

## 6. Definition of done (whole project)

- `make up` on a clean machine (Docker only) brings the full pipeline up with no manual steps
  besides copying `.env.example` to `.env` and setting `WIKI_USER_AGENT`.
- Events flow end-to-end into bronze → silver → gold, and the dashboard shows them.
- `make test` passes locally and in GitHub Actions.
- `make backfill` is idempotent (verified by a test or script).
- README explains the project, architecture, how to run, design decisions and measured benchmarks.
