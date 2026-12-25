# TASKS — phased implementation plan

Work strictly in order. A phase is done only when every acceptance criterion passes.
At the end of each phase: verify, tick boxes, add ADRs, update VERSIONS.md, summarise, stop.

---

## Phase 0 — Repository skeleton & versions

- [ ] Create the folder structure from `ARCHITECTURE.md` §6 (empty packages with `__init__.py`).
- [ ] `pyproject.toml` (ruff, pytest markers), `.pre-commit-config.yaml`, `.gitignore`, `.env.example`.
- [ ] Choose and verify exact versions for every image and package; fill `docs/VERSIONS.md`
      (including Spark ↔ Hadoop ↔ `hadoop-aws` ↔ `aws-java-sdk-bundle` compatibility, and the
      `spark-sql-kafka-0-10` artifact matching the Spark/Scala version).
- [ ] `Makefile` with all targets from `CLAUDE.md` §5 (targets for later phases may print "not implemented yet").
- [ ] README skeleton with the sections from `CONVENTIONS.md` §10.

**Acceptance:** `make test` runs (ruff passes, pytest collects 0+ tests without error);
`docs/VERSIONS.md` has no empty cells.

---

## Phase 1 — Infrastructure: Kafka + SeaweedFS

- [ ] `docker-compose.yml` with `kafka` (KRaft, single node, internal `kafka:9092`, external `localhost:9094`),
      `kafka-init` (creates both topics per `ARCHITECTURE.md` §1, `auto.create.topics.enable=false`).
- [ ] `seaweedfs` running `weed server -s3` with S3 credentials from env; `s3-init` creates bucket `lakehouse`.
- [ ] Healthchecks, memory limits, named volumes, profile `core`; optional `kafka-ui` in profile `tools`.
- [ ] `scripts/status.sh` (first version): container health, topics list, bucket listing.

**Acceptance:** `make up-core` starts cleanly; `make status` shows both topics and the bucket;
writing and reading an object with `aws s3 --endpoint-url http://localhost:8333` works.

---

## Phase 2 — Producer

- [ ] `producer/` package per FR-1 (SSE client, Kafka sink, state file, config, JSON logging).
- [ ] Single connection, `User-Agent` from env (fail fast if missing), backoff + jitter, `Retry-After`,
      resume with `Last-Event-ID`, graceful SIGTERM.
- [ ] Unit tests: SSE line parsing, key extraction, backoff schedule, state persistence, config validation.
- [ ] Compose service `producer` (profile `core`) with a volume for `producer_state/`.

**Acceptance:** after `make up-core`, messages arrive in `wiki.recentchange.raw`
(verified with `kafka-console-consumer` or a script); restarting the producer resumes
(log shows `Last-Event-ID` used); throughput log every 60 s; tests pass.

---

## Phase 3 — Spark streaming: bronze, DLQ, streaming silver

- [ ] Spark image with pinned PySpark, Kafka and S3A jars; `spark-defaults.conf` per `ARCHITECTURE.md` §8.
- [ ] `lib/schemas.py`, `lib/parse.py` (validation → error codes from `DATA_CONTRACTS.md` §1),
      `lib/transform.py` (silver derivations incl. anon hashing and `is_revert`).
- [ ] `stream_recentchange.py`: bronze sink (append, partitioned), DLQ sink (Kafka),
      silver sink (watermark 10 min + dedup by `event_id`), checkpoints in S3, per-batch metrics log.
- [ ] Spark tests (local SparkSession): every validation rule, dedup, anon hashing, revert regex, bytes_delta.
- [ ] `scripts/replay_load_test.py` to push recorded events at a target rate.

**Acceptance:** with the producer running for 15 min, bronze and silver Parquet files appear in S3;
`SELECT count(*), count(distinct event_id)` on silver are equal; a malformed test message lands in the
DLQ with the right `error_reason`; killing and restarting `spark-stream` causes no gaps
(bronze offsets contiguous per partition); tests pass.

---

## Phase 4 — Batch jobs: reconcile & compaction

- [ ] `reconcile_silver.py --date YYYY-MM-DD` per FR-3.1 (reads bronze D and D+1, reuses `lib/transform.py`,
      dynamic partition overwrite, controlled file count, logs row counts).
- [ ] `compact_bronze.py --date YYYY-MM-DD` per FR-3.2 (write to temp prefix, verify row count + checksum, swap).
- [ ] Tests: reconcile run twice → identical row count and identical set of `event_id`; late event
      (ingested on D+1 with event_date D) ends up in partition D.

**Acceptance:** running reconcile twice for the same date produces identical results (script prints
equal counts and checksums); compaction reduces file count by ≥ 10x with identical row count.

---

## Phase 5 — dbt warehouse

- [ ] dbt project `wiki_lakehouse` with dbt-duckdb profile (`dev` → S3 silver, `ci` → `fixtures/`).
- [ ] All models from `DATA_CONTRACTS.md` §4 with docs and tests; incremental lookback via `var('lookback_days')`.
- [ ] `fixtures/`: small anonymised Parquet sample (≈ 5–10k rows, ≥ 2 dates, includes duplicates,
      a revert sequence, anonymous users, a `new` page).
- [ ] `make dbt-build`, `make dbt-docs`.

**Acceptance:** `dbt build --target ci` passes on fixtures; `dbt build --target dev` passes on real data;
running it twice changes no row counts; at least 3 singular tests exist.

---

## Phase 6 — Airflow orchestration

- [ ] Custom Airflow image: official base + Java 17 + pinned PySpark + jars + dbt in an isolated venv.
- [ ] `postgres`, Airflow init/scheduler/UI services in profile `orch`, LocalExecutor, memory limits.
- [ ] DAG `daily_pipeline` per FR-5.1 (BashOperator `spark-submit --master local[2]`, dbt via venv path),
      retries, `max_active_runs=1`, dates derived from the logical date / data interval.
- [ ] `publish_serving_db` task: copy to temp file, atomic rename.
- [ ] `make backfill START END` (Airflow backfill or loop over parameterised runs) + idempotency check script.

**Acceptance:** DAG is visible in the UI without import errors; a manual run succeeds end-to-end;
`make backfill` for 2 days succeeds and a second identical backfill leaves all gold row counts unchanged.

---

## Phase 7 — Dashboard

- [ ] Streamlit app per FR-6 reading only `warehouse_serving.duckdb` (read-only), queries in `queries.py`,
      cached with a short TTL.
- [ ] Compose service `dashboard` in profile `dash`.

**Acceptance:** `make up-dash` → http://localhost:8501 shows all sections with real data and working filters;
the app keeps working while `dbt build` is running.

---

## Phase 8 — Quality, CI, benchmarks, docs

- [ ] GitHub Actions: ruff → pytest (`unit` + `spark`, with Java set up) → `dbt build --target ci`.
- [ ] `scripts/benchmark/`: measure and write `docs/benchmarks.md`:
      total events processed, stream throughput (replay test), p95 latency event → silver,
      DLQ share, query time on 1 day silver vs. unpartitioned copy, files before/after compaction,
      dbt full-refresh vs. incremental duration. Include machine specs.
- [ ] `make status` final version (health, lag if available, row counts per layer for latest date).
- [ ] README completed (diagram image, quickstart, demonstrations, ADR links, benchmark table, screenshots).

**Acceptance:** CI green; `docs/benchmarks.md` contains only measured numbers; a fresh clone + `.env` +
`make up` reaches a working dashboard following only the README.
