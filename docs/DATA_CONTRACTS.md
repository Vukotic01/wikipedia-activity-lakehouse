# DATA CONTRACTS — Wikipedia Activity Lakehouse

All timestamps are UTC. All Parquet is Snappy-compressed.

## 1. Source event (EventStreams `recentchange`)

Fields used (others are kept in bronze `raw_value` but ignored downstream):

| JSON path | Type | Required | Notes |
|---|---|---|---|
| `meta.id` | string (UUID) | yes | Unique event id → `event_id` |
| `meta.dt` | ISO-8601 string | yes | Event time → `event_ts` |
| `meta.domain` | string | yes | e.g. `en.wikipedia.org`; `canary` events are dropped |
| `wiki` | string | yes | e.g. `enwiki`, `srwiki`, `wikidatawiki` |
| `type` | string | yes | `edit`, `new`, `log`, `categorize` (others → DLQ) |
| `namespace` | int | yes | 0 = articles |
| `title` | string | yes | Non-empty |
| `user` | string | yes | Username or IP for anonymous edits |
| `bot` | bool | yes | |
| `minor` | bool | no | Edit/new only |
| `length.old`, `length.new` | int | no | Edit/new only; `old` absent for `new` |
| `revision.old`, `revision.new` | long | no | Edit/new only |
| `comment` | string | no | Used for revert heuristic |
| `server_name` | string | no | |

### Validation rules (fail → DLQ with `error_reason`)

| Code | Rule |
|---|---|
| `INVALID_JSON` | Payload is not valid JSON |
| `MISSING_FIELD:<path>` | Any required field missing/null |
| `BAD_TIMESTAMP` | `meta.dt` not parseable, or > 1 h after `kafka_timestamp` (not "now", so a replay gives the same verdict) |
| `BAD_TYPE` | `type` not in allowed set |
| `EMPTY_TITLE` | `title` empty after trim |
| `NEGATIVE_LENGTH` | `length.old` or `length.new` < 0 |

DLQ message value (JSON): `{error_reason, raw_value, kafka_topic, kafka_partition, kafka_offset, detected_at}`.

## 2. Bronze — `s3://lakehouse/bronze/recentchange/`

Partitioned by `ingest_date`, `ingest_hour`. Append-only.

| Column | Type | Description |
|---|---|---|
| `raw_value` | string | Kafka message value, unchanged |
| `kafka_key` | string | Message key |
| `kafka_topic` | string | |
| `kafka_partition` | int | |
| `kafka_offset` | long | |
| `kafka_timestamp` | timestamp | Broker timestamp |
| `ingested_at` | timestamp | When Spark wrote the row |
| `ingest_date` | date | Partition (from `kafka_timestamp`) |
| `ingest_hour` | int | Partition 0–23 |

Uniqueness: (`kafka_topic`, `kafka_partition`, `kafka_offset`) — may repeat only after a crash
between write and checkpoint; silver deduplicates by `event_id`.

## 3. Silver — `s3://lakehouse/silver/recentchange/`

Partitioned by `event_date`. One row per unique `event_id`. Sorted by `wiki, event_ts` within files.

| Column | Type | Nullable | Derivation |
|---|---|---|---|
| `event_id` | string | no | `meta.id` — **unique** |
| `event_ts` | timestamp | no | `meta.dt` |
| `event_date` | date | no | `to_date(event_ts)` — partition |
| `event_hour` | int | no | `hour(event_ts)` |
| `wiki` | string | no | `wiki` |
| `domain` | string | no | `meta.domain` |
| `change_type` | string | no | `type` |
| `namespace` | int | no | |
| `title` | string | no | trimmed; IPs masked as `[ip]` in namespaces -1, 2, 3 (ADR-009) |
| `user_name` | string | no | username; for anonymous users `anon:` + first 16 hex chars of `sha256(salt + ip)` |
| `is_bot` | bool | no | `bot` |
| `is_anonymous` | bool | no | `user` is an IPv4/IPv6 address or a temporary account `~YYYY-…` (ADR-008) |
| `is_minor` | bool | yes | `minor` |
| `bytes_old` | int | yes | `length.old` |
| `bytes_new` | int | yes | `length.new` |
| `bytes_delta` | int | yes | `bytes_new - coalesce(bytes_old, 0)` |
| `rev_old` | long | yes | `revision.old` |
| `rev_new` | long | yes | `revision.new` |
| `comment` | string | yes | IPs masked as `[ip]` (ADR-009) |
| `is_revert` | bool | no | case-insensitive regex on `comment`: `\b(revert(ed)?|undid|undo|rvv?|rollback)\b` or starts with `Reverted edits by` |
| `processed_at` | timestamp | no | when the row was written |

Salt comes from env `ANON_HASH_SALT`. Dedup rule when duplicates exist: keep the row with the
smallest (`kafka_partition`, `kafka_offset`).

> Gold contains finished UTC days only (ADR-013).

## 4. Gold — dbt project `wiki_lakehouse` (DuckDB warehouse)

### Sources
`source('silver', 'recentchange')` → `read_parquet('{{ var("silver_path") }}/event_date=*/*.parquet', hive_partitioning = true)`.
`silver_path` defaults to `s3://lakehouse/silver/recentchange`; CI overrides it with `fixtures/`.

### Models

| Layer | Model | Materialization | Grain | Key columns |
|---|---|---|---|---|
| staging | `stg_recentchange` | view | 1 row / event | all silver columns, renamed/cast only |
| intermediate | `int_edits_enriched` | view | 1 row / event | + `project` (wikipedia, wiktionary, wikidata…), `language_code`, `user_type` (`bot`/`human`/`anonymous`) |
| marts | `dim_wiki` | table | 1 row / wiki | `wiki_key` (surrogate), `wiki`, `domain`, `project`, `language_code`, `first_seen_at` |
| marts | `dim_user` | table | 1 row / user_name | `user_key`, `user_name`, `user_type`, `first_seen_at`, `last_seen_at`, `edit_count` |
| marts | `dim_date` | table | 1 row / date | `date_key`, `date`, `day_of_week`, `is_weekend`, `iso_week`, `month` |
| marts | `fct_changes` | incremental (delete+insert by `event_date`) | 1 row / event | `event_id`, `event_ts`, `event_date`, `wiki_key`, `user_key`, `user_type`, `change_type`, `namespace`, `title`, `bytes_delta`, `is_minor`, `is_revert` |
| marts | `agg_activity_hourly` | incremental | wiki × date × hour | `changes`, `edits`, `new_pages`, `bot_changes`, `anon_changes` |
| marts | `agg_bot_vs_human_daily` | incremental | wiki × date | `total_changes`, `bot_pct`, `human_pct`, `anon_pct` |
| marts | `agg_top_articles_daily` | incremental | wiki × date × title (top 50 per wiki/day) | `edits`, `distinct_editors`, `rank` |
| marts | `agg_new_pages_daily` | incremental | wiki × date | `new_pages` |
| marts | `agg_edit_wars_daily` | incremental | wiki × date × title | `reverts`, `edits`, `distinct_editors` where `reverts >= var('edit_war_min_reverts', 3)` |
| marts | `agg_largest_edits_daily` | incremental | top 100 per date | `event_id`, `wiki`, `title`, `user_name`, `bytes_delta`, `abs_bytes_delta` |

Article-level aggregates consider `namespace = 0` and `change_type in ('edit','new')` only.

### Required tests

- `fct_changes.event_id`: `unique`, `not_null`.
- `fct_changes.wiki_key` → `relationships` to `dim_wiki`; `user_key` → `dim_user`.
- `change_type`: `accepted_values` [`edit`,`new`,`log`,`categorize`].
- Percent columns between 0 and 100; `bot_pct + human_pct + anon_pct` ≈ 100 (±0.1) — singular test.
- Row count of `fct_changes` per `event_date` equals distinct `event_id` in silver for that date — singular test.
- Freshness-style test: latest `event_date` in `fct_changes` ≥ today − 2 days (severity `warn`).
- `agg_top_articles_daily.rank` between 1 and 50.
