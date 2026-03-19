# Langfuse retention sidecar

The standard self-hosted version of [Langfuse](https://github.com/langfuse/langfuse) does not support automatic data retention for deleting old data. This repository implements that capability with a Python script and also provides example Docker and Compose files.

Typical run:

```bash
docker compose up -d --build langfuse-retention
```

Dry-run once inside the container:

```bash
docker compose run --rm \
  langfuse-retention \
  --days 30 \
  --batch-size 200 \
  --dry-run
```

## Environment variables

### Retention job settings

| Variable | Default | Description |
| --- | --- | --- |
| `RETENTION_DAYS` | `30` | Deletes data older than this many days. |
| `RETENTION_BATCH_SIZE` | `500` | Number of records processed per batch in each cleanup phase. |
| `RETENTION_PROJECT_IDS` | empty | Comma-separated project IDs to limit cleanup scope. If unset, all active projects are processed. |
| `RETENTION_DRY_RUN` | `false` | Logs the operations without deleting data or objects. |
| `RETENTION_CLEANUP_LEGACY_POSTGRES` | `false` | Also deletes old rows from legacy Postgres `traces`, `observations`, and `scores` tables used by older Langfuse versions. |
| `RETENTION_LOOP` | `false` | Runs the job continuously instead of a single pass. The provided compose override enables looping by passing `--loop` as the container command. |
| `RETENTION_INTERVAL_SECONDS` | `86400` | Sleep interval between loop iterations when loop mode is enabled. |
| `RETENTION_LOG_LEVEL` | `INFO` | Python logging level such as `DEBUG`, `INFO`, `WARNING`, or `ERROR`. |

### Postgres connection

`DATABASE_URL` is the preferred connection setting. If it is not set, the script falls back to the individual `PG*` variables below.

| Variable | Default | Description |
| --- | --- | --- |
| `DATABASE_URL` | unset | Full Postgres connection string, for example `postgresql://postgres:postgres@postgres:5432/postgres`. |
| `PGHOST` | `postgres` | Postgres host used when `DATABASE_URL` is not set. |
| `PGPORT` | `5432` | Postgres port used when `DATABASE_URL` is not set. |
| `PGDATABASE` | `postgres` | Database name used when `DATABASE_URL` is not set. |
| `PGUSER` | `postgres` | Postgres user used when `DATABASE_URL` is not set. |
| `PGPASSWORD` | `postgres` | Postgres password used when `DATABASE_URL` is not set. |

### ClickHouse connection

`CLICKHOUSE_URL` is the preferred connection setting. If it is not set, the script falls back to the individual `CLICKHOUSE_*` variables below.

| Variable | Default | Description |
| --- | --- | --- |
| `CLICKHOUSE_URL` | unset | Full ClickHouse HTTP or HTTPS URL, for example `http://clickhouse:8123` or `https://host:8443?database=default`. |
| `CLICKHOUSE_HOST` | `clickhouse` | ClickHouse host used when `CLICKHOUSE_URL` is not set. |
| `CLICKHOUSE_PORT` | `8123` | ClickHouse HTTP port used when `CLICKHOUSE_URL` is not set. |
| `CLICKHOUSE_USER` | `clickhouse` | ClickHouse username. Also overrides credentials parsed from `CLICKHOUSE_URL` when set. |
| `CLICKHOUSE_PASSWORD` | `clickhouse` | ClickHouse password. Also overrides credentials parsed from `CLICKHOUSE_URL` when set. |
| `CLICKHOUSE_DB` | `default` | Database name used when `CLICKHOUSE_URL` is not set. |
| `CLICKHOUSE_SECURE` | `false` | Enables HTTPS/TLS when using the split `CLICKHOUSE_*` settings. |

### Object storage and Langfuse-specific settings

| Variable | Default | Description |
| --- | --- | --- |
| `LANGFUSE_ENABLE_BLOB_STORAGE_FILE_LOG` | `true` | Enables deletion of raw event objects referenced by `blob_storage_file_log`. If set to `false`, the script skips event-object deletion and expects bucket lifecycle rules to handle it. |
| `LANGFUSE_EXPERIMENT_INSERT_INTO_EVENTS_TABLE` | `false` | Enables cleanup of experimental ClickHouse event tables when they exist. |
| `LANGFUSE_USE_AZURE_BLOB` | `false` | Not supported by this script. If set to `true`, the job exits with an error. |
| `LANGFUSE_S3_EVENT_UPLOAD_BUCKET` | unset | Event object bucket name. Required to delete raw event objects. |
| `LANGFUSE_S3_EVENT_UPLOAD_REGION` | unset | Region for the event bucket client. |
| `LANGFUSE_S3_EVENT_UPLOAD_ENDPOINT` | unset | Custom S3-compatible endpoint for event objects, for example MinIO. |
| `LANGFUSE_S3_EVENT_UPLOAD_ACCESS_KEY_ID` | unset | Access key for the event bucket. |
| `LANGFUSE_S3_EVENT_UPLOAD_SECRET_ACCESS_KEY` | unset | Secret key for the event bucket. |
| `LANGFUSE_S3_EVENT_UPLOAD_FORCE_PATH_STYLE` | `false` | Uses path-style S3 addressing for the event bucket client. Usually required by MinIO. |
| `LANGFUSE_S3_MEDIA_UPLOAD_BUCKET` | unset | Media object bucket name. Required for deleting standalone media objects. |
| `LANGFUSE_S3_MEDIA_UPLOAD_REGION` | unset | Region for the media bucket client. |
| `LANGFUSE_S3_MEDIA_UPLOAD_ENDPOINT` | unset | Custom S3-compatible endpoint for media objects. |
| `LANGFUSE_S3_MEDIA_UPLOAD_ACCESS_KEY_ID` | unset | Access key for the media bucket. |
| `LANGFUSE_S3_MEDIA_UPLOAD_SECRET_ACCESS_KEY` | unset | Secret key for the media bucket. |
| `LANGFUSE_S3_MEDIA_UPLOAD_FORCE_PATH_STYLE` | `false` | Uses path-style S3 addressing for the media bucket client. Usually required by MinIO. |

The example [`docker-compose.retention.override.yml`](docker-compose.retention.override.yml) wires these variables to the same Postgres, ClickHouse, and MinIO settings used by a typical self-hosted Langfuse stack.

## CLI arguments

All command-line arguments have environment-variable-backed defaults, so you can configure the job either way.

| Argument | Environment fallback | Description |
| --- | --- | --- |
| `--days` | `RETENTION_DAYS` | Retention window in days. Must be `>= 1`. |
| `--batch-size` | `RETENTION_BATCH_SIZE` | Number of rows processed per batch. Must be `>= 1`. |
| `--projects` | `RETENTION_PROJECT_IDS` | Comma-separated project IDs. By default, the job runs for all active projects. |
| `--dry-run` | `RETENTION_DRY_RUN` | Simulates deletions and logs what would happen. |
| `--cleanup-legacy-postgres` | `RETENTION_CLEANUP_LEGACY_POSTGRES` | Enables deletion from legacy Postgres tracing tables. |
| `--loop` | `RETENTION_LOOP` | Repeats the job forever with a sleep interval between runs. |
| `--interval-seconds` | `RETENTION_INTERVAL_SECONDS` | Sleep interval used with `--loop`. Must be `>= 1`. |
| `--log-level` | `RETENTION_LOG_LEVEL` | Logging level passed to Python logging configuration. |

Example one-shot execution:

```bash
docker compose run --rm \
  langfuse-retention \
  --days 30 \
  --batch-size 500
```

Example looping execution for selected projects:

```bash
docker compose run --rm \
  -e RETENTION_PROJECT_IDS=project-id-1,project-id-2 \
  langfuse-retention \
  --loop \
  --interval-seconds 3600
```

Notes:
- If `LANGFUSE_ENABLE_BLOB_STORAGE_FILE_LOG=false`, keep an S3/MinIO lifecycle rule on the event bucket/prefix because the script will skip raw event-object deletion.
- If your bucket has object versioning enabled, also configure lifecycle cleanup for delete markers and non-current versions.
- `RETENTION_CLEANUP_LEGACY_POSTGRES=true` should only be enabled when you knowingly want to purge old rows from legacy Postgres tracing tables that may remain after old version upgrades.
- Azure Blob storage (`LANGFUSE_USE_AZURE_BLOB=true`) is not covered by this script.
