#!/usr/bin/env python3
"""
Langfuse OSS retention job.

Goal
----
Keep only the most recent N days of data in a self-hosted Langfuse deployment
that uses the default Docker Compose stack (Postgres + ClickHouse + MinIO/S3).

What this script cleans
-----------------------
1) Traces older than cutoff (ClickHouse)
   - traces
   - observations linked to those traces
   - scores linked to those traces
   - event bucket objects referenced in blob_storage_file_log (if enabled)
   - media junction rows in Postgres, plus orphaned media objects/rows

2) Standalone observations older than cutoff (ClickHouse)
   - observations
   - event bucket objects for those observations (if enabled)
   - observation_media rows in Postgres, plus orphaned media objects/rows

3) Standalone scores older than cutoff (ClickHouse)
   - scores
   - event bucket objects for those scores (if enabled)

4) Media assets older than cutoff (Postgres)
   - media rows by created_at
   - corresponding objects from the media bucket
   - trace_media / observation_media are removed automatically by FK cascade

Optional:
5) Legacy Postgres tracing tables from old upgrades
   - traces.timestamp
   - observations.start_time
   - scores.timestamp

Important notes
---------------
- This is for the OSS / custom-retention case. If you run Enterprise Edition and
  already use Langfuse's built-in data retention, prefer that instead.
- If LANGFUSE_ENABLE_BLOB_STORAGE_FILE_LOG=false, this script cannot reliably
  know which raw event objects to delete from the event bucket. In that mode it
  skips event-object deletion and expects bucket lifecycle rules to handle it.
- Batch export objects are intentionally NOT deleted here. They are outside the
  official tracing-retention scope and should usually be managed with a separate
  bucket lifecycle policy if desired.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Iterable, Iterator, Sequence
from urllib.parse import parse_qs, urlparse

import boto3
import clickhouse_connect
import psycopg
from botocore.config import Config as BotoConfig


LOG = logging.getLogger("langfuse-retention")


def env_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def iso_ts(dt: datetime) -> str:
    # ClickHouse-friendly UTC timestamp string
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")


def ch_quote(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def ch_in(values: Sequence[str]) -> str:
    if not values:
        return "('')"
    return "(" + ",".join(ch_quote(v) for v in values) + ")"


def batched(seq: Sequence[str], size: int) -> Iterator[list[str]]:
    for i in range(0, len(seq), size):
        yield list(seq[i : i + size])


def uniq(values: Iterable[str]) -> list[str]:
    seen = set()
    out = []
    for value in values:
        if value and value not in seen:
            seen.add(value)
            out.append(value)
    return out


@dataclass
class S3Target:
    bucket: str
    region: str | None
    endpoint: str | None
    access_key: str | None
    secret_key: str | None
    force_path_style: bool
    client: object = field(init=False)

    def __post_init__(self) -> None:
        config = None
        if self.force_path_style:
            config = BotoConfig(s3={"addressing_style": "path"})
        client_kwargs = {
            "service_name": "s3",
            "aws_access_key_id": self.access_key,
            "aws_secret_access_key": self.secret_key,
        }
        if self.region and self.region.lower() != "auto":
            client_kwargs["region_name"] = self.region
        if self.endpoint:
            client_kwargs["endpoint_url"] = self.endpoint
        if config:
            client_kwargs["config"] = config
        self.client = boto3.client(**client_kwargs)

    def delete_keys(self, keys: Sequence[str], dry_run: bool = False) -> int:
        keys = [k for k in keys if k]
        if not keys:
            return 0
        if dry_run:
            LOG.info("[dry-run] would delete %s object(s) from s3://%s", len(keys), self.bucket)
            return len(keys)
        deleted = 0
        for chunk in batched(list(keys), 1000):
            payload = {"Objects": [{"Key": key} for key in chunk], "Quiet": True}
            response = self.client.delete_objects(Bucket=self.bucket, Delete=payload)
            deleted += len(response.get("Deleted", []))
            errors = response.get("Errors", [])
            if errors:
                for err in errors[:10]:
                    LOG.warning("S3 delete error bucket=%s key=%s code=%s message=%s",
                                self.bucket, err.get("Key"), err.get("Code"), err.get("Message"))
                if len(errors) > 10:
                    LOG.warning("... plus %s more S3 delete error(s)", len(errors) - 10)
        return deleted


@dataclass
class Stats:
    traces_deleted: int = 0
    observations_deleted: int = 0
    scores_deleted: int = 0
    media_deleted: int = 0
    media_objects_deleted: int = 0
    event_objects_deleted: int = 0
    blob_file_log_rows_deleted: int = 0
    trace_media_links_deleted: int = 0
    observation_media_links_deleted: int = 0
    legacy_pg_traces_deleted: int = 0
    legacy_pg_observations_deleted: int = 0
    legacy_pg_scores_deleted: int = 0


class RetentionJob:
    def __init__(
        self,
        pg_conn: psycopg.Connection,
        ch_client,
        event_s3: S3Target | None,
        media_s3: S3Target | None,
        retention_days: int,
        batch_size: int,
        dry_run: bool,
        cleanup_legacy_postgres: bool,
        experimental_events: bool,
        blob_file_log_enabled: bool,
    ) -> None:
        self.pg = pg_conn
        self.ch = ch_client
        self.event_s3 = event_s3
        self.media_s3 = media_s3
        self.retention_days = retention_days
        self.batch_size = batch_size
        self.dry_run = dry_run
        self.cleanup_legacy_postgres = cleanup_legacy_postgres
        self.experimental_events = experimental_events
        self.blob_file_log_enabled = blob_file_log_enabled
        self.cutoff = utcnow() - timedelta(days=retention_days)
        self._events_tables = self._detect_events_tables()

    # ---------- setup ----------

    def _detect_events_tables(self) -> list[str]:
        if not self.experimental_events:
            return []
        existing: list[str] = []
        for table in ("events_full", "events_core", "events"):
            rows = self.ch.query(
                "SELECT count() FROM system.tables "
                "WHERE database = currentDatabase() AND name = %(name)s",
                parameters={"name": table},
            ).result_rows
            if rows and int(rows[0][0]) > 0:
                existing.append(table)
        if existing:
            LOG.info("Detected events table(s): %s", ", ".join(existing))
        return existing

    # ---------- generic helpers ----------

    def _ch_select_ids(self, table: str, where_sql: str, order_by: str, limit: int) -> list[str]:
        sql = f"SELECT id FROM {table} WHERE {where_sql} ORDER BY {order_by} LIMIT {limit}"
        rows = self.ch.query(sql).result_rows
        return [row[0] for row in rows]

    def _ch_select_column(self, sql: str) -> list[str]:
        rows = self.ch.query(sql).result_rows
        return [row[0] for row in rows]

    def _ch_delete_where(self, table: str, where_sql: str) -> None:
        sql = f"ALTER TABLE {table} DELETE WHERE {where_sql}"
        if self.dry_run:
            LOG.info("[dry-run] would run ClickHouse delete: %s", sql)
            return
        self.ch.command(sql)

    def _pg_fetchall(self, sql: str, params: Sequence | None = None) -> list[tuple]:
        with self.pg.cursor() as cur:
            cur.execute(sql, params or ())
            return cur.fetchall()

    def _pg_execute(self, sql: str, params: Sequence | None = None) -> int:
        if self.dry_run:
            LOG.info("[dry-run] would run Postgres DML: %s params=%s", sql, params)
            return 0
        with self.pg.cursor() as cur:
            cur.execute(sql, params or ())
            rowcount = cur.rowcount
        self.pg.commit()
        return rowcount

    # ---------- project enumeration ----------

    def get_projects(self, explicit_project_ids: list[str] | None) -> list[str]:
        if explicit_project_ids:
            return explicit_project_ids
        rows = self._pg_fetchall(
            "SELECT id FROM projects WHERE deleted_at IS NULL ORDER BY created_at"
        )
        return [row[0] for row in rows]

    # ---------- phase 1: old traces ----------

    def trace_phase(self, project_id: str, stats: Stats) -> None:
        cutoff = iso_ts(self.cutoff)
        while True:
            trace_ids = self._ch_select_ids(
                table="traces",
                where_sql=f"project_id = {ch_quote(project_id)} AND timestamp < {ch_quote(cutoff)}",
                order_by="timestamp ASC",
                limit=self.batch_size,
            )
            if not trace_ids:
                break

            LOG.info("project=%s trace_phase batch=%s", project_id, len(trace_ids))

            observation_ids = self._ch_select_column(
                f"SELECT id FROM observations "
                f"WHERE project_id = {ch_quote(project_id)} AND trace_id IN {ch_in(trace_ids)}"
            )
            score_ids = self._ch_select_column(
                f"SELECT id FROM scores "
                f"WHERE project_id = {ch_quote(project_id)} AND trace_id IN {ch_in(trace_ids)}"
            )

            stats.event_objects_deleted += self._delete_event_objects_for_entities(
                project_id=project_id,
                trace_ids=trace_ids,
                observation_ids=observation_ids,
                score_ids=score_ids,
                stats=stats,
            )

            self._cleanup_trace_linked_media(project_id=project_id, trace_ids=trace_ids, stats=stats)

            if self._events_tables:
                for table in self._events_tables:
                    try:
                        self._ch_delete_where(
                            table,
                            f"project_id = {ch_quote(project_id)} AND trace_id IN {ch_in(trace_ids)}",
                        )
                    except Exception as exc:  # pragma: no cover - best-effort path
                        LOG.warning("Could not delete from %s for project=%s: %s", table, project_id, exc)

            self._ch_delete_where(
                "scores",
                f"project_id = {ch_quote(project_id)} AND trace_id IN {ch_in(trace_ids)}",
            )
            self._ch_delete_where(
                "observations",
                f"project_id = {ch_quote(project_id)} AND trace_id IN {ch_in(trace_ids)}",
            )
            self._ch_delete_where(
                "traces",
                f"project_id = {ch_quote(project_id)} AND id IN {ch_in(trace_ids)}",
            )

            stats.scores_deleted += len(score_ids)
            stats.observations_deleted += len(observation_ids)
            stats.traces_deleted += len(trace_ids)

    def _cleanup_trace_linked_media(self, project_id: str, trace_ids: list[str], stats: Stats) -> None:
        linked_media_ids: list[str] = []

        rows = self._pg_fetchall(
            "SELECT media_id FROM trace_media WHERE project_id = %s AND trace_id = ANY(%s)",
            (project_id, trace_ids),
        )
        linked_media_ids.extend([row[0] for row in rows])

        rows = self._pg_fetchall(
            "SELECT media_id FROM observation_media WHERE project_id = %s AND trace_id = ANY(%s)",
            (project_id, trace_ids),
        )
        linked_media_ids.extend([row[0] for row in rows])

        trace_link_count = self._pg_execute(
            "DELETE FROM trace_media WHERE project_id = %s AND trace_id = ANY(%s)",
            (project_id, trace_ids),
        )
        observation_link_count = self._pg_execute(
            "DELETE FROM observation_media WHERE project_id = %s AND trace_id = ANY(%s)",
            (project_id, trace_ids),
        )
        stats.trace_media_links_deleted += trace_link_count
        stats.observation_media_links_deleted += observation_link_count

        if linked_media_ids:
            self._delete_orphaned_media_ids(project_id, uniq(linked_media_ids), stats)

    # ---------- phase 2: old standalone observations ----------

    def observation_phase(self, project_id: str, stats: Stats) -> None:
        cutoff = iso_ts(self.cutoff)
        while True:
            observation_ids = self._ch_select_ids(
                table="observations",
                where_sql=f"project_id = {ch_quote(project_id)} AND start_time < {ch_quote(cutoff)}",
                order_by="start_time ASC",
                limit=self.batch_size,
            )
            if not observation_ids:
                break

            LOG.info("project=%s observation_phase batch=%s", project_id, len(observation_ids))

            stats.event_objects_deleted += self._delete_event_objects_for_entities(
                project_id=project_id,
                trace_ids=[],
                observation_ids=observation_ids,
                score_ids=[],
                stats=stats,
            )

            linked_media_ids: list[str] = []
            rows = self._pg_fetchall(
                "SELECT media_id FROM observation_media WHERE project_id = %s AND observation_id = ANY(%s)",
                (project_id, observation_ids),
            )
            linked_media_ids.extend([row[0] for row in rows])

            link_count = self._pg_execute(
                "DELETE FROM observation_media WHERE project_id = %s AND observation_id = ANY(%s)",
                (project_id, observation_ids),
            )
            stats.observation_media_links_deleted += link_count

            if linked_media_ids:
                self._delete_orphaned_media_ids(project_id, uniq(linked_media_ids), stats)

            self._ch_delete_where(
                "observations",
                f"project_id = {ch_quote(project_id)} AND id IN {ch_in(observation_ids)}",
            )
            stats.observations_deleted += len(observation_ids)

    # ---------- phase 3: old standalone scores ----------

    def score_phase(self, project_id: str, stats: Stats) -> None:
        cutoff = iso_ts(self.cutoff)
        while True:
            score_ids = self._ch_select_ids(
                table="scores",
                where_sql=f"project_id = {ch_quote(project_id)} AND timestamp < {ch_quote(cutoff)}",
                order_by="timestamp ASC",
                limit=self.batch_size,
            )
            if not score_ids:
                break

            LOG.info("project=%s score_phase batch=%s", project_id, len(score_ids))

            stats.event_objects_deleted += self._delete_event_objects_for_entities(
                project_id=project_id,
                trace_ids=[],
                observation_ids=[],
                score_ids=score_ids,
                stats=stats,
            )

            self._ch_delete_where(
                "scores",
                f"project_id = {ch_quote(project_id)} AND id IN {ch_in(score_ids)}",
            )
            stats.scores_deleted += len(score_ids)

    # ---------- phase 4: old standalone media ----------

    def media_phase(self, project_id: str, stats: Stats) -> None:
        if not self.media_s3:
            LOG.info("project=%s media bucket not configured, skipping standalone media phase", project_id)
            return

        while True:
            rows = self._pg_fetchall(
                "SELECT id, bucket_path FROM media "
                "WHERE project_id = %s AND created_at < %s "
                "ORDER BY created_at ASC LIMIT %s",
                (project_id, self.cutoff, self.batch_size),
            )
            if not rows:
                break

            media_ids = [row[0] for row in rows]
            bucket_paths = [row[1] for row in rows if row[1]]

            LOG.info("project=%s media_phase batch=%s", project_id, len(media_ids))

            stats.media_objects_deleted += self.media_s3.delete_keys(bucket_paths, dry_run=self.dry_run)

            deleted_count = self._pg_execute(
                "DELETE FROM media WHERE project_id = %s AND id = ANY(%s)",
                (project_id, media_ids),
            )
            stats.media_deleted += deleted_count if deleted_count else len(media_ids)

    def _delete_orphaned_media_ids(self, project_id: str, media_ids: list[str], stats: Stats) -> None:
        if not media_ids:
            return

        rows = self._pg_fetchall(
            """
            SELECT m.id, m.bucket_path
            FROM media m
            WHERE m.project_id = %s
              AND m.id = ANY(%s)
              AND NOT EXISTS (SELECT 1 FROM trace_media tm WHERE tm.media_id = m.id)
              AND NOT EXISTS (SELECT 1 FROM observation_media om WHERE om.media_id = m.id)
            """,
            (project_id, media_ids),
        )
        if not rows:
            return

        orphan_media_ids = [row[0] for row in rows]
        bucket_paths = [row[1] for row in rows if row[1]]

        if self.media_s3:
            stats.media_objects_deleted += self.media_s3.delete_keys(bucket_paths, dry_run=self.dry_run)
        else:
            LOG.warning("project=%s no media bucket client configured; deleting orphan rows only", project_id)

        deleted_count = self._pg_execute(
            "DELETE FROM media WHERE project_id = %s AND id = ANY(%s)",
            (project_id, orphan_media_ids),
        )
        stats.media_deleted += deleted_count if deleted_count else len(orphan_media_ids)

    # ---------- event object cleanup via blob_storage_file_log ----------

    def _delete_event_objects_for_entities(
        self,
        project_id: str,
        trace_ids: list[str],
        observation_ids: list[str],
        score_ids: list[str],
        stats: Stats,
    ) -> int:
        if not self.blob_file_log_enabled:
            LOG.info(
                "project=%s blob_storage_file_log disabled; skipping event object deletion "
                "(configure bucket lifecycle on the event bucket/prefix)",
                project_id,
            )
            return 0

        if not self.event_s3:
            LOG.warning(
                "project=%s blob_storage_file_log enabled but event bucket is not configured; "
                "skipping event object deletion",
                project_id,
            )
            return 0

        predicates = []
        if trace_ids:
            predicates.append(f"(entity_type = 'trace' AND entity_id IN {ch_in(trace_ids)})")
        if observation_ids:
            predicates.append(f"(entity_type = 'observation' AND entity_id IN {ch_in(observation_ids)})")
        if score_ids:
            predicates.append(f"(entity_type = 'score' AND entity_id IN {ch_in(score_ids)})")
        if not predicates:
            return 0

        where_sql = f"project_id = {ch_quote(project_id)} AND (" + " OR ".join(predicates) + ")"

        bucket_paths = self._ch_select_column(
            f"SELECT bucket_path FROM blob_storage_file_log WHERE {where_sql}"
        )
        if not bucket_paths:
            return 0

        deleted_objects = self.event_s3.delete_keys(bucket_paths, dry_run=self.dry_run)

        self._ch_delete_where("blob_storage_file_log", where_sql)
        stats.blob_file_log_rows_deleted += len(bucket_paths)
        return deleted_objects

    # ---------- optional legacy postgres cleanup ----------

    def legacy_postgres_phase(self, project_id: str, stats: Stats) -> None:
        if not self.cleanup_legacy_postgres:
            return

        LOG.info("project=%s legacy_postgres_phase start", project_id)

        deleted_scores = self._pg_execute(
            "DELETE FROM scores WHERE project_id = %s AND timestamp < %s",
            (project_id, self.cutoff),
        )
        deleted_observations = self._pg_execute(
            "DELETE FROM observations WHERE project_id = %s AND start_time < %s",
            (project_id, self.cutoff),
        )
        deleted_traces = self._pg_execute(
            "DELETE FROM traces WHERE project_id = %s AND timestamp < %s",
            (project_id, self.cutoff),
        )

        stats.legacy_pg_scores_deleted += deleted_scores
        stats.legacy_pg_observations_deleted += deleted_observations
        stats.legacy_pg_traces_deleted += deleted_traces

    # ---------- orchestration ----------

    def run_project(self, project_id: str) -> Stats:
        LOG.info("project=%s cutoff=%s retention_days=%s", project_id, self.cutoff.isoformat(), self.retention_days)
        stats = Stats()
        self.trace_phase(project_id, stats)
        self.observation_phase(project_id, stats)
        self.score_phase(project_id, stats)
        self.media_phase(project_id, stats)
        self.legacy_postgres_phase(project_id, stats)
        return stats


def build_pg_conn() -> psycopg.Connection:
    database_url = os.getenv("DATABASE_URL")
    if database_url:
        return psycopg.connect(database_url, autocommit=False)

    host = os.getenv("PGHOST", "postgres")
    port = int(os.getenv("PGPORT", "5432"))
    dbname = os.getenv("PGDATABASE", "postgres")
    user = os.getenv("PGUSER", "postgres")
    password = os.getenv("PGPASSWORD", "postgres")
    return psycopg.connect(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        autocommit=False,
    )


def build_ch_client():
    clickhouse_url = os.getenv("CLICKHOUSE_URL")
    if clickhouse_url:
        parsed = urlparse(clickhouse_url)
        username = os.getenv("CLICKHOUSE_USER") or (parsed.username or "clickhouse")
        password = os.getenv("CLICKHOUSE_PASSWORD") or (parsed.password or "clickhouse")
        database = (parsed.path or "/default").lstrip("/") or "default"
        query = parse_qs(parsed.query)
        if "database" in query and query["database"]:
            database = query["database"][0]
        port = parsed.port or (8443 if parsed.scheme == "https" else 8123)
        secure = parsed.scheme == "https"
        return clickhouse_connect.get_client(
            host=parsed.hostname or "clickhouse",
            port=port,
            username=username,
            password=password,
            database=database,
            secure=secure,
        )

    host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    username = os.getenv("CLICKHOUSE_USER", "clickhouse")
    password = os.getenv("CLICKHOUSE_PASSWORD", "clickhouse")
    database = os.getenv("CLICKHOUSE_DB", "default")
    secure = env_bool("CLICKHOUSE_SECURE", False)
    return clickhouse_connect.get_client(
        host=host,
        port=port,
        username=username,
        password=password,
        database=database,
        secure=secure,
    )


def build_s3_target(kind: str) -> S3Target | None:
    assert kind in {"EVENT", "MEDIA"}
    bucket = os.getenv(f"LANGFUSE_S3_{kind}_UPLOAD_BUCKET", "").strip()
    if not bucket:
        return None

    region = os.getenv(f"LANGFUSE_S3_{kind}_UPLOAD_REGION")
    endpoint = os.getenv(f"LANGFUSE_S3_{kind}_UPLOAD_ENDPOINT")
    access_key = os.getenv(f"LANGFUSE_S3_{kind}_UPLOAD_ACCESS_KEY_ID")
    secret_key = os.getenv(f"LANGFUSE_S3_{kind}_UPLOAD_SECRET_ACCESS_KEY")
    force_path_style = env_bool(f"LANGFUSE_S3_{kind}_UPLOAD_FORCE_PATH_STYLE", False)

    return S3Target(
        bucket=bucket,
        region=region,
        endpoint=endpoint,
        access_key=access_key,
        secret_key=secret_key,
        force_path_style=force_path_style,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Langfuse OSS retention job")
    parser.add_argument("--days", type=int, default=int(os.getenv("RETENTION_DAYS", "30")))
    parser.add_argument("--batch-size", type=int, default=int(os.getenv("RETENTION_BATCH_SIZE", "500")))
    parser.add_argument(
        "--projects",
        type=str,
        default=os.getenv("RETENTION_PROJECT_IDS", ""),
        help="Comma-separated project IDs; default is all active projects",
    )
    parser.add_argument("--dry-run", action="store_true", default=env_bool("RETENTION_DRY_RUN", False))
    parser.add_argument(
        "--cleanup-legacy-postgres",
        action="store_true",
        default=env_bool("RETENTION_CLEANUP_LEGACY_POSTGRES", False),
        help="Also delete from legacy Postgres traces/observations/scores tables used by older upgrades",
    )
    parser.add_argument(
        "--loop",
        action="store_true",
        default=env_bool("RETENTION_LOOP", False),
        help="Run forever and sleep between successful or failed retention passes",
    )
    parser.add_argument(
        "--interval-seconds",
        type=int,
        default=int(os.getenv("RETENTION_INTERVAL_SECONDS", "86400")),
        help="Sleep interval used with --loop",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default=os.getenv("RETENTION_LOG_LEVEL", "INFO"),
    )
    return parser.parse_args()


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )


def run_once(args: argparse.Namespace) -> int:
    explicit_projects = [p.strip() for p in args.projects.split(",") if p.strip()] or None

    if env_bool("LANGFUSE_USE_AZURE_BLOB", False):
        LOG.error("LANGFUSE_USE_AZURE_BLOB=true is not supported by this script. This implementation targets the default S3/MinIO object storage path used by the Docker Compose stack.")
        return 2

    pg = build_pg_conn()
    ch = build_ch_client()
    try:
        # Make ClickHouse ALTER ... DELETE wait for mutation completion to avoid re-reading
        try:
            ch.command("SET mutations_sync = 2")
        except Exception as exc:  # pragma: no cover - safe fallback
            LOG.warning("Could not set ClickHouse mutations_sync=2: %s", exc)

        event_s3 = build_s3_target("EVENT")
        media_s3 = build_s3_target("MEDIA")

        job = RetentionJob(
            pg_conn=pg,
            ch_client=ch,
            event_s3=event_s3,
            media_s3=media_s3,
            retention_days=args.days,
            batch_size=args.batch_size,
            dry_run=args.dry_run,
            cleanup_legacy_postgres=args.cleanup_legacy_postgres,
            experimental_events=env_bool("LANGFUSE_EXPERIMENT_INSERT_INTO_EVENTS_TABLE", False),
            blob_file_log_enabled=env_bool("LANGFUSE_ENABLE_BLOB_STORAGE_FILE_LOG", True),
        )

        projects = job.get_projects(explicit_projects)
        if not projects:
            LOG.info("No projects found; nothing to do")
            return 0

        total = Stats()
        for project_id in projects:
            project_stats = job.run_project(project_id)
            LOG.info(
                "project=%s result traces=%s observations=%s scores=%s media=%s media_objects=%s "
                "event_objects=%s blob_file_log_rows=%s trace_media_links=%s observation_media_links=%s "
                "legacy_pg_traces=%s legacy_pg_observations=%s legacy_pg_scores=%s",
                project_id,
                project_stats.traces_deleted,
                project_stats.observations_deleted,
                project_stats.scores_deleted,
                project_stats.media_deleted,
                project_stats.media_objects_deleted,
                project_stats.event_objects_deleted,
                project_stats.blob_file_log_rows_deleted,
                project_stats.trace_media_links_deleted,
                project_stats.observation_media_links_deleted,
                project_stats.legacy_pg_traces_deleted,
                project_stats.legacy_pg_observations_deleted,
                project_stats.legacy_pg_scores_deleted,
            )
            for field_name in total.__dataclass_fields__:
                setattr(total, field_name, getattr(total, field_name) + getattr(project_stats, field_name))

        LOG.info(
            "TOTAL traces=%s observations=%s scores=%s media=%s media_objects=%s "
            "event_objects=%s blob_file_log_rows=%s trace_media_links=%s observation_media_links=%s "
            "legacy_pg_traces=%s legacy_pg_observations=%s legacy_pg_scores=%s dry_run=%s",
            total.traces_deleted,
            total.observations_deleted,
            total.scores_deleted,
            total.media_deleted,
            total.media_objects_deleted,
            total.event_objects_deleted,
            total.blob_file_log_rows_deleted,
            total.trace_media_links_deleted,
            total.observation_media_links_deleted,
            total.legacy_pg_traces_deleted,
            total.legacy_pg_observations_deleted,
            total.legacy_pg_scores_deleted,
            args.dry_run,
        )
        return 0
    finally:
        try:
            pg.close()
        except Exception:
            pass
        try:
            ch.close()
        except Exception:
            pass


def main() -> int:
    args = parse_args()
    configure_logging(args.log_level)

    if args.days < 1:
        LOG.error("--days must be >= 1")
        return 2
    if args.batch_size < 1:
        LOG.error("--batch-size must be >= 1")
        return 2
    if args.interval_seconds < 1:
        LOG.error("--interval-seconds must be >= 1")
        return 2

    if not args.loop:
        return run_once(args)

    iteration = 0
    while True:
        iteration += 1
        started_at = utcnow()
        LOG.info(
            "Starting retention loop iteration=%s days=%s batch_size=%s interval_seconds=%s dry_run=%s",
            iteration,
            args.days,
            args.batch_size,
            args.interval_seconds,
            args.dry_run,
        )
        try:
            exit_code = run_once(args)
            LOG.info("Finished retention loop iteration=%s exit_code=%s duration_seconds=%.3f",
                     iteration, exit_code, (utcnow() - started_at).total_seconds())
        except Exception:
            LOG.exception("Retention loop iteration=%s failed", iteration)
            exit_code = 1

        LOG.info("Sleeping for %s second(s) before next retention iteration", args.interval_seconds)
        time.sleep(args.interval_seconds)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        LOG.warning("Interrupted")
        raise SystemExit(130)
