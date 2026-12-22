# Databricks notebook source
# MAGIC %md
# MAGIC # 02b_expire_jobs — Live Data Job Market Lakehouse (Phase 5)
# MAGIC
# MAGIC Expires silver jobs that have genuinely disappeared, exactly as
# MAGIC approved in the Phase 5 pack (partial Workday coverage accepted):
# MAGIC
# MAGIC - **Source-success timeline** is built from every manifest registered
# MAGIC   in `processed_files` (`status = 'manifest'`), read from the UC
# MAGIC   Volume. A source succeeded in a run iff HTTP 200 with no error note
# MAGIC   (`final_status = 'success'` where present). HTTP 429,
# MAGIC   `deferred_429`, any error, a missing manifest/entry, and
# MAGIC   HTTP-200-but-empty SmartRecruiters responses carrying an error note
# MAGIC   are **not** success.
# MAGIC - Manifest labels map back to silver `source` values:
# MAGIC   `arbeitnow:page1/page2` -> `arbeitnow` (success if either page
# MAGIC   succeeded with `jobs_scanned > 0`); `greenhouse_eu:`/`lever_eu:`
# MAGIC   labels map to the `greenhouse:`/`lever:` source the parsers emit.
# MAGIC - **Rule:** an `active` or `duplicate` row expires only when its own
# MAGIC   source succeeded in the **2 most recent consecutive runs** after
# MAGIC   `last_seen_at`, the job has **no observation** in either run, and
# MAGIC   **>= 48 hours** have passed since `last_seen_at` at evaluation
# MAGIC   time. Any source failure/429/deferral/missing entry breaks the
# MAGIC   streak (counter resets), so Workday jobs essentially never expire
# MAGIC   while the GitHub runner IP is rate-limited — absence of evidence
# MAGIC   from a blocked source is not evidence of closure.
# MAGIC - Canonical and duplicate rows are each evaluated against **their
# MAGIC   own** source. Skills rows are kept (history); gold excludes
# MAGIC   expired rows by status.
# MAGIC - **Writes:** one `EXPIRED` event per job (anti-join on
# MAGIC   `job_key + event_type + event date`, so reruns add +0), inserted
# MAGIC   **before** the status update so a crash between the two heals on
# MAGIC   rerun instead of losing the event. Then
# MAGIC   `status = 'expired'` on `silver_jobs_current`. One `audit_runs`
# MAGIC   row per run.
# MAGIC - Reactivation is silver's job: `02_transform_silver` flips an
# MAGIC   expired row back on re-observation and emits `REPOSTED`.
# MAGIC
# MAGIC Widgets: `target_schema` (default `jobs`; synthetic tests use a
# MAGIC throwaway schema), `evaluation_at` (optional ISO-8601 UTC timestamp;
# MAGIC empty = now). The evaluation widget exists so synthetic tests can
# MAGIC prove the 48h rule without waiting two days; scheduled runs leave
# MAGIC it empty. Pure helpers are importable/testable locally
# MAGIC (`tests/test_expiry.py`); PySpark is only imported in the run path.
# MAGIC Data is tiny (hundreds of rows), so timeline/rule evaluation happens
# MAGIC on the driver; writes are Spark DataFrames + Delta UPDATE.

# COMMAND ----------

import json
import re
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone

CATALOG = "data_job_market"
NOTEBOOK_NAME = "02b_expire_jobs"
EXPIRY_MIN_AGE = timedelta(hours=48)
REQUIRED_CONSECUTIVE_SUCCESSES = 2
EXPIRABLE_STATUSES = ("active", "duplicate")
# Manifest label prefixes whose silver `source` uses the base ATS name
# (parsers emit greenhouse:/lever: regardless of the EU board host).
LABEL_PREFIX_MAP = {"greenhouse_eu": "greenhouse", "lever_eu": "lever"}


# COMMAND ----------
# MAGIC %md
# MAGIC ## Pure helpers (no Spark; unit-tested locally in `tests/test_expiry.py`)

# COMMAND ----------

def canonical_json(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, default=str)


def as_utc(value):
    """Spark timestamps come back naive (session UTC); fetcher timestamps
    are UTC. Treat naive as UTC, convert aware to UTC."""
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def parse_timestamp(value):
    """ISO-8601 (tolerating 'Z') or datetime -> aware UTC datetime."""
    if isinstance(value, datetime):
        return as_utc(value)
    text = str(value or "").strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    return as_utc(datetime.fromisoformat(text))


def validate_params(target_schema, evaluation_at):
    """target_schema enters SQL identifiers: plain identifier only.
    evaluation_at empty -> None (caller substitutes now UTC)."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", target_schema or ""):
        raise ValueError(f"invalid target_schema: {target_schema!r}")
    evaluation_at = (evaluation_at or "").strip()
    parsed = parse_timestamp(evaluation_at) if evaluation_at else None
    return target_schema, parsed


def map_source_label(label):
    """Manifest source label -> silver `source` value."""
    text = str(label or "")
    if re.fullmatch(r"arbeitnow:page\d+", text):
        return "arbeitnow"
    prefix, sep, rest = text.partition(":")
    if sep and prefix in LABEL_PREFIX_MAP:
        return f"{LABEL_PREFIX_MAP[prefix]}:{rest}"
    return text


def entry_succeeded(entry):
    """One manifest source entry: success iff HTTP 200, no error note,
    not deferred, and final_status success where present. Arbeitnow
    pages additionally need jobs_scanned > 0 (an empty page proves
    nothing about jobs that were on the other page)."""
    if not isinstance(entry, dict):
        return False
    if entry.get("deferred"):
        return False
    final_status = entry.get("final_status")
    if final_status is not None and final_status != "success":
        return False
    if entry.get("http_status") != 200 or entry.get("error"):
        return False
    if re.fullmatch(r"arbeitnow:page\d+", str(entry.get("source") or "")):
        return (entry.get("jobs_scanned") or 0) > 0
    return True


def build_source_timeline(manifests):
    """manifests: list of manifest dicts (each with fetched_at + sources).

    Returns (runs, timeline):
    - runs: sorted list of run fetched_at datetimes (one per distinct
      fetched_at; manifests sharing a fetched_at merge into one run).
    - timeline: {silver_source: {fetched_at: succeeded_bool}} covering
      every run for every source seen in any manifest; a source missing
      from a run is False for that run (missing != success).
    Manifests without a parseable fetched_at are skipped (the caller
    records them as errors); they cannot be placed on the timeline."""
    by_run = {}
    for manifest in manifests or []:
        if not isinstance(manifest, dict):
            continue
        try:
            fetched_at = parse_timestamp(manifest.get("fetched_at"))
        except (TypeError, ValueError):
            continue
        if fetched_at is None:
            continue
        by_run.setdefault(fetched_at, []).extend(
            manifest.get("sources") or [])
    runs = sorted(by_run)
    timeline = {}
    for fetched_at in runs:
        # Multiple entries can map to one silver source in a run
        # (arbeitnow pages): success if any mapped entry succeeded.
        run_success = {}
        for entry in by_run[fetched_at]:
            if not isinstance(entry, dict):
                continue
            source = map_source_label(entry.get("source"))
            run_success[source] = (run_success.get(source, False)
                                   or entry_succeeded(entry))
        for source, succeeded in run_success.items():
            timeline.setdefault(source, {})[fetched_at] = succeeded
    for source in timeline:
        for fetched_at in runs:
            timeline[source].setdefault(fetched_at, False)
    return runs, timeline


def evaluate_expiry(job, runs, timeline, observed_ats, evaluation_at):
    """Apply the pack rule to one silver row.

    job: dict with job_key/source/status/last_seen_at.
    runs/timeline: from build_source_timeline.
    observed_ats: iterable of this job's observation timestamps.
    Returns (expire: bool, reason: str, streak: int)."""
    if job.get("status") == "expired":
        return False, "already_expired", 0
    if job.get("status") not in EXPIRABLE_STATUSES:
        return False, f"status_not_expirable:{job.get('status')}", 0
    try:
        last_seen_at = parse_timestamp(job.get("last_seen_at"))
    except (TypeError, ValueError):
        last_seen_at = None
    if last_seen_at is None:
        return False, "missing_last_seen_at", 0
    evaluation_at = as_utc(evaluation_at)
    if evaluation_at - last_seen_at < EXPIRY_MIN_AGE:
        return False, "age_lt_48h", 0
    source_runs = timeline.get(job.get("source"), {})
    # Runs strictly after last_seen_at, up to evaluation time. A run at
    # exactly last_seen_at is the run that saw the job, not an absence.
    relevant = [fetched_at for fetched_at in runs
                if last_seen_at < fetched_at <= evaluation_at]
    if not relevant:
        return False, "no_source_runs_after_last_seen", 0
    observed = {as_utc(ts) for ts in (observed_ats or [])}
    streak = 0
    for fetched_at in reversed(relevant):
        if fetched_at in observed:
            break
        if not source_runs.get(fetched_at, False):
            break
        streak += 1
    if streak >= REQUIRED_CONSECUTIVE_SUCCESSES:
        return True, "absent_2_consecutive_successful_runs_age_ge_48h", streak
    latest = relevant[-1]
    if latest in observed:
        reason = "observed_in_latest_run"
    elif not source_runs.get(latest, False):
        reason = "latest_source_run_not_success"
    else:
        reason = "fewer_than_2_consecutive_successful_absent_runs"
    return False, reason, streak


def expired_event_row(job, evaluation_at, streak):
    """EXPIRED event tuple in silver_job_events column order."""
    return (job["job_key"], "EXPIRED", as_utc(evaluation_at),
            ["status"], canonical_json({"status": job.get("status")}),
            canonical_json({
                "status": "expired",
                "source": job.get("source"),
                "last_seen_at": str(job.get("last_seen_at")),
                "consecutive_successful_absent_runs": streak,
            }))


def event_already_recorded(existing_events, job_key, event_type,
                           event_at):
    """Anti-join predicate: same job + type + event DATE already in
    silver_job_events. existing_events: iterable of
    (job_key, event_type, event_at) tuples/dicts."""
    event_date = as_utc(event_at).date()
    for existing in existing_events or []:
        if isinstance(existing, dict):
            key = existing.get("job_key")
            kind = existing.get("event_type")
            at = existing.get("event_at")
        else:
            key, kind, at = existing
        if key == job_key and kind == event_type and at is not None \
                and as_utc(at).date() == event_date:
            return True
    return False


# COMMAND ----------
# MAGIC %md
# MAGIC ## Spark run path (Databricks only)

# COMMAND ----------

def _get_widgets(dbutils):
    defaults = {"target_schema": "jobs", "evaluation_at": ""}
    values = {}
    for name, default in defaults.items():
        try:
            dbutils.widgets.text(name, default)
        except Exception:
            pass  # widget already exists (e.g. set by a job/scheduler)
        try:
            values[name] = dbutils.widgets.get(name)
        except Exception:
            values[name] = default
    return validate_params(values["target_schema"],
                           values["evaluation_at"])


def _schemas():
    from pyspark.sql.types import (ArrayType, LongType, StringType,
                                   StructField, StructType, TimestampType)
    events = StructType([
        StructField("job_key", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_at", TimestampType(), True),
        StructField("changed_fields", ArrayType(StringType()), True),
        StructField("old_value", StringType(), True),
        StructField("new_value", StringType(), True),
    ])
    audit = StructType([
        StructField("run_id", StringType(), False),
        StructField("started_at", TimestampType(), True),
        StructField("finished_at", TimestampType(), True),
        StructField("files_processed", LongType(), True),
        StructField("rows_in", LongType(), True),
        StructField("rows_out", LongType(), True),
        StructField("rows_quarantined", LongType(), True),
        StructField("duplicates_removed", LongType(), True),
        StructField("status", StringType(), True),
        StructField("detail", StringType(), True),
    ])
    return events, audit


def _load_manifests(spark, schema):
    """Every registered manifest from the Volume (driver open()).
    Returns (manifests, errors); unreadable/unparseable manifests are
    recorded as errors and excluded from the timeline — a missing
    manifest is never success evidence."""
    paths = [row.file_path for row in spark.sql(
        f"SELECT DISTINCT file_path FROM {schema}.processed_files "
        f"WHERE status = 'manifest'").collect()]
    manifests, errors = [], []
    for path in paths:
        try:
            with open(path, "rb") as handle:
                manifest = json.loads(handle.read().decode("utf-8"))
            if parse_timestamp(manifest.get("fetched_at")) is None:
                errors.append(f"{path}: manifest has no parseable "
                              f"fetched_at; excluded from timeline")
                continue
            manifests.append(manifest)
        except Exception as exc:
            errors.append(f"{path}: {type(exc).__name__}: {exc}")
    return manifests, errors


def main(spark, dbutils):
    target_schema, evaluation_widget = _get_widgets(dbutils)
    schema = f"{CATALOG}.{target_schema}"
    current_table = f"{schema}.silver_jobs_current"
    events_table = f"{schema}.silver_job_events"
    observations_table = f"{schema}.silver_job_observations"
    audit_table = f"{schema}.audit_runs"
    events_schema, audit_schema = _schemas()

    run_id = str(uuid.uuid4())
    started_at = datetime.now(timezone.utc)
    evaluation_at = evaluation_widget or started_at
    stats = dict(files_processed=0, rows_in=0, rows_out=0,
                 rows_quarantined=0, duplicates_removed=0)
    detail = {"notebook": NOTEBOOK_NAME, "target_schema": target_schema,
              "evaluation_at": evaluation_at.isoformat(), "errors": []}
    status = "success"

    try:
        manifests, manifest_errors = _load_manifests(spark, schema)
        stats["files_processed"] = len(manifests)
        if manifest_errors:
            detail["manifest_errors"] = manifest_errors
        runs, timeline = build_source_timeline(manifests)
        detail["manifest_runs"] = [run.isoformat() for run in runs]
        print(f"manifests={len(manifests)} runs={len(runs)} "
              f"sources_on_timeline={len(timeline)} "
              f"evaluation_at={evaluation_at.isoformat()}")
        for error in manifest_errors:
            print(f"manifest error: {error}")

        jobs = [row.asDict() for row in spark.table(current_table)
                .select("job_key", "source", "status", "last_seen_at",
                        "duplicate_of_job_key").collect()]
        observed_by_key = {}
        for row in spark.table(observations_table) \
                .select("job_key", "observed_at").collect():
            observed_by_key.setdefault(row.job_key, []).append(
                row.observed_at)

        candidates = [job for job in jobs
                      if job.get("status") in EXPIRABLE_STATUSES]
        stats["rows_in"] = len(candidates)
        to_expire, skip_reasons = [], Counter()
        for job in jobs:
            expire, reason, streak = evaluate_expiry(
                job, runs, timeline,
                observed_by_key.get(job["job_key"], []), evaluation_at)
            if expire:
                to_expire.append((job, streak))
            else:
                skip_reasons[reason] += 1
        detail["candidates"] = len(candidates)
        detail["expired"] = len(to_expire)
        detail["skipped_reasons"] = dict(skip_reasons)
        print(f"candidates={len(candidates)} "
              f"to_expire={len(to_expire)} skipped={dict(skip_reasons)}")

        if to_expire:
            # Events FIRST (anti-join on job+type+event date), then the
            # status update: a crash in between heals on rerun.
            staged = [expired_event_row(job, evaluation_at, streak)
                      for job, streak in to_expire]
            staged_df = spark.createDataFrame(staged, events_schema)
            staged_df.createOrReplaceTempView("staged_expired_events")
            existing = spark.sql(f"""
                SELECT job_key, event_type, DATE(event_at) AS event_date
                FROM {events_table}""").distinct()
            from pyspark.sql import functions as _F
            fresh = staged_df.withColumn(
                "event_date", _F.to_date("event_at")) \
                .join(existing, on=["job_key", "event_type", "event_date"],
                      how="left_anti") \
                .drop("event_date")
            events_added = fresh.count()
            if events_added:
                fresh.write.format("delta").mode("append") \
                    .saveAsTable(events_table)

            from pyspark.sql.types import StringType, StructField, \
                StructType
            spark.createDataFrame(
                [(job["job_key"],) for job, _streak in to_expire],
                StructType([StructField("job_key", StringType(), False)])) \
                .createOrReplaceTempView("jobs_to_expire")
            spark.sql(f"""
                UPDATE {current_table}
                SET status = 'expired'
                WHERE job_key IN (SELECT job_key FROM jobs_to_expire)
                  AND status IN ('active', 'duplicate')""")
            detail["events_added"] = events_added
            print(f"expired={len(to_expire)} events_added={events_added}")
        else:
            detail["events_added"] = 0
        stats["rows_out"] = len(to_expire)
        stats["duplicates_removed"] = sum(
            1 for job, _streak in to_expire
            if job.get("duplicate_of_job_key"))
    except Exception as exc:
        status = "failed"
        detail["errors"].append(f"{type(exc).__name__}: {exc}")
        raise
    finally:
        audit_row = [(run_id, started_at, datetime.now(timezone.utc),
                      stats["files_processed"], stats["rows_in"],
                      stats["rows_out"], stats["rows_quarantined"],
                      stats["duplicates_removed"], status,
                      canonical_json(detail))]
        spark.createDataFrame(audit_row, audit_schema) \
            .write.format("delta").mode("append").saveAsTable(audit_table)
        print(f"audit_runs: run_id={run_id} status={status} stats={stats}")
        print(f"{current_table} status counts: " + str({
            row.status: row.n for row in spark.sql(
                f"SELECT status, COUNT(*) AS n FROM {current_table} "
                f"GROUP BY status").collect()}))
    return stats


# COMMAND ----------

# Databricks runs notebook cells with __name__ == "__main__" and injected
# `spark`/`dbutils` globals. Local imports (unit tests) have neither, so
# importing this file never starts a run.
if __name__ == "__main__":
    _spark = globals().get("spark")
    _dbutils = globals().get("dbutils")
    if _spark is None:
        from pyspark.sql import SparkSession
        _spark = SparkSession.getActiveSession()
    if _spark is not None and _dbutils is not None:
        main(_spark, _dbutils)
    else:
        print("02b_expire_jobs: no Spark/dbutils session; nothing run "
              "(local import or syntax check).")
