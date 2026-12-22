# Databricks notebook source
# MAGIC %md
# MAGIC # 01_ingest_bronze — Live Data Job Market Lakehouse (Phase 3)
# MAGIC
# MAGIC Loads landed per-source JSON envelopes from the UC Volume into
# MAGIC `data_job_market.<target_schema>.bronze_jobs_raw`, exactly as approved
# MAGIC in the Phase 3 pack:
# MAGIC
# MAGIC - A partition (`raw/dt=<date>/hour=<hh>/`) is eligible only when its
# MAGIC   `_manifest.json` exists with `upload.status = "complete"` (the manifest
# MAGIC   is uploaded last by the fetcher, so it is the completeness marker).
# MAGIC - Every file in `upload.files` is SHA-256-verified against the manifest
# MAGIC   and its envelope job count checked **before anything from that
# MAGIC   partition loads**. A hash/count mismatch stops that partition with the
# MAGIC   exact error; nothing from it is loaded.
# MAGIC - `processed_files` (keyed by `file_path + sha256`) is the idempotency
# MAGIC   registry. The manifest itself is registered (`status = "manifest"`,
# MAGIC   `rows_loaded = 0`) so auto-discovery never re-offers a finished
# MAGIC   partition. Rerunning this notebook adds +0 data rows.
# MAGIC - Corrupt envelopes / jobs missing `source_job_id` or `title` go to
# MAGIC   `silver_quarantine`; valid jobs in the same file still load.
# MAGIC - One `audit_runs` row per run. No gold, no expiry, no schedule.
# MAGIC
# MAGIC Widgets: `target_schema` (default `jobs`; synthetic tests use a
# MAGIC throwaway schema), `dt` + `hour` (optional; both or neither),
# MAGIC `max_partitions` (default 4). With no `dt`/`hour`, unprocessed
# MAGIC manifests are auto-discovered oldest first.
# MAGIC
# MAGIC Data volume is tiny (hundreds of rows/run), so manifest discovery,
# MAGIC hashing and envelope parsing happen on the driver with the standard
# MAGIC library; all table writes are Spark DataFrames with explicit schemas
# MAGIC and anti-joins. Pure helpers below are importable/testable locally —
# MAGIC PySpark is only imported inside the run path.

# COMMAND ----------

import glob
import hashlib
import json
import os
import re
import uuid
from datetime import datetime, timezone

CATALOG = "data_job_market"
VOLUME_RAW_ROOT = "/Volumes/data_job_market/jobs/landing/raw"
NOTEBOOK_NAME = "01_ingest_bronze"


# COMMAND ----------
# MAGIC %md
# MAGIC ## Pure helpers (no Spark; unit-tested locally in `tests/test_notebooks.py`)

# COMMAND ----------

def canonical_json(obj):
    """Deterministic JSON encoding used for payload storage + hashing."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, default=str)


def sha256_hex(data):
    if isinstance(data, str):
        data = data.encode("utf-8")
    return hashlib.sha256(data).hexdigest()


def payload_hash(job):
    return sha256_hex(canonical_json(job))


def ingestion_id(file_path, source_job_id, job_payload_hash):
    """Deterministic bronze row identity (pack-specified)."""
    return sha256_hex(f"{file_path}|{source_job_id}|{job_payload_hash}")


def manifest_eligible(manifest):
    """Completeness gate. Returns (eligible: bool, reason: str)."""
    if not isinstance(manifest, dict):
        return False, "manifest is not a JSON object"
    upload = manifest.get("upload")
    if not isinstance(upload, dict):
        return False, "manifest has no upload object"
    if upload.get("status") != "complete":
        return False, f"upload.status is {upload.get('status')!r}, not 'complete'"
    files = upload.get("files")
    if not isinstance(files, list):
        return False, "upload.files is not a list"
    for entry in files:
        if not isinstance(entry, dict) or not entry.get("path") \
                or not entry.get("sha256"):
            return False, f"upload.files entry missing path/sha256: {entry!r}"
    return True, "complete"


def parse_fetched_at(value):
    """Envelope fetched_at is UTC ISO-8601 from the fetcher; tolerate 'Z'."""
    if isinstance(value, datetime):
        return value
    text = str(value or "").strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def validate_params(target_schema, dt, hour, max_partitions):
    """Validate widget values; target_schema goes into SQL identifiers, so
    it is restricted to a plain identifier (no injection surface)."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", target_schema or ""):
        raise ValueError(f"invalid target_schema: {target_schema!r}")
    dt = (dt or "").strip()
    hour = (hour or "").strip()
    if bool(dt) != bool(hour):
        raise ValueError("dt and hour must be given together, or both empty")
    if dt:
        datetime.strptime(dt, "%Y-%m-%d")  # raises on bad format
        if not re.fullmatch(r"([01]\d|2[0-3])", hour):
            raise ValueError(f"invalid hour (want HH 00-23): {hour!r}")
    max_partitions = int(max_partitions)
    if not 1 <= max_partitions <= 24:
        raise ValueError(f"max_partitions must be 1..24, got {max_partitions}")
    return target_schema, dt, hour, max_partitions


def partition_sort_key(manifest_path):
    """Oldest partition first, from .../dt=YYYY-MM-DD/hour=HH/_manifest.json."""
    match = re.search(r"/dt=(\d{4}-\d{2}-\d{2})/hour=(\d{2})/", manifest_path)
    return (match.group(1), match.group(2)) if match else ("9999-99-99", "99")


def split_envelope_jobs(envelope):
    """Return (valid_jobs, quarantined) where quarantined is a list of
    (payload_obj_or_text, reject_reason). Envelope-level corruption yields
    no valid jobs and one quarantine entry for the whole envelope."""
    if not isinstance(envelope, dict):
        return [], [(envelope, "envelope is not a JSON object")]
    jobs = envelope.get("jobs")
    if not isinstance(jobs, list):
        return [], [(envelope, "envelope jobs is not an array")]
    valid, quarantined = [], []
    for job in jobs:
        if not isinstance(job, dict):
            quarantined.append((job, "job is not a JSON object"))
        elif not str(job.get("source_job_id") or "").strip():
            quarantined.append((job, "job missing source_job_id"))
        elif not str(job.get("title") or "").strip():
            quarantined.append((job, "job missing title"))
        else:
            valid.append(job)
    return valid, quarantined


# COMMAND ----------
# MAGIC %md
# MAGIC ## Spark run path (Databricks only)

# COMMAND ----------

def _get_widgets(dbutils):
    defaults = {"target_schema": "jobs", "dt": "", "hour": "",
                "max_partitions": "4"}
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
    return validate_params(values["target_schema"], values["dt"],
                           values["hour"], values["max_partitions"])


def _schemas():
    from pyspark.sql.types import (LongType, StringType, StructField,
                                   StructType, TimestampType)
    bronze = StructType([
        StructField("ingestion_id", StringType(), False),
        StructField("source", StringType(), True),
        StructField("source_file", StringType(), True),
        StructField("fetched_at", TimestampType(), True),
        StructField("ingested_at", TimestampType(), True),
        StructField("source_job_id", StringType(), True),
        StructField("payload_json", StringType(), True),
        StructField("payload_hash", StringType(), True),
    ])
    registry = StructType([
        StructField("file_path", StringType(), True),
        StructField("sha256", StringType(), True),
        StructField("source", StringType(), True),
        StructField("rows_loaded", LongType(), True),
        StructField("processed_at", TimestampType(), True),
        StructField("status", StringType(), True),
    ])
    quarantine = StructType([
        StructField("payload", StringType(), True),
        StructField("reject_reason", StringType(), True),
        StructField("source", StringType(), True),
        StructField("quarantined_at", TimestampType(), True),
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
    return bronze, registry, quarantine, audit


def _append_anti_join(spark, rows, schema, table, key_columns):
    """Append rows whose key is not already in table. Returns rows added."""
    if not rows:
        return 0
    staged = spark.createDataFrame(rows, schema)
    existing = spark.table(table).select(*key_columns).distinct()
    fresh = staged.join(existing, on=key_columns, how="left_anti")
    count = fresh.count()
    if count:
        fresh.write.format("delta").mode("append").saveAsTable(table)
    return count


def _discover_manifests(dt, hour):
    if dt:
        return [f"{VOLUME_RAW_ROOT}/dt={dt}/hour={hour}/_manifest.json"]
    found = glob.glob(f"{VOLUME_RAW_ROOT}/dt=*/hour=*/_manifest.json")
    return sorted(found, key=partition_sort_key)


def _read_bytes(path):
    with open(path, "rb") as handle:
        return handle.read()


def main(spark, dbutils):
    target_schema, dt, hour, max_partitions = _get_widgets(dbutils)
    schema = f"{CATALOG}.{target_schema}"
    bronze_table = f"{schema}.bronze_jobs_raw"
    registry_table = f"{schema}.processed_files"
    quarantine_table = f"{schema}.silver_quarantine"
    audit_table = f"{schema}.audit_runs"
    bronze_schema, registry_schema, quarantine_schema, audit_schema = _schemas()

    run_id = str(uuid.uuid4())
    started_at = datetime.now(timezone.utc)
    stats = dict(files_processed=0, rows_in=0, rows_out=0,
                 rows_quarantined=0, duplicates_removed=0)
    detail = {"notebook": NOTEBOOK_NAME, "target_schema": target_schema,
              "partitions": [], "skipped_partitions": [], "errors": []}
    status = "success"

    try:
        registered = {(row.file_path, row.sha256) for row in
                      spark.table(registry_table)
                      .select("file_path", "sha256").collect()}

        # ---- select partitions (auto-discovery skips finished ones) ----
        candidates = []
        for manifest_path in _discover_manifests(dt, hour):
            if not os.path.exists(manifest_path):
                raise FileNotFoundError(
                    f"manifest not found (partition incomplete or wrong "
                    f"dt/hour): {manifest_path}")
            manifest_bytes = _read_bytes(manifest_path)
            manifest = json.loads(manifest_bytes.decode("utf-8"))
            eligible, reason = manifest_eligible(manifest)
            if not eligible:
                detail["skipped_partitions"].append(
                    {"manifest": manifest_path, "reason": reason})
                print(f"SKIP {manifest_path}: {reason}")
                continue
            manifest_sha = sha256_hex(manifest_bytes)
            files = manifest["upload"]["files"]
            fully_registered = (manifest_path, manifest_sha) in registered and \
                all((f["path"], f["sha256"]) in registered for f in files)
            if fully_registered and not dt:
                detail["skipped_partitions"].append(
                    {"manifest": manifest_path, "reason": "already processed"})
                continue
            candidates.append((manifest_path, manifest_bytes, manifest))
            if len(candidates) >= max_partitions:
                break

        for manifest_path, manifest_bytes, manifest in candidates:
            files = manifest["upload"]["files"]

            # ---- verify the WHOLE partition before loading any of it ----
            verified = []  # (entry, envelope_or_None, corrupt_reason_or_None)
            for entry in files:
                data = _read_bytes(entry["path"])
                actual_sha = sha256_hex(data)
                if actual_sha != entry["sha256"]:
                    raise ValueError(
                        f"SHA-256 mismatch for {entry['path']}: manifest "
                        f"{entry['sha256']}, actual {actual_sha}; "
                        f"partition {manifest_path} not loaded")
                try:
                    envelope = json.loads(data.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    verified.append((entry, None, f"unparseable envelope: {exc}",
                                 data[:10000].decode("utf-8", "replace")))
                    continue
                if isinstance(envelope, dict) and \
                        isinstance(envelope.get("jobs"), list) and \
                        entry.get("jobs") is not None and \
                        len(envelope["jobs"]) != entry["jobs"]:
                    raise ValueError(
                        f"job count mismatch for {entry['path']}: manifest "
                        f"{entry['jobs']}, envelope {len(envelope['jobs'])}; "
                        f"partition {manifest_path} not loaded")
                verified.append((entry, envelope, None, None))

            # ---- build bronze + quarantine rows for unregistered files ----
            ingested_at = datetime.now(timezone.utc)
            bronze_rows, quarantine_rows, registry_rows = [], [], []
            partition_rows_in = 0
            for entry, envelope, corrupt_reason, raw_text in verified:
                if (entry["path"], entry["sha256"]) in registered:
                    continue  # crash-heal: already loaded + registered
                sources = entry.get("sources") or []
                file_source = ",".join(sources) if sources else None
                if corrupt_reason is not None:
                    quarantine_rows.append((
                        raw_text, corrupt_reason, file_source, ingested_at))
                    registry_rows.append((entry["path"], entry["sha256"],
                                          file_source, 0, ingested_at,
                                          "quarantined"))
                    continue
                fetched_at = parse_fetched_at(
                    envelope.get("fetched_at") or manifest.get("fetched_at"))
                valid_jobs, bad_jobs = split_envelope_jobs(envelope)
                partition_rows_in += len(valid_jobs) + len(bad_jobs)
                for payload, reason in bad_jobs:
                    quarantine_rows.append((
                        payload if isinstance(payload, str)
                        else canonical_json(payload),
                        reason, file_source, ingested_at))
                loaded = 0
                for job in valid_jobs:
                    job_hash = payload_hash(job)
                    bronze_rows.append((
                        ingestion_id(entry["path"], job["source_job_id"],
                                     job_hash),
                        job.get("source") or (sources[0] if sources else None),
                        entry["path"], fetched_at, ingested_at,
                        str(job["source_job_id"]), canonical_json(job),
                        job_hash))
                    loaded += 1
                registry_rows.append((entry["path"], entry["sha256"],
                                      file_source, loaded, ingested_at,
                                      "loaded"))

            # Quarantine first, then bronze, registry LAST: a crash anywhere
            # before the registry insert heals on rerun via anti-joins.
            quarantined = _append_anti_join(
                spark, quarantine_rows, quarantine_schema, quarantine_table,
                ["payload", "reject_reason", "source"])
            inserted = _append_anti_join(
                spark, bronze_rows, bronze_schema, bronze_table,
                ["ingestion_id"])

            manifest_sha = sha256_hex(manifest_bytes)
            if (manifest_path, manifest_sha) not in registered:
                registry_rows.append((manifest_path, manifest_sha, "manifest",
                                      0, ingested_at, "manifest"))
            files_registered = _append_anti_join(
                spark, registry_rows, registry_schema, registry_table,
                ["file_path", "sha256"])

            stats["files_processed"] += files_registered
            stats["rows_in"] += partition_rows_in
            stats["rows_out"] += inserted
            stats["rows_quarantined"] += quarantined
            stats["duplicates_removed"] += max(
                0, partition_rows_in - inserted - quarantined)
            detail["partitions"].append({
                "manifest": manifest_path, "files": len(files),
                "rows_in": partition_rows_in, "bronze_inserted": inserted,
                "quarantined": quarantined,
                "registry_rows_added": files_registered})
            print(f"{manifest_path}: files={len(files)} "
                  f"rows_in={partition_rows_in} bronze_inserted={inserted} "
                  f"quarantined={quarantined} "
                  f"registry_added={files_registered}")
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
        for table in (bronze_table, registry_table, quarantine_table):
            print(f"{table}: {spark.table(table).count()} rows total")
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
        print("01_ingest_bronze: no Spark/dbutils session; nothing run "
              "(local import or syntax check).")
