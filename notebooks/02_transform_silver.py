# Databricks notebook source
# MAGIC %md
# MAGIC # 02_transform_silver — Live Data Job Market Lakehouse (Phase 3)
# MAGIC
# MAGIC Builds silver from bronze for the same `fetched_at` batch(es)
# MAGIC `01_ingest_bronze` just loaded, exactly as approved in the Phase 3 pack:
# MAGIC
# MAGIC - **Identity:** `job_key` = SHA-256(`source|source_job_id`)[:32].
# MAGIC - **Cross-source dedup:** landed `fingerprint` groups probable reposts.
# MAGIC   Within a fingerprint group spanning more than one source, the
# MAGIC   canonical source (earliest `first_seen_at`, then company-ATS/portal
# MAGIC   before job boards, then `job_key`) stays canonical; rows from other
# MAGIC   sources get `duplicate_of_job_key` set + `status = 'duplicate'`.
# MAGIC   Same-source requisitions are **never merged** with each other: if the
# MAGIC   canonical source has several identical-title requisitions, all of them
# MAGIC   stay canonical and other-source rows point at the earliest of them.
# MAGIC - **MERGE** into `silver_jobs_current`: `first_seen_at` never moves,
# MAGIC   `last_seen_at` advances, descriptive fields update only when
# MAGIC   `content_hash` changed. Expiry itself lives in
# MAGIC   `02b_expire_jobs` (Phase 5).
# MAGIC - **Events** (`NEW`/`UPDATED` with `changed_fields`, plus
# MAGIC   `REPOSTED` when the MERGE matches a row whose prior status was
# MAGIC   `expired` — captured before the MERGE, `event_at = fetched_at`,
# MAGIC   anti-join idempotent), **observations**
# MAGIC   (one per job per batch, inserted last as the batch-completion marker)
# MAGIC   and **skills** (rebuilt per affected `job_key`) are all anti-join /
# MAGIC   delete+insert idempotent: rerunning adds +0 data rows.
# MAGIC - Unknown `role_family` (outside DE/DA/Data QA/Other Data) quarantines.
# MAGIC - One `audit_runs` row per run.
# MAGIC
# MAGIC **Batch selection (deterministic):** with `dt`+`hour` widgets, the batch
# MAGIC is the bronze rows whose `source_file` is in that
# MAGIC `dt=<date>/hour=<hh>` partition. Without them, batches are distinct
# MAGIC bronze `fetched_at` values that are not fully observed yet (some
# MAGIC `job_key` in the batch has no observation at that `fetched_at`),
# MAGIC oldest first, up to `max_partitions` batches. Because observations are
# MAGIC written last, a crashed silver run is simply re-offered the same batch
# MAGIC and converges.
# MAGIC
# MAGIC Widgets: `target_schema` (default `jobs`), `dt`, `hour`,
# MAGIC `max_partitions` (default 4). Pure helpers are importable/testable
# MAGIC locally; PySpark is only imported inside the run path. Data is tiny
# MAGIC (hundreds of rows/batch), so payload parsing and dedup ranking happen
# MAGIC on the driver; table writes are Spark DataFrames + Delta MERGE.

# COMMAND ----------

import hashlib
import json
import re
import uuid
from datetime import datetime, timezone

CATALOG = "data_job_market"
NOTEBOOK_NAME = "02_transform_silver"
VALID_ROLE_FAMILIES = ("DE", "DA", "Data QA", "Other Data")
BOARD_SOURCES = ("remotive", "remoteok", "arbeitnow", "jobicy", "himalayas")
ATS_PORTAL_PREFIXES = ("greenhouse", "lever", "ashby", "smartrecruiters",
                       "workable", "rippling", "workday", "oracle",
                       "eightfold")


# COMMAND ----------
# MAGIC %md
# MAGIC ## Pure helpers (no Spark; unit-tested locally in `tests/test_notebooks.py`)

# COMMAND ----------

def canonical_json(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, default=str)


def sha256_hex(data):
    if isinstance(data, str):
        data = data.encode("utf-8")
    return hashlib.sha256(data).hexdigest()


def job_key(source, source_job_id):
    """Pack-specified identity; matches Spark
    substr(sha2(concat(source,'|',source_job_id),256),1,32)."""
    return sha256_hex(f"{source}|{source_job_id}")[:32]


def source_priority(source):
    """Canonical-source ranking: company ATS/portal (0) before unknown (1)
    before job boards (2)."""
    text = str(source or "").lower()
    if text in BOARD_SOURCES:
        return 2
    if any(text == prefix or text.startswith(prefix + ":")
           or text.startswith(prefix + "_")
           for prefix in ATS_PORTAL_PREFIXES):
        return 0
    return 1


def normalize_salary_period(value):
    """Normalise parser salary periods to year|month|hour, else None."""
    text = re.sub(r"[^a-z]+", " ", str(value or "").lower()).strip()
    if not text:
        return None
    if any(word in text for word in ("year", "annual", "annum")):
        return "year"
    if "month" in text:
        return "month"
    if "hour" in text:
        return "hour"
    return None  # e.g. weekly: not in the pack's set, never guessed


def derive_country(segment, city, location_raw):
    """India only when segment/city/location proves it; APAC/worldwide
    remote-India-eligible rows keep country=None rather than guessing."""
    if segment == "india_onsite_hybrid" or city:
        return "India"
    location = str(location_raw or "").lower()
    if re.search(r"\bindia\b", location):
        return "India"
    return None


def parse_posted_at(value):
    """Parse landed posted_at (ISO with offset, date-only, epoch-derived
    ISO, occasional RFC-822). Unparseable -> None, never a load failure."""
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value
    text = str(value).strip()
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except ValueError:
        pass
    for fmt in ("%Y-%m-%d", "%a, %d %b %Y %H:%M:%S %z",
                "%a, %d %b %Y %H:%M:%S %Z", "%Y-%m-%d %H:%M:%S"):
        try:
            parsed = datetime.strptime(text, fmt)
            return parsed if parsed.tzinfo else parsed.replace(
                tzinfo=timezone.utc)
        except ValueError:
            continue
    return None


def _salary_tuple(row):
    return (row.get("salary_min"), row.get("salary_max"),
            row.get("salary_currency"), row.get("salary_period"))


def changed_fields(old, new):
    """Which of title/location/salary/skills/role changed (pack list).
    old/new are silver-shaped dicts."""
    changed = []
    if old.get("title") != new.get("title"):
        changed.append("title")
    if (old.get("city"), old.get("segment")) != \
            (new.get("city"), new.get("segment")):
        changed.append("location")
    if _salary_tuple(old) != _salary_tuple(new):
        changed.append("salary")
    if sorted(old.get("skills") or []) != sorted(new.get("skills") or []):
        changed.append("skills")
    if old.get("role_family") != new.get("role_family"):
        changed.append("role")
    return changed


def reposted_event(old, new, fetched_at):
    """REPOSTED event tuple if the prior silver row was expired and the
    job is re-observed in this batch, else None. Prior status must be
    captured before the MERGE flips it back to active/duplicate.
    event_at = fetched_at, so the events anti-join
    (job_key + event_type + event_at) makes reruns add +0; a rerun also
    sees the already-flipped status and generates nothing."""
    if not old or old.get("status") != "expired":
        return None
    return (new["job_key"], "REPOSTED", fetched_at, ["status"],
            canonical_json({"status": "expired"}),
            canonical_json({"status": "active",
                            "source": new.get("source"),
                            "title": new.get("title")}))


def staged_status(prior_status, duplicate_of, reobserved):
    """Status to stage for a silver row. A re-observed job is
    active/duplicate (expired flips back, with a REPOSTED event); a job
    NOT in this batch keeps 'expired' even if its dedup assignment
    flips — staging must never resurrect an expired job that was not
    actually seen again."""
    if prior_status == "expired" and not reobserved:
        return "expired"
    return "duplicate" if duplicate_of else "active"


def compact_event_values(old, new, fields):
    """old/new compact JSON strings for an UPDATED event."""
    def pick(row):
        values = {}
        for field in fields:
            if field == "location":
                values[field] = {"city": row.get("city"),
                                 "segment": row.get("segment")}
            elif field == "salary":
                values[field] = {"min": row.get("salary_min"),
                                 "max": row.get("salary_max"),
                                 "currency": row.get("salary_currency"),
                                 "period": row.get("salary_period")}
            elif field == "role":
                values[field] = row.get("role_family")
            else:
                values[field] = row.get(field)
        return canonical_json(values)
    return pick(old), pick(new)


def normalize_job(job, fetched_at):
    """Landed job dict -> silver-shaped dict (or raise ValueError to
    quarantine). first_seen_at/last_seen_at/status/duplicate_of_job_key
    are decided by the caller (they depend on existing state + dedup)."""
    role = job.get("role_family")
    if role not in VALID_ROLE_FAMILIES:
        raise ValueError(f"unknown role_family: {role!r}")
    source = job.get("source")
    skills = sorted({str(s).strip() for s in (job.get("skills") or [])
                     if str(s).strip()})
    currency = job.get("salary_currency")
    return {
        "job_key": job_key(source, job.get("source_job_id")),
        "title": job.get("title"),
        "company": job.get("company"),
        "role_family": role,
        "seniority": job.get("seniority"),
        "segment": job.get("segment"),
        "city": job.get("city"),
        "country": derive_country(job.get("segment"), job.get("city"),
                                  job.get("location_raw")),
        "is_remote": bool(job.get("is_remote")),
        "skills": skills,
        "salary_min": _to_float(job.get("salary_min")),
        "salary_max": _to_float(job.get("salary_max")),
        "salary_currency": str(currency).upper() if currency else None,
        "salary_period": normalize_salary_period(job.get("salary_period")),
        "posted_at": parse_posted_at(job.get("posted_at")),
        "source": source,
        "source_url": job.get("source_url"),
        "content_hash": job.get("content_hash"),
        "fingerprint": job.get("fingerprint"),
        "fetched_at": fetched_at,
    }


def _to_float(value):
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def canonical_assignments(rows):
    """rows: dicts with job_key, source, fingerprint, first_seen_at.
    Returns {job_key: duplicate_of_job_key_or_None}.

    Only fingerprint groups spanning >1 source dedup. The canonical source
    is chosen by (earliest first_seen_at among its rows, source_priority,
    source name); every row from that source stays canonical (same-source
    requisitions never merged); rows from other sources point at the
    canonical source's earliest row (first_seen_at, then job_key)."""
    assignments = {row["job_key"]: None for row in rows}
    groups = {}
    for row in rows:
        if row.get("fingerprint"):
            groups.setdefault(row["fingerprint"], []).append(row)
    for group in groups.values():
        sources = {row["source"] for row in group}
        if len(sources) < 2:
            continue
        by_source = {}
        for row in group:
            by_source.setdefault(row["source"], []).append(row)

        def source_rank(source):
            earliest = min(row["first_seen_at"] for row in by_source[source])
            return (earliest, source_priority(source), source)

        canonical_source = min(sources, key=source_rank)
        canonical_row = min(
            by_source[canonical_source],
            key=lambda row: (row["first_seen_at"], row["job_key"]))
        for row in group:
            if row["source"] != canonical_source:
                assignments[row["job_key"]] = canonical_row["job_key"]
    return assignments


def validate_params(target_schema, dt, hour, max_partitions):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", target_schema or ""):
        raise ValueError(f"invalid target_schema: {target_schema!r}")
    dt = (dt or "").strip()
    hour = (hour or "").strip()
    if bool(dt) != bool(hour):
        raise ValueError("dt and hour must be given together, or both empty")
    if dt:
        datetime.strptime(dt, "%Y-%m-%d")
        if not re.fullmatch(r"([01]\d|2[0-3])", hour):
            raise ValueError(f"invalid hour (want HH 00-23): {hour!r}")
    max_partitions = int(max_partitions)
    if not 1 <= max_partitions <= 24:
        raise ValueError(f"max_partitions must be 1..24, got {max_partitions}")
    return target_schema, dt, hour, max_partitions


# COMMAND ----------
# MAGIC %md
# MAGIC ## Spark run path (Databricks only)

# COMMAND ----------

CURRENT_COLUMNS = ["job_key", "title", "company", "role_family", "seniority",
                   "segment", "city", "country", "is_remote", "skills",
                   "salary_min", "salary_max", "salary_currency",
                   "salary_period", "posted_at", "first_seen_at",
                   "last_seen_at", "status", "source", "source_url",
                   "content_hash", "duplicate_of_job_key"]


def _get_widgets(dbutils):
    defaults = {"target_schema": "jobs", "dt": "", "hour": "",
                "max_partitions": "4"}
    values = {}
    for name, default in defaults.items():
        try:
            dbutils.widgets.text(name, default)
        except Exception:
            pass
        try:
            values[name] = dbutils.widgets.get(name)
        except Exception:
            values[name] = default
    return validate_params(values["target_schema"], values["dt"],
                           values["hour"], values["max_partitions"])


def _schemas():
    from pyspark.sql.types import (ArrayType, BooleanType, DoubleType,
                                   LongType, StringType, StructField,
                                   StructType, TimestampType)
    current = StructType([
        StructField("job_key", StringType(), False),
        StructField("title", StringType(), True),
        StructField("company", StringType(), True),
        StructField("role_family", StringType(), True),
        StructField("seniority", StringType(), True),
        StructField("segment", StringType(), True),
        StructField("city", StringType(), True),
        StructField("country", StringType(), True),
        StructField("is_remote", BooleanType(), True),
        StructField("skills", ArrayType(StringType()), True),
        StructField("salary_min", DoubleType(), True),
        StructField("salary_max", DoubleType(), True),
        StructField("salary_currency", StringType(), True),
        StructField("salary_period", StringType(), True),
        StructField("posted_at", TimestampType(), True),
        StructField("first_seen_at", TimestampType(), True),
        StructField("last_seen_at", TimestampType(), True),
        StructField("status", StringType(), True),
        StructField("source", StringType(), True),
        StructField("source_url", StringType(), True),
        StructField("content_hash", StringType(), True),
        StructField("duplicate_of_job_key", StringType(), True),
    ])
    events = StructType([
        StructField("job_key", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_at", TimestampType(), True),
        StructField("changed_fields", ArrayType(StringType()), True),
        StructField("old_value", StringType(), True),
        StructField("new_value", StringType(), True),
    ])
    observations = StructType([
        StructField("job_key", StringType(), True),
        StructField("observed_at", TimestampType(), True),
        StructField("source", StringType(), True),
    ])
    skills = StructType([
        StructField("job_key", StringType(), True),
        StructField("skill", StringType(), True),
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
    return current, events, observations, skills, quarantine, audit


def _append_anti_join(spark, rows, schema, table, key_columns):
    if not rows:
        return 0
    staged = spark.createDataFrame(rows, schema)
    existing = spark.table(table).select(*key_columns).distinct()
    fresh = staged.join(existing, on=key_columns, how="left_anti")
    count = fresh.count()
    if count:
        fresh.write.format("delta").mode("append").saveAsTable(table)
    return count


def _select_batches(spark, schema, dt, hour, max_partitions):
    """Return list of fetched_at datetimes to process, oldest first."""
    bronze = f"{schema}.bronze_jobs_raw"
    if dt:
        rows = spark.sql(
            f"SELECT DISTINCT fetched_at FROM {bronze} "
            f"WHERE source_file LIKE '%/dt={dt}/hour={hour}/%' "
            f"ORDER BY fetched_at").collect()
        return [row.fetched_at for row in rows][:max_partitions]
    # Auto: batches not fully observed yet. job_key recomputed in SQL must
    # match job_key() above: substr(sha2(source|source_job_id, 256), 1, 32).
    rows = spark.sql(f"""
        WITH bronze_keys AS (
          SELECT fetched_at,
                 substr(sha2(concat(source, '|', source_job_id), 256), 1, 32)
                   AS job_key
          FROM {bronze}
        ),
        batch_sizes AS (
          SELECT fetched_at, COUNT(DISTINCT job_key) AS keys_in_batch
          FROM bronze_keys GROUP BY fetched_at
        ),
        observed AS (
          SELECT b.fetched_at, COUNT(DISTINCT b.job_key) AS keys_observed
          FROM bronze_keys b
          JOIN {schema}.silver_job_observations o
            ON o.job_key = b.job_key AND o.observed_at = b.fetched_at
          GROUP BY b.fetched_at
        )
        SELECT s.fetched_at
        FROM batch_sizes s
        LEFT JOIN observed o ON o.fetched_at = s.fetched_at
        WHERE COALESCE(o.keys_observed, 0) < s.keys_in_batch
        ORDER BY s.fetched_at
        LIMIT {int(max_partitions)}
    """).collect()
    return [row.fetched_at for row in rows]


def _merge_current(spark, staged_rows, current_schema, current_table):
    staged = spark.createDataFrame(staged_rows, current_schema)
    staged.createOrReplaceTempView("staged_silver_current")
    descriptive = ["title", "company", "role_family", "seniority", "segment",
                   "city", "country", "is_remote", "skills", "salary_min",
                   "salary_max", "salary_currency", "salary_period",
                   "posted_at", "source", "source_url"]
    updates = ",\n          ".join(
        f"t.{col} = CASE WHEN t.content_hash <> s.content_hash "
        f"THEN s.{col} ELSE t.{col} END" for col in descriptive)
    spark.sql(f"""
        MERGE INTO {current_table} t
        USING staged_silver_current s
        ON t.job_key = s.job_key
        WHEN MATCHED THEN UPDATE SET
          {updates},
          t.content_hash = s.content_hash,
          t.last_seen_at = GREATEST(t.last_seen_at, s.last_seen_at),
          t.status = s.status,
          t.duplicate_of_job_key = s.duplicate_of_job_key
        WHEN NOT MATCHED THEN INSERT ({", ".join(CURRENT_COLUMNS)})
          VALUES ({", ".join("s." + col for col in CURRENT_COLUMNS)})
    """)


def main(spark, dbutils):
    target_schema, dt, hour, max_partitions = _get_widgets(dbutils)
    schema = f"{CATALOG}.{target_schema}"
    bronze_table = f"{schema}.bronze_jobs_raw"
    current_table = f"{schema}.silver_jobs_current"
    events_table = f"{schema}.silver_job_events"
    observations_table = f"{schema}.silver_job_observations"
    skills_table = f"{schema}.silver_job_skills"
    quarantine_table = f"{schema}.silver_quarantine"
    audit_table = f"{schema}.audit_runs"
    (current_schema, events_schema, observations_schema, skills_schema,
     quarantine_schema, audit_schema) = _schemas()

    run_id = str(uuid.uuid4())
    started_at = datetime.now(timezone.utc)
    stats = dict(files_processed=0, rows_in=0, rows_out=0,
                 rows_quarantined=0, duplicates_removed=0)
    detail = {"notebook": NOTEBOOK_NAME, "target_schema": target_schema,
              "batches": [], "errors": []}
    status = "success"

    try:
        batches = _select_batches(spark, schema, dt, hour, max_partitions)
        print(f"batches to process: {[str(b) for b in batches]}")

        # Fingerprint per job_key from bronze (latest payload wins): silver
        # current does not store fingerprint, and dedup must see existing
        # rows from earlier batches. Tiny data; driver collect is fine.
        fingerprint_by_key = {}
        for row in spark.table(bronze_table).select(
                "source", "source_job_id", "payload_json", "fetched_at") \
                .orderBy("fetched_at").collect():
            try:
                fingerprint_by_key[job_key(row.source, row.source_job_id)] = \
                    json.loads(row.payload_json).get("fingerprint")
            except (TypeError, json.JSONDecodeError):
                continue

        for fetched_at in batches:
            from pyspark.sql import functions as _F
            bronze_rows = spark.table(bronze_table) \
                .where(_F.col("fetched_at") == fetched_at) \
                .select("source", "source_job_id", "payload_json",
                        "source_file", "payload_hash").collect()

            # Intra-batch duplicate job_key: deterministic winner.
            batch_by_key = {}
            intra_batch_dupes = 0
            quarantine_rows = []
            now = datetime.now(timezone.utc)
            for row in sorted(bronze_rows,
                              key=lambda r: (r.source_file, r.payload_hash)):
                try:
                    job = json.loads(row.payload_json)
                    normalized = normalize_job(job, fetched_at)
                except (TypeError, json.JSONDecodeError, ValueError) as exc:
                    quarantine_rows.append((row.payload_json, str(exc),
                                            row.source, now))
                    continue
                if normalized["job_key"] in batch_by_key:
                    intra_batch_dupes += 1
                batch_by_key[normalized["job_key"]] = normalized

            existing = {row.job_key: row.asDict() for row in
                        spark.table(current_table).collect()}
            for key, row in existing.items():
                row["fingerprint"] = fingerprint_by_key.get(key)
                if isinstance(row.get("skills"), tuple):
                    row["skills"] = list(row["skills"])

            # Dedup across existing + batch rows.
            dedup_rows = []
            for key, row in existing.items():
                dedup_rows.append({"job_key": key, "source": row["source"],
                                   "fingerprint": row.get("fingerprint"),
                                   "first_seen_at": row["first_seen_at"]})
            for key, row in batch_by_key.items():
                if key not in existing:
                    dedup_rows.append({
                        "job_key": key, "source": row["source"],
                        "fingerprint": row.get("fingerprint"),
                        "first_seen_at": fetched_at})
            assignments = canonical_assignments(dedup_rows)

            # Stage current rows: batch jobs + existing rows whose dedup
            # assignment flips because of this batch.
            staged, event_rows, observation_rows, skill_rows = [], [], [], []
            new_count = updated_count = reposted_count = 0
            for key, row in batch_by_key.items():
                old = existing.get(key)
                duplicate_of = assignments.get(key)
                staged.append(tuple(
                    [key, row["title"], row["company"], row["role_family"],
                     row["seniority"], row["segment"], row["city"],
                     row["country"], row["is_remote"], row["skills"],
                     row["salary_min"], row["salary_max"],
                     row["salary_currency"], row["salary_period"],
                     row["posted_at"],
                     old["first_seen_at"] if old else fetched_at,
                     fetched_at,
                     staged_status(old.get("status") if old else None,
                                   duplicate_of, reobserved=True),
                     row["source"], row["source_url"], row["content_hash"],
                     duplicate_of]))
                if old is None:
                    new_count += 1
                    event_rows.append((key, "NEW", fetched_at, [], None,
                                       canonical_json(
                                           {"title": row["title"],
                                            "source": row["source"]})))
                elif old.get("content_hash") != row["content_hash"]:
                    updated_count += 1
                    fields = changed_fields(old, row)
                    old_value, new_value = compact_event_values(
                        old, row, fields)
                    event_rows.append((key, "UPDATED", fetched_at, fields,
                                       old_value, new_value))
                # Independent of content change: expired -> re-observed.
                # `old` was read before the MERGE, so its status is the
                # prior status even though staging flips it back.
                reposted = reposted_event(old, row, fetched_at)
                if reposted is not None:
                    reposted_count += 1
                    event_rows.append(reposted)
                observation_rows.append((key, fetched_at, row["source"]))
                skill_rows.extend((key, skill) for skill in row["skills"])

            for key, old in existing.items():
                if key in batch_by_key:
                    continue
                duplicate_of = assignments.get(key)
                if duplicate_of != old.get("duplicate_of_job_key"):
                    staged.append(tuple(
                        [old[col] if col != "duplicate_of_job_key"
                         else duplicate_of for col in CURRENT_COLUMNS[:-1]]
                        + [duplicate_of]))
                    # Status follows duplicate_of, except expired rows
                    # not re-observed stay expired; patch staged tuple:
                    staged[-1] = tuple(
                        staged_status(old.get("status"), duplicate_of,
                                      reobserved=False)
                        if col == "status" else value
                        for col, value in zip(CURRENT_COLUMNS, staged[-1]))

            # Write order matters for crash convergence: current, events,
            # quarantine, skills, observations LAST (batch marker).
            if staged:
                _merge_current(spark, staged, current_schema, current_table)
            events_added = _append_anti_join(
                spark, event_rows, events_schema, events_table,
                ["job_key", "event_type", "event_at"])
            quarantined = _append_anti_join(
                spark, quarantine_rows, quarantine_schema, quarantine_table,
                ["payload", "reject_reason", "source"])
            affected_keys = [(key,) for key in batch_by_key]
            if affected_keys:
                from pyspark.sql.types import StringType, StructField, \
                    StructType
                spark.createDataFrame(
                    affected_keys,
                    StructType([StructField("job_key", StringType(), False)])) \
                    .createOrReplaceTempView("affected_job_keys")
                spark.sql(f"DELETE FROM {skills_table} WHERE job_key IN "
                          f"(SELECT job_key FROM affected_job_keys)")
                if skill_rows:
                    spark.createDataFrame(skill_rows, skills_schema) \
                        .write.format("delta").mode("append") \
                        .saveAsTable(skills_table)
            observations_added = _append_anti_join(
                spark, observation_rows, observations_schema,
                observations_table, ["job_key", "observed_at", "source"])

            duplicates = sum(1 for key in batch_by_key
                             if assignments.get(key))
            null_posted = sum(1 for row in batch_by_key.values()
                              if row["posted_at"] is None)
            stats["files_processed"] += 1  # one fetched_at batch
            stats["rows_in"] += len(bronze_rows)
            stats["rows_out"] += len(batch_by_key)
            stats["rows_quarantined"] += quarantined
            stats["duplicates_removed"] += intra_batch_dupes + duplicates
            detail["batches"].append({
                "fetched_at": str(fetched_at), "bronze_rows": len(bronze_rows),
                "silver_jobs": len(batch_by_key), "new": new_count,
                "updated": updated_count, "reposted": reposted_count,
                "events_added": events_added,
                "observations_added": observations_added,
                "duplicates_in_batch": duplicates,
                "intra_batch_duplicate_keys": intra_batch_dupes,
                "quarantined": quarantined, "null_posted_at": null_posted})
            print(f"batch {fetched_at}: bronze={len(bronze_rows)} "
                  f"silver={len(batch_by_key)} new={new_count} "
                  f"updated={updated_count} reposted={reposted_count} "
                  f"duplicates={duplicates} "
                  f"quarantined={quarantined} null_posted_at={null_posted}")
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
        for table in (current_table, events_table, observations_table,
                      skills_table, quarantine_table):
            print(f"{table}: {spark.table(table).count()} rows total")
        canonical = spark.table(current_table) \
            .where("duplicate_of_job_key IS NULL").count()
        print(f"canonical silver rows: {canonical}")
    return stats


# COMMAND ----------

if __name__ == "__main__":
    _spark = globals().get("spark")
    _dbutils = globals().get("dbutils")
    if _spark is None:
        from pyspark.sql import SparkSession
        _spark = SparkSession.getActiveSession()
    if _spark is not None and _dbutils is not None:
        main(_spark, _dbutils)
    else:
        print("02_transform_silver: no Spark/dbutils session; nothing run "
              "(local import or syntax check).")
