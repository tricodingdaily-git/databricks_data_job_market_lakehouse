# Databricks notebook source
# MAGIC %md
# MAGIC # 03_build_gold_dq — Live Data Job Market Lakehouse (Phase 4/5)
# MAGIC
# MAGIC Builds the six gold tables from silver and runs the 18 DQ checks
# MAGIC (Phase 4 set with Phase 5 scheduled-mode recalibration) into
# MAGIC `dq_results`, plus one `audit_runs` row per run.
# MAGIC
# MAGIC - **Canonical-only counting everywhere:**
# MAGIC   `duplicate_of_job_key IS NULL AND status = 'active'`.
# MAGIC - **Snapshot honesty:** default `snapshot_date` is the IST date of
# MAGIC   the latest fetch batch in `silver_job_observations`. A date with
# MAGIC   no observations is refused (no fabricated snapshot from stale
# MAGIC   silver), and a date older than the latest observed batch is also
# MAGIC   refused — current-state silver cannot honestly reconstruct a past
# MAGIC   day, so history is never backfilled or overwritten from today's
# MAGIC   state. Rerunning with no new fetch rebuilds the same date.
# MAGIC - **Idempotent rebuild:** dated gold tables are delete-that-date +
# MAGIC   insert; the two undated tables are delete-all + insert. Rerunning
# MAGIC   the same snapshot date leaves gold counts/values unchanged
# MAGIC   (`dq_results`/`audit_runs` gain per-run records, as in Phase 3).
# MAGIC - **Critical DQ first:** all gold frames are computed and all 18
# MAGIC   checks evaluated **before** any gold table is overwritten. A
# MAGIC   critical failure writes `dq_results` + `audit_runs` and aborts;
# MAGIC   previous gold stands. Other warn/fail publishes gold and is
# MAGIC   flagged, never hidden — except **freshness fail** (> 13h, two
# MAGIC   missed 6h cycles): gold rebuild of the same snapshot still
# MAGIC   happens, then the task exits non-zero after `dq_results` +
# MAGIC   `audit_runs` are written so the job-failure alert fires.
# MAGIC - **Source completeness is split** (Phase 5, partial Workday
# MAGIC   coverage accepted): `source_completeness_non_workday`
# MAGIC   (warn < 85%, fail < 70%) and `source_completeness_overall`
# MAGIC   (warn < 70% labelled accepted partial Workday coverage,
# MAGIC   fail < 50% = regression). Detail always shows Workday x/36.
# MAGIC - **Expiry** lives in `02b_expire_jobs` (Phase 5);
# MAGIC   `expired`/`reposted` in `gold_role_trend` count real
# MAGIC   EXPIRED/REPOSTED events on the date.
# MAGIC - Manifest-based checks (role/segment reconciliation, source
# MAGIC   completeness) read the manifest file from the UC Volume via the
# MAGIC   `processed_files` registry path (driver `open()` on `/Volumes/...`).
# MAGIC   In `target_schema` test mode the registry rows created by the
# MAGIC   bronze test run point at the **real** landed manifest, so test
# MAGIC   mode deliberately still reads that real manifest — there is no
# MAGIC   synthetic manifest, and reconciliation is against real landed
# MAGIC   counts.
# MAGIC
# MAGIC Widgets: `target_schema` (default `jobs`; synthetic tests use a
# MAGIC throwaway schema), `snapshot_date` (optional `YYYY-MM-DD`).
# MAGIC
# MAGIC Pure helpers below are importable/testable locally
# MAGIC (`tests/test_gold_dq.py`); PySpark is only imported in the run path.

# COMMAND ----------

import json
import re
import uuid
from datetime import datetime, timedelta, timezone

CATALOG = "data_job_market"
NOTEBOOK_NAME = "03_build_gold_dq"
IST_OFFSET = timedelta(hours=5, minutes=30)  # Asia/Kolkata, no DST
ROLES = ("DE", "DA", "Data QA", "Other Data")
SEGMENTS = ("india_onsite_hybrid", "remote_india_eligible", "global_remote")
LATEST_POSTINGS_CAP = 500

# COMMAND ----------
# MAGIC %md
# MAGIC ## Pure helpers (no Spark; unit-tested locally)

# COMMAND ----------

def canonical_json(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, default=str)


def validate_params(target_schema, snapshot_date):
    """target_schema enters SQL identifiers: plain identifier only."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", target_schema or ""):
        raise ValueError(f"invalid target_schema: {target_schema!r}")
    snapshot_date = (snapshot_date or "").strip()
    parsed = None
    if snapshot_date:
        parsed = datetime.strptime(snapshot_date, "%Y-%m-%d").date()
    return target_schema, parsed


def as_utc(value):
    """Spark timestamps come back naive (session UTC); fetcher timestamps
    are UTC. Treat naive as UTC, convert aware to UTC."""
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def ist_date(value):
    """IST calendar date of a UTC timestamp."""
    return (as_utc(value) + IST_OFFSET).date()


def derive_snapshot_date(observed_ats, requested):
    """Snapshot date from observation timestamps.

    Default: IST date of the latest observed batch. A requested date
    must have observations and must be that latest date (current-state
    silver cannot reconstruct an older day). Raises ValueError with the
    exact reason otherwise."""
    if not observed_ats:
        raise ValueError(
            "no silver_job_observations rows: no fetch batch has been "
            "loaded, so there is no snapshot date to build")
    observed_dates = sorted({ist_date(ts) for ts in observed_ats})
    latest = observed_dates[-1]
    if requested is None:
        return latest
    if requested not in observed_dates:
        raise ValueError(
            f"snapshot_date {requested} has no observations "
            f"(observed IST dates: {[str(d) for d in observed_dates]}); "
            f"refusing to fabricate a snapshot from stale silver")
    if requested != latest:
        raise ValueError(
            f"snapshot_date {requested} is older than the latest observed "
            f"batch date {latest}; current-state silver cannot reconstruct "
            f"a past day, so past snapshots are never rebuilt/backfilled")
    return requested


def share_pct(part, whole):
    """Percentage with a jobs denominator; 0.0 when denominator is 0."""
    if not whole:
        return 0.0
    return round(100.0 * part / whole, 4)


def geography(segment):
    """India = onsite/hybrid + remote-India-eligible; global = global
    remote. Unknown segments map to None (excluded, DQ-visible)."""
    if segment in ("india_onsite_hybrid", "remote_india_eligible"):
        return "india"
    if segment == "global_remote":
        return "global"
    return None


def make_check(name, status, detail, critical):
    if status not in ("pass", "warn", "fail"):
        raise ValueError(f"invalid DQ status: {status!r}")
    return {"check_name": name, "status": status, "detail": detail,
            "critical": bool(critical)}


# --- DQ threshold helpers (pack thresholds, exact boundaries) ---

def freshness_status(age_hours):
    """Phase 5 scheduled mode: warn > 7h (one missed 6h cycle),
    fail > 13h (two missed). Freshness fail exits the task non-zero
    after DQ/audit are written (see main)."""
    if age_hours > 13:
        return "fail"
    if age_hours > 7:
        return "warn"
    return "pass"


def completeness_status(pct):
    """Legacy Phase 4 single-check thresholds (warn < 90%, fail < 70%).
    Superseded by the Phase 5 split below; kept for reference/tests."""
    if pct < 70:
        return "fail"
    if pct < 90:
        return "warn"
    return "pass"


def non_workday_completeness_status(pct):
    """Sources we can actually get: warn < 85%, fail < 70%."""
    if pct < 70:
        return "fail"
    if pct < 85:
        return "warn"
    return "pass"


def overall_completeness_status(pct):
    """All sources incl. IP-limited Workday: warn < 70% is the accepted
    partial-coverage baseline, fail < 50% is a regression below it."""
    if pct < 50:
        return "fail"
    if pct < 70:
        return "warn"
    return "pass"


def quarantine_rate_status(pct):
    """Warn > 1%, fail > 5%."""
    if pct > 5:
        return "fail"
    if pct > 1:
        return "warn"
    return "pass"


def orphan_skills_status(orphan_count, skill_rows):
    """Warn > 0 orphans, fail > 1% of skill rows."""
    if skill_rows and 100.0 * orphan_count / skill_rows > 1:
        return "fail"
    if orphan_count > 0:
        return "warn"
    return "pass"


def duplicate_rate_status(pct):
    """Warn > 20%, no fail (dedup aggressiveness signal)."""
    return "warn" if pct > 20 else "pass"


def posted_at_null_status(pct):
    """Warn > 20%, fail > 50% of canonical."""
    if pct > 50:
        return "fail"
    if pct > 20:
        return "warn"
    return "pass"


def coverage_status(pct_missing, warn_above):
    """Generic coverage warn (skills > 30%, city > 10% missing)."""
    return "warn" if pct_missing > warn_above else "pass"


def manifest_summary_counts(manifest):
    """(by_role, by_segment) pre-dedup counts from manifest summary."""
    summary = (manifest or {}).get("summary") or {}
    return (dict(summary.get("by_role") or {}),
            dict(summary.get("by_segment") or {}))


def source_completeness(manifest):
    """(succeeded, attempted, pct). Success = HTTP 200 with no error;
    an HTTP-200-but-empty response carrying an error note (e.g.
    SmartRecruiters totalFound=0) is NOT a success."""
    sources = (manifest or {}).get("sources") or []
    attempted = len(sources)
    succeeded = sum(1 for s in sources
                    if isinstance(s, dict) and s.get("http_status") == 200
                    and not s.get("error"))
    return succeeded, attempted, share_pct(succeeded, attempted)


def _entry_succeeded(entry):
    """Strict success: HTTP 200, no error, not deferred, final_status
    success where present (mirrors 02b_expire_jobs.entry_succeeded,
    minus the arbeitnow scanned>0 rule which is expiry-specific)."""
    if not isinstance(entry, dict) or entry.get("deferred"):
        return False
    final_status = entry.get("final_status")
    if final_status is not None and final_status != "success":
        return False
    return entry.get("http_status") == 200 and not entry.get("error")


def source_completeness_split(manifest):
    """Phase 5 split completeness. Returns dict with overall,
    non_workday and workday (succeeded, attempted, pct) tuples.
    Workday entries are labels starting 'workday:'; deferred sources
    count as not-succeeded in every band."""
    sources = [s for s in ((manifest or {}).get("sources") or [])
               if isinstance(s, dict)]
    workday = [s for s in sources
               if str(s.get("source") or "").startswith("workday:")]
    workday_ids = {id(s) for s in workday}
    non_workday = [s for s in sources if id(s) not in workday_ids]

    def band(entries):
        succeeded = sum(1 for s in entries if _entry_succeeded(s))
        return succeeded, len(entries), share_pct(succeeded, len(entries))

    return {"overall": band(sources),
            "non_workday": band(non_workday),
            "workday": band(workday)}


def parse_manifest_fetched_at(manifest):
    text = str((manifest or {}).get("fetched_at") or "").strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        return as_utc(datetime.fromisoformat(text))
    except ValueError:
        return None


def pick_manifest(manifests, snapshot):
    """manifests: list of (path, manifest_dict). Prefer the latest
    manifest whose fetched_at IST date equals the snapshot date; else
    the latest manifest overall. Returns (path, manifest) or (None, None)."""
    dated = [(parse_manifest_fetched_at(m), path, m)
             for path, m in manifests]
    dated = [d for d in dated if d[0] is not None]
    if not dated:
        return (manifests[0] if manifests else (None, None))
    same_day = [d for d in dated if ist_date(d[0]) == snapshot]
    pool = same_day or dated
    _fetched, path, manifest = max(pool, key=lambda d: d[0])
    return path, manifest


def reconciliation_ok(pre_dedup, manifest_counts, canonical_counts):
    """Check 5 core: pre-dedup counts equal manifest per group, and
    canonical <= pre-dedup per group. Returns (ok, problems list)."""
    problems = []
    for group in sorted(set(pre_dedup) | set(manifest_counts)):
        if pre_dedup.get(group, 0) != manifest_counts.get(group, 0):
            problems.append(
                f"{group}: bronze pre-dedup {pre_dedup.get(group, 0)} "
                f"!= manifest {manifest_counts.get(group, 0)}")
    for group, count in sorted(canonical_counts.items()):
        if count > pre_dedup.get(group, 0):
            problems.append(
                f"{group}: canonical {count} > pre-dedup "
                f"{pre_dedup.get(group, 0)}")
    return (not problems), problems


# COMMAND ----------
# MAGIC %md
# MAGIC ## Spark run path (Databricks only)

# COMMAND ----------

def _get_widgets(dbutils):
    defaults = {"target_schema": "jobs", "snapshot_date": ""}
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
                           values["snapshot_date"])


def _schemas():
    from pyspark.sql.types import (StringType, StructField, StructType,
                                   TimestampType)
    dq = StructType([
        StructField("run_id", StringType(), False),
        StructField("check_name", StringType(), True),
        StructField("status", StringType(), True),
        StructField("detail", StringType(), True),
        StructField("checked_at", TimestampType(), True),
    ])
    from pyspark.sql.types import LongType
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
    return dq, audit


def _one(spark, sql):
    rows = spark.sql(sql).collect()
    return rows[0].asDict() if rows else {}


def _counts(spark, sql):
    """Two-column (group, n) query -> dict, NULL group kept as 'NULL'."""
    return {(row[0] if row[0] is not None else "NULL"): row[1]
            for row in spark.sql(sql).collect()}


def _load_manifests(spark, schema):
    """Read every registered manifest from the Volume (driver open()).
    Returns (manifests, errors). Test-schema registries point at the
    real landed manifest by design (see header)."""
    paths = [row.file_path for row in spark.sql(
        f"SELECT DISTINCT file_path FROM {schema}.processed_files "
        f"WHERE status = 'manifest'").collect()]
    manifests, errors = [], []
    for path in paths:
        try:
            with open(path, "rb") as handle:
                manifests.append((path, json.loads(
                    handle.read().decode("utf-8"))))
        except Exception as exc:  # unreadable manifest is DQ evidence
            errors.append(f"{path}: {type(exc).__name__}: {exc}")
    return manifests, errors


def main(spark, dbutils):
    target_schema, requested_date = _get_widgets(dbutils)
    schema = f"{CATALOG}.{target_schema}"
    t = {name: f"{schema}.{name}" for name in (
        "bronze_jobs_raw", "processed_files", "silver_jobs_current",
        "silver_job_events", "silver_job_observations",
        "silver_job_skills", "silver_quarantine",
        "gold_daily_role_skill_snapshot", "gold_daily_role_city_snapshot",
        "gold_daily_company_snapshot", "gold_role_trend",
        "gold_india_vs_global_skills", "gold_latest_postings",
        "dq_results", "audit_runs")}
    dq_schema, audit_schema = _schemas()

    run_id = str(uuid.uuid4())
    started_at = datetime.now(timezone.utc)
    stats = dict(files_processed=0, rows_in=0, rows_out=0,
                 rows_quarantined=0, duplicates_removed=0)
    detail = {"notebook": NOTEBOOK_NAME, "target_schema": target_schema,
              "errors": []}
    status = "success"
    checks = []
    dq_written = False

    try:
        # ---- snapshot date from observations (refuses fabricated days)
        observed = [row.observed_at for row in spark.sql(
            f"SELECT DISTINCT observed_at FROM "
            f"{t['silver_job_observations']}").collect()]
        snapshot = derive_snapshot_date(observed, requested_date)
        latest_fetched_at = max(as_utc(ts) for ts in observed)
        detail["snapshot_date"] = str(snapshot)
        detail["latest_fetched_at"] = latest_fetched_at.isoformat()
        snap = f"DATE '{snapshot.isoformat()}'"
        # IST date expression for a UTC timestamp column.
        def ist(col):
            return f"DATE(convert_timezone('UTC', 'Asia/Kolkata', {col}))"

        spark.sql(
            f"CREATE OR REPLACE TEMP VIEW canonical AS "
            f"SELECT * FROM {t['silver_jobs_current']} "
            f"WHERE duplicate_of_job_key IS NULL AND status = 'active'")
        spark.sql(
            f"CREATE OR REPLACE TEMP VIEW canonical_skills AS "
            f"SELECT DISTINCT s.job_key, s.skill "
            f"FROM {t['silver_job_skills']} s "
            f"JOIN canonical c ON c.job_key = s.job_key")

        silver_total = _one(spark,
            f"SELECT COUNT(*) AS n FROM {t['silver_jobs_current']}")["n"]
        canonical_total = _one(spark,
            "SELECT COUNT(*) AS n FROM canonical")["n"]
        stats["rows_in"] = canonical_total
        stats["duplicates_removed"] = silver_total - canonical_total
        detail["canonical_total"] = canonical_total
        detail["silver_total"] = silver_total

        # ---- compute all six gold frames BEFORE overwriting anything
        gold = {}
        gold["gold_daily_role_skill_snapshot"] = spark.sql(f"""
            WITH denom AS (
              SELECT role_family, segment, COUNT(*) AS jobs
              FROM canonical GROUP BY role_family, segment)
            SELECT {snap} AS snapshot_date, c.role_family, c.segment,
                   s.skill, COUNT(*) AS job_count,
                   ROUND(100.0 * COUNT(*) / d.jobs, 4) AS share_pct
            FROM canonical c
            JOIN canonical_skills s ON s.job_key = c.job_key
            JOIN denom d ON d.role_family = c.role_family
                        AND d.segment = c.segment
            GROUP BY c.role_family, c.segment, s.skill, d.jobs""")
        gold["gold_daily_role_city_snapshot"] = spark.sql(f"""
            SELECT {snap} AS snapshot_date, role_family,
                   COALESCE(city, 'Not specified') AS city,
                   COUNT(*) AS job_count
            FROM canonical
            GROUP BY role_family, COALESCE(city, 'Not specified')""")
        gold["gold_daily_company_snapshot"] = spark.sql(f"""
            SELECT {snap} AS snapshot_date, company, role_family,
                   COUNT(*) AS active_jobs,
                   SUM(CASE WHEN {ist('first_seen_at')} BETWEEN
                            {snap} - INTERVAL 6 DAYS AND {snap}
                            THEN 1 ELSE 0 END) AS new_jobs_7d
            FROM canonical GROUP BY company, role_family""")
        gold["gold_role_trend"] = spark.sql(f"""
            WITH active AS (
              SELECT role_family, segment, COUNT(*) AS active,
                     SUM(CASE WHEN {ist('first_seen_at')} = {snap}
                              THEN 1 ELSE 0 END) AS new_jobs
              FROM canonical GROUP BY role_family, segment),
            ev AS (
              SELECT c.role_family, c.segment,
                     SUM(CASE WHEN e.event_type = 'EXPIRED'
                              THEN 1 ELSE 0 END) AS expired,
                     SUM(CASE WHEN e.event_type = 'REPOSTED'
                              THEN 1 ELSE 0 END) AS reposted
              FROM {t['silver_job_events']} e
              JOIN {t['silver_jobs_current']} c
                ON c.job_key = e.job_key
              WHERE {ist('e.event_at')} = {snap}
                AND e.event_type IN ('EXPIRED', 'REPOSTED')
              GROUP BY c.role_family, c.segment),
            keys AS (
              SELECT role_family, segment FROM active
              UNION SELECT role_family, segment FROM ev)
            SELECT {snap} AS trend_date, k.role_family, k.segment,
                   COALESCE(a.active, 0) AS active,
                   COALESCE(a.new_jobs, 0) AS new_jobs,
                   COALESCE(ev.expired, 0) AS expired,
                   COALESCE(ev.reposted, 0) AS reposted
            FROM keys k
            LEFT JOIN active a ON a.role_family = k.role_family
                              AND a.segment = k.segment
            LEFT JOIN ev ON ev.role_family = k.role_family
                        AND ev.segment = k.segment""")
        gold["gold_india_vs_global_skills"] = spark.sql("""
            WITH geo AS (
              SELECT *, CASE WHEN segment IN
                       ('india_onsite_hybrid', 'remote_india_eligible')
                       THEN 'india' ELSE 'global' END AS geography
              FROM canonical
              WHERE segment IN ('india_onsite_hybrid',
                                'remote_india_eligible',
                                'global_remote')),
            denom AS (
              SELECT role_family, geography, COUNT(*) AS jobs
              FROM geo GROUP BY role_family, geography),
            per_skill AS (
              SELECT g.role_family, g.geography, s.skill,
                     COUNT(*) AS job_count
              FROM geo g JOIN canonical_skills s
                ON s.job_key = g.job_key
              GROUP BY g.role_family, g.geography, s.skill),
            shares AS (
              SELECT p.role_family, p.skill, p.geography,
                     ROUND(100.0 * p.job_count / d.jobs, 4) AS share_pct
              FROM per_skill p
              JOIN denom d ON d.role_family = p.role_family
                          AND d.geography = p.geography)
            SELECT role_family, skill,
                   COALESCE(MAX(CASE WHEN geography = 'india'
                                     THEN share_pct END), 0.0)
                     AS india_share_pct,
                   COALESCE(MAX(CASE WHEN geography = 'global'
                                     THEN share_pct END), 0.0)
                     AS global_share_pct,
                   ROUND(COALESCE(MAX(CASE WHEN geography = 'india'
                                     THEN share_pct END), 0.0)
                         - COALESCE(MAX(CASE WHEN geography = 'global'
                                     THEN share_pct END), 0.0), 4)
                     AS delta_pct
            FROM shares GROUP BY role_family, skill""")
        gold["gold_latest_postings"] = spark.sql(f"""
            SELECT job_key, title, company, role_family, city, segment,
                   skills, posted_at, source, source_url
            FROM canonical
            ORDER BY posted_at DESC NULLS LAST, first_seen_at DESC,
                     job_key
            LIMIT {LATEST_POSTINGS_CAP}""")
        gold_rows = {name: df.count() for name, df in gold.items()}
        detail["gold_rows"] = gold_rows

        # ---- manifest evidence (checks 5 + 8)
        manifests, manifest_errors = _load_manifests(spark, schema)
        manifest_path, manifest = pick_manifest(manifests, snapshot)
        detail["manifest_path"] = manifest_path
        if manifest_errors:
            detail["manifest_errors"] = manifest_errors
        stats["files_processed"] = 1 if manifest else 0

        # ================= DQ checks (all 18, pack order) ============
        # 1 silver_not_empty (critical)
        checks.append(make_check(
            "silver_not_empty",
            "pass" if canonical_total > 0 else "fail",
            f"canonical active = {canonical_total} (threshold > 0)", True))
        # 2 null_job_key (critical)
        n = _one(spark, f"SELECT COUNT(*) AS n FROM "
                 f"{t['silver_jobs_current']} WHERE job_key IS NULL "
                 f"OR TRIM(job_key) = ''")["n"]
        checks.append(make_check("null_job_key",
                                 "pass" if n == 0 else "fail",
                                 f"null/empty job_key rows = {n} (= 0)",
                                 True))
        # 3 duplicate_job_key (critical)
        n = _one(spark, f"SELECT COUNT(*) AS n FROM (SELECT job_key FROM "
                 f"{t['silver_jobs_current']} GROUP BY job_key "
                 f"HAVING COUNT(*) > 1)")["n"]
        checks.append(make_check("duplicate_job_key",
                                 "pass" if n == 0 else "fail",
                                 f"duplicated job_key groups = {n} (= 0)",
                                 True))
        # 4 duplicate_pointer_integrity (critical)
        n = _one(spark, f"""
            SELECT COUNT(*) AS n FROM {t['silver_jobs_current']} d
            LEFT JOIN {t['silver_jobs_current']} c
              ON c.job_key = d.duplicate_of_job_key
            WHERE d.duplicate_of_job_key IS NOT NULL
              AND (c.job_key IS NULL
                   OR c.duplicate_of_job_key IS NOT NULL
                   OR d.duplicate_of_job_key = d.job_key)""")["n"]
        checks.append(make_check(
            "duplicate_pointer_integrity",
            "pass" if n == 0 else "fail",
            f"duplicate pointers to missing/non-canonical/self = {n} (= 0)",
            True))
        # 5 role_segment_reconciliation (critical)
        if manifest is None:
            checks.append(make_check(
                "role_segment_reconciliation", "fail",
                "no readable registered manifest in Volume "
                f"(errors: {manifest_errors}); cannot reconcile", True))
        else:
            m_role, m_segment = manifest_summary_counts(manifest)
            # CAST with explicit offset: session timezone must not
            # shift the batch timestamp comparison.
            latest_ts = latest_fetched_at.isoformat()
            pre_role = _counts(spark, f"""
                SELECT get_json_object(payload_json, '$.role_family'),
                       COUNT(*) FROM {t['bronze_jobs_raw']}
                WHERE fetched_at = CAST('{latest_ts}' AS TIMESTAMP)
                GROUP BY 1""")
            pre_segment = _counts(spark, f"""
                SELECT get_json_object(payload_json, '$.segment'),
                       COUNT(*) FROM {t['bronze_jobs_raw']}
                WHERE fetched_at = CAST('{latest_ts}' AS TIMESTAMP)
                GROUP BY 1""")
            # Canonical observed in the latest batch (cumulative
            # canonical can legitimately exceed one batch later on).
            can_role = _counts(spark, f"""
                SELECT c.role_family, COUNT(*) FROM canonical c
                JOIN {t['silver_job_observations']} o
                  ON o.job_key = c.job_key
                 AND o.observed_at = CAST('{latest_ts}' AS TIMESTAMP)
                GROUP BY 1""")
            can_segment = _counts(spark, f"""
                SELECT c.segment, COUNT(*) FROM canonical c
                JOIN {t['silver_job_observations']} o
                  ON o.job_key = c.job_key
                 AND o.observed_at = CAST('{latest_ts}' AS TIMESTAMP)
                GROUP BY 1""")
            ok_r, prob_r = reconciliation_ok(pre_role, m_role, can_role)
            ok_s, prob_s = reconciliation_ok(pre_segment, m_segment,
                                             can_segment)
            checks.append(make_check(
                "role_segment_reconciliation",
                "pass" if (ok_r and ok_s) else "fail",
                f"latest-batch bronze pre-dedup role={pre_role} "
                f"segment={pre_segment} vs manifest role={m_role} "
                f"segment={m_segment}; canonical-in-batch "
                f"role={can_role} segment={can_segment}"
                + ("" if ok_r and ok_s
                   else "; problems: " + "; ".join(prob_r + prob_s)),
                True))
        # 6 gold_reconciliation (critical, on computed frames pre-write)
        city_sum = gold["gold_daily_role_city_snapshot"].agg(
            {"job_count": "sum"}).collect()[0][0] or 0
        company_sum = gold["gold_daily_company_snapshot"].agg(
            {"active_jobs": "sum"}).collect()[0][0] or 0
        trend_sum = gold["gold_role_trend"].agg(
            {"active": "sum"}).collect()[0][0] or 0
        denom_bad = _one(spark, """
            SELECT COUNT(*) AS n FROM (
              SELECT role_family, segment, COUNT(*) AS jobs
              FROM canonical GROUP BY role_family, segment) d
            WHERE d.jobs <= 0""")["n"]
        gold_ok = (city_sum == company_sum == trend_sum == canonical_total
                   and denom_bad == 0)
        checks.append(make_check(
            "gold_reconciliation", "pass" if gold_ok else "fail",
            f"city sum={city_sum}, company sum={company_sum}, trend "
            f"active sum={trend_sum}, canonical={canonical_total} "
            f"(all must equal); non-positive skill denominators="
            f"{denom_bad}", True))

        # 7 freshness (non-critical check, but fail exits non-zero
        # after gold rebuild + DQ/audit writes; see below)
        age_hours = (started_at - latest_fetched_at).total_seconds() / 3600
        checks.append(make_check(
            "freshness", freshness_status(age_hours),
            f"latest fetched_at {latest_fetched_at.isoformat()} age "
            f"{age_hours:.1f}h at build (warn > 7h = one missed cycle, "
            f"fail > 13h = two missed)", False))
        # 8-9 source completeness split (non-critical): non-Workday is
        # the actionable signal; overall warn is the accepted partial
        # Workday coverage baseline, fail is a regression below it.
        if manifest is None:
            for name in ("source_completeness_non_workday",
                         "source_completeness_overall"):
                checks.append(make_check(
                    name, "fail",
                    "no readable manifest; completeness unknown "
                    "(Workday unknown)", False))
        else:
            split = source_completeness_split(manifest)
            wd_ok, wd_attempted, _wd_pct = split["workday"]
            nw_ok, nw_attempted, nw_pct = split["non_workday"]
            ov_ok, ov_attempted, ov_pct = split["overall"]
            checks.append(make_check(
                "source_completeness_non_workday",
                non_workday_completeness_status(nw_pct),
                f"non-Workday sources succeeded {nw_ok}/{nw_attempted} "
                f"= {nw_pct:.1f}% (warn < 85%, fail < 70%); "
                f"Workday {wd_ok}/{wd_attempted}", False))
            checks.append(make_check(
                "source_completeness_overall",
                overall_completeness_status(ov_pct),
                f"all sources succeeded {ov_ok}/{ov_attempted} "
                f"= {ov_pct:.1f}% (warn < 70% = accepted partial "
                f"Workday coverage, fail < 50% = regression); "
                f"Workday {wd_ok}/{wd_attempted}", False))
        # 10 quarantine_rate
        bronze_total = _one(spark, f"SELECT COUNT(*) AS n FROM "
                            f"{t['bronze_jobs_raw']}")["n"]
        quarantine_total = _one(spark, f"SELECT COUNT(*) AS n FROM "
                                f"{t['silver_quarantine']}")["n"]
        stats["rows_quarantined"] = quarantine_total
        q_pct = share_pct(quarantine_total,
                          bronze_total + quarantine_total)
        checks.append(make_check(
            "quarantine_rate", quarantine_rate_status(q_pct),
            f"quarantined {quarantine_total}/"
            f"{bronze_total + quarantine_total} = {q_pct:.2f}% "
            f"(warn > 1%, fail > 5%)", False))
        # 11 orphan_skills
        skill_rows = _one(spark, f"SELECT COUNT(*) AS n FROM "
                          f"{t['silver_job_skills']}")["n"]
        orphans = _one(spark, f"""
            SELECT COUNT(*) AS n FROM {t['silver_job_skills']} s
            LEFT JOIN {t['silver_jobs_current']} c
              ON c.job_key = s.job_key WHERE c.job_key IS NULL""")["n"]
        checks.append(make_check(
            "orphan_skills", orphan_skills_status(orphans, skill_rows),
            f"orphan skill rows {orphans}/{skill_rows} "
            f"(warn > 0, fail > 1%; excluded from gold)", False))
        # 12 duplicate_rate
        # Duplicate rows strictly: duplicate_of set (expired rows would
        # also reduce canonical later; count pointers for this check).
        dup_rows = _one(spark, f"SELECT COUNT(*) AS n FROM "
                        f"{t['silver_jobs_current']} WHERE "
                        f"duplicate_of_job_key IS NOT NULL")["n"]
        d_pct = share_pct(dup_rows, silver_total)
        checks.append(make_check(
            "duplicate_rate", duplicate_rate_status(d_pct),
            f"duplicate rows {dup_rows}/{silver_total} = {d_pct:.1f}% "
            f"(warn > 20%)", False))
        # 13 posted_at_null_rate (canonical)
        null_posted = _one(spark, "SELECT COUNT(*) AS n FROM canonical "
                           "WHERE posted_at IS NULL")["n"]
        p_pct = share_pct(null_posted, canonical_total)
        checks.append(make_check(
            "posted_at_null_rate", posted_at_null_status(p_pct),
            f"canonical null posted_at {null_posted}/{canonical_total} "
            f"= {p_pct:.1f}% (warn > 20%, fail > 50%)", False))
        # 14 posted_at_future (canonical; last_seen_at = last fetched_at)
        future_posted = _one(spark, """
            SELECT COUNT(*) AS n FROM canonical
            WHERE posted_at > last_seen_at + INTERVAL 1 DAY""")["n"]
        checks.append(make_check(
            "posted_at_future",
            "warn" if future_posted > 0 else "pass",
            f"canonical posted_at > last fetched_at + 1 day: "
            f"{future_posted} (warn > 0)", False))
        # 15 salary_sanity (canonical)
        sal = _one(spark, """
            SELECT
              SUM(CASE WHEN salary_min > salary_max
                        OR salary_min < 0 OR salary_max < 0
                       THEN 1 ELSE 0 END) AS bad,
              SUM(CASE WHEN (salary_min IS NOT NULL
                             OR salary_max IS NOT NULL)
                            AND (salary_currency IS NULL
                                 OR salary_period IS NULL)
                       THEN 1 ELSE 0 END) AS incomplete
            FROM canonical""")
        sal_bad, sal_inc = sal["bad"] or 0, sal["incomplete"] or 0
        checks.append(make_check(
            "salary_sanity",
            "fail" if sal_bad > 0 else ("warn" if sal_inc > 0 else "pass"),
            f"min>max/negative = {sal_bad} (fail > 0); salary present "
            f"but currency/period NULL = {sal_inc} (warn > 0)", False))
        # 16 skills_coverage (canonical with no skills)
        no_skills = _one(spark, """
            SELECT COUNT(*) AS n FROM canonical
            WHERE skills IS NULL OR SIZE(skills) = 0""")["n"]
        s_pct = share_pct(no_skills, canonical_total)
        checks.append(make_check(
            "skills_coverage", coverage_status(s_pct, 30),
            f"canonical with no skills {no_skills}/{canonical_total} "
            f"= {s_pct:.1f}% (warn > 30%)", False))
        # 17 city_coverage (india onsite/hybrid canonical, NULL city)
        india = _one(spark, """
            SELECT COUNT(*) AS n,
                   SUM(CASE WHEN city IS NULL THEN 1 ELSE 0 END) AS no_city
            FROM canonical WHERE segment = 'india_onsite_hybrid'""")
        c_pct = share_pct(india["no_city"] or 0, india["n"])
        checks.append(make_check(
            "city_coverage", coverage_status(c_pct, 10),
            f"india_onsite_hybrid canonical NULL city "
            f"{india['no_city'] or 0}/{india['n']} = {c_pct:.1f}% "
            f"(warn > 10%)", False))
        # 18 audit_trail (latest bronze + silver runs success)
        audit_notes = []
        for nb in ("01_ingest_bronze", "02_transform_silver"):
            row = _one(spark, f"""
                SELECT status FROM {t['audit_runs']}
                WHERE detail LIKE '%{nb}%'
                ORDER BY started_at DESC LIMIT 1""")
            audit_notes.append(f"{nb}={row.get('status', 'missing')}")
        audit_ok = all(note.endswith("=success") for note in audit_notes)
        checks.append(make_check(
            "audit_trail", "pass" if audit_ok else "warn",
            "latest audit status: " + ", ".join(audit_notes)
            + " (warn unless both success)", False))

        detail["dq"] = [{k: c[k] for k in
                         ("check_name", "status", "critical")}
                        for c in checks]
        for c in checks:
            print(f"DQ {c['check_name']}: {c['status']}"
                  f"{' [critical]' if c['critical'] else ''} — "
                  f"{c['detail']}")

        # DQ rows are written even when a critical check aborts gold.
        checked_at = datetime.now(timezone.utc)
        spark.createDataFrame(
            [(run_id, c["check_name"], c["status"], c["detail"],
              checked_at) for c in checks], dq_schema) \
            .write.format("delta").mode("append") \
            .saveAsTable(t["dq_results"])
        dq_written = True

        critical_failures = [c for c in checks
                             if c["critical"] and c["status"] == "fail"]
        if critical_failures:
            raise RuntimeError(
                "critical DQ failure, gold NOT overwritten: "
                + "; ".join(f"{c['check_name']}: {c['detail']}"
                            for c in critical_failures))

        # ---- overwrite gold (dated: delete date; undated: delete all)
        dated = {
            "gold_daily_role_skill_snapshot": "snapshot_date",
            "gold_daily_role_city_snapshot": "snapshot_date",
            "gold_daily_company_snapshot": "snapshot_date",
            "gold_role_trend": "trend_date",
        }
        for name, df in gold.items():
            if name in dated:
                spark.sql(f"DELETE FROM {t[name]} "
                          f"WHERE {dated[name]} = {snap}")
            else:
                spark.sql(f"DELETE FROM {t[name]}")
            df.write.format("delta").mode("append").saveAsTable(t[name])
            stats["rows_out"] += gold_rows[name]

        # ---- verification summary
        hyderabad = _one(spark, "SELECT COUNT(*) AS n FROM canonical "
                         "WHERE city = 'Hyderabad'")["n"]
        role_counts = _counts(spark, "SELECT role_family, COUNT(*) "
                              "FROM canonical GROUP BY 1")
        segment_counts = _counts(spark, "SELECT segment, COUNT(*) "
                                 "FROM canonical GROUP BY 1")
        detail.update({
            "hyderabad_canonical": hyderabad,
            "role_counts": role_counts,
            "segment_counts": segment_counts,
            "dq_summary": {s: sum(1 for c in checks if c["status"] == s)
                           for s in ("pass", "warn", "fail")},
        })
        print(f"snapshot_date={snapshot} canonical C={canonical_total} "
              f"hyderabad={hyderabad} roles={role_counts} "
              f"segments={segment_counts}")
        print(f"gold rows: {gold_rows}")
        print(f"DQ: {detail['dq_summary']} "
              f"(warn/fail: {[c['check_name'] for c in checks if c['status'] != 'pass']})")

        # Freshness fail: gold rebuild above still happened (stale but
        # consistent), DQ rows are written, audit row is written in
        # finally with status=failed, and the task exits non-zero so
        # the job-failure alert fires instead of silently publishing
        # stale gold. Critical fails already aborted before overwrite.
        freshness = next(c for c in checks
                         if c["check_name"] == "freshness")
        if freshness["status"] == "fail":
            raise RuntimeError(
                "freshness DQ failure (gold rebuilt, DQ/audit written): "
                + freshness["detail"])
    except Exception as exc:
        status = "failed"
        detail["errors"].append(f"{type(exc).__name__}: {exc}")
        raise
    finally:
        if checks and not dq_written:
            # Early failure after checks started: still record what ran.
            try:
                checked_at = datetime.now(timezone.utc)
                spark.createDataFrame(
                    [(run_id, c["check_name"], c["status"], c["detail"],
                      checked_at) for c in checks], dq_schema) \
                    .write.format("delta").mode("append") \
                    .saveAsTable(t["dq_results"])
            except Exception:
                pass
        audit_row = [(run_id, started_at, datetime.now(timezone.utc),
                      stats["files_processed"], stats["rows_in"],
                      stats["rows_out"], stats["rows_quarantined"],
                      stats["duplicates_removed"], status,
                      canonical_json(detail))]
        spark.createDataFrame(audit_row, audit_schema) \
            .write.format("delta").mode("append") \
            .saveAsTable(t["audit_runs"])
        print(f"audit_runs: run_id={run_id} status={status} stats={stats}")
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
        print("03_build_gold_dq: no Spark/dbutils session; nothing run "
              "(local import or syntax check).")
