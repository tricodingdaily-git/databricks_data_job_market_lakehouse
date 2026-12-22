CREATE CATALOG IF NOT EXISTS data_job_market;
CREATE SCHEMA IF NOT EXISTS data_job_market.jobs;
CREATE VOLUME IF NOT EXISTS data_job_market.jobs.landing;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.bronze_jobs_raw (
  ingestion_id STRING, source STRING, source_file STRING,
  fetched_at TIMESTAMP, ingested_at TIMESTAMP, source_job_id STRING,
  payload_json STRING, payload_hash STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.processed_files (
  file_path STRING, sha256 STRING, source STRING, rows_loaded BIGINT,
  processed_at TIMESTAMP, status STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.silver_jobs_current (
  job_key STRING, title STRING, company STRING, role_family STRING,
  seniority STRING, segment STRING, city STRING, country STRING,
  is_remote BOOLEAN, skills ARRAY<STRING>, salary_min DOUBLE,
  salary_max DOUBLE, salary_currency STRING, salary_period STRING,
  posted_at TIMESTAMP, first_seen_at TIMESTAMP, last_seen_at TIMESTAMP,
  status STRING, source STRING, source_url STRING, content_hash STRING,
  duplicate_of_job_key STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.silver_job_events (
  job_key STRING, event_type STRING, event_at TIMESTAMP,
  changed_fields ARRAY<STRING>, old_value STRING, new_value STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.silver_job_observations (
  job_key STRING, observed_at TIMESTAMP, source STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.silver_job_skills (
  job_key STRING, skill STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.silver_quarantine (
  payload STRING, reject_reason STRING, source STRING,
  quarantined_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.gold_daily_role_skill_snapshot (
  snapshot_date DATE, role_family STRING, segment STRING, skill STRING,
  job_count BIGINT, share_pct DOUBLE
) USING DELTA;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.gold_daily_role_city_snapshot (
  snapshot_date DATE, role_family STRING, city STRING, job_count BIGINT
) USING DELTA;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.gold_daily_company_snapshot (
  snapshot_date DATE, company STRING, role_family STRING,
  active_jobs BIGINT, new_jobs_7d BIGINT
) USING DELTA;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.gold_role_trend (
  trend_date DATE, role_family STRING, segment STRING, active BIGINT,
  new_jobs BIGINT, expired BIGINT, reposted BIGINT
) USING DELTA;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.gold_india_vs_global_skills (
  role_family STRING, skill STRING, india_share_pct DOUBLE,
  global_share_pct DOUBLE, delta_pct DOUBLE
) USING DELTA;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.gold_latest_postings (
  job_key STRING, title STRING, company STRING, role_family STRING,
  city STRING, segment STRING, skills ARRAY<STRING>,
  posted_at TIMESTAMP, source STRING, source_url STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.dq_results (
  run_id STRING, check_name STRING, status STRING, detail STRING,
  checked_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS data_job_market.jobs.audit_runs (
  run_id STRING, started_at TIMESTAMP, finished_at TIMESTAMP,
  files_processed BIGINT, rows_in BIGINT, rows_out BIGINT,
  rows_quarantined BIGINT, duplicates_removed BIGINT,
  status STRING, detail STRING
) USING DELTA;
