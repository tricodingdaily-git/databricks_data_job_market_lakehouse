-- Live Data Job Market Lakehouse — AI/BI dashboard datasets (Phase 4)
-- One named dataset per "-- dataset:" block. Paste each block as one
-- AI/BI dataset query. Gold-first; silver only for seniority mix,
-- city-compare segment logic and QA geography counts (no gold grain);
-- audit/DQ/registry for Pipeline Health.
-- Canonical = duplicate_of_job_key IS NULL AND status = 'active'.
-- Role display names are mapped here; gold keeps DE/DA/Data QA/Other Data.
-- Snapshot = latest snapshot_date in gold (day 1: 2026-12-22).

-- dataset: kpi_overview
WITH canonical AS (
  SELECT * FROM data_job_market.jobs.silver_jobs_current
  WHERE duplicate_of_job_key IS NULL AND status = 'active'
),
latest_dq AS (
  SELECT run_id FROM data_job_market.jobs.dq_results
  ORDER BY checked_at DESC LIMIT 1
)
SELECT
  (SELECT MAX(snapshot_date)
     FROM data_job_market.jobs.gold_daily_role_city_snapshot)
    AS snapshot_date,
  (SELECT COUNT(*) FROM canonical) AS canonical_active,
  (SELECT COUNT(*) FROM canonical
    WHERE role_family IN ('DE', 'DA', 'Data QA')) AS headline_de_da_qa,
  (SELECT COUNT(*) FROM canonical
    WHERE segment IN ('india_onsite_hybrid', 'remote_india_eligible'))
    AS india_total,
  (SELECT COUNT(*) FROM canonical WHERE city = 'Hyderabad')
    AS hyderabad_total,
  (SELECT COUNT(*) FROM canonical WHERE role_family = 'Other Data')
    AS other_data_total,
  (SELECT COUNT(*) FROM data_job_market.jobs.bronze_jobs_raw)
    - (SELECT COUNT(*) FROM data_job_market.jobs.silver_jobs_current)
    AS duplicates_removed,
  (SELECT convert_timezone('UTC', 'Asia/Kolkata', MAX(observed_at))
     FROM data_job_market.jobs.silver_job_observations)
    AS last_fetched_ist,
  (SELECT COUNT(*) FROM data_job_market.jobs.dq_results
    WHERE run_id = (SELECT run_id FROM latest_dq)
      AND status = 'fail') AS dq_fail_count,
  (SELECT COUNT(*) FROM data_job_market.jobs.dq_results
    WHERE run_id = (SELECT run_id FROM latest_dq)
      AND status = 'warn') AS dq_warn_count;

-- dataset: role_mix
SELECT
  CASE role_family
    WHEN 'DE' THEN 'Data Engineer'
    WHEN 'DA' THEN 'Data Analyst'
    WHEN 'Data QA' THEN 'Data QA'
    ELSE 'Other Data'
  END AS role_display,
  role_family,
  SUM(job_count) AS jobs
FROM data_job_market.jobs.gold_daily_role_city_snapshot
WHERE snapshot_date = (
  SELECT MAX(snapshot_date)
  FROM data_job_market.jobs.gold_daily_role_city_snapshot)
GROUP BY role_family
ORDER BY jobs DESC;

-- dataset: segment_mix
SELECT
  CASE segment
    WHEN 'india_onsite_hybrid' THEN 'India onsite/hybrid'
    WHEN 'remote_india_eligible' THEN 'Remote (India-eligible)'
    WHEN 'global_remote' THEN 'Global remote'
    ELSE segment
  END AS segment_display,
  segment,
  SUM(active) AS jobs
FROM data_job_market.jobs.gold_role_trend
WHERE trend_date = (
  SELECT MAX(trend_date) FROM data_job_market.jobs.gold_role_trend)
GROUP BY segment
ORDER BY jobs DESC;

-- dataset: top_skills_headline
WITH headline AS (
  SELECT SUM(job_count) AS jobs
  FROM data_job_market.jobs.gold_daily_role_city_snapshot
  WHERE snapshot_date = (
          SELECT MAX(snapshot_date)
          FROM data_job_market.jobs.gold_daily_role_city_snapshot)
    AND role_family IN ('DE', 'DA', 'Data QA')
)
SELECT
  s.skill,
  SUM(s.job_count) AS jobs_with_skill,
  ROUND(100.0 * SUM(s.job_count) / (SELECT jobs FROM headline), 1)
    AS share_pct_of_headline,
  (SELECT jobs FROM headline) AS headline_denominator
FROM data_job_market.jobs.gold_daily_role_skill_snapshot s
WHERE s.snapshot_date = (
        SELECT MAX(snapshot_date)
        FROM data_job_market.jobs.gold_daily_role_skill_snapshot)
  AND s.role_family IN ('DE', 'DA', 'Data QA')
GROUP BY s.skill
ORDER BY jobs_with_skill DESC
LIMIT 10;

-- dataset: top_cities
SELECT city, SUM(job_count) AS jobs
FROM data_job_market.jobs.gold_daily_role_city_snapshot
WHERE snapshot_date = (
  SELECT MAX(snapshot_date)
  FROM data_job_market.jobs.gold_daily_role_city_snapshot)
GROUP BY city
ORDER BY jobs DESC
LIMIT 10;

-- dataset: top_companies
WITH canonical AS (
  SELECT COUNT(*) AS jobs
  FROM data_job_market.jobs.silver_jobs_current
  WHERE duplicate_of_job_key IS NULL AND status = 'active'
)
SELECT
  company,
  SUM(active_jobs) AS active_jobs,
  ROUND(100.0 * SUM(active_jobs) / (SELECT jobs FROM canonical), 1)
    AS share_pct_of_canonical,
  SUM(new_jobs_7d) AS new_jobs_7d_baseline
FROM data_job_market.jobs.gold_daily_company_snapshot
WHERE snapshot_date = (
  SELECT MAX(snapshot_date)
  FROM data_job_market.jobs.gold_daily_company_snapshot)
GROUP BY company
ORDER BY active_jobs DESC
LIMIT 10;

-- dataset: company_concentration
WITH ranked AS (
  SELECT company, SUM(active_jobs) AS active_jobs,
         ROW_NUMBER() OVER (ORDER BY SUM(active_jobs) DESC) AS rn
  FROM data_job_market.jobs.gold_daily_company_snapshot
  WHERE snapshot_date = (
    SELECT MAX(snapshot_date)
    FROM data_job_market.jobs.gold_daily_company_snapshot)
  GROUP BY company
),
canonical AS (
  SELECT COUNT(*) AS jobs
  FROM data_job_market.jobs.silver_jobs_current
  WHERE duplicate_of_job_key IS NULL AND status = 'active'
)
SELECT
  (SELECT jobs FROM canonical) AS canonical_active,
  SUM(CASE WHEN rn <= 5 THEN active_jobs ELSE 0 END) AS top5_jobs,
  ROUND(100.0 * SUM(CASE WHEN rn <= 5 THEN active_jobs ELSE 0 END)
        / (SELECT jobs FROM canonical), 1) AS top5_share_pct,
  COUNT(*) AS companies_hiring
FROM ranked;

-- dataset: latest_postings
SELECT
  title,
  company,
  CASE role_family
    WHEN 'DE' THEN 'Data Engineer'
    WHEN 'DA' THEN 'Data Analyst'
    WHEN 'Data QA' THEN 'Data QA'
    ELSE 'Other Data'
  END AS role_display,
  role_family,
  COALESCE(city, 'Not specified') AS city,
  segment,
  CAST(posted_at AS DATE) AS posted_date,
  source,
  source_url
FROM data_job_market.jobs.gold_latest_postings
ORDER BY posted_at DESC NULLS LAST
LIMIT 25;

-- dataset: role_kpi
SELECT
  CASE role_family
    WHEN 'DE' THEN 'Data Engineer'
    WHEN 'DA' THEN 'Data Analyst'
    WHEN 'Data QA' THEN 'Data QA'
    ELSE 'Other Data'
  END AS role_display,
  role_family,
  COUNT(*) AS jobs,
  SUM(CASE WHEN segment IN ('india_onsite_hybrid',
                            'remote_india_eligible')
           THEN 1 ELSE 0 END) AS india_jobs,
  SUM(CASE WHEN city = 'Hyderabad' THEN 1 ELSE 0 END)
    AS hyderabad_jobs,
  SUM(CASE WHEN segment = 'remote_india_eligible' THEN 1 ELSE 0 END)
    AS remote_india_jobs,
  SUM(CASE WHEN segment = 'global_remote' THEN 1 ELSE 0 END)
    AS global_jobs
FROM data_job_market.jobs.silver_jobs_current
WHERE duplicate_of_job_key IS NULL AND status = 'active'
GROUP BY role_family;

-- dataset: role_top_skills
WITH role_total AS (
  SELECT role_family, SUM(job_count) AS jobs
  FROM data_job_market.jobs.gold_daily_role_city_snapshot
  WHERE snapshot_date = (
    SELECT MAX(snapshot_date)
    FROM data_job_market.jobs.gold_daily_role_city_snapshot)
  GROUP BY role_family
)
SELECT
  CASE s.role_family
    WHEN 'DE' THEN 'Data Engineer'
    WHEN 'DA' THEN 'Data Analyst'
    WHEN 'Data QA' THEN 'Data QA'
    ELSE 'Other Data'
  END AS role_display,
  s.role_family,
  s.skill,
  SUM(s.job_count) AS jobs_with_skill,
  ROUND(100.0 * SUM(s.job_count) / MAX(t.jobs), 1)
    AS share_pct_of_role,
  MAX(t.jobs) AS role_denominator
FROM data_job_market.jobs.gold_daily_role_skill_snapshot s
JOIN role_total t ON t.role_family = s.role_family
WHERE s.snapshot_date = (
  SELECT MAX(snapshot_date)
  FROM data_job_market.jobs.gold_daily_role_skill_snapshot)
GROUP BY s.role_family, s.skill
ORDER BY s.role_family, jobs_with_skill DESC;

-- dataset: role_seniority
SELECT
  CASE role_family
    WHEN 'DE' THEN 'Data Engineer'
    WHEN 'DA' THEN 'Data Analyst'
    WHEN 'Data QA' THEN 'Data QA'
    ELSE 'Other Data'
  END AS role_display,
  role_family,
  COALESCE(seniority, 'Not specified') AS seniority,
  COUNT(*) AS jobs
FROM data_job_market.jobs.silver_jobs_current
WHERE duplicate_of_job_key IS NULL AND status = 'active'
GROUP BY role_family, COALESCE(seniority, 'Not specified')
ORDER BY role_family, jobs DESC;

-- dataset: role_top_cities
SELECT
  CASE role_family
    WHEN 'DE' THEN 'Data Engineer'
    WHEN 'DA' THEN 'Data Analyst'
    WHEN 'Data QA' THEN 'Data QA'
    ELSE 'Other Data'
  END AS role_display,
  role_family,
  city,
  job_count AS jobs
FROM data_job_market.jobs.gold_daily_role_city_snapshot
WHERE snapshot_date = (
  SELECT MAX(snapshot_date)
  FROM data_job_market.jobs.gold_daily_role_city_snapshot)
ORDER BY role_family, jobs DESC;

-- dataset: role_top_companies
SELECT
  CASE role_family
    WHEN 'DE' THEN 'Data Engineer'
    WHEN 'DA' THEN 'Data Analyst'
    WHEN 'Data QA' THEN 'Data QA'
    ELSE 'Other Data'
  END AS role_display,
  role_family,
  company,
  active_jobs,
  new_jobs_7d AS new_jobs_7d_baseline
FROM data_job_market.jobs.gold_daily_company_snapshot
WHERE snapshot_date = (
  SELECT MAX(snapshot_date)
  FROM data_job_market.jobs.gold_daily_company_snapshot)
ORDER BY role_family, active_jobs DESC;

-- dataset: india_global_delta
SELECT
  CASE role_family
    WHEN 'DE' THEN 'Data Engineer'
    WHEN 'DA' THEN 'Data Analyst'
    ELSE role_family
  END AS role_display,
  role_family,
  skill,
  ROUND(india_share_pct, 1) AS india_share_pct,
  ROUND(global_share_pct, 1) AS global_share_pct,
  ROUND(delta_pct, 1) AS delta_pct_points
FROM data_job_market.jobs.gold_india_vs_global_skills
WHERE role_family IN ('DE', 'DA')
ORDER BY role_family, ABS(delta_pct) DESC;

-- dataset: qa_india_global_counts
-- Data QA is thin (n = 3 canonical day 1): counts only, no shares.
SELECT
  CASE WHEN segment IN ('india_onsite_hybrid',
                        'remote_india_eligible')
       THEN 'India' ELSE 'Global' END AS geography,
  s.skill,
  COUNT(DISTINCT c.job_key) AS jobs_with_skill
FROM data_job_market.jobs.silver_jobs_current c
JOIN data_job_market.jobs.silver_job_skills s
  ON s.job_key = c.job_key
WHERE c.duplicate_of_job_key IS NULL AND c.status = 'active'
  AND c.role_family = 'Data QA'
GROUP BY geography, s.skill
ORDER BY geography, jobs_with_skill DESC;

-- dataset: role_segment_matrix
SELECT
  CASE role_family
    WHEN 'DE' THEN 'Data Engineer'
    WHEN 'DA' THEN 'Data Analyst'
    WHEN 'Data QA' THEN 'Data QA'
    ELSE 'Other Data'
  END AS role_display,
  segment,
  active AS jobs,
  new_jobs,
  expired,
  reposted
FROM data_job_market.jobs.gold_role_trend
WHERE trend_date = (
  SELECT MAX(trend_date) FROM data_job_market.jobs.gold_role_trend)
ORDER BY role_family, segment;

-- dataset: city_compare
SELECT
  CASE role_family
    WHEN 'DE' THEN 'Data Engineer'
    WHEN 'DA' THEN 'Data Analyst'
    WHEN 'Data QA' THEN 'Data QA'
    ELSE 'Other Data'
  END AS role_display,
  role_family,
  CASE
    WHEN city = 'Hyderabad' THEN 'Hyderabad'
    WHEN city = 'Bengaluru' THEN 'Bengaluru'
    WHEN segment = 'india_onsite_hybrid' THEN 'Other India'
    WHEN segment = 'remote_india_eligible' THEN 'Remote India'
    ELSE 'Global remote'
  END AS city_group,
  COUNT(*) AS jobs
FROM data_job_market.jobs.silver_jobs_current
WHERE duplicate_of_job_key IS NULL AND status = 'active'
GROUP BY role_family, city_group
ORDER BY role_family, jobs DESC;

-- dataset: pipeline_funnel
SELECT 'Registry files (incl. manifest)' AS stage,
       COUNT(*) AS rows_count, 1 AS stage_order
FROM data_job_market.jobs.processed_files
UNION ALL
SELECT 'Bronze rows', COUNT(*), 2
FROM data_job_market.jobs.bronze_jobs_raw
UNION ALL
SELECT 'Silver rows', COUNT(*), 3
FROM data_job_market.jobs.silver_jobs_current
UNION ALL
SELECT 'Canonical active', COUNT(*), 4
FROM data_job_market.jobs.silver_jobs_current
WHERE duplicate_of_job_key IS NULL AND status = 'active'
UNION ALL
SELECT 'Gold latest postings', COUNT(*), 5
FROM data_job_market.jobs.gold_latest_postings
UNION ALL
SELECT 'Quarantined', COUNT(*), 6
FROM data_job_market.jobs.silver_quarantine
ORDER BY stage_order;

-- dataset: pipeline_freshness
SELECT
  (SELECT MAX(snapshot_date)
     FROM data_job_market.jobs.gold_daily_role_city_snapshot)
    AS snapshot_date,
  (SELECT convert_timezone('UTC', 'Asia/Kolkata', MAX(observed_at))
     FROM data_job_market.jobs.silver_job_observations)
    AS last_fetched_ist,
  ROUND((UNIX_TIMESTAMP(CURRENT_TIMESTAMP())
         - UNIX_TIMESTAMP((SELECT MAX(observed_at)
           FROM data_job_market.jobs.silver_job_observations)))
        / 3600.0, 1) AS age_hours,
  (SELECT COUNT(*) FROM data_job_market.jobs.silver_quarantine)
    AS quarantined,
  (SELECT COUNT(*) FROM data_job_market.jobs.silver_jobs_current
    WHERE duplicate_of_job_key IS NOT NULL) AS duplicate_rows;

-- dataset: latest_audit_runs
SELECT
  get_json_object(detail, '$.notebook') AS notebook,
  status,
  convert_timezone('UTC', 'Asia/Kolkata', started_at)
    AS started_ist,
  files_processed,
  rows_in,
  rows_out,
  rows_quarantined,
  duplicates_removed
FROM data_job_market.jobs.audit_runs
ORDER BY started_at DESC
LIMIT 10;

-- dataset: latest_dq_results
SELECT check_name, status, detail,
       convert_timezone('UTC', 'Asia/Kolkata', checked_at)
         AS checked_ist
FROM data_job_market.jobs.dq_results
WHERE run_id = (
  SELECT run_id FROM data_job_market.jobs.dq_results
  ORDER BY checked_at DESC LIMIT 1)
ORDER BY CASE status WHEN 'fail' THEN 0 WHEN 'warn' THEN 1 ELSE 2 END,
         check_name;
