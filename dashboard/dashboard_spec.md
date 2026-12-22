# AI/BI Dashboard Spec — Live Data Job Market Lakehouse (Phase 4)

Build spec for browser execution in the Databricks workspace.
Workspace-visible only: no public link, no external sharing.
Datasets are the named blocks in `queries.sql` (21 datasets).
Gold-first; silver only where noted. All counts are canonical
(`duplicate_of_job_key IS NULL AND status = 'active'`).

**Dashboard title:** Data Job Market Lakehouse — DE / DA / Data QA

**Honesty line (text widget at top of EVERY page, exact text):**

> Baseline snapshot 22 Dec 2026 · n = 245 canonical jobs (257 landed,
> 12 exact duplicates removed) · one fetch so far — trends need weeks
> of history · 32 Workday sources rate-limited (HTTP 429) in this fetch

Update the date/n when history accumulates; never remove the
one-fetch caveat until scheduled history exists.

**Filters:** add dashboard filters only where the dataset exposes the
field (`role_display`, `segment`, `city`, `company`, `skill`).
Role pages are hard-filtered to their role via widget filters on
`role_display` (build DE page, duplicate for DA and Data QA, change
the filter value). Snapshot date has one value on day 1 — no date
filter needed yet.

## Page 1 — Overview (12 widgets)

| # | Widget | Type | Dataset | Fields |
|---|--------|------|---------|--------|
| 1 | Honesty line | text | — | exact text above |
| 2 | Canonical active jobs | counter | kpi_overview | canonical_active |
| 3 | Headline DE+DA+QA | counter | kpi_overview | headline_de_da_qa |
| 4 | India total | counter | kpi_overview | india_total |
| 5 | Hyderabad total | counter | kpi_overview | hyderabad_total |
| 6 | Duplicates removed | counter | kpi_overview | duplicates_removed |
| 7 | DQ warn / fail | counter ×2 or table | kpi_overview | dq_warn_count, dq_fail_count |
| 8 | Role mix (Other Data separate) | bar | role_mix | x=role_display, y=jobs |
| 9 | Segment mix | donut | segment_mix | segment_display, jobs |
| 10 | Top 10 headline skills | bar | top_skills_headline | x=skill, y=jobs_with_skill; subtitle shows share + denominator 117 |
| 11 | Top cities | bar | top_cities | x=city, y=jobs |
| 12 | Top companies + latest postings | table ×2 | top_companies, latest_postings | company/active/share/new-7d-baseline; title/company/role/city/posted/source_url as link |

Day-1 expected: canonical 245, headline 117 (73+41+3), India 195
(185+10), Other Data 128, duplicates removed 12 (bronze 257 −
silver 245 exact identity duplicates; silver duplicate pointers
are 0). Hyderabad exact value from gold at build time.
Last fetched + snapshot date: add as text under KPI row from
kpi_overview (last_fetched_ist, snapshot_date) if counter layout
allows; otherwise Pipeline Health carries them.

## Pages 2–4 — Data Engineer / Data Analyst / Data QA (11 widgets each; QA 12)

Same layout per role; every dataset widget filtered
`role_display = '<role>'`.

| # | Widget | Type | Dataset | Fields |
|---|--------|------|---------|--------|
| 1 | Honesty line | text | — | exact text above |
| 2 | Role n | counter | role_kpi | jobs |
| 3 | India | counter | role_kpi | india_jobs |
| 4 | Hyderabad | counter | role_kpi | hyderabad_jobs |
| 5 | Remote India | counter | role_kpi | remote_india_jobs |
| 6 | Global | counter | role_kpi | global_jobs |
| 7 | Top skills (count + share, denominator in subtitle) | bar | role_top_skills | x=skill, y=jobs_with_skill (top 10) |
| 8 | Seniority mix | bar | role_seniority | x=seniority, y=jobs |
| 9 | Top cities | bar | role_top_cities | x=city, y=jobs (top 10) |
| 10 | Top companies | table | role_top_companies | company, active_jobs, new_jobs_7d_baseline (top 10) |
| 11 | Latest postings | table | latest_postings | filtered role_display; title/company/city/posted/source_url link |

**Data QA page differences (12th widget + changes):**
- Thin-sample banner text widget, exact text:
  "Data QA: n = 3 canonical jobs (4 landed) — counts only,
  percentages are not meaningful yet."
- Top skills as **table of counts** (skill, jobs_with_skill), no
  share headline. Same for any share field: hide it.

Day-1 expected role n: DE 73, DA 41, Data QA 3.

## Page 5 — Compare (6 widgets)

| # | Widget | Type | Dataset | Fields |
|---|--------|------|---------|--------|
| 1 | Honesty line | text | — | exact text above |
| 2 | India vs global skill delta (DE+DA) | table | india_global_delta | role, skill, india %, global %, delta pp (top 15 by abs delta per role via widget limit) |
| 3 | Delta chart | horizontal bar | india_global_delta | x=delta_pct_points, y=skill, colour by role_display |
| 4 | QA India/global counts | table | qa_india_global_counts | geography, skill, jobs_with_skill (counts only) |
| 5 | Role × segment matrix + city compare | table + bar | role_segment_matrix, city_compare | jobs/new/expired/reposted; x=city_group, y=jobs, colour role |
| 6 | Company concentration | table + counter | top_companies, company_concentration | active/share/new-7d-baseline; top5_share_pct counter |

Expired/reposted are 0 on day 1 (expiry deferred to Phase 5) —
label the matrix subtitle "expired/reposted start with Phase 5
expiry; day-1 new = active (baseline)".

## Page 6 — Pipeline Health (8 widgets)

| # | Widget | Type | Dataset | Fields |
|---|--------|------|---------|--------|
| 1 | Honesty line | text | — | exact text above |
| 2 | Snapshot date | counter/text | pipeline_freshness | snapshot_date |
| 3 | Last fetched (IST) | counter/text | pipeline_freshness | last_fetched_ist |
| 4 | Age hours | counter | pipeline_freshness | age_hours |
| 5 | Funnel | table (or bar) | pipeline_funnel | stage, rows_count ordered by stage_order |
| 6 | Latest audit runs | table | latest_audit_runs | notebook, status, started_ist, rows in/out |
| 7 | Latest DQ results | table | latest_dq_results | check_name, status, detail (fail/warn first) |
| 8 | Source completeness note | text | — | "Source completeness is in the DQ table above (source_completeness_non_workday + source_completeness_overall, Phase 5 split; detail shows Workday x/36). Workday is IP-limited from the GitHub runner — partial coverage accepted; per-source detail lives in the Volume manifest, not a table." |

Day-1 funnel expected: registry 39 → bronze 257 → silver 245 →
canonical 245 → gold latest 245 → quarantined 0.

## Build + verification checklist (browser)

1. Create datasets from `queries.sql` blocks verbatim; if a query
   errors, fix syntax only, never change grain/denominator silently —
   report any change.
2. Build Overview first, screenshot-check every KPI against
   `kpi_overview` query output (245 / 117 / 195 / Hyderabad value).
3. Duplicate role page ×3 with role filter changed; QA banner added,
   QA shares hidden.
4. Compare + Pipeline Health; DQ table must show the split
   source_completeness_non_workday / source_completeness_overall
   statuses (18 DQ rows/run from Phase 5) and freshness as measured
   (warn > 7h, fail > 13h).
5. Publish workspace-only. No public link, no external sharing.
6. Screenshot every page; headline numbers must equal gold queries.

## Known AI/BI build risks

- Counter widgets bind one field each — 6 Overview counters may need
  6 widgets on the same dataset (fine) or a KPI/table fallback.
- Donut and horizontal diverging bar availability varies; fallback:
  bar for segment, table-only for delta if negative bars render badly.
- `source_url` may render as plain text, not a clickable link —
  acceptable; do not hand-edit URLs.
- Widget-level top-N limits and role filters must be set per widget;
  datasets intentionally return full role/skill lists for reuse.
- Text widgets: honesty line and QA banner are exact text above —
  do not paraphrase the caveats away.
