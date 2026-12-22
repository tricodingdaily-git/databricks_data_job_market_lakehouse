# Databricks Live Data Job Market Lakehouse

Scheduled live-data lakehouse tracking **Data Engineer, Data Analyst and
Data QA** job postings (India + remote-global): skills in demand, India city
demand, companies hiring, new/expired/reposted jobs, trends over time.

"> Status: Phase 4 complete 22 Dec 2026 — gold + DQ notebook
> (`notebooks/03_build_gold_dq.py`) built six gold tables for snapshot
> 2026-12-22 from 245 canonical silver jobs (DE 73, DA 41, Data QA 3,
> Other Data 128; India 195, global 50, Hyderabad 10), DQ 15 pass /
> 1 warn (skills coverage 38% no skills) / 1 fail (source completeness
> 62/102, 32 Workday HTTP 429, non-critical), rerun unchanged.
> Workspace-only AI/BI dashboard "Live Data Job Market Lakehouse"
> published with Overview | DE | DA | Data QA | Compare | Pipeline
> Health pages, KPIs verified (245 / headline 117 / India 195 /
> Hyderabad 10). Workflow manual-only, no cron yet. Phase 2.1
> pacing fix proof run 22 Dec 2026 (fetch-jobs #2) did NOT meet its
> gates: Workday 3/36 succeeded, 13 failed 429 after retries, 20
> deferred by circuit breaker, completeness 62.5%, duration 14m25s,
> kept 258, upload clean to hour=15 partition, tables untouched.
> Conclusion: pacing was not the cause — GitHub runner IP limiting at
> Workday. User accepted partial Workday coverage (no sharding) and
> approved Phase 5 (schedule + expiry) 22 Dec 2026; building:
> expiry notebook `notebooks/02b_expire_jobs.py` (expire only after
> source succeeded 2 consecutive runs absent + 48h; 429/deferred
> never counts against a job), `REPOSTED` patch in silver, DQ
> recalibration (freshness warn >7h/fail >13h, source completeness
> split non-Workday/overall, 18 checks). Lakeflow Job + GitHub cron
> not yet enabled; synthetic expiry tests + manual job run loading
> `hour=15` come before schedules go on. Earlier
> data proofs: Phase 0d projected 320 kept jobs, all five GO criteria
> pass. Reports: `phase0b-data-proof-report.md`,
> `phase0c-gcc-hyderabad-report.md`,
> `phase0d-it-services-portals-report.md` in the goal files folder.

## Architecture (target)

```
Remotive | RemoteOK | Arbeitnow | Jobicy | Himalayas | 96 verified
ATS boards + GCC/consultancy company portals (Greenhouse/Greenhouse-EU/
Lever/Lever-EU/Ashby/SmartRecruiters/Workable/Rippling* + Workday CXS/
Oracle Recruiting/Eightfold public portal endpoints)
        |  GitHub Actions cron every 6 hours (fetch outside Databricks:
        |  Free Edition restricts outbound internet)
        v
UC Volume landing (JSON + manifest)  --Files API, files-scope token in GH Secrets
        |  Lakeflow Job every 6 hours (15 min after fetch)
        v
bronze_jobs_raw -> silver (current + events + observations + quarantine)
                -> gold daily snapshots -> AI/BI dashboard
Dashboard sections: Overview | DE | DA | Data QA | Compare | Pipeline Health
```

## Fetcher

```bash
python3 fetcher/fetch_jobs.py --dry-run --out /tmp/phase0_dry_run
python3 -m unittest discover -s tests -v
# Phase 2 upload (GitHub Actions; secrets via env, never in code):
#   DATABRICKS_HOST / DATABRICKS_TOKEN set -> per-source JSON +
#   _manifest.json (uploaded last) to
#   /Volumes/data_job_market/jobs/landing/raw/source=<source>/dt=<IST date>/hour=<IST hour>/
python3 fetcher/fetch_jobs.py --upload --out out
```

- Config is JSON (`config/config.json`): sources, verified ATS watchlist,
  role keywords, skill dictionary, city mapping. No extra dependencies
  beyond `requests` (urllib fallback included).
- Polite by design: honest User-Agent, timeouts, retry only on 429/5xx
  respecting `Retry-After`, pause between requests, Remotive exactly
  1 request/run, partial source failure does not fail the run.
- Classification: one primary `role_family` (DE/DA/Data QA/Other Data,
  precedence Data QA > DE > DA), seniority, segment
  (`india_onsite_hybrid` / `remote_india_eligible` / `global_remote`),
  skill extraction, cross-source dedup fingerprint.
- Watchlist only includes companies whose ATS + board token were verified
  from careers URLs / explicit slug sources. Unverified or conflicting
  candidates are listed in config as skipped, never guessed.

## Sources & attribution

Job data from [Remotive](https://remotive.com), [Remote OK](https://remoteok.com),
[Arbeitnow](https://www.arbeitnow.com) and company career pages via public
ATS job-board APIs (Greenhouse, Lever, Ashby). Listings link back to the
original posting; full descriptions are never republished in dashboards.
No scraping of Naukri/LinkedIn/Indeed.

## Honest limits

- Curated watchlist (96 boards/portals) + remote boards = a market sample,
  **not** all-India coverage. Verified Workday/Oracle/Eightfold portals are
  included (title/metadata only, search-capped); SuccessFactors/iCIMS/
  Taleo/Avature and custom portals are not yet adapted.
- History starts on pipeline launch day; no backfill of past demand exists.
  Week-over-week trends are meaningful after 2–4 weeks of scheduled runs.
- Salary disclosure is sparse (especially India ATS postings); salary views
  show sample size and are never imputed or currency-converted in v1.
- Remotive listings are delayed 24h and fetch guidance caps freshness at
  6-hourly, which matches the schedule.


## Phase 0b notes (22 Dec 2026)

- Watchlist: 37 URL-verified boards in `config/config.json`
  (`watchlist_verified`, each with verification evidence;
  `watchlist_unverified_skipped` records why others were dropped —
  e.g. BrowserStack now Workday, MoEngage now Kula, Postman Greenhouse
  board returns 404 despite listing evidence).
- Adapters added: SmartRecruiters (official public Posting API,
  India-filtered `country=in`, detail only for kept jobs, capped),
  Workable widget JSON (observable, not an officially documented public
  contract), Rippling board JSON (experimental — no official public
  contract; ThoughtSpot board contributed 0 kept, so no headline count
  depends on it), Greenhouse EU, Lever EU, Jobicy and Himalayas boards
  (public APIs; credit source + preserve source/apply URLs, no onward
  distribution to other job boards).
- Taxonomy v2.1: broader DE/DA/Data QA titles, exclusion titles
  (Product Manager, Solutions Architect, Sales, Support, Recruiter,
  L&D, HR), generic QA needs data evidence in the title, generic
  Business Analyst needs SQL/reporting/dashboard evidence.
- Attribution: Remotive/RemoteOK/Arbeitnow/Jobicy/Himalayas listings must
  link back to the source listing; dashboard shows title/company/link,
  never republishes full descriptions to other job boards.
- Adzuna India is an optional future source only: it needs a free
  `app_id`/`app_key` the user would create and store in GitHub Secrets.
  No key exists and none was created in Phase 0b.
- Known limits: curated watchlist (not all India hiring; Data QA roles
  concentrate in service firms on Naukri/Workday/iCIMS), Bengaluru-heavy,
  consulting/staffing boards (Brillio, Capco, Two95) dominate volume,
  Remotive targeted query appears ignored (13 jobs, 0 data roles),
  SmartRecruiters fallback counts are India-filtered by design.

## Phase 0c notes (22 Dec 2026) — GCC + consultancies, Hyderabad

- 200 GCC/consultancy candidates checked via careers-URL evidence; public
  ATS positives are rare (Visa, ServiceNow, Bosch, Tiger Analytics,
  TTEC Digital, Endava, Sopra Steria, Tietoevry). Company-portal adapters
  added for Workday CXS, Oracle Recruiting and Eightfold (public
  unauthenticated endpoints, honest UA, metadata + link-back only, stop on
  403/429). Entries tagged company_type gcc/consultancy, source_type
  ats_board/company_portal, portal_platform in config.
- Incremental unique kept +73 (DE +31, DA +13, Data QA +0, Other +29);
  Hyderabad +24 (projected 28). Projected totals: kept 249, DE 76, DA 41,
  Data QA 4, Other 128, India+remote-India 205.
- LinkedIn ruled out: no public read API for job listings, Job Posting API
  is partner-only posting, User Agreement prohibits scrapers. Optional
  later alternative: user-created LinkedIn job-alert emails parsed from the
  user's own mailbox.
- Limits: portal jobs are title/metadata-only (skills understated), Workday
  search capped/relevance-ranked (floor, not census), Tiger Analytics kept
  jobs are global-remote not India, SuccessFactors/iCIMS/Taleo/Avature
  portals not yet adapted.

## Phase 0d notes (22 Dec 2026) — large IT-services portals

- 42 companies checked (68/100 requests); Cognizant (403 Cloudflare),
  Wipro (SuccessFactors, robots-disallowed search) and Capgemini
  (SuccessFactors + jobstream API timeouts) legitimately blocked, 0
  counted — supply exists behind the blocks.
- Incremental counted +71 distinct requisitions (DE +57, DA +2,
  Data QA +1, Other +11; Hyderabad +45), 0 duplicates vs Phase 0b+0c.
  Projected totals: kept 320 (279 fingerprint-unique), DE 133, DA 43,
  Data QA 5, Other 139, India+remote-India 276, Hyderabad 73/32.
  Data QA 4 → 5 (Zensar, Pune) — all five GO criteria now pass.
- Concentration risk: Accenture 42 kept, all Hyderabad, incl. 39
  requisitions titled "Data Engineer" — dashboard shows requisition
  count, unique titles and company mix separately.
- Watchlist now 96 verified entries; blocked portals documented in
  config. SuccessFactors/Darwinbox adapters + Capgemini retry are
  Phase 2+ expansion, not Phase 1 blockers.
