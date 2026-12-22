#!/usr/bin/env python3
"""Live Data Job Market Lakehouse fetcher.

Fetches DE / DA / Data QA job postings from public APIs (Remotive, RemoteOK,
Arbeitnow, company ATS boards Greenhouse/Lever/Ashby, company portals),
filters + classifies, and writes kept jobs + manifest + summary JSON.
Modes: --dry-run writes local files only; --upload (Phase 2) additionally
uploads per-source JSON + _manifest.json to the Databricks UC Volume via
the Files API, reading DATABRICKS_HOST / DATABRICKS_TOKEN from the
environment only (never logged, never in code).
Polite: honest UA, timeouts, retry only 429/5xx respecting Retry-After,
pause between requests, partial source failure does not fail the run.
"""
import argparse, hashlib, html, json, os, random, re, sys, time
import urllib.error, urllib.parse, urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    import requests
except ImportError:  # pragma: no cover
    requests = None

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG = ROOT / "config" / "config.json"


def load_config(path=DEFAULT_CONFIG):
    return json.loads(Path(path).read_text())


def strip_html(text):
    if not text:
        return ""
    text = html.unescape(str(text))
    text = re.sub(r"<[^>]+>", " ", text)
    return re.sub(r"\s+", " ", html.unescape(text)).strip()


def norm_text(s):
    return re.sub(r"[^a-z0-9]+", " ", str(s or "").lower()).strip()


def parse_date(value):
    if value in (None, "", 0):
        return None
    if isinstance(value, (int, float)):  # epoch s or ms (Lever/Arbeitnow)
        ts = value / 1000 if value > 1e11 else value
        return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
    return str(value)


# ---------- classification ----------
def classify_role(title, description, cfg):
    t = f" {norm_text(title)} "
    desc = norm_text(description)
    # Taxonomy v2 exclusions: PM/architect/sales/support titles that merely
    # mention data engineering are not data roles.
    if any(norm_text(x) in t for x in cfg.get("exclusion_titles", [])):
        return None, [], None
    matched = {}
    for role in ["Data QA", "DE", "DA", "Other Data"]:  # precedence order
        hits = [k for k in cfg["role_keywords"][role] if norm_text(k) in t]
        if hits:
            matched[role] = hits
    for role, rule in cfg.get("conditional_roles", {}).items():
        if role in matched:
            continue
        title_hits = [k for k in rule["title_any"] if norm_text(k) in t]
        evidence_text = t if rule.get("evidence_scope") == "title" else f"{t} {desc}"
        # word-boundary evidence: "database" must not count as "data" evidence
        if title_hits and any(re.search(rf"\b{re.escape(norm_text(e))}\b", evidence_text)
                              for e in rule["evidence_any"]):
            matched[role] = title_hits
    for role in ["Data QA", "DE", "DA", "Other Data"]:
        if role in matched:
            conf = "high" if role in cfg["role_keywords"] and any(
                norm_text(k) in t for k in cfg["role_keywords"][role]) else "medium"
            return role, matched[role], conf
    return None, [], None


def seniority(title):
    t = norm_text(title)
    for label, keys in [("intern", ["intern", "internship"]),
                        ("principal", ["principal"]), ("staff", ["staff"]),
                        ("manager", ["manager", "head of", "director"]),
                        ("lead", ["lead"]), ("senior", ["senior", "sr"]),
                        ("junior", ["junior", "jr", "associate", "entry level"])]:
        if any(re.search(rf"\b{re.escape(k)}\b", t) for k in keys):
            return label
    return "mid"


def extract_skills(title, description, cfg):
    text = f"{title} {description}"
    found = []
    for skill in cfg["skills"]:
        if skill == "R":  # case-sensitive, avoid matching every 'r'
            if re.search(r"\bR\b(?=[\s,;\)\.]|$)", text):
                found.append(skill)
            continue
        if re.search(rf"(?<![A-Za-z0-9]){re.escape(skill)}(?![A-Za-z0-9])", text, re.I):
            found.append(skill)
    return found


def classify_segment(location, is_remote, cfg, source):
    loc = norm_text(location)
    city = None
    for key, canon in cfg["city_mapping"].items():
        if re.search(rf"\b{re.escape(key)}\b", loc):
            city = canon
            break
    india = bool(city) or bool(re.search(r"\bindia\b", loc))
    remote = bool(is_remote) or "remote" in loc
    if india and remote:
        return "remote_india_eligible", city
    if india:
        return "india_onsite_hybrid", city
    if any(norm_text(k) in loc for k in cfg["india_remote_keywords"]):
        return "remote_india_eligible", city
    if remote or source in ("remotive", "remoteok"):
        return "global_remote", city
    return None, city  # non-India on-site: out of scope


def fingerprint(company, title, city, segment):
    base = f"{norm_text(company)}|{norm_text(title)}|{norm_text(city or segment)}"
    return hashlib.sha256(base.encode()).hexdigest()[:16]


def enrich(job, cfg):
    """Return (kept_job_or_None, filter_reason_or_None)."""
    role, hits, conf = classify_role(job["title"], job.get("description_text", ""), cfg)
    if not role:
        return None, "filtered_role"
    segment, city = classify_segment(job.get("location_raw", ""), job.get("is_remote"),
                                     cfg, job["source"])
    if not segment:
        return None, "filtered_segment_non_india_onsite"
    job = dict(job)
    job.update(role_family=role, matched_keywords=hits, role_confidence=conf,
               seniority=seniority(job["title"]), segment=segment, city=city,
               skills=extract_skills(job["title"], job.get("description_text", ""), cfg))
    job["fingerprint"] = fingerprint(job["company"], job["title"], city, segment)
    job["content_hash"] = hashlib.sha256(
        f"{job['title']}|{job.get('location_raw','')}|{job.get('description_text','')[:2000]}"
        .encode()).hexdigest()
    return job, None


# ---------- parsers: raw payload -> common job dicts ----------
def _base(source, sid, title, company, location, url, posted, desc_html, **kw):
    d = dict(source=source, source_job_id=str(sid), title=title or "", company=company or "",
             location_raw=location or "", source_url=url or "", posted_at=parse_date(posted),
             description_text=strip_html(desc_html), is_remote=False,
             salary_min=None, salary_max=None, salary_currency=None,
             salary_period=None, salary_raw=None)
    d.update(kw)
    return d


def parse_remotive(payload):
    return [_base("remotive", j.get("id"), j.get("title"), j.get("company_name"),
                  j.get("candidate_required_location"), j.get("url"),
                  j.get("publication_date"), j.get("description"),
                  is_remote=True, salary_raw=j.get("salary") or None, raw=j)
            for j in payload.get("jobs", [])]


def parse_remoteok(payload):
    jobs = []
    for j in payload:
        if not isinstance(j, dict) or not j.get("position"):
            continue  # element[0] is the terms notice, not a job
        jobs.append(_base("remoteok", j.get("id"), j.get("position"), j.get("company"),
                          j.get("location"), j.get("url"), j.get("date"),
                          j.get("description"), is_remote=True,
                          salary_min=j.get("salary_min") or None,
                          salary_max=j.get("salary_max") or None,
                          salary_currency="USD" if j.get("salary_min") else None,
                          salary_period="year" if j.get("salary_min") else None, raw=j))
    return jobs


def parse_jobicy(payload):
    return [_base("jobicy", j.get("id"), j.get("jobTitle"), j.get("companyName"),
                  j.get("jobGeo"), j.get("url"), j.get("pubDate"),
                  j.get("jobDescription") or j.get("jobExcerpt"), is_remote=True,
                  salary_min=j.get("salaryMin"), salary_max=j.get("salaryMax"),
                  salary_currency=j.get("salaryCurrency"),
                  salary_period=j.get("salaryPeriod"), raw=j)
            for j in payload.get("jobs", [])]


def parse_himalayas(payload):
    out = []
    for j in payload.get("jobs", []):
        restrictions = j.get("locationRestrictions") or []
        loc = ", ".join(str(x) for x in restrictions) if restrictions else "Worldwide"
        out.append(_base("himalayas", j.get("guid"), j.get("title"),
                         j.get("companyName"), loc, j.get("applicationLink"),
                         j.get("pubDate"), j.get("description"), is_remote=True,
                         salary_min=j.get("minSalary"), salary_max=j.get("maxSalary"),
                         salary_currency=j.get("currency"),
                         salary_period=j.get("salaryPeriod"), raw=j))
    return out


def parse_arbeitnow(payload):
    return [_base("arbeitnow", j.get("slug"), j.get("title"), j.get("company_name"),
                  j.get("location"), j.get("url"), j.get("created_at"),
                  j.get("description"), is_remote=bool(j.get("remote")), raw=j)
            for j in payload.get("data", [])]


def parse_greenhouse(payload, company):
    out = []
    for j in payload.get("jobs", []):
        loc = (j.get("location") or {}).get("name", "")
        out.append(_base(f"greenhouse:{company}", j.get("id"), j.get("title"), company,
                         loc, j.get("absolute_url"),
                         j.get("first_published") or j.get("updated_at"),
                         j.get("content"), is_remote="remote" in loc.lower(), raw=j))
    return out


def parse_lever(payload, company):
    out = []
    for j in payload:
        cats = j.get("categories") or {}
        loc = cats.get("location", "")
        sal = j.get("salaryRange") or {}
        out.append(_base(f"lever:{company}", j.get("id"), j.get("text"), company,
                         loc, j.get("hostedUrl"), j.get("createdAt"),
                         j.get("descriptionPlain") or j.get("description"),
                         is_remote=(j.get("workplaceType") == "remote"
                                    or "remote" in loc.lower()),
                         salary_min=sal.get("min"), salary_max=sal.get("max"),
                         salary_currency=sal.get("currency"),
                         salary_period=sal.get("interval"), raw=j))
    return out


def parse_ashby(payload, company):
    out = []
    for j in payload.get("jobs", []):
        if j.get("isListed") is False:
            continue
        loc = j.get("location", "")
        secondary = ", ".join(s.get("location", "") for s in j.get("secondaryLocations", [])
                              if isinstance(s, dict))
        full_loc = "; ".join(x for x in [loc, secondary] if x)
        smin = smax = cur = None
        for tier in (j.get("compensation") or {}).get("compensationTiers", []) or []:
            for comp in tier.get("components", []) or []:
                if comp.get("compensationType") == "Salary":
                    smin, smax, cur = comp.get("minValue"), comp.get("maxValue"), comp.get("currencyCode")
        out.append(_base(f"ashby:{company}", j.get("id"), j.get("title"), company,
                         full_loc, j.get("jobUrl"), j.get("publishedAt"),
                         j.get("descriptionPlain") or j.get("descriptionHtml"),
                         is_remote=(j.get("workplaceType") == "Remote"
                         or (bool(j.get("isRemote")) and not j.get("workplaceType"))),
                         salary_min=smin, salary_max=smax, salary_currency=cur,
                         salary_period="year" if smin else None, raw=j))
    return out


def parse_smartrecruiters(payload, company, token=None):
    out = []
    for j in payload.get("content", []):
        loc = j.get("location") or {}
        loc_text = loc.get("fullLocation") or ", ".join(
            x for x in [loc.get("city"), loc.get("region"), loc.get("country")] if x)
        url = j.get("ref") or (f"https://jobs.smartrecruiters.com/{token}/{j.get('id')}"
                               if token else "")
        dept = (j.get("department") or {}).get("label", "")
        func = (j.get("function") or {}).get("label", "")
        out.append(_base(f"smartrecruiters:{company}", j.get("id"), j.get("name"),
                         company, loc_text, url, j.get("releasedDate"),
                         f"{dept} {func}",  # list has no description; detail enriches kept
                         is_remote=bool(loc.get("remote")), raw=j))
    return out


def parse_workable(payload, company, token=None):
    out = []
    for j in payload.get("jobs", []):
        locs = j.get("locations") or []
        loc_text = "; ".join(", ".join(
            x for x in [l.get("city"), l.get("state"), l.get("country")] if x)
            for l in locs if isinstance(l, dict))
        if not loc_text:
            loc_text = ", ".join(x for x in [j.get("city"), j.get("state"),
                                             j.get("country")] if x)
        out.append(_base(f"workable:{company}", j.get("shortcode"), j.get("title"),
                         company, loc_text, j.get("url") or j.get("application_url"),
                         j.get("published_on") or j.get("created_at"),
                         j.get("description") or j.get("full_description"),
                         is_remote=bool(j.get("telecommuting")), raw=j))
    return out


def parse_rippling(payload, company, token=None):
    out = []
    for j in payload.get("items", []):
        locs = j.get("locations") or []
        loc_text = "; ".join(
            ", ".join(x for x in [l.get("name"), l.get("city"), l.get("country")] if x)
            for l in locs if isinstance(l, dict))
        # remote only counts if the remote place is India / unspecified country
        is_remote = any(l.get("workplaceType") == "REMOTE" and
                        (l.get("countryCode") in ("IN", None, "") or
                         "india" in str(l.get("country", "")).lower())
                        for l in locs if isinstance(l, dict))
        dept = (j.get("department") or {}).get("name", "")
        out.append(_base(f"rippling:{company}", j.get("id"),
                         str(j.get("name") or "").strip(), company, loc_text,
                         j.get("url"), None, dept,  # detail enriches kept jobs
                         is_remote=is_remote, raw=j))
    return out


# ---------- HTTP ----------
def get_json(url, cfg, timeout=30, max_retries=2):
    headers = {"User-Agent": cfg["user_agent"], "Accept": "application/json"}
    last_err = None
    for attempt in range(max_retries + 1):
        try:
            if requests is not None:
                r = requests.get(url, headers=headers, timeout=timeout)
                status, hdrs, body = r.status_code, r.headers, r.text
            else:  # urllib fallback
                import urllib.request, urllib.error
                req = urllib.request.Request(url, headers=headers)
                try:
                    with urllib.request.urlopen(req, timeout=timeout) as resp:
                        status, hdrs, body = resp.status, resp.headers, resp.read().decode()
                except urllib.error.HTTPError as e:
                    status, hdrs, body = e.code, e.headers, e.read().decode(errors="replace")
            if status == 200:
                return json.loads(body), status, None
            last_err = f"HTTP {status}: {body[:200]}"
            if status == 429 or status >= 500:
                wait = min(float(hdrs.get("Retry-After", 2 ** attempt)), 15)
                time.sleep(wait)
                continue
            return None, status, last_err
        except Exception as e:  # network/timeout/JSON
            last_err = f"{type(e).__name__}: {e}"
            time.sleep(2 ** attempt)
    return None, None, last_err


ATS_URLS = {
    "greenhouse": "https://boards-api.greenhouse.io/v1/boards/{token}/jobs?content=true",
    "greenhouse_eu": "https://boards-api.eu.greenhouse.io/v1/boards/{token}/jobs?content=true",
    "lever": "https://api.lever.co/v0/postings/{token}?mode=json",
    "lever_eu": "https://api.eu.lever.co/v0/postings/{token}?mode=json",
    "ashby": "https://api.ashbyhq.com/posting-api/job-board/{token}?includeCompensation=true",
    "workable": "https://apply.workable.com/api/v1/widget/accounts/{token}?details=true",
    "rippling": ("https://api.rippling.com/platform/api/ats/v2/board/{token}/jobs"
                 "?groupJobsByLocation=true&page=0&pageSize=1000"),
    # smartrecruiters handled specially: country=in filter + offset pagination
}
ATS_PARSERS = {"greenhouse": parse_greenhouse, "greenhouse_eu": parse_greenhouse,
               "lever": parse_lever, "lever_eu": parse_lever, "ashby": parse_ashby,
               "smartrecruiters": parse_smartrecruiters, "workable": parse_workable,
               "rippling": parse_rippling}
DETAIL_CAP_PER_COMPANY = 2
DETAIL_BUDGET_TOTAL = 15  # global cap so ATS requests stay <=70


def fetch_smartrecruiters(entry, cfg, pause):
    """India-filtered (country=in) paginated list. Returns jobs,status,err,requests."""
    jobs, offset, requests_made, status, err = [], 0, 0, None, None
    for _ in range(3):  # max 3 pages x 100 India-filtered; truncation noted via totalFound
        url = (f"https://api.smartrecruiters.com/v1/companies/{entry['token']}"
               f"/postings?limit=100&offset={offset}&country=in")
        payload, status, err = get_json(url, cfg, timeout=60)
        requests_made += 1
        if not payload:
            break
        page = parse_smartrecruiters(payload, entry["company"], entry["token"])
        jobs.extend(page)
        offset += len(page)
        if not page or offset >= payload.get("totalFound", 0):
            break
        time.sleep(pause)
    if status == 200 and not jobs:
        err = "HTTP 200 but totalFound=0 for country=in (stale token or no India jobs)"
    return jobs, status, err, requests_made


def enrich_details(entry, jobs, cfg, pause, budget=None):
    """SR/Rippling list has no description: fetch detail only for jobs that
    already pass role+segment filters, capped. Returns extra request count."""
    if entry["ats"] not in ("smartrecruiters", "rippling"):
        return 0
    made = 0
    for job in jobs:
        if made >= DETAIL_CAP_PER_COMPANY or (budget is not None and budget[0] <= 0):
            break
        kept, _ = enrich(job, cfg)
        if not kept:
            continue
        time.sleep(pause)
        if entry["ats"] == "smartrecruiters":
            url = (f"https://api.smartrecruiters.com/v1/companies/{entry['token']}"
                   f"/postings/{job['source_job_id']}")
        else:
            url = (f"https://api.rippling.com/platform/api/ats/v1/board/"
                   f"{entry['token']}/jobs/{job['source_job_id']}")
        payload, status, _err = get_json(url, cfg, timeout=60)
        made += 1
        if budget is not None:
            budget[0] -= 1
        if not payload:
            continue
        if entry["ats"] == "smartrecruiters":
            sections = (payload.get("jobAd") or {}).get("sections") or {}
            text = " ".join((sections.get(k) or {}).get("text", "")
                            for k in ("jobDescription", "qualifications"))
            if text.strip():
                job["description_text"] = strip_html(text)
            job["source_url"] = payload.get("postingUrl") or job["source_url"]
        else:
            desc = payload.get("description") or {}
            if desc.get("role"):
                job["description_text"] = strip_html(desc["role"])
            job["posted_at"] = parse_date(payload.get("createdOn")) or job["posted_at"]
            pay = (payload.get("payRangeDetails") or [{}])[0]
            if pay.get("rangeStart"):
                job.update(salary_min=pay.get("rangeStart"),
                           salary_max=pay.get("rangeEnd"),
                           salary_currency=pay.get("currency"),
                           salary_period=pay.get("frequency"))
    return made


# ---------- company-portal adapters (Phase 0c: GCC + consultancies) ----------
# Public, unauthenticated endpoints the portals themselves call. Honest UA,
# metadata + link-back only (no description republication). 403 stops that
# source immediately (no bypass); 429/5xx on the Workday POST path retries
# with backoff (Phase 2.1), then the circuit breaker in fetch_all defers
# the remaining Workday tenants rather than hammering.
WORKDAY_PAUSE_SECONDS = 5.0
WORKDAY_RETRY_BASE_WAITS = (10, 30)  # seconds, before Retry-After/cap/jitter
WORKDAY_RETRY_WAIT_CAP = 60
CIRCUIT_BREAKER_THRESHOLD = 5   # consecutive Workday 429s (after retries)
CIRCUIT_BREAKER_PAUSE = 60      # one pause, then one probationary tenant


def _retry_after_seconds(headers):
    """Retry-After as seconds (delta-seconds or HTTP-date), else None."""
    if not headers:
        return None
    value = None
    for key in ("Retry-After", "retry-after"):
        try:
            value = headers.get(key)
        except AttributeError:
            value = None
        if value is not None:
            break
    if value is None:
        return None
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        pass
    try:
        from email.utils import parsedate_to_datetime
        when = parsedate_to_datetime(str(value))
        if when is not None:
            if when.tzinfo is None:
                when = when.replace(tzinfo=timezone.utc)
            return max(0.0, (when - datetime.now(timezone.utc)).total_seconds())
    except (TypeError, ValueError, OverflowError):
        pass
    return None


def _post_json(url, body, cfg, timeout=30, max_retries=2,
               sleep=time.sleep, jitter=None):
    """POST JSON with 429/5xx retry (Workday path).

    Returns (payload, status, error, retries, attempts). Waits
    max(Retry-After, 10s then 30s) capped at 60s, plus small jitter.
    403 and other 4xx, network errors and invalid JSON stop immediately.
    """
    if jitter is None:
        jitter = lambda: random.uniform(0, 1)
    if requests is None:
        return None, None, "requests library unavailable", 0, 0
    retries = 0
    while True:
        try:
            r = requests.post(url, json=body, timeout=timeout, headers={
                "User-Agent": cfg.get("user_agent", "TricodingDaily-JobMarketLakehouse/1.0"),
                "Accept": "application/json", "Content-Type": "application/json"})
        except Exception as e:
            return None, None, f"{type(e).__name__}: {e}", retries, retries + 1
        if r.status_code == 200:
            try:
                return r.json(), 200, None, retries, retries + 1
            except ValueError:
                return None, r.status_code, "invalid JSON", retries, retries + 1
        retryable = r.status_code == 429 or r.status_code >= 500
        if not retryable or retries >= max_retries:
            return None, r.status_code, f"HTTP {r.status_code}", retries, retries + 1
        base = WORKDAY_RETRY_BASE_WAITS[min(retries, len(WORKDAY_RETRY_BASE_WAITS) - 1)]
        retry_after = _retry_after_seconds(getattr(r, "headers", None)) or 0
        wait = min(WORKDAY_RETRY_WAIT_CAP, max(retry_after, base)) + jitter()
        retries += 1
        sleep(wait)


def parse_workday(payload, entry):
    out = []
    base = f"https://{entry['tenant']}.{entry['wd']}.myworkdayjobs.com/{entry['site']}"
    for j in (payload or {}).get("jobPostings", []):
        path = j.get("externalPath", "")
        # locationsText is often "2 Locations"; the path slug carries the city
        loc = f"{j.get('locationsText','')} {path.replace('-', ' ').replace('/', ' ')}"
        out.append(_base(f"workday:{entry['company']}",
                         (j.get("bulletFields") or [path])[-1], j.get("title"),
                         entry["company"], loc, base + path, None, ""))
    return out


def fetch_workday(entry, cfg, pause, search="data Hyderabad", max_pages=2,
                  sleep=time.sleep, jitter=None):
    """Returns (jobs, status, error, requests_made, retries).

    requests_made counts every HTTP attempt including retries.
    """
    url = (f"https://{entry['tenant']}.{entry['wd']}.myworkdayjobs.com"
           f"/wday/cxs/{entry['tenant']}/{entry['site']}/jobs")
    jobs, status, err, reqs, retries = [], None, None, 0, 0
    for page in range(max_pages):
        payload, status, err, page_retries, attempts = _post_json(
            url, {"appliedFacets": {}, "limit": 20, "offset": page * 20,
                  "searchText": search}, cfg, timeout=60,
            sleep=sleep, jitter=jitter)
        reqs += attempts
        retries += page_retries
        if not payload:
            break
        jobs.extend(parse_workday(payload, entry))
        if len(jobs) >= payload.get("total", 0):
            break
        sleep(pause)  # existing pause between this tenant's pages
    return jobs, status, err, reqs, retries


def parse_oracle(payload, entry):
    out = []
    items = (payload or {}).get("items", [])
    reqs = items[0].get("requisitionList", []) if items else []
    for j in reqs:
        out.append(_base(
            f"oracle:{entry['company']}", j.get("Id"), j.get("Title"),
            entry["company"], j.get("PrimaryLocation", ""),
            f"https://{entry['host']}/hcmUI/CandidateExperience/en/sites/"
            f"{entry['site']}/job/{j.get('Id')}",
            j.get("PostedDate"), j.get("ShortDescriptionStr", "")))
    return out


def fetch_oracle(entry, cfg, pause, keyword="data Hyderabad"):
    url = (f"https://{entry['host']}/hcmRestApi/resources/latest/"
           "recruitingCEJobRequisitions")
    finder = (f"findReqs;siteNumber={entry['site']},keyword={keyword},"
              "limit=25,sortBy=POSTING_DATES_DESC")
    if requests is None:
        return [], None, "requests library unavailable", 0
    try:
        r = requests.get(url, params={
            "onlyData": "true",
            "expand": "requisitionList.workLocation,requisitionList.secondaryLocations",
            "finder": finder}, timeout=60, headers={
            "User-Agent": cfg.get("user_agent", "TricodingDaily-JobMarketLakehouse/1.0"),
            "Accept": "application/json"})
    except Exception as e:
        return [], None, f"{type(e).__name__}: {e}", 1
    if r.status_code != 200:
        return [], r.status_code, f"HTTP {r.status_code}", 1
    try:
        return parse_oracle(r.json(), entry), 200, None, 1
    except ValueError:
        return [], r.status_code, "invalid JSON", 1


def parse_eightfold(payload, entry):
    out = []
    for j in (payload or {}).get("positions", []):
        out.append(_base(
            f"eightfold:{entry['company']}", j.get("id"), j.get("name"),
            entry["company"], j.get("location", ""),
            j.get("canonicalPositionUrl") or
            f"https://{entry['host']}/careers/job/{j.get('id')}?domain={entry['domain']}",
            None, ""))
    return out


def fetch_eightfold(entry, cfg, pause):
    if requests is None:
        return [], None, "requests library unavailable", 0
    try:
        r = requests.get(f"https://{entry['host']}/api/apply/v2/jobs", params={
            "domain": entry["domain"], "query": "data", "location": "Hyderabad",
            "start": 0, "num": 20}, timeout=60, headers={
            "User-Agent": cfg.get("user_agent", "TricodingDaily-JobMarketLakehouse/1.0"),
            "Accept": "application/json"})
    except Exception as e:
        return [], None, f"{type(e).__name__}: {e}", 1
    if r.status_code != 200:  # e.g. Qualcomm 403: stop, document, no bypass
        return [], r.status_code, f"HTTP {r.status_code}", 1
    try:
        return parse_eightfold(r.json(), entry), 200, None, 1
    except ValueError:
        return [], r.status_code, "invalid JSON", 1


PORTAL_FETCHERS = {"workday": fetch_workday, "oracle": fetch_oracle,
                   "eightfold": fetch_eightfold}


def _round_robin_by_ats(entries):
    """Deterministic round-robin by ATS type, preserving within-type order.

    Largest remaining bucket first (ties: first-appearance order), never
    repeating the previous ATS type while an alternative remains, so no
    same-type adjacency occurs whenever the counts allow it.
    """
    buckets, order = {}, []
    for entry in entries:
        ats = entry.get("ats")
        if ats not in buckets:
            buckets[ats] = []
            order.append(ats)
        buckets[ats].append(entry)
    out, previous = [], None
    while len(out) < len(entries):
        candidates = [a for a in order if buckets[a] and a != previous] \
            or [a for a in order if buckets[a]]
        ats = max(candidates, key=lambda a: len(buckets[a]))
        out.append(buckets[ats].pop(0))
        previous = ats
    return out


def interleave_watchlist(entries):
    """Spread Workday tenants evenly through the watchlist (Phase 2.1).

    Non-Workday entries are round-robined by ATS type; Workday entries
    keep their relative order and are merged in at evenly spaced
    positions (proportional keys), so no two Workday tenants are
    adjacent whenever non-Workday separators suffice (real config:
    36 Workday / 60 others). If Workday outnumbers separators + 1,
    adjacency is unavoidable and this spacing minimises it.
    Deterministic; same sources, manifest order changes only.
    """
    workday = [e for e in entries if e.get("ats") == "workday"]
    others = _round_robin_by_ats([e for e in entries if e.get("ats") != "workday"])
    if not workday or not others:
        return list(entries)
    keyed = [((i + 0.5) / len(others), 0, e) for i, e in enumerate(others)]
    keyed += [((i + 0.5) / len(workday), 1, e) for i, e in enumerate(workday)]
    keyed.sort(key=lambda item: (item[0], item[1]))
    return [e for _key, _group, e in keyed]


def fetch_all(cfg, pause=1.0, log=print, skip_boards=False,
              workday_pause=WORKDAY_PAUSE_SECONDS, sleep=time.sleep,
              jitter=None):
    """Single polite pass. Returns (kept_jobs, manifest_entries)."""
    kept, manifest = [], []

    def process(source_label, jobs, status, error, requests_made, kind="board",
                retries=0, final_status=None, deferred=False):
        if final_status is None:
            final_status = "success" if status == 200 and not error else "failed"
        entry = dict(source=source_label, kind=kind, http_status=status, error=error,
                     final_status=final_status, retries=retries, deferred=deferred,
                     requests_made=requests_made, jobs_scanned=len(jobs),
                     jobs_kept=0, filtered_role=0, filtered_segment=0,
                     filtered_segment_by_role={}, segment_filtered_samples=[])
        for job in jobs:
            enriched, reason = enrich(job, cfg)
            if enriched:
                kept.append(enriched)
                entry["jobs_kept"] += 1
            elif reason == "filtered_role":
                entry["filtered_role"] += 1
            else:
                entry["filtered_segment"] += 1
                role, _, _ = classify_role(job["title"],
                                           job.get("description_text", ""), cfg)
                entry["filtered_segment_by_role"][role] = \
                    entry["filtered_segment_by_role"].get(role, 0) + 1
                if len(entry["segment_filtered_samples"]) < 10:
                    entry["segment_filtered_samples"].append(
                        dict(title=job["title"], company=job["company"], role=role,
                             location=job.get("location_raw", "")))
        manifest.append(entry)
        log(f"{source_label}: status={status} final={final_status} "
            f"retries={retries} scanned={entry['jobs_scanned']} "
            f"kept={entry['jobs_kept']} err={error}")

    # Boards: Remotive exactly 1, RemoteOK 1, Arbeitnow pages 1-2
    if not skip_boards:
        payload, status, err = get_json(cfg["boards"]["remotive"]["url"], cfg)
        process("remotive", parse_remotive(payload) if payload else [], status, err, 1)
        time.sleep(pause)
        payload, status, err = get_json(cfg["boards"]["remoteok"]["url"], cfg)
        process("remoteok", parse_remoteok(payload) if payload else [], status, err, 1)
        for page in cfg["boards"]["arbeitnow"]["pages"]:
            time.sleep(pause)
            payload, status, err = get_json(
                f"{cfg['boards']['arbeitnow']['url']}?page={page}", cfg)
            process(f"arbeitnow:page{page}",
                    parse_arbeitnow(payload) if payload else [], status, err, 1)
        board_parsers = {"jobicy": parse_jobicy, "himalayas": parse_himalayas}
        for name, board in cfg.get("boards_extra", {}).items():
            time.sleep(pause)
            payload, status, err = get_json(board["url"], cfg)
            process(name, board_parsers[name](payload) if payload else [],
                    status, err, 1)

    detail_budget = [DETAIL_BUDGET_TOTAL]
    # ATS watchlist, interleaved so Workday tenants never run back-to-back
    # (Phase 2.1). 1 list request per verified company (SR paginates,
    # SR/Rippling detail-enrich kept jobs only, capped).
    watchlist = interleave_watchlist(cfg["watchlist_verified"])
    workday_remaining = sum(1 for e in watchlist if e["ats"] == "workday")
    # Circuit breaker state: 5 consecutive Workday 429s (after retries)
    # -> one 60s pause -> one probationary tenant; if it also 429s, the
    # remaining Workday tenants are deferred_429 for this run.
    consecutive_429 = 0
    breaker_pause_used = False
    breaker_probation = False
    workday_deferred = False
    for entry in watchlist:
        is_workday = entry["ats"] == "workday"
        if is_workday and workday_deferred:
            workday_remaining -= 1
            process(f"workday:{entry['company']}", [], None,
                    "deferred_429: circuit breaker tripped after repeated "
                    "HTTP 429; tenant not attempted this run",
                    0, kind="ats", retries=0,
                    final_status="deferred_429", deferred=True)
            continue
        sleep(workday_pause if is_workday else pause)
        retries = 0
        if entry["ats"] == "smartrecruiters":
            jobs, status, err, reqs = fetch_smartrecruiters(entry, cfg, pause)
        elif is_workday:
            jobs, status, err, reqs, retries = PORTAL_FETCHERS["workday"](
                entry, cfg, pause, sleep=sleep, jitter=jitter)
        elif entry["ats"] in PORTAL_FETCHERS:  # oracle/eightfold: unchanged
            jobs, status, err, reqs = PORTAL_FETCHERS[entry["ats"]](entry, cfg, pause)
        else:
            url = ATS_URLS[entry["ats"]].format(token=entry["token"])
            payload, status, err = get_json(url, cfg, timeout=60)
            reqs = 1
            parser = ATS_PARSERS[entry["ats"]]
            try:
                jobs = parser(payload, entry["company"], entry["token"]) if payload else []
            except TypeError:  # parsers without token arg
                jobs = parser(payload, entry["company"]) if payload else []
        reqs += enrich_details(entry, jobs, cfg, pause, detail_budget)
        process(f"{entry['ats']}:{entry['company']}", jobs, status, err, reqs,
                kind="ats", retries=retries)
        if is_workday:
            workday_remaining -= 1
            if status == 429:
                if breaker_probation:
                    # Probationary tenant also 429'd: stop hitting Workday.
                    workday_deferred = True
                    breaker_probation = False
                    log("workday circuit breaker: probationary tenant also "
                        "429; remaining Workday tenants deferred_429")
                else:
                    consecutive_429 += 1
                    if consecutive_429 >= CIRCUIT_BREAKER_THRESHOLD \
                            and workday_remaining > 0:
                        if not breaker_pause_used:
                            log(f"workday circuit breaker: {consecutive_429} "
                                f"consecutive 429s; pausing "
                                f"{CIRCUIT_BREAKER_PAUSE}s once")
                            sleep(CIRCUIT_BREAKER_PAUSE)
                            breaker_pause_used = True
                            breaker_probation = True
                        else:
                            # Pause already spent this run: defer the rest
                            # instead of a second pause/retry storm.
                            workday_deferred = True
                            log("workday circuit breaker: repeated 429 streak "
                                "after pause already used; remaining Workday "
                                "tenants deferred_429")
                        consecutive_429 = 0
            else:
                consecutive_429 = 0
                breaker_probation = False
    return kept, manifest


def summarize(kept, manifest, cfg=None):
    by_fp = Counter(j["fingerprint"] for j in kept)
    dup_fps = {fp: c for fp, c in by_fp.items() if c > 1}
    skills_by_role = {}
    for role in ["DE", "DA", "Data QA", "Other Data"]:
        c = Counter(s for j in kept if j["role_family"] == role for s in j["skills"])
        skills_by_role[role] = c.most_common(12)
    seg_filtered_by_role = Counter()
    for m in manifest:
        seg_filtered_by_role.update(m.get("filtered_segment_by_role", {}))
    ats_entries = [m for m in manifest if m.get("kind") == "ats"]
    ats_ok = sum(1 for m in ats_entries if m["http_status"] == 200)
    # Workday honesty (Phase 2.1): denominator from config watchlist when
    # available so deferred/failed tenants can never shrink the base.
    workday_entries = [m for m in manifest
                       if str(m.get("source", "")).startswith("workday:")]
    if cfg is not None:
        workday_total = sum(1 for e in cfg.get("watchlist_verified", [])
                            if e.get("ats") == "workday")
    else:
        workday_total = len(workday_entries)
    workday_succeeded = sum(
        1 for m in workday_entries
        if m.get("http_status") == 200 and not m.get("error")
        and not m.get("deferred"))
    workday_deferred = sum(1 for m in workday_entries if m.get("deferred"))
    by_role = Counter(j["role_family"] for j in kept)
    headline = sum(by_role[r] for r in ("DE", "DA", "Data QA"))
    return dict(
        total_scanned=sum(m["jobs_scanned"] for m in manifest),
        total_kept=len(kept),
        watchlist_boards_attempted=len(ats_entries),
        watchlist_boards_http200=ats_ok,
        watchlist_success_rate=(round(ats_ok / len(ats_entries), 3)
                                if ats_entries else None),
        workday_sources_total=workday_total,
        workday_sources_succeeded=workday_succeeded,
        workday_success=f"{workday_succeeded}/{workday_total}",
        workday_deferred_count=workday_deferred,
        workday_failed_count=max(0, workday_total - workday_succeeded
                                 - workday_deferred),
        fallback_segment_filtered_data_roles=sum(seg_filtered_by_role.values()),
        fallback_segment_filtered_by_role=dict(seg_filtered_by_role),
        fallback_kept_if_global_onsite_included=len(kept) + sum(seg_filtered_by_role.values()),
        fallback_by_role_if_global_onsite_included={
            r: by_role.get(r, 0) + seg_filtered_by_role.get(r, 0)
            for r in ("DE", "DA", "Data QA", "Other Data")},
        headline_de_da_qa=headline,
        kept_excluding_rippling_experimental=sum(
            1 for j in kept if not j["source"].startswith("rippling:")),
        watchlist_boards_nonempty=sum(1 for m in ats_entries if m["jobs_scanned"] > 0),
        ats_requests_total=sum(m["requests_made"] for m in ats_entries),
        kept_incl_other_data=len(kept),
        unique_fingerprints=len(by_fp),
        duplicate_fingerprint_groups=len(dup_fps),
        duplicate_extra_rows=sum(c - 1 for c in dup_fps.values()),
        by_role=dict(Counter(j["role_family"] for j in kept)),
        by_segment=dict(Counter(j["segment"] for j in kept)),
        role_x_segment=dict(Counter(f"{j['role_family']} | {j['segment']}" for j in kept)),
        india_cities=dict(Counter(j["city"] for j in kept
                                  if j["segment"] == "india_onsite_hybrid" and j["city"])),
        top_skills_by_role={k: v for k, v in skills_by_role.items()},
        samples=[dict(title=j["title"], company=j["company"], city=j["city"],
                      segment=j["segment"], role=j["role_family"], source=j["source"])
                 for j in kept if j["segment"] != "global_remote"][:15],
    )


# ---------- Phase 2: Databricks Volume upload (Files API) ----------
# Stdlib urllib only, so the upload path never depends on `requests` being
# installed on the runner. The manifest is uploaded LAST: its presence in
# the Volume is the completeness marker, so a run that fails mid-upload is
# never treated as landed (Phase 3 must ignore partitions with no manifest).
VOLUME_RAW_ROOT = "/Volumes/data_job_market/jobs/landing/raw"


class UploadError(RuntimeError):
    pass


def ist_now():
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo("Asia/Kolkata"))
    except Exception:  # no tzdata on the runner: IST is a fixed UTC+5:30
        return datetime.now(timezone(timedelta(hours=5, minutes=30)))


def sanitize_source(source):
    """Partition-safe source name: 'workday:Acme GCC' -> 'workday_acme_gcc'."""
    cleaned = re.sub(r"[^a-z0-9]+", "_", str(source or "").lower()).strip("_")
    return cleaned or "unknown"


def source_volume_path(source, when_ist):
    return (f"{VOLUME_RAW_ROOT}/source={sanitize_source(source)}"
            f"/dt={when_ist:%Y-%m-%d}/hour={when_ist:%H}/jobs.json")


def manifest_volume_path(when_ist):
    return f"{VOLUME_RAW_ROOT}/dt={when_ist:%Y-%m-%d}/hour={when_ist:%H}/_manifest.json"


def databricks_env(env=None):
    """Return (host, token) from env only, or raise UploadError naming the
    missing variables (never their values)."""
    env = os.environ if env is None else env
    host = (env.get("DATABRICKS_HOST") or "").strip().rstrip("/")
    token = (env.get("DATABRICKS_TOKEN") or "").strip()
    missing = [name for name, value in
               (("DATABRICKS_HOST", host), ("DATABRICKS_TOKEN", token)) if not value]
    if missing:
        raise UploadError("missing required environment variable(s): "
                          + ", ".join(missing))
    if not host.startswith("https://"):
        raise UploadError("DATABRICKS_HOST must start with https://")
    return host, token


def upload_bytes(host, token, volume_path, data, timeout=60):
    """PUT raw bytes via Files API, overwrite=false (a rerun can never
    silently replace a landed file). One retry on 429/5xx only, respecting
    Retry-After (capped). Raises UploadError with status + error body;
    the token is never included in messages."""
    url = (f"{host}/api/2.0/fs/files"
           f"{urllib.parse.quote(volume_path, safe='/=')}?overwrite=false")
    for attempt in range(2):
        req = urllib.request.Request(url, data=data, method="PUT", headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/octet-stream"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                status = resp.status
            if 200 <= status < 300:
                return status
            raise UploadError(f"upload to {volume_path} failed: HTTP {status}")
        except urllib.error.HTTPError as e:
            body = e.read().decode(errors="replace")[:500].replace(token, "***")
            if (e.code == 429 or e.code >= 500) and attempt == 0:
                try:
                    wait = min(float(e.headers.get("Retry-After", 2)), 15)
                except (TypeError, ValueError):
                    wait = 2
                time.sleep(wait)
                continue
            raise UploadError(
                f"upload to {volume_path} failed: HTTP {e.code}: {body}") from None
        except urllib.error.URLError as e:
            raise UploadError(
                f"upload to {volume_path} failed: {type(e).__name__}: "
                f"{str(e).replace(token, '***')}") from None


def plan_uploads(kept, when_ist, fetched_at):
    """Group kept jobs by sanitized source partition. Returns a list of
    dicts {path, sources, jobs, sha256, data} sorted by path. Sources with
    zero kept jobs get no file (the manifest still records them)."""
    grouped = defaultdict(list)
    originals = defaultdict(set)
    for job in kept:
        key = sanitize_source(job["source"])
        grouped[key].append(job)
        originals[key].add(job["source"])
    plan = []
    for key in sorted(grouped):
        payload = dict(source=sorted(originals[key]), fetched_at=fetched_at,
                       jobs=grouped[key])
        data = json.dumps(payload, indent=1, default=str).encode()
        plan.append(dict(
            path=source_volume_path(key, when_ist),
            sources=sorted(originals[key]), jobs=len(grouped[key]),
            bytes=len(data), sha256=hashlib.sha256(data).hexdigest(), data=data))
    return plan


def upload_run(kept, manifest_doc, host, token, when_ist, fetched_at, log=print):
    """Upload per-source files, then the manifest last. Mutates
    manifest_doc['upload'] with the outcome and returns it. On UploadError
    the manifest is NOT uploaded (incomplete-run marker) and the error
    propagates after recording status in manifest_doc for the local copy."""
    plan = plan_uploads(kept, when_ist, fetched_at)
    manifest_path = manifest_volume_path(when_ist)
    uploaded = []
    manifest_doc["upload"] = dict(
        status="in_progress", volume_root=VOLUME_RAW_ROOT,
        dt=f"{when_ist:%Y-%m-%d}", hour=f"{when_ist:%H}",
        manifest_path=manifest_path, files=uploaded)
    try:
        for item in plan:
            upload_bytes(host, token, item["path"], item["data"])
            uploaded.append({k: item[k] for k in
                             ("path", "sources", "jobs", "bytes", "sha256")})
            log(f"uploaded {item['path']} ({item['jobs']} jobs, {item['bytes']} bytes)")
        manifest_doc["upload"]["status"] = "complete"
        manifest_doc["upload"]["total_files"] = len(uploaded)
        manifest_doc["upload"]["total_jobs"] = sum(i["jobs"] for i in uploaded)
        upload_bytes(host, token, manifest_path,
                     json.dumps(manifest_doc, indent=1, default=str).encode())
        log(f"uploaded {manifest_path}")
    except UploadError as e:
        manifest_doc["upload"]["status"] = "failed"
        manifest_doc["upload"]["error"] = str(e)
        raise
    return manifest_doc["upload"]


def main(argv=None):
    ap = argparse.ArgumentParser()
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true",
                      help="fetch + write local files only")
    mode.add_argument("--upload", action="store_true",
                      help="fetch + upload per-source JSON and manifest to the "
                           "Databricks Volume (needs DATABRICKS_HOST and "
                           "DATABRICKS_TOKEN in the environment)")
    ap.add_argument("--out", required=True, help="output directory")
    ap.add_argument("--config", default=str(DEFAULT_CONFIG))
    ap.add_argument("--skip-boards", action="store_true", help="ATS only (diagnostic)")
    args = ap.parse_args(argv)
    host = token = None
    if args.upload:  # fail before fetching if credentials are not wired up
        try:
            host, token = databricks_env()
        except UploadError as e:
            print(f"--upload: {e}", file=sys.stderr)
            return 2
    cfg = load_config(args.config)
    when_ist = ist_now()
    fetched_at = datetime.now(timezone.utc).isoformat()
    kept, manifest = fetch_all(cfg, skip_boards=args.skip_boards)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    jobs_path = out / "kept_jobs.json"
    jobs_path.write_text(json.dumps(kept, indent=1, default=str))
    summary = summarize(kept, manifest, cfg)
    manifest_doc = dict(fetched_at=fetched_at,
                        fetched_at_ist=when_ist.isoformat(),
                        dry_run=bool(args.dry_run), sources=manifest,
                        kept_jobs_file=str(jobs_path),
                        kept_jobs_sha256=hashlib.sha256(jobs_path.read_bytes()).hexdigest(),
                        summary=summary)
    (out / "summary.json").write_text(json.dumps(summary, indent=1, default=str))
    if args.upload:
        try:
            upload_run(kept, manifest_doc, host, token, when_ist, fetched_at)
        except UploadError as e:
            # local manifest still written (workflow artifact) with the exact
            # error; the Volume manifest was not uploaded, so this run is
            # not treated as landed.
            (out / "_manifest.json").write_text(
                json.dumps(manifest_doc, indent=1, default=str))
            print(f"upload failed: {e}", file=sys.stderr)
            print(json.dumps(summary, indent=1, default=str))
            return 1
    (out / "_manifest.json").write_text(json.dumps(manifest_doc, indent=1, default=str))
    print(json.dumps(summary, indent=1, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
