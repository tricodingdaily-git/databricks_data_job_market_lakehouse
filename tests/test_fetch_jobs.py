import collections, io, json, os, sys, types, unittest, urllib.error
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "fetcher"))
import fetch_jobs as f

CFG = f.load_config()

class TestParsers(unittest.TestCase):
    def test_remoteok_terms_element_skipped(self):
        payload = [{"legal": "link back please", "last_updated": 123},
                   {"id": "1", "position": "Senior Data Engineer", "company": "Acme",
                    "location": "Worldwide", "url": "https://remoteok.com/x",
                    "date": "2026-12-20T00:00:00+00:00", "salary_min": 100000,
                    "salary_max": 150000, "description": "<p>SQL Python PySpark</p>"}]
        jobs = f.parse_remoteok(payload)
        self.assertEqual(len(jobs), 1)
        kept, reason = f.enrich(jobs[0], CFG)
        self.assertIsNone(reason)
        self.assertEqual(kept["role_family"], "DE")
        self.assertEqual(kept["segment"], "remote_india_eligible")
        self.assertEqual(kept["salary_currency"], "USD")
        self.assertIn("PySpark", kept["skills"])

    def test_greenhouse_escaped_html(self):
        payload = {"jobs": [{"id": 42, "title": "Data QA Engineer",
                             "location": {"name": "Hyderabad, India"},
                             "absolute_url": "https://job-boards.greenhouse.io/x/jobs/42",
                             "first_published": "2026-12-19T00:00:00-05:00",
                             "content": "&lt;p&gt;ETL testing with SQL &amp; Python&lt;/p&gt;"}]}
        jobs = f.parse_greenhouse(payload, "Acme")
        self.assertIn("ETL testing", jobs[0]["description_text"])
        kept, _ = f.enrich(jobs[0], CFG)
        self.assertEqual(kept["role_family"], "Data QA")  # precedence over DE
        self.assertEqual(kept["segment"], "india_onsite_hybrid")
        self.assertEqual(kept["city"], "Hyderabad")

    def test_lever_epoch_ms(self):
        payload = [{"id": "abc", "text": "Data Analyst",
                    "categories": {"location": "Bengaluru, India"},
                    "hostedUrl": "https://jobs.lever.co/acme/abc",
                    "createdAt": 1766000000000, "workplaceType": "hybrid",
                    "descriptionPlain": "SQL Excel Tableau dashboards",
                    "salaryRange": {"min": 10, "max": 20, "currency": "INR",
                                    "interval": "per-year-salary"}}]
        jobs = f.parse_lever(payload, "Acme")
        self.assertTrue(jobs[0]["posted_at"].startswith("2025-12"))
        kept, _ = f.enrich(jobs[0], CFG)
        self.assertEqual(kept["role_family"], "DA")
        self.assertEqual(kept["city"], "Bengaluru")
        self.assertIn("Tableau", kept["skills"])

    def test_ashby_unlisted_skipped_and_remote_india(self):
        payload = {"jobs": [
            {"id": "1", "title": "Data Engineer", "location": "IN Remote India",
             "isRemote": True, "isListed": True, "jobUrl": "https://jobs.ashbyhq.com/x/1",
             "publishedAt": "2026-12-18T00:00:00Z", "descriptionPlain": "Spark Databricks"},
            {"id": "2", "title": "Data Engineer", "location": "Pune",
             "isListed": False, "jobUrl": "u", "descriptionPlain": "SQL"}]}
        jobs = f.parse_ashby(payload, "Acme")
        self.assertEqual(len(jobs), 1)
        kept, _ = f.enrich(jobs[0], CFG)
        self.assertEqual(kept["segment"], "remote_india_eligible")

    def test_ashby_hybrid_us_not_remote(self):
        payload = {"jobs": [{"id": "9", "title": "Data Engineer",
                             "location": "US-CA-Menlo Park", "isRemote": True,
                             "workplaceType": "Hybrid", "isListed": True,
                             "jobUrl": "u", "publishedAt": "2026-12-18T00:00:00Z",
                             "descriptionPlain": "Spark"}]}
        kept, reason = f.enrich(f.parse_ashby(payload, "Acme")[0], CFG)
        self.assertIsNone(kept)
        self.assertEqual(reason, "filtered_segment_non_india_onsite")

    def test_remotive_and_arbeitnow(self):
        r = f.parse_remotive({"jobs": [{"id": 7, "title": "Analytics Engineer",
                                        "company_name": "Beta",
                                        "candidate_required_location": "USA Only",
                                        "url": "u", "publication_date": "2026-12-17",
                                        "salary": "$120k", "description": "dbt SQL"}]})
        kept, _ = f.enrich(r[0], CFG)
        self.assertEqual((kept["role_family"], kept["segment"]), ("DE", "global_remote"))
        a = f.parse_arbeitnow({"data": [{"slug": "x", "title": "Data Analyst",
                                         "company_name": "Gamma", "location": "Berlin",
                                         "remote": False, "url": "u",
                                         "created_at": 1766000000,
                                         "description": "SQL"}]})
        kept2, reason = f.enrich(a[0], CFG)
        self.assertIsNone(kept2)  # non-India on-site out of scope
        self.assertEqual(reason, "filtered_segment_non_india_onsite")

    def test_generic_qa_and_ba_excluded(self):
        for title, desc in [("QA Engineer", "manual testing of mobile apps"),
                            ("Business Analyst", "stakeholder workshops")]:
            role, _, _ = f.classify_role(title, desc, CFG)
            self.assertIsNone(role, title)
        # v2.1: generic QA needs data evidence in the TITLE; description-only
        # evidence produced false positives (kernel/process quality engineers)
        role, _, _ = f.classify_role("QA Engineer", "ETL data validation with SQL", CFG)
        self.assertIsNone(role)
        role, _, _ = f.classify_role("Senior QA Engineer - Data (Databricks)", "", CFG)
        self.assertEqual(role, "Data QA")
        role, _, _ = f.classify_role("Business Analyst", "SQL reporting dashboards", CFG)
        self.assertEqual(role, "DA")

    def test_smartrecruiters_parser(self):
        payload = {"totalFound": 1, "content": [
            {"id": "7441", "name": "Senior Data Engineer",
             "releasedDate": "2026-12-20T00:00:00Z",
             "location": {"city": "Bengaluru", "region": "Karnataka",
                          "country": "in", "remote": False, "hybrid": True,
                          "fullLocation": "Bengaluru, Karnataka, India"},
             "department": {"label": "Data"}, "function": {"label": "Engineering"}}]}
        jobs = f.parse_smartrecruiters(payload, "Acme", "ACME")
        kept, _ = f.enrich(jobs[0], CFG)
        self.assertEqual((kept["role_family"], kept["city"]), ("DE", "Bengaluru"))
        self.assertIn("jobs.smartrecruiters.com/ACME/7441", kept["source_url"])

    def test_workable_parser(self):
        payload = {"jobs": [{"shortcode": "AB12", "title": "Data Analyst",
                             "city": "Hyderabad", "state": "Telangana",
                             "country": "India", "telecommuting": False,
                             "published_on": "2026-12-19",
                             "url": "https://apply.workable.com/acme/j/AB12",
                             "description": "<p>SQL Power BI</p>",
                             "locations": [{"city": "Hyderabad", "state": "Telangana",
                                            "country": "India"}]}]}
        kept, _ = f.enrich(f.parse_workable(payload, "Acme")[0], CFG)
        self.assertEqual((kept["role_family"], kept["city"]), ("DA", "Hyderabad"))
        self.assertIn("Power BI", kept["skills"])

    def test_rippling_parser_remote_india_only(self):
        payload = {"items": [
            {"id": "u1", "name": " Data QA Engineer ", "url": "https://ats.rippling.com/acme/jobs/u1",
             "department": {"name": "Quality"},
             "locations": [{"name": "Remote India", "city": "", "country": "India",
                            "countryCode": "IN", "workplaceType": "REMOTE"}]},
            {"id": "u2", "name": "Data Engineer", "url": "u",
             "department": {"name": "Eng"},
             "locations": [{"name": "Austin", "city": "Austin", "country": "United States",
                            "countryCode": "US", "workplaceType": "REMOTE"}]}]}
        jobs = f.parse_rippling(payload, "Acme")
        kept, _ = f.enrich(jobs[0], CFG)
        self.assertEqual((kept["role_family"], kept["segment"]),
                         ("Data QA", "remote_india_eligible"))
        kept2, reason = f.enrich(jobs[1], CFG)
        # US-remote location text has no India signal; remote flag not set by parser,
        # but location contains no 'remote' either -> out of scope
        self.assertIsNone(kept2)
        self.assertEqual(reason, "filtered_segment_non_india_onsite")

    def test_jobicy_and_himalayas_parsers(self):
        j = f.parse_jobicy({"jobs": [{"id": 5, "jobTitle": "Data Engineer",
                                      "companyName": "Acme", "jobGeo": "APAC",
                                      "url": "https://jobicy.com/jobs/5",
                                      "pubDate": "2026-12-20T00:00:00Z",
                                      "jobDescription": "<p>SQL Spark</p>"}]})
        kept, _ = f.enrich(j[0], CFG)
        self.assertEqual(kept["segment"], "remote_india_eligible")
        h = f.parse_himalayas({"jobs": [{"guid": "g1", "title": "Data Analyst",
                                         "companyName": "Beta",
                                         "locationRestrictions": [],
                                         "applicationLink": "https://himalayas.app/x",
                                         "pubDate": 1766000000,
                                         "description": "SQL Tableau"}]})
        kept2, _ = f.enrich(h[0], CFG)
        self.assertEqual(kept2["segment"], "remote_india_eligible")  # worldwide

    def test_taxonomy_v2_broader_titles(self):
        cases = [("BI Engineer", "DA"), ("Analytics Lead", "DA"),
                 ("Analytics Manager", "DA"), ("MIS Analyst", "DA"),
                 ("Software Engineer - Data Platform", "DE"),
                 ("Software Engineer, Data Infrastructure", "DE"),
                 ("PySpark Developer", "DE"), ("ETL QA Engineer", "Data QA"),
                 ("Data Quality Analyst - ETL", "Data QA"),
                 ("DWH Tester", "Data QA"), ("Data Engineering Manager", "DE")]
        for title, expected in cases:
            role, _, _ = f.classify_role(title, "SQL Python", CFG)
            self.assertEqual(role, expected, title)

    def test_taxonomy_v2_exclusions(self):
        for title in ["Product Manager, Data Engineering",
                      "Solutions Architect - Data Engineering",
                      "Sales Engineer, Data Platform",
                      "Technical Support Engineer - Data",
                      "Recruiter - Data Engineering"]:
            role, _, _ = f.classify_role(title, "SQL Spark Databricks", CFG)
            self.assertIsNone(role, title)
        # generic software engineer: description evidence alone is not enough
        role, _, _ = f.classify_role("Software Engineer", "builds ETL data pipelines", CFG)
        self.assertIsNone(role)

    def test_seniority_and_fingerprint_dedup(self):
        self.assertEqual(f.seniority("Senior Staff Data Engineer"), "staff")
        self.assertEqual(f.seniority("Data Analyst Intern"), "intern")
        self.assertEqual(f.fingerprint("Acme Inc", "Data Engineer", "Pune", "x"),
                         f.fingerprint("acme inc", "data engineer", "Pune", "y"))

    def test_workday_parser_hyderabad_from_path(self):
        entry = {"company": "Acme GCC", "tenant": "acme", "wd": "wd1", "site": "Careers"}
        payload = {"total": 1, "jobPostings": [{
            "title": "Lead Data Engineer", "locationsText": "2 Locations",
            "externalPath": "/job/Hyderabad-India/Lead-Data-Engineer_R-1",
            "bulletFields": ["R-1"]}]}
        jobs = f.parse_workday(payload, entry)
        kept, reason = f.enrich(jobs[0], CFG)
        self.assertIsNotNone(kept, reason)
        self.assertEqual(kept["city"], "Hyderabad")
        self.assertEqual(kept["role_family"], "DE")
        self.assertIn("acme.wd1.myworkdayjobs.com/Careers/job/", kept["source_url"])

    def test_oracle_and_eightfold_parsers(self):
        oentry = {"company": "OracleCo", "host": "eeho.fa.us2.oraclecloud.com", "site": "jobsearch"}
        jobs = f.parse_oracle({"items": [{"requisitionList": [{
            "Id": "123", "Title": "Data Analyst", "PrimaryLocation": "HYDERABAD, TELANGANA, India",
            "PostedDate": "2026-12-20", "ShortDescriptionStr": "SQL dashboards"}]}]}, oentry)
        kept, _ = f.enrich(jobs[0], CFG)
        self.assertEqual((kept["city"], kept["role_family"]), ("Hyderabad", "DA"))
        eentry = {"company": "BankCo", "host": "bankco.eightfold.ai", "domain": "bankco.com"}
        jobs = f.parse_eightfold({"positions": [{
            "id": 9, "name": "Data Quality Engineer",
            "location": "Hyderabad, Telangana, India"}]}, eentry)
        kept, _ = f.enrich(jobs[0], CFG)
        self.assertEqual((kept["city"], kept["role_family"]), ("Hyderabad", "Data QA"))

    def test_hyderabad_locality_mapping(self):
        for loc in ["Financial District, Hyderabad", "Nanakramguda",
                    "Raidurg, Telangana", "Serilingampally", "Uppal"]:
            seg, city = f.classify_segment(loc, False, CFG, "workday:X")
            self.assertEqual(city, "Hyderabad", loc)

class TestUpload(unittest.TestCase):
    WHEN = datetime(2026, 12, 22, 12, 5,
                    tzinfo=timezone(timedelta(hours=5, minutes=30)))
    HOST = "https://example.cloud.databricks.com"
    TOKEN = "test-token-not-real"

    def test_sanitize_source(self):
        self.assertEqual(f.sanitize_source("workday:Acme GCC"), "workday_acme_gcc")
        self.assertEqual(f.sanitize_source("greenhouse:acme-inc"), "greenhouse_acme_inc")
        self.assertEqual(f.sanitize_source("remotive"), "remotive")
        self.assertEqual(f.sanitize_source(""), "unknown")
        self.assertEqual(f.sanitize_source(None), "unknown")

    def test_volume_paths_ist_partition(self):
        self.assertEqual(
            f.source_volume_path("workday:Acme GCC", self.WHEN),
            "/Volumes/data_job_market/jobs/landing/raw/"
            "source=workday_acme_gcc/dt=2026-12-22/hour=12/jobs.json")
        self.assertEqual(
            f.manifest_volume_path(self.WHEN),
            "/Volumes/data_job_market/jobs/landing/raw/"
            "dt=2026-12-22/hour=12/_manifest.json")

    def test_databricks_env_validation(self):
        with self.assertRaises(f.UploadError) as cm:
            f.databricks_env({})
        self.assertIn("DATABRICKS_HOST", str(cm.exception))
        self.assertIn("DATABRICKS_TOKEN", str(cm.exception))
        with self.assertRaises(f.UploadError):
            f.databricks_env({"DATABRICKS_HOST": "http://x", "DATABRICKS_TOKEN": "t"})
        host, token = f.databricks_env(
            {"DATABRICKS_HOST": self.HOST + "/", "DATABRICKS_TOKEN": self.TOKEN})
        self.assertEqual((host, token), (self.HOST, self.TOKEN))  # trailing / stripped

    def _ok_response(self, status=204):
        resp = mock.MagicMock()
        resp.status = status
        resp.__enter__ = mock.Mock(return_value=resp)
        resp.__exit__ = mock.Mock(return_value=False)
        return resp

    def test_upload_bytes_request_shape(self):
        path = f.source_volume_path("remotive", self.WHEN)
        with mock.patch.object(f.urllib.request, "urlopen",
                               return_value=self._ok_response()) as urlopen:
            status = f.upload_bytes(self.HOST, self.TOKEN, path, b'{"jobs":[]}')
        self.assertEqual(status, 204)
        req = urlopen.call_args[0][0]
        self.assertEqual(req.get_method(), "PUT")
        self.assertEqual(req.full_url,
                         f"{self.HOST}/api/2.0/fs/files{path}?overwrite=false")
        self.assertEqual(req.headers["Authorization"], f"Bearer {self.TOKEN}")
        self.assertEqual(req.data, b'{"jobs":[]}')

    def test_upload_bytes_error_no_token_leak_no_retry_on_403(self):
        err = urllib.error.HTTPError(
            "u", 403, "Forbidden", {},
            io.BytesIO(f"denied for {self.TOKEN}".encode()))
        with mock.patch.object(f.urllib.request, "urlopen", side_effect=err) as urlopen:
            with self.assertRaises(f.UploadError) as cm:
                f.upload_bytes(self.HOST, self.TOKEN, "/Volumes/x/jobs.json", b"{}")
        self.assertEqual(urlopen.call_count, 1)  # 403: stop, no retry
        self.assertIn("HTTP 403", str(cm.exception))
        self.assertNotIn(self.TOKEN, str(cm.exception))

    def test_upload_bytes_one_retry_on_500(self):
        err = urllib.error.HTTPError(
            "u", 500, "Server Error", {"Retry-After": "0"}, io.BytesIO(b"boom"))
        with mock.patch.object(f.urllib.request, "urlopen",
                               side_effect=[err, self._ok_response(200)]) as urlopen, \
                mock.patch.object(f.time, "sleep"):
            status = f.upload_bytes(self.HOST, self.TOKEN, "/Volumes/x/jobs.json", b"{}")
        self.assertEqual((status, urlopen.call_count), (200, 2))

    def test_upload_run_groups_and_manifest_last(self):
        kept = [dict(source="workday:Acme GCC", title="DE"),
                dict(source="workday:acme-gcc", title="DA"),
                dict(source="remotive", title="DE2")]
        manifest_doc = dict(sources=[], summary={})
        calls = []
        with mock.patch.object(f, "upload_bytes",
                               side_effect=lambda h, t, p, d: calls.append((p, d)) or 204):
            result = f.upload_run(kept, manifest_doc, self.HOST, self.TOKEN,
                                  self.WHEN, "2026-12-22T06:35:00+00:00",
                                  log=lambda *a: None)
        # sanitized collision merges into one partition; manifest uploaded last
        self.assertEqual([c[0] for c in calls], [
            "/Volumes/data_job_market/jobs/landing/raw/source=remotive/dt=2026-12-22/hour=12/jobs.json",
            "/Volumes/data_job_market/jobs/landing/raw/source=workday_acme_gcc/dt=2026-12-22/hour=12/jobs.json",
            "/Volumes/data_job_market/jobs/landing/raw/dt=2026-12-22/hour=12/_manifest.json"])
        workday_payload = json.loads(calls[1][1])
        self.assertEqual(len(workday_payload["jobs"]), 2)
        self.assertEqual(workday_payload["source"],
                         ["workday:Acme GCC", "workday:acme-gcc"])
        uploaded_manifest = json.loads(calls[2][1])
        self.assertEqual(uploaded_manifest["upload"]["status"], "complete")
        self.assertEqual(result["total_jobs"], 3)
        self.assertEqual(result["total_files"], 2)
        self.assertTrue(all("data" not in entry for entry in result["files"]))

    def test_upload_run_failure_skips_manifest(self):
        kept = [dict(source="remotive", title="DE")]
        manifest_doc = dict(sources=[], summary={})
        with mock.patch.object(f, "upload_bytes",
                               side_effect=f.UploadError("HTTP 403: denied")) as up:
            with self.assertRaises(f.UploadError):
                f.upload_run(kept, manifest_doc, self.HOST, self.TOKEN,
                             self.WHEN, "t", log=lambda *a: None)
        self.assertEqual(up.call_count, 1)  # manifest never attempted
        self.assertEqual(manifest_doc["upload"]["status"], "failed")
        self.assertIn("HTTP 403", manifest_doc["upload"]["error"])

    def test_main_upload_missing_env_fails_before_fetch(self):
        with mock.patch.dict(os.environ, {}, clear=True), \
                mock.patch.object(f, "fetch_all") as fetch_all:
            rc = f.main(["--upload", "--out", "/tmp/should-not-be-created"])
        self.assertEqual(rc, 2)
        fetch_all.assert_not_called()

class _FakeResponse:
    def __init__(self, status, payload=None, headers=None):
        self.status_code = status
        self._payload = payload
        self.headers = headers or {}

    def json(self):
        if isinstance(self._payload, Exception):
            raise self._payload
        return self._payload


class TestWorkdayPacing(unittest.TestCase):
    """Phase 2.1: interleave, pacing, retry/backoff, circuit breaker.

    All HTTP mocked, all sleeps injected/recorded: no network, no waiting.
    """

    def _post(self, side_effect, sleeps):
        fake_requests = types.SimpleNamespace(
            post=mock.Mock(side_effect=side_effect))
        with mock.patch.object(f, "requests", fake_requests):
            result = f._post_json("https://example.invalid/jobs", {}, CFG,
                                  sleep=sleeps.append, jitter=lambda: 0)
        return result, fake_requests.post

    def test_interleave_real_config_no_workday_adjacency(self):
        watchlist = CFG["watchlist_verified"]
        out = f.interleave_watchlist(watchlist)
        self.assertEqual(len(out), len(watchlist))
        self.assertEqual(collections.Counter(e["ats"] for e in out),
                         collections.Counter(e["ats"] for e in watchlist))
        self.assertEqual(
            sum(1 for a, b in zip(out, out[1:])
                if a["ats"] == b["ats"] == "workday"), 0)
        # stronger: no same-ATS adjacency at all on the real config
        self.assertEqual(
            sum(1 for a, b in zip(out, out[1:]) if a["ats"] == b["ats"]), 0)
        # deterministic, Workday relative order preserved
        self.assertEqual(out, f.interleave_watchlist(watchlist))
        self.assertEqual([e["company"] for e in out if e["ats"] == "workday"],
                         [e["company"] for e in watchlist
                          if e["ats"] == "workday"])
        self.assertEqual(sum(1 for e in out if e["ats"] == "workday"), 36)

    def test_interleave_unavoidable_adjacency_minimised(self):
        entries = ([{"ats": "workday", "company": f"W{i}"} for i in range(5)]
                   + [{"ats": "greenhouse", "company": "G0"}])
        out = f.interleave_watchlist(entries)
        adj = sum(1 for a, b in zip(out, out[1:])
                  if a["ats"] == b["ats"] == "workday")
        self.assertEqual(adj, 3)  # 5 Workday, 1 separator: minimum possible
        self.assertEqual(len(out), 6)

    def test_post_json_429_wait_then_success(self):
        sleeps = []
        (payload, status, err, retries, attempts), post = self._post(
            [_FakeResponse(429, headers={"Retry-After": "3"}),
             _FakeResponse(200, {"total": 0, "jobPostings": []})], sleeps)
        self.assertEqual((status, err, retries, attempts), (200, None, 1, 2))
        self.assertEqual(sleeps, [10])  # max(Retry-After 3, base 10), jitter 0
        self.assertEqual(post.call_count, 2)

    def test_post_json_retry_after_honoured_and_capped(self):
        sleeps = []
        (_p, status, _e, retries, attempts), _post = self._post(
            [_FakeResponse(500, headers={"Retry-After": "45"}),
             _FakeResponse(429, headers={"Retry-After": "120"}),
             _FakeResponse(200, {"ok": True})], sleeps)
        self.assertEqual((status, retries, attempts), (200, 2, 3))
        self.assertEqual(sleeps, [45, 60])  # honoured, then capped at 60

    def test_post_json_403_no_retry(self):
        sleeps = []
        (_p, status, err, retries, attempts), post = self._post(
            [_FakeResponse(403)], sleeps)
        self.assertEqual((status, err, retries, attempts),
                         (403, "HTTP 403", 0, 1))
        self.assertEqual((post.call_count, sleeps), (1, []))

    def test_post_json_retries_exhausted_on_429(self):
        sleeps = []
        (_p, status, err, retries, attempts), _post = self._post(
            [_FakeResponse(429), _FakeResponse(429), _FakeResponse(429)],
            sleeps)
        self.assertEqual((status, err, retries, attempts),
                         (429, "HTTP 429", 2, 3))
        self.assertEqual(sleeps, [10, 30])  # base waits, no Retry-After

    def test_fetch_workday_aggregates_retries_and_attempts(self):
        entry = {"company": "Acme GCC", "tenant": "acme", "wd": "wd1",
                 "site": "Careers"}
        payload = {"total": 1, "jobPostings": [{
            "title": "Lead Data Engineer", "locationsText": "Hyderabad",
            "externalPath": "/job/Hyderabad-India/Lead-Data-Engineer_R-1",
            "bulletFields": ["R-1"]}]}
        fake_requests = types.SimpleNamespace(post=mock.Mock(side_effect=[
            _FakeResponse(429), _FakeResponse(200, payload)]))
        sleeps = []
        with mock.patch.object(f, "requests", fake_requests):
            jobs, status, err, reqs, retries = f.fetch_workday(
                entry, CFG, pause=1, sleep=sleeps.append, jitter=lambda: 0)
        self.assertEqual((len(jobs), status, err, reqs, retries),
                         (1, 200, None, 2, 1))
        self.assertEqual(sleeps, [10])

    def _breaker_cfg(self, workday_count=8, other_count=7):
        watchlist = ([{"ats": "workday", "company": f"W{i}",
                       "tenant": f"w{i}", "wd": "wd1", "site": "Careers"}
                      for i in range(workday_count)]
                     + [{"ats": "greenhouse", "company": f"G{i}",
                         "token": f"g{i}"} for i in range(other_count)])
        return dict(CFG, watchlist_verified=watchlist)

    def test_circuit_breaker_defers_remaining_workday(self):
        cfg = self._breaker_cfg()
        sleeps, workday_calls = [], []

        def fake_workday(entry, cfg_, pause, sleep=None, jitter=None):
            workday_calls.append(entry["company"])
            return [], 429, "HTTP 429", 3, 2  # retries already exhausted

        with mock.patch.dict(f.PORTAL_FETCHERS, {"workday": fake_workday}), \
                mock.patch.object(f, "get_json",
                                  return_value=({"jobs": []}, 200, None)):
            kept, manifest = f.fetch_all(
                cfg, pause=1, log=lambda *a: None, skip_boards=True,
                workday_pause=5, sleep=sleeps.append, jitter=lambda: 0)
        self.assertEqual(kept, [])
        # 5 consecutive 429 -> 60s pause once -> probationary 6th also 429
        # -> remaining 2 deferred without being attempted
        self.assertEqual(len(workday_calls), 6)
        self.assertEqual(sleeps.count(60), 1)
        self.assertEqual(sleeps.count(5), 6)  # pacing before attempted only
        workday = [m for m in manifest if m["source"].startswith("workday:")]
        self.assertEqual(len(workday), 8)
        deferred = [m for m in workday if m["final_status"] == "deferred_429"]
        self.assertEqual(len(deferred), 2)
        for m in deferred:
            self.assertTrue(m["deferred"])
            self.assertIsNone(m["http_status"])
            self.assertEqual((m["requests_made"], m["retries"],
                              m["jobs_scanned"], m["jobs_kept"]), (0, 0, 0, 0))
            self.assertIn("deferred_429", m["error"])
        attempted = [m for m in workday if not m["deferred"]]
        self.assertTrue(all(m["final_status"] == "failed" and m["retries"] == 2
                            for m in attempted))
        summary = f.summarize(kept, manifest, cfg)
        self.assertEqual(summary["workday_success"], "0/8")
        self.assertEqual(summary["workday_deferred_count"], 2)
        self.assertEqual(summary["workday_failed_count"], 6)

    def test_circuit_breaker_streak_resets_on_success(self):
        cfg = self._breaker_cfg(workday_count=9, other_count=8)
        outcomes = iter([429, 429, 429, 429, 200, 429, 429, 429, 429])
        sleeps = []

        def fake_workday(entry, cfg_, pause, sleep=None, jitter=None):
            status = next(outcomes)
            return [], status, None if status == 200 else "HTTP 429", 1, 0

        with mock.patch.dict(f.PORTAL_FETCHERS, {"workday": fake_workday}), \
                mock.patch.object(f, "get_json",
                                  return_value=({"jobs": []}, 200, None)):
            _kept, manifest = f.fetch_all(
                cfg, pause=1, log=lambda *a: None, skip_boards=True,
                workday_pause=5, sleep=sleeps.append, jitter=lambda: 0)
        self.assertNotIn(60, sleeps)  # never 5 in a row
        self.assertFalse(any(m["deferred"] for m in manifest))

    def test_manifest_fields_and_summary_denominator_from_config(self):
        cfg = self._breaker_cfg(workday_count=36, other_count=0)
        manifest = [
            dict(source="workday:A", kind="ats", http_status=200, error=None,
                 final_status="success", retries=1, deferred=False,
                 requests_made=2, jobs_scanned=3),
            dict(source="workday:B", kind="ats", http_status=None,
                 error="deferred_429: x", final_status="deferred_429",
                 retries=0, deferred=True, requests_made=0, jobs_scanned=0),
        ]
        summary = f.summarize([], manifest, cfg)
        self.assertEqual(summary["workday_sources_total"], 36)
        self.assertEqual(summary["workday_success"], "1/36")
        self.assertEqual(summary["workday_deferred_count"], 1)
        self.assertEqual(summary["workday_failed_count"], 34)


if __name__ == "__main__":
    unittest.main()
