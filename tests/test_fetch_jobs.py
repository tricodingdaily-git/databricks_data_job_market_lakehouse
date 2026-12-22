import sys, unittest
from pathlib import Path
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

if __name__ == "__main__":
    unittest.main()
