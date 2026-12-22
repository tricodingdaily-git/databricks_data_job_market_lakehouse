"""Local unit tests for Phase 3 notebook pure functions.

Stdlib only, no Spark session: notebooks guard their run path so importing
them locally never starts a run. Spark/Delta behaviour (MERGE, anti-joins)
is verified in Databricks against the throwaway jobs_test_phase3 schema,
per the Phase 3 approval pack.
"""
import hashlib
import importlib.util
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load_notebook(filename, module_name):
    spec = importlib.util.spec_from_file_location(
        module_name, ROOT / "notebooks" / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


bronze = load_notebook("01_ingest_bronze.py", "ingest_bronze")
silver = load_notebook("02_transform_silver.py", "transform_silver")

T0 = datetime(2026, 12, 22, 6, 48, tzinfo=timezone.utc)
T1 = datetime(2026, 12, 22, 12, 48, tzinfo=timezone.utc)


class TestBronzeHelpers(unittest.TestCase):
    def test_ingestion_id_deterministic_and_sensitive(self):
        a = bronze.ingestion_id("/Volumes/x/jobs.json", "42", "abc")
        self.assertEqual(a, bronze.ingestion_id("/Volumes/x/jobs.json", "42", "abc"))
        self.assertEqual(len(a), 64)
        self.assertNotEqual(a, bronze.ingestion_id("/Volumes/x/jobs.json", "43", "abc"))
        self.assertNotEqual(a, bronze.ingestion_id("/Volumes/y/jobs.json", "42", "abc"))
        expected = hashlib.sha256(b"/Volumes/x/jobs.json|42|abc").hexdigest()
        self.assertEqual(a, expected)

    def test_payload_hash_canonical_key_order(self):
        self.assertEqual(bronze.payload_hash({"b": 1, "a": 2}),
                         bronze.payload_hash({"a": 2, "b": 1}))

    def test_manifest_eligible(self):
        good = {"upload": {"status": "complete", "files": [
            {"path": "/Volumes/x/jobs.json", "sha256": "abc", "jobs": 3}]}}
        self.assertEqual(bronze.manifest_eligible(good), (True, "complete"))
        for bad, fragment in [
                ({"upload": {"status": "failed", "files": []}}, "not 'complete'"),
                ({"upload": {"status": "in_progress", "files": []}}, "not 'complete'"),
                ({}, "no upload object"),
                ({"upload": {"status": "complete", "files": "nope"}}, "not a list"),
                ({"upload": {"status": "complete",
                             "files": [{"path": "/x"}]}}, "missing path/sha256"),
                ("not-a-dict", "not a JSON object")]:
            eligible, reason = bronze.manifest_eligible(bad)
            self.assertFalse(eligible, bad)
            self.assertIn(fragment, reason)

    def test_split_envelope_jobs_quarantine(self):
        envelope = {"source": ["greenhouse:Acme"], "fetched_at": "x", "jobs": [
            {"source_job_id": "1", "title": "Data Engineer"},
            {"source_job_id": "", "title": "No id"},
            {"source_job_id": "2", "title": "  "},
            "garbage",
        ]}
        valid, quarantined = bronze.split_envelope_jobs(envelope)
        self.assertEqual(len(valid), 1)
        self.assertEqual([reason for _, reason in quarantined],
                         ["job missing source_job_id", "job missing title",
                          "job is not a JSON object"])
        valid, quarantined = bronze.split_envelope_jobs({"jobs": "nope"})
        self.assertEqual(valid, [])
        self.assertEqual(quarantined[0][1], "envelope jobs is not an array")

    def test_validate_params(self):
        self.assertEqual(
            bronze.validate_params("jobs_test_phase3", "2026-12-22", "12", "4"),
            ("jobs_test_phase3", "2026-12-22", "12", 4))
        self.assertEqual(bronze.validate_params("jobs", "", "", 4),
                         ("jobs", "", "", 4))
        for args in [("jobs; DROP TABLE x", "", "", 4),
                     ("jobs", "2026-12-22", "", 4),
                     ("jobs", "", "12", 4),
                     ("jobs", "22-12-2026", "12", 4),
                     ("jobs", "2026-12-22", "24", 4),
                     ("jobs", "", "", 0)]:
            with self.assertRaises(ValueError, msg=str(args)):
                bronze.validate_params(*args)

    def test_partition_sort_key_oldest_first(self):
        paths = ["/r/dt=2026-12-22/hour=12/_manifest.json",
                 "/r/dt=2026-12-22/hour=06/_manifest.json",
                 "/r/dt=2026-12-21/hour=18/_manifest.json"]
        self.assertEqual(sorted(paths, key=bronze.partition_sort_key),
                         [paths[2], paths[1], paths[0]])


class TestSilverHelpers(unittest.TestCase):
    def test_job_key_matches_spark_sha2(self):
        key = silver.job_key("greenhouse:Acme", "42")
        self.assertEqual(len(key), 32)
        self.assertEqual(
            key, hashlib.sha256(b"greenhouse:Acme|42").hexdigest()[:32])
        self.assertNotEqual(key, silver.job_key("lever:Acme", "42"))

    def test_source_priority(self):
        for source in ("greenhouse:Acme", "lever:Acme", "workday:Acme GCC",
                       "oracle:Bank", "eightfold:Bank", "ashby:Acme",
                       "smartrecruiters:Acme", "workable:Acme",
                       "rippling:Acme"):
            self.assertEqual(silver.source_priority(source), 0, source)
        for source in ("remotive", "remoteok", "arbeitnow", "jobicy",
                       "himalayas"):
            self.assertEqual(silver.source_priority(source), 2, source)
        self.assertEqual(silver.source_priority("something-else"), 1)

    def test_normalize_salary_period(self):
        cases = {"year": "year", "per-year-salary": "year", "Yearly": "year",
                 "annual": "year", "per annum": "year",
                 "month": "month", "per-month-salary": "month",
                 "Monthly": "month", "hour": "hour", "per-hour": "hour",
                 "HOURLY": "hour", "weekly": None, "": None, None: None}
        for raw, expected in cases.items():
            self.assertEqual(silver.normalize_salary_period(raw), expected, raw)

    def test_derive_country_never_guesses(self):
        self.assertEqual(
            silver.derive_country("india_onsite_hybrid", "Hyderabad", "Hyd"),
            "India")
        self.assertEqual(
            silver.derive_country("remote_india_eligible", None,
                                  "Remote, India"), "India")
        self.assertIsNone(
            silver.derive_country("remote_india_eligible", None, "APAC"))
        self.assertIsNone(
            silver.derive_country("remote_india_eligible", None, "Worldwide"))
        self.assertIsNone(
            silver.derive_country("global_remote", None, "Worldwide"))

    def test_parse_posted_at(self):
        self.assertEqual(
            silver.parse_posted_at("2026-12-19T10:00:00+05:30").hour, 10)
        self.assertEqual(silver.parse_posted_at("2026-12-19").day, 19)
        self.assertIsNotNone(silver.parse_posted_at("2026-12-19T10:00:00Z"))
        self.assertIsNone(silver.parse_posted_at("not a date"))
        self.assertIsNone(silver.parse_posted_at(None))
        self.assertIsNone(silver.parse_posted_at(""))

    def test_changed_fields(self):
        old = {"title": "Data Engineer", "city": "Pune",
               "segment": "india_onsite_hybrid", "salary_min": None,
               "salary_max": None, "salary_currency": None,
               "salary_period": None, "skills": ["SQL", "Python"],
               "role_family": "DE"}
        self.assertEqual(silver.changed_fields(old, dict(old)), [])
        new = dict(old, title="Senior Data Engineer")
        self.assertEqual(silver.changed_fields(old, new), ["title"])
        new = dict(old, city="Hyderabad", skills=["SQL"],
                   salary_min=10.0, role_family="DA")
        self.assertEqual(silver.changed_fields(old, new),
                         ["location", "salary", "skills", "role"])
        old_value, new_value = silver.compact_event_values(old, new, ["title"])
        self.assertIn("Data Engineer", old_value)

    def test_normalize_job_and_role_validation(self):
        job = {"source": "lever:Acme", "source_job_id": "7",
               "title": "Data Analyst", "company": "Acme",
               "role_family": "DA", "seniority": "senior",
               "segment": "india_onsite_hybrid", "city": "Bengaluru",
               "location_raw": "Bengaluru, India", "is_remote": False,
               "skills": ["SQL", "SQL", " Excel "], "salary_min": "10",
               "salary_max": 20, "salary_currency": "inr",
               "salary_period": "per-year-salary",
               "posted_at": "2026-12-19", "source_url": "https://x",
               "content_hash": "h", "fingerprint": "fp"}
        row = silver.normalize_job(job, T0)
        self.assertEqual(row["skills"], ["Excel", "SQL"])
        self.assertEqual(row["salary_currency"], "INR")
        self.assertEqual(row["salary_period"], "year")
        self.assertEqual(row["country"], "India")
        self.assertEqual(row["salary_min"], 10.0)
        with self.assertRaises(ValueError):
            silver.normalize_job(dict(job, role_family="Data Analyst"), T0)

    def _row(self, key, source, fingerprint, first_seen):
        return {"job_key": key, "source": source,
                "fingerprint": fingerprint, "first_seen_at": first_seen}

    def test_canonical_cross_source_ats_beats_board(self):
        rows = [self._row("board1", "remotive", "fp", T0),
                self._row("ats1", "greenhouse:Acme", "fp", T0)]
        # Same first_seen: ATS/portal priority wins over board.
        self.assertEqual(silver.canonical_assignments(rows),
                         {"board1": "ats1", "ats1": None})

    def test_canonical_earliest_first_seen_wins(self):
        rows = [self._row("board1", "remotive", "fp", T0),
                self._row("ats1", "greenhouse:Acme", "fp", T1)]
        self.assertEqual(silver.canonical_assignments(rows),
                         {"board1": None, "ats1": "board1"})

    def test_canonical_same_source_never_merged(self):
        rows = [self._row("a1", "workday:Acme", "fp", T0),
                self._row("a2", "workday:Acme", "fp", T0),
                self._row("a3", "workday:Acme", "fp", T0)]
        self.assertEqual(silver.canonical_assignments(rows),
                         {"a1": None, "a2": None, "a3": None})

    def test_canonical_bulk_same_source_plus_repost(self):
        # 3 identical-title requisitions at canonical source + 1 repost
        # elsewhere: all 3 stay canonical, repost points at earliest.
        rows = [self._row("a2", "workday:Acme", "fp", T0),
                self._row("a1", "workday:Acme", "fp", T0),
                self._row("a3", "workday:Acme", "fp", T0),
                self._row("b1", "lever:Beta", "fp", T0)]
        # workday vs lever both priority 0, same first_seen -> source name
        # tiebreak: lever:Beta < workday:Acme, so lever is canonical here.
        assignments = silver.canonical_assignments(rows)
        self.assertEqual(assignments["b1"], None)
        self.assertEqual({assignments[k] for k in ("a1", "a2", "a3")}, {"b1"})

    def test_canonical_no_fingerprint_no_dedup(self):
        rows = [self._row("a1", "remotive", None, T0),
                self._row("b1", "lever:Beta", "", T0)]
        self.assertEqual(silver.canonical_assignments(rows),
                         {"a1": None, "b1": None})


if __name__ == "__main__":
    unittest.main()
