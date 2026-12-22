"""Local unit tests for Phase 4 gold/DQ notebook pure functions.

Stdlib only, no Spark session: the notebook guards its run path so
importing it locally never starts a run. Spark/Delta behaviour (gold
rebuild, DQ writes, critical abort) is verified in Databricks against
a throwaway schema, per the Phase 4 approval pack.
"""
import importlib.util
import unittest
from datetime import date, datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load_notebook(filename, module_name):
    spec = importlib.util.spec_from_file_location(
        module_name, ROOT / "notebooks" / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


gold = load_notebook("03_build_gold_dq.py", "build_gold_dq")

# Phase 2 fetch landed 2026-12-22 hour=12 IST = 06:30 UTC approx.
FETCHED = datetime(2026, 12, 22, 6, 48, tzinfo=timezone.utc)


class TestParamsAndSnapshotDate(unittest.TestCase):
    def test_validate_params(self):
        self.assertEqual(gold.validate_params("jobs", ""),
                         ("jobs", None))
        self.assertEqual(gold.validate_params("jobs_test_phase4",
                                              "2026-12-22"),
                         ("jobs_test_phase4", date(2026, 12, 22)))
        for bad_schema in ("jobs; DROP TABLE x", "data_job_market.jobs",
                           "", "9jobs"):
            with self.assertRaises(ValueError):
                gold.validate_params(bad_schema, "")
        with self.assertRaises(ValueError):
            gold.validate_params("jobs", "22-12-2026")

    def test_ist_date_crosses_midnight(self):
        # 19:00 UTC = 00:30 IST next day.
        self.assertEqual(
            gold.ist_date(datetime(2026, 12, 22, 19, 0,
                                   tzinfo=timezone.utc)),
            date(2026, 12, 23))
        self.assertEqual(gold.ist_date(FETCHED), date(2026, 12, 22))
        # Naive Spark timestamps are treated as UTC.
        self.assertEqual(gold.ist_date(datetime(2026, 12, 22, 6, 48)),
                         date(2026, 12, 22))

    def test_derive_snapshot_date_default_is_latest(self):
        observed = [FETCHED, datetime(2026, 12, 21, 6, 48,
                                      tzinfo=timezone.utc)]
        self.assertEqual(gold.derive_snapshot_date(observed, None),
                         date(2026, 12, 22))
        self.assertEqual(
            gold.derive_snapshot_date(observed, date(2026, 12, 22)),
            date(2026, 12, 22))

    def test_derive_snapshot_date_refuses_unobserved_and_past(self):
        with self.assertRaises(ValueError):  # no observations at all
            gold.derive_snapshot_date([], None)
        with self.assertRaises(ValueError):  # date never fetched
            gold.derive_snapshot_date([FETCHED], date(2026, 12, 23))
        observed = [FETCHED, datetime(2026, 12, 21, 6, 48,
                                      tzinfo=timezone.utc)]
        with self.assertRaises(ValueError):  # past date, no backfill
            gold.derive_snapshot_date(observed, date(2026, 12, 21))


class TestShareAndGeography(unittest.TestCase):
    def test_share_pct_jobs_denominator(self):
        self.assertEqual(gold.share_pct(73, 245), 29.7959)
        self.assertEqual(gold.share_pct(0, 245), 0.0)
        self.assertEqual(gold.share_pct(5, 0), 0.0)  # no div-by-zero
        self.assertEqual(gold.share_pct(3, 3), 100.0)

    def test_geography_mapping(self):
        self.assertEqual(gold.geography("india_onsite_hybrid"), "india")
        self.assertEqual(gold.geography("remote_india_eligible"), "india")
        self.assertEqual(gold.geography("global_remote"), "global")
        self.assertIsNone(gold.geography("mars_onsite"))
        self.assertIsNone(gold.geography(None))


class TestDqThresholds(unittest.TestCase):
    def test_freshness_boundaries(self):
        # Phase 5 scheduled mode: warn > 7h, fail > 13h.
        self.assertEqual(gold.freshness_status(7), "pass")
        self.assertEqual(gold.freshness_status(7.1), "warn")
        self.assertEqual(gold.freshness_status(13), "warn")
        self.assertEqual(gold.freshness_status(13.1), "fail")

    def test_completeness_boundaries(self):
        # Legacy Phase 4 single check (kept for reference).
        self.assertEqual(gold.completeness_status(90), "pass")
        self.assertEqual(gold.completeness_status(89.9), "warn")
        self.assertEqual(gold.completeness_status(70), "warn")
        self.assertEqual(gold.completeness_status(69.9), "fail")

    def test_split_completeness_boundaries(self):
        # Non-Workday: warn < 85, fail < 70.
        self.assertEqual(gold.non_workday_completeness_status(85), "pass")
        self.assertEqual(gold.non_workday_completeness_status(84.9),
                         "warn")
        self.assertEqual(gold.non_workday_completeness_status(70), "warn")
        self.assertEqual(gold.non_workday_completeness_status(69.9),
                         "fail")
        # Overall: warn < 70 (accepted partial), fail < 50 (regression).
        self.assertEqual(gold.overall_completeness_status(70), "pass")
        self.assertEqual(gold.overall_completeness_status(69.9), "warn")
        self.assertEqual(gold.overall_completeness_status(50), "warn")
        self.assertEqual(gold.overall_completeness_status(49.9), "fail")
        # Accepted baseline shape: 62/102 overall warns, not fails.
        self.assertEqual(
            gold.overall_completeness_status(100.0 * 62 / 102), "warn")

    def test_quarantine_and_posted_null_boundaries(self):
        self.assertEqual(gold.quarantine_rate_status(0), "pass")
        self.assertEqual(gold.quarantine_rate_status(1), "pass")
        self.assertEqual(gold.quarantine_rate_status(1.1), "warn")
        self.assertEqual(gold.quarantine_rate_status(5.1), "fail")
        self.assertEqual(gold.posted_at_null_status(20), "pass")
        self.assertEqual(gold.posted_at_null_status(20.1), "warn")
        self.assertEqual(gold.posted_at_null_status(50.1), "fail")
        # Day 1 actual: 5/245 null posted_at passes.
        self.assertEqual(
            gold.posted_at_null_status(gold.share_pct(5, 245)), "pass")

    def test_orphan_duplicate_coverage(self):
        self.assertEqual(gold.orphan_skills_status(0, 762), "pass")
        self.assertEqual(gold.orphan_skills_status(1, 762), "warn")
        self.assertEqual(gold.orphan_skills_status(8, 762), "fail")
        self.assertEqual(gold.duplicate_rate_status(20), "pass")
        self.assertEqual(gold.duplicate_rate_status(20.1), "warn")
        self.assertEqual(gold.coverage_status(30, 30), "pass")
        self.assertEqual(gold.coverage_status(30.1, 30), "warn")
        self.assertEqual(gold.coverage_status(10.1, 10), "warn")

    def test_make_check_validates_status(self):
        check = gold.make_check("freshness", "warn", "age 9h", False)
        self.assertEqual(check, {"check_name": "freshness",
                                 "status": "warn", "detail": "age 9h",
                                 "critical": False})
        with self.assertRaises(ValueError):
            gold.make_check("x", "ok", "d", True)


class TestManifestHelpers(unittest.TestCase):
    MANIFEST = {
        "fetched_at": "2026-12-22T06:48:00+00:00",
        "summary": {
            "by_role": {"DE": 75, "DA": 41, "Data QA": 4,
                        "Other Data": 137},
            "by_segment": {"india_onsite_hybrid": 185,
                           "remote_india_eligible": 11,
                           "global_remote": 61},
        },
        "sources": [
            {"source": "greenhouse:Acme", "http_status": 200,
             "error": None},
            {"source": "workday:Accenture", "http_status": 429,
             "error": "HTTP 429"},
            # HTTP 200 but empty with error note: NOT a success.
            {"source": "smartrecruiters:Visa", "http_status": 200,
             "error": "HTTP 200 but totalFound=0 for country=in"},
            {"source": "eightfold:BMS", "http_status": 403,
             "error": "HTTP 403"},
        ],
    }

    def test_summary_counts(self):
        by_role, by_segment = gold.manifest_summary_counts(self.MANIFEST)
        self.assertEqual(by_role["DE"], 75)
        self.assertEqual(sum(by_role.values()), 257)
        self.assertEqual(sum(by_segment.values()), 257)
        self.assertEqual(gold.manifest_summary_counts(None), ({}, {}))
        self.assertEqual(gold.manifest_summary_counts({}), ({}, {}))

    def test_source_completeness_error_note_not_success(self):
        succeeded, attempted, pct = gold.source_completeness(
            self.MANIFEST)
        self.assertEqual((succeeded, attempted), (1, 4))
        self.assertEqual(pct, 25.0)
        self.assertEqual(gold.source_completeness(None), (0, 0, 0.0))

    def test_source_completeness_split_workday_band(self):
        manifest = {"sources": [
            {"source": "greenhouse:Acme", "http_status": 200,
             "error": None, "final_status": "success"},
            {"source": "lever:Beta", "http_status": 200,
             "error": None, "final_status": "success"},
            {"source": "smartrecruiters:Visa", "http_status": 200,
             "error": "HTTP 200 but totalFound=0"},
            {"source": "workday:Accenture", "http_status": 429,
             "error": "HTTP 429", "final_status": "failed"},
            {"source": "workday:PwC", "http_status": None,
             "error": "deferred_429", "final_status": "deferred_429",
             "deferred": True},
            {"source": "workday:FactSet", "http_status": 200,
             "error": None, "final_status": "success"},
        ]}
        split = gold.source_completeness_split(manifest)
        self.assertEqual(split["workday"], (1, 3, 33.3333))
        self.assertEqual(split["non_workday"], (2, 3, 66.6667))
        self.assertEqual(split["overall"], (3, 6, 50.0))
        self.assertEqual(
            gold.non_workday_completeness_status(
                split["non_workday"][2]), "fail")
        self.assertEqual(
            gold.overall_completeness_status(split["overall"][2]),
            "warn")
        empty = gold.source_completeness_split(None)
        self.assertEqual(empty["overall"], (0, 0, 0.0))
        self.assertEqual(empty["workday"], (0, 0, 0.0))

    def test_pick_manifest_prefers_snapshot_day(self):
        older = dict(self.MANIFEST,
                     fetched_at="2026-12-21T06:48:00+00:00")
        manifests = [("/Volumes/x/dt=2026-12-21/_manifest.json", older),
                     ("/Volumes/x/dt=2026-12-22/_manifest.json",
                      self.MANIFEST)]
        path, _ = gold.pick_manifest(manifests, date(2026, 12, 22))
        self.assertIn("2026-12-22", path)
        # No same-day manifest: latest overall is the fallback.
        path, _ = gold.pick_manifest(manifests, date(2026, 12, 25))
        self.assertIn("2026-12-22", path)
        self.assertEqual(gold.pick_manifest([], date(2026, 12, 22)),
                         (None, None))


class TestReconciliation(unittest.TestCase):
    # Day-1 actuals: bronze pre-dedup = manifest (257); canonical 245
    # after 12 exact identity duplicates removed.
    PRE_ROLE = {"DE": 75, "DA": 41, "Data QA": 4, "Other Data": 137}
    CAN_ROLE = {"DE": 73, "DA": 41, "Data QA": 3, "Other Data": 128}

    def test_day1_reconciliation_passes(self):
        ok, problems = gold.reconciliation_ok(
            self.PRE_ROLE, dict(self.PRE_ROLE), self.CAN_ROLE)
        self.assertTrue(ok, problems)
        self.assertEqual(problems, [])

    def test_manifest_mismatch_fails(self):
        ok, problems = gold.reconciliation_ok(
            self.PRE_ROLE, dict(self.PRE_ROLE, DE=74), self.CAN_ROLE)
        self.assertFalse(ok)
        self.assertTrue(any("DE" in p for p in problems))

    def test_canonical_above_pre_dedup_fails(self):
        ok, problems = gold.reconciliation_ok(
            self.PRE_ROLE, dict(self.PRE_ROLE),
            dict(self.CAN_ROLE, DE=76))
        self.assertFalse(ok)
        self.assertTrue(any("canonical" in p for p in problems))


if __name__ == "__main__":
    unittest.main()
