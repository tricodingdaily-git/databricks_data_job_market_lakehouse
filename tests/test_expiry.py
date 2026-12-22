"""Local unit tests for Phase 5 expiry (02b) + silver REPOSTED patch.

Stdlib only, no Spark: notebooks guard their run paths so importing
them locally never starts a run. Spark/Delta behaviour (UPDATE, event
anti-join, MERGE reactivation) is verified in Databricks against the
throwaway jobs_test_phase5 schema, per the Phase 5 approval pack.
"""
import importlib.util
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load_notebook(filename, module_name):
    spec = importlib.util.spec_from_file_location(
        module_name, ROOT / "notebooks" / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


expiry = load_notebook("02b_expire_jobs.py", "expire_jobs")
silver = load_notebook("02_transform_silver.py", "transform_silver")

UTC = timezone.utc
T0 = datetime(2026, 12, 22, 6, 48, tzinfo=UTC)  # last_seen baseline


def manifest(fetched_at, entries):
    return {"fetched_at": fetched_at.isoformat(), "sources": entries}


def ok(source, scanned=10):
    return {"source": source, "http_status": 200, "error": None,
            "final_status": "success", "jobs_scanned": scanned}


def failed(source, status=429, final_status="failed"):
    return {"source": source, "http_status": status,
            "error": f"HTTP {status}", "final_status": final_status,
            "jobs_scanned": 0}


def deferred(source):
    return {"source": source, "http_status": None,
            "error": "deferred_429: circuit breaker tripped",
            "final_status": "deferred_429", "deferred": True,
            "jobs_scanned": 0}


def job(source="greenhouse:Acme", status="active", last_seen=T0,
        duplicate_of=None):
    return {"job_key": "k1", "source": source, "status": status,
            "last_seen_at": last_seen, "duplicate_of_job_key": duplicate_of}


class TestParamsAndMapping(unittest.TestCase):
    def test_validate_params(self):
        self.assertEqual(expiry.validate_params("jobs", ""), ("jobs", None))
        schema, parsed = expiry.validate_params(
            "jobs_test_phase5", "2026-12-24T07:00:00Z")
        self.assertEqual(schema, "jobs_test_phase5")
        self.assertEqual(parsed, datetime(2026, 12, 24, 7, tzinfo=UTC))
        for bad in ("jobs; DROP TABLE x", "", "9jobs"):
            with self.assertRaises(ValueError):
                expiry.validate_params(bad, "")
        with self.assertRaises(ValueError):
            expiry.validate_params("jobs", "not-a-timestamp")

    def test_map_source_label(self):
        self.assertEqual(expiry.map_source_label("arbeitnow:page1"),
                         "arbeitnow")
        self.assertEqual(expiry.map_source_label("arbeitnow:page2"),
                         "arbeitnow")
        self.assertEqual(expiry.map_source_label("greenhouse_eu:Groww"),
                         "greenhouse:Groww")
        self.assertEqual(expiry.map_source_label("lever_eu:Acme"),
                         "lever:Acme")
        self.assertEqual(expiry.map_source_label("workday:Accenture"),
                         "workday:Accenture")
        self.assertEqual(expiry.map_source_label("remotive"), "remotive")

    def test_entry_succeeded_strict(self):
        self.assertTrue(expiry.entry_succeeded(ok("greenhouse:Acme")))
        # Pre-Phase-2.1 manifests have no final_status: 200+no error ok.
        self.assertTrue(expiry.entry_succeeded(
            {"source": "greenhouse:Acme", "http_status": 200,
             "error": None}))
        self.assertFalse(expiry.entry_succeeded(failed("workday:X")))
        self.assertFalse(expiry.entry_succeeded(deferred("workday:X")))
        # HTTP 200 but empty with error note: not success.
        self.assertFalse(expiry.entry_succeeded(
            {"source": "smartrecruiters:Visa", "http_status": 200,
             "error": "HTTP 200 but totalFound=0", "jobs_scanned": 0}))
        # final_status success cannot override a 429/error.
        self.assertFalse(expiry.entry_succeeded(
            {"source": "workday:X", "http_status": 429,
             "error": "HTTP 429", "final_status": "success"}))
        # Arbeitnow page needs scanned > 0.
        self.assertFalse(expiry.entry_succeeded(
            ok("arbeitnow:page1", scanned=0)))
        self.assertTrue(expiry.entry_succeeded(
            ok("arbeitnow:page2", scanned=5)))


class TestTimeline(unittest.TestCase):
    def test_timeline_missing_source_is_failure(self):
        r1, r2 = T0 + timedelta(hours=6), T0 + timedelta(hours=12)
        runs, timeline = expiry.build_source_timeline([
            manifest(r1, [ok("greenhouse:Acme")]),
            manifest(r2, [ok("lever:Beta")]),  # Acme missing in run 2
        ])
        self.assertEqual(runs, [r1, r2])
        self.assertEqual(timeline["greenhouse:Acme"],
                         {r1: True, r2: False})
        self.assertEqual(timeline["lever:Beta"], {r1: False, r2: True})

    def test_timeline_arbeitnow_either_page(self):
        r1 = T0 + timedelta(hours=6)
        _runs, timeline = expiry.build_source_timeline([
            manifest(r1, [failed("arbeitnow:page1", status=500),
                          ok("arbeitnow:page2", scanned=20)]),
        ])
        self.assertTrue(timeline["arbeitnow"][r1])
        # Both pages empty/failed: not success.
        _runs, timeline = expiry.build_source_timeline([
            manifest(r1, [ok("arbeitnow:page1", scanned=0),
                          ok("arbeitnow:page2", scanned=0)]),
        ])
        self.assertFalse(timeline["arbeitnow"][r1])

    def test_timeline_merges_same_fetched_at_and_skips_bad(self):
        r1 = T0 + timedelta(hours=6)
        runs, timeline = expiry.build_source_timeline([
            manifest(r1, [failed("greenhouse:Acme")]),
            manifest(r1, [ok("greenhouse:Acme")]),
            {"fetched_at": "not-a-date", "sources": [ok("lever:Beta")]},
            {"sources": []},
        ])
        self.assertEqual(runs, [r1])
        self.assertTrue(timeline["greenhouse:Acme"][r1])
        self.assertNotIn("lever:Beta", timeline)


class TestExpiryRule(unittest.TestCase):
    def timeline_for(self, outcomes, source="greenhouse:Acme"):
        """outcomes: list of entry-or-None per run, 6h apart after T0."""
        manifests = []
        for i, entry in enumerate(outcomes):
            fetched = T0 + timedelta(hours=6 * (i + 1))
            manifests.append(manifest(
                fetched, [entry] if entry is not None else []))
        return expiry.build_source_timeline(manifests)

    def test_absent_two_successful_runs_49h_expires(self):
        runs, timeline = self.timeline_for(
            [ok("greenhouse:Acme"), ok("greenhouse:Acme")])
        expire, reason, streak = expiry.evaluate_expiry(
            job(), runs, timeline, [T0], T0 + timedelta(hours=49))
        self.assertTrue(expire)
        self.assertEqual(streak, 2)
        self.assertIn("absent_2", reason)

    def test_429_or_deferred_between_blocks_expiry(self):
        for blocker in (failed("greenhouse:Acme"),
                        deferred("greenhouse:Acme"), None):
            runs, timeline = self.timeline_for(
                [ok("greenhouse:Acme"), blocker, ok("greenhouse:Acme")])
            expire, _reason, streak = expiry.evaluate_expiry(
                job(), runs, timeline, [T0], T0 + timedelta(hours=72))
            self.assertFalse(expire, blocker)
            self.assertEqual(streak, 1)

    def test_latest_run_failure_resets_streak(self):
        runs, timeline = self.timeline_for(
            [ok("greenhouse:Acme"), ok("greenhouse:Acme"),
             failed("greenhouse:Acme")])
        expire, reason, streak = expiry.evaluate_expiry(
            job(), runs, timeline, [T0], T0 + timedelta(hours=72))
        self.assertFalse(expire)
        self.assertEqual((reason, streak),
                         ("latest_source_run_not_success", 0))

    def test_age_under_48h_never_expires(self):
        runs, timeline = self.timeline_for(
            [ok("greenhouse:Acme"), ok("greenhouse:Acme")])
        expire, reason, _ = expiry.evaluate_expiry(
            job(), runs, timeline, [T0], T0 + timedelta(hours=30))
        self.assertFalse(expire)
        self.assertEqual(reason, "age_lt_48h")
        # Exactly 48h is enough.
        expire, _reason, _ = expiry.evaluate_expiry(
            job(), runs, timeline, [T0], T0 + timedelta(hours=48))
        self.assertTrue(expire)

    def test_observed_in_recent_run_blocks(self):
        runs, timeline = self.timeline_for(
            [ok("greenhouse:Acme"), ok("greenhouse:Acme")])
        seen_again = T0 + timedelta(hours=12)
        expire, reason, _ = expiry.evaluate_expiry(
            job(last_seen=seen_again), runs, timeline, [T0, seen_again],
            T0 + timedelta(hours=72))
        self.assertFalse(expire)
        self.assertEqual(reason, "no_source_runs_after_last_seen")

    def test_duplicate_row_expires_by_own_source(self):
        runs, timeline = self.timeline_for(
            [ok("lever:Beta"), ok("lever:Beta")], source="lever:Beta")
        expire, _reason, _ = expiry.evaluate_expiry(
            job(source="lever:Beta", status="duplicate",
                duplicate_of="canonical-key"),
            runs, timeline, [T0], T0 + timedelta(hours=49))
        self.assertTrue(expire)

    def test_workday_deferred_never_expires(self):
        runs, timeline = self.timeline_for(
            [deferred("workday:Accenture")] * 4,
            source="workday:Accenture")
        expire, _reason, streak = expiry.evaluate_expiry(
            job(source="workday:Accenture"), runs, timeline, [T0],
            T0 + timedelta(days=7))
        self.assertFalse(expire)
        self.assertEqual(streak, 0)

    def test_already_expired_and_unknown_status_skip(self):
        runs, timeline = self.timeline_for(
            [ok("greenhouse:Acme"), ok("greenhouse:Acme")])
        for status, reason in (("expired", "already_expired"),
                               ("weird", "status_not_expirable:weird")):
            expire, got, _ = expiry.evaluate_expiry(
                job(status=status), runs, timeline, [T0],
                T0 + timedelta(hours=72))
            self.assertFalse(expire)
            self.assertEqual(got, reason)

    def test_future_runs_excluded_at_evaluation(self):
        runs, timeline = self.timeline_for(
            [ok("greenhouse:Acme"), ok("greenhouse:Acme"),
             ok("greenhouse:Acme")])
        # Runs at T0+6/+12/+18h; evaluate at T0+13h with last_seen
        # 40h before T0 (age 53h): only the first two runs count.
        expire, _reason, streak = expiry.evaluate_expiry(
            job(last_seen=T0 - timedelta(hours=40)), runs, timeline,
            [T0 - timedelta(hours=40)], T0 + timedelta(hours=13))
        self.assertTrue(expire)
        self.assertEqual(streak, 2)


class TestEventAntiJoin(unittest.TestCase):
    def test_event_row_shape(self):
        row = expiry.expired_event_row(
            job(), T0 + timedelta(hours=49), streak=2)
        self.assertEqual(row[0], "k1")
        self.assertEqual(row[1], "EXPIRED")
        self.assertEqual(row[3], ["status"])

    def test_rerun_same_day_adds_no_event(self):
        evaluation = T0 + timedelta(hours=49)
        existing = [("k1", "EXPIRED", evaluation)]
        self.assertTrue(expiry.event_already_recorded(
            existing, "k1", "EXPIRED",
            evaluation + timedelta(hours=3)))  # same date: suppressed
        self.assertFalse(expiry.event_already_recorded(
            existing, "k1", "EXPIRED",
            evaluation + timedelta(days=1)))  # next date: new event
        self.assertFalse(expiry.event_already_recorded(
            existing, "k1", "REPOSTED", evaluation))
        self.assertFalse(expiry.event_already_recorded(
            [], "k1", "EXPIRED", evaluation))


class TestRepostedPatch(unittest.TestCase):
    NEW = {"job_key": "k1", "source": "greenhouse:Acme",
           "title": "Data Engineer"}

    def test_expired_to_reobserved_emits_reposted(self):
        event = silver.reposted_event(
            {"status": "expired"}, self.NEW, T0)
        self.assertIsNotNone(event)
        self.assertEqual(event[1], "REPOSTED")
        self.assertEqual(event[2], T0)  # event_at = fetched_at

    def test_active_or_new_job_no_reposted(self):
        self.assertIsNone(silver.reposted_event(
            {"status": "active"}, self.NEW, T0))
        self.assertIsNone(silver.reposted_event(
            {"status": "duplicate"}, self.NEW, T0))
        self.assertIsNone(silver.reposted_event(None, self.NEW, T0))

    def test_staged_status_never_resurrects_unseen_expired(self):
        # Re-observed: flips back.
        self.assertEqual(
            silver.staged_status("expired", None, reobserved=True),
            "active")
        self.assertEqual(
            silver.staged_status("expired", "canon", reobserved=True),
            "duplicate")
        # Dedup flip without re-observation: stays expired.
        self.assertEqual(
            silver.staged_status("expired", None, reobserved=False),
            "expired")
        self.assertEqual(
            silver.staged_status("expired", "canon", reobserved=False),
            "expired")
        self.assertEqual(
            silver.staged_status("active", "canon", reobserved=False),
            "duplicate")
        self.assertEqual(
            silver.staged_status(None, None, reobserved=True), "active")


if __name__ == "__main__":
    unittest.main()
