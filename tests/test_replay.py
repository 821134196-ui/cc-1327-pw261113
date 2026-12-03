"""Regression tests: replay the brief's hard cases and assert no flapping.

Run with:  python3 -m unittest discover -s tests -t .
"""

import unittest

from heal.engine import run
from heal.scenario import SCENARIOS


def _run(name, ticks=30, epoch_guard=True):
    sc = SCENARIOS[name]
    return run(sc.instances, sc.offered_load, sc.budget, ticks, per_cap=sc.per_cap,
               epoch_guard=epoch_guard)


class ReplayTests(unittest.TestCase):
    def assert_clean(self, res):
        self.assertTrue(all(res.checks.values()), res.checks)
        self.assertTrue(res.assert_no_flapping(), res.history)

    def test_shed_after_anomaly_persists_is_not_repeated(self):
        res = _run("shed_ineffective")
        self.assert_clean(res)
        sheds = [a for a in res.history if a["kind"] == "shed"]
        self.assertEqual(len(sheds), 1)
        self.assertTrue(sheds[0]["verdict"].startswith("ineffective"))
        # The follow-up action targets the actually-broken instance, not load.
        restarts = [a for a in res.history if a["kind"] == "restart"]
        self.assertEqual([a["target"] for a in restarts], ["c"])

    def test_late_old_epoch_report_is_discarded(self):
        res = _run("late_report")
        self.assert_clean(res)
        self.assertEqual(res.actions, 1)
        # The old-epoch report is visible as a discarded sample on 'b' at t=4.
        row = [r for r in res.rows if r["t"] == 4][0]
        self.assertIn("b:ok(age=1,M-,load=33,disc=1)", row["views"])

    def test_late_report_alone_cannot_trigger_second_restart(self):
        """Negative control: even if the probe accepted the late old report, the
        executor's attempt/cooldown/metrics rules still block a second restart."""
        res = _run("late_report", epoch_guard=False)
        restarts = [a for a in res.history if a["kind"] == "restart"]
        self.assertEqual([a["target"] for a in restarts], ["b"])
        self.assertTrue(res.assert_no_flapping())

    def test_restart_with_pending_metrics_does_not_retrigger(self):
        res = _run("restart_pending")
        self.assert_clean(res)
        self.assertEqual(res.actions, 1)
        waits = [r for r in res.rows if r.get("verdict", "").startswith("waiting")]
        self.assertGreaterEqual(len(waits), 2, "executor should wait for metrics, not act")

    def test_budget_exhaustion_stops_cleanly(self):
        res = _run("budget_stop")
        self.assert_clean(res)
        self.assertEqual(res.used, 2)
        self.assertIn("budget exhausted", res.stop_reason)
        self.assertEqual(len(res.history), 2)

    def test_persistent_fault_restart_is_not_repeated(self):
        res = _run("sticky_restart")
        self.assert_clean(res)
        bad = [a for a in res.history if a["target"] == "c"]
        self.assertEqual(len(bad), 1)
        self.assertTrue(bad[0]["verdict"].startswith("ineffective"))

    def test_scale_follows_ineffective_shed_when_still_over_capacity(self):
        res = _run("scale_after_shed", ticks=40)
        self.assert_clean(res)
        kinds = [a["kind"] for a in res.history]
        self.assertEqual(kinds, ["shed", "scale"])

    def test_healthy_cluster_takes_no_action(self):
        res = _run("healthy")
        self.assert_clean(res)
        self.assertEqual(res.actions, 0)

    def test_actions_are_serial(self):
        for name in SCENARIOS:
            res = _run(name)
            self.assert_clean(res)
            self.assertTrue(all(t >= 0 for t in res.applied_ticks))


if __name__ == "__main__":
    unittest.main()
