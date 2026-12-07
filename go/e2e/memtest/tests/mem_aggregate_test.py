import unittest

from mem_aggregate import aggregate, main, percentile, repeat_delta, verdict


def _row(cat, phase, uss, arm="a", rep=1):
    return {"category": cat, "phase": phase, "uss_kb": uss, "arm": arm, "repeat": rep}


class TestPercentile(unittest.TestCase):
    def test_median_even(self):
        self.assertEqual(percentile([1, 2, 3, 4], 50), 2.5)

    def test_p95(self):
        values = list(range(1, 101))
        self.assertAlmostEqual(percentile(values, 95), 95.05, places=2)

    def test_single_value(self):
        self.assertEqual(percentile([7], 50), 7.0)


class TestAggregate(unittest.TestCase):
    def test_nulls_are_excluded_and_counted(self):
        rows = [
            _row("log_monitor", "steady_5min", 100),
            _row("log_monitor", "steady_5min", 200),
            {
                "category": "log_monitor",
                "phase": "steady_5min",
                "uss_kb": "",
                "arm": "a",
                "repeat": 1,
            },
        ]
        got = aggregate(rows)["log_monitor", "steady_5min"]
        self.assertEqual(got["n"], 2)
        self.assertEqual(got["nulls"], 1)
        self.assertEqual(got["median"], 150.0)

    def test_all_null_group_is_reported_not_zero(self):
        rows = [
            {
                "category": "runtime_env_agent",
                "phase": "steady_5min",
                "uss_kb": "",
                "arm": "a",
                "repeat": 1,
            }
        ]
        got = aggregate(rows)["runtime_env_agent", "steady_5min"]
        self.assertEqual(got["n"], 0)
        self.assertIsNone(got["median"])

    def test_sampler_excluded_from_components(self):
        rows = [
            _row("sampler", "steady_5min", 99999),
            _row("log_monitor", "steady_5min", 100),
        ]
        got = aggregate(rows)
        self.assertNotIn(("sampler", "steady_5min"), got)


class TestJudgements(unittest.TestCase):
    def test_repeat_delta_flags_over_ten_percent(self):
        g1 = aggregate([_row("log_monitor", "steady_5min", 100)])
        g2 = aggregate([_row("log_monitor", "steady_5min", 120, rep=2)])
        d = repeat_delta(g1, g2)
        self.assertAlmostEqual(d["log_monitor", "steady_5min"], 0.2, places=4)

    def test_raylet_control_pass_and_fail(self):
        a = aggregate([_row("raylet", "steady_5min", 1000, arm="a")])
        b_ok = aggregate([_row("raylet", "steady_5min", 1030, arm="b")])
        b_bad = aggregate([_row("raylet", "steady_5min", 1200, arm="b")])
        checks = verdict(a, b_ok, {}, {})
        self.assertTrue(
            any(c["check"] == "raylet_control" and c["passed"] for c in checks)
        )
        checks = verdict(a, b_bad, {}, {})
        self.assertFalse(
            any(c["check"] == "raylet_control" and c["passed"] for c in checks)
        )

    def test_below_five_percent_is_no_difference(self):
        a = aggregate([_row("log_monitor", "steady_5min", 100, arm="a")])
        b = aggregate([_row("log_monitor", "steady_5min", 97, arm="b")])
        checks = verdict(a, b, {}, {})
        row = [c for c in checks if c["check"] == "component_delta:log_monitor"][0]
        self.assertEqual(row["verdict"], "no_difference")

    def test_phase_without_raylet_still_emits_component_checks(self):
        # Deriving the phase list from raylet alone silently drops every row of a
        # phase in which raylet has no data.
        a = aggregate([_row("log_monitor", "load", 500)])
        b = aggregate([_row("log_monitor", "load", 400)])
        checks = verdict(a, b, {}, {})
        deltas = [
            c for c in checks if c["check"].startswith("component_delta:log_monitor")
        ]
        self.assertTrue(deltas)
        self.assertEqual(deltas[0]["verdict"], "saving")
        self.assertFalse(
            any(c["check"].startswith("raylet_control") and c["passed"] for c in checks)
        )

    def test_component_absent_in_both_arms_is_absent(self):
        # Missing on both sides is a finding, not a failed measurement, and must
        # not be reported as a saving.
        a = aggregate([_row("raylet", "steady_5min", 1000)])
        b = aggregate([_row("raylet", "steady_5min", 1000)])
        checks = verdict(a, b, {}, {})
        row = [
            c
            for c in checks
            if c["check"].startswith("component_delta:runtime_env_agent")
        ][0]
        self.assertEqual(row["verdict"], "absent")
        self.assertTrue(row["passed"])

    def test_component_present_in_one_arm_only_is_not_comparable(self):
        a = aggregate(
            [
                _row("raylet", "steady_5min", 1000),
                _row("runtime_env_agent", "steady_5min", 70000),
            ]
        )
        b = aggregate([_row("raylet", "steady_5min", 1000)])
        checks = verdict(a, b, {}, {})
        row = [
            c
            for c in checks
            if c["check"].startswith("component_delta:runtime_env_agent")
        ][0]
        self.assertEqual(row["verdict"], "not_comparable")
        self.assertFalse(row["passed"])


class TestMainGates(unittest.TestCase):
    def test_single_repeat_arm_fails_instead_of_passing_vacuously(self):
        import os
        import shutil
        import tempfile

        raw = tempfile.mkdtemp()
        try:
            with open(os.path.join(raw, "a-1-idle.csv"), "w") as handle:
                handle.write("arm,repeat,category,phase,uss_kb\n")
                handle.write("a,1,raylet,steady_5min,1000\n")
            with open(os.path.join(raw, "b-1-idle.csv"), "w") as handle:
                handle.write("arm,repeat,category,phase,uss_kb\n")
                handle.write("b,1,raylet,steady_5min,1000\n")
            out = os.path.join(raw, "agg")
            code = main(["--raw-dir", raw, "--out-prefix", out])
            self.assertEqual(code, 1)
            with open(out + "-checks.csv") as handle:
                text = handle.read()
            self.assertIn("repeat_missing", text)
            with open(out + "-aggregate.csv") as handle:
                header = handle.readline().strip()
            self.assertIn("pss_median", header)
            self.assertIn("rss_median", header)
        finally:
            shutil.rmtree(raw)

    def test_head_only_batch_falls_back_to_stress_timelines(self):
        import os
        import shutil
        import tempfile

        base = tempfile.mkdtemp()
        try:
            raw = os.path.join(base, "raw")
            stress = os.path.join(base, "stress")
            os.makedirs(raw)
            os.makedirs(stress)
            for arm in ("a", "b"):
                for rep in ("1", "2"):
                    p = os.path.join(stress, f"head-{arm}-{rep}-timeline.csv")
                    with open(p, "w") as handle:
                        handle.write("arm,repeat,category,phase,uss_kb,pss_kb,rss_kb\n")
                        val = 20000 if arm == "a" else 10000
                        handle.write(f"{arm},{rep},raylet,load,10000,11000,12000\n")
                        handle.write(
                            f"{arm},{rep},log_monitor,load,{val},{val},{val}\n"
                        )
            out = os.path.join(base, "agg")
            code = main(["--raw-dir", raw, "--out-prefix", out])
            self.assertEqual(code, 0)
            self.assertTrue(os.path.exists(out + "-aggregate.csv"))
        finally:
            shutil.rmtree(base)

    def test_repeat_abs_floor_kb_allows_small_baseline_drift(self):
        agg1 = aggregate([_row("runtime_env_agent", "load", 10000)])
        agg2 = aggregate([_row("runtime_env_agent", "load", 12000)])
        self.assertGreater(
            repeat_delta(agg1, agg2)[("runtime_env_agent", "load")], 0.10
        )
        self.assertEqual(
            repeat_delta(agg1, agg2, abs_floor_kb=4096)[("runtime_env_agent", "load")],
            0.0,
        )


if __name__ == "__main__":
    unittest.main()
