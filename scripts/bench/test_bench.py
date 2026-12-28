"""Unit tests for the modular scripts/bench package."""

import copy
import json
import os
import tempfile
import unittest

from scripts.bench import compare, metrics, runner, scenarios


class BenchSuiteTest(unittest.TestCase):
    def setUp(self):
        self.cfg = compare.load_json("scripts/bench/config.json")
        self.baseline = compare.load_json("scripts/bench/baseline.json")

    def test_config_scenarios_all_registered(self):
        for mode in self.cfg["modes"]:
            for sc in mode["scenarios"]:
                self.assertIn(sc, scenarios.SCENARIOS, f"unregistered scenario {sc} in {mode['name']}")

    def test_modes_do_not_inherit_env(self):
        # Modes roll one Deployment in turn, so a setting that a later mode
        # omits would depend on which modes ran before it.
        earlier = set()
        for mode in self.cfg["modes"]:
            self.assertEqual(earlier - set(mode["env"]), set(), mode["name"])
            earlier |= set(mode["env"])

    def test_param_overrides_and_coercion(self):
        parsed = runner.parse_param_overrides(["warm_single_ops=12", "do_export=false", "idle_window_s=2.5", "tag=abc"])
        self.assertEqual(parsed, {"warm_single_ops": 12, "do_export": False, "idle_window_s": 2.5, "tag": "abc"})
        with self.assertRaises(ValueError):
            runner.parse_param_overrides(["missing_equals"])

    def test_select_modes_validation(self):
        chosen = runner.select_modes(self.cfg, "optimized,write_behind")
        self.assertEqual([m["name"] for m in chosen], ["optimized", "write_behind"])
        with self.assertRaises(ValueError):
            runner.select_modes(self.cfg, "does_not_exist")

    def test_metrics_parse_diff_and_cost(self):
        before = metrics.parse_metrics_text(
            "\n".join([
                'godo_store_requests_total{provider="r2",operation="put_match",purpose="publish",outcome=""} 10',
                'godo_store_requests_total{provider="r2",operation="get",purpose="route",outcome=""} 2',
                'godo_store_requests_total{provider="r2",operation="walk",purpose="alarm",outcome=""} 1',
                'godo_store_bytes_total{provider="r2",direction="write",purpose="publish"} 1000',
                'godo_journal_group_size_sum 8',
                'godo_journal_group_size_count 2',
                'godo_write_behind_dirty_actors 3',
                'godo_write_behind_oldest_unpublished_seconds 1.25',
            ])
        )
        after = metrics.parse_metrics_text(
            "\n".join([
                'godo_store_requests_total{provider="r2",operation="put_match",purpose="publish",outcome=""} 20',
                'godo_store_requests_total{provider="r2",operation="get",purpose="route",outcome=""} 3',
                'godo_store_requests_total{provider="r2",operation="walk",purpose="alarm",outcome=""} 1',
                'godo_store_bytes_total{provider="r2",direction="write",purpose="publish"} 2500',
                'godo_journal_group_size_sum 24',
                'godo_journal_group_size_count 4',
                'godo_write_behind_dirty_actors 5',
                'godo_write_behind_oldest_unpublished_seconds 2.5',
            ])
        )
        d = metrics.diff_metrics(before, after)
        self.assertEqual(d["puts"], 10.0)
        self.assertEqual(d["gets"], 1.0)
        self.assertEqual(d["lists"], 0.0)
        self.assertEqual(d["bytes_out"], 1500.0)
        self.assertEqual(d["avg_journal_group_size"], 8.0)
        self.assertEqual(after["wb_dirty_actors"], 5.0)
        self.assertEqual(after["wb_oldest_unpublished_s"], 2.5)
        cost = metrics.proj_costs(1.0, 0.1, 0.0)
        self.assertEqual(cost, {"r2_usd_per_m": 4.54, "s3_usd_per_m": 5.04, "az_usd_per_m": 6.55})

    def test_baseline_self_comparison_has_no_regressions(self):
        report = compare.compare_results(self.baseline, self.baseline, thresholds=self.cfg["thresholds"])
        self.assertGreater(len(report["rows"]), 10)
        self.assertEqual(report["regressions"], 0)
        self.assertEqual(report["failed_proofs"], 0)
        md = compare.format_markdown(report)
        self.assertIn("| Mode | Scenario | Metric |", md)

    def test_network_profiles_and_chaos_proofs(self):
        profiles = self.cfg.get("network_profiles", {})
        for name in ("local", "s3_same_region", "s3_express_one_zone", "r2_typical", "r2_degraded"):
            self.assertIn(name, profiles)
        self.assertIn("brownout_chaos", scenarios.SCENARIOS)
        self.assertIn("outage_blackout", scenarios.SCENARIOS)
        self.assertIn("stress_load", scenarios.SCENARIOS)

        cur = copy.deepcopy(self.baseline)
        cur["modes"]["resilience"] = {
            "brownout_chaos": {"ops": 10, "exact_replays": 10, "export_ok": True},
            "outage_blackout": {"total_unique_commits": 18, "exact_replays": 17, "export_ok": True},
        }
        cur["modes"]["stress"] = {
            "stress_load": {"verify_ok": False},
        }
        report = compare.compare_results(self.baseline, cur, thresholds=self.cfg["thresholds"])
        self.assertEqual(report["failed_proofs"], 2)

    def test_compare_detects_regression_and_improvement(self):
        cur = copy.deepcopy(self.baseline)
        # Regress warm_single PUTs/op badly; improve warm_reads p50_ms.
        cur["modes"]["optimized"]["warm_single"]["puts_per_op"] = 3.0
        cur["modes"]["optimized"]["warm_reads"]["p50_ms"] = 0.25
        report = compare.compare_results(self.baseline, cur, thresholds=self.cfg["thresholds"])
        self.assertGreaterEqual(report["regressions"], 1)
        statuses = {(r["mode"], r["scenario"], r["metric"]): r["status"] for r in report["rows"]}
        self.assertEqual(statuses[("optimized", "warm_single", "PUTs/op")], "REGRESSION")
        self.assertEqual(statuses[("optimized", "warm_reads", "p50 (ms)")], "BETTER")

        with tempfile.TemporaryDirectory() as td:
            cur_path = os.path.join(td, "cur.json")
            with open(cur_path, "w", encoding="utf-8") as f:
                json.dump(cur, f)
            rc = compare.main([
                "--baseline", "scripts/bench/baseline.json",
                "--current", cur_path,
                "--config", "scripts/bench/config.json",
                "--fail-on-regression",
            ])
            self.assertEqual(rc, 2)


if __name__ == "__main__":
    unittest.main()
