"""Unit tests for scripts/bench/sizing/matrix.py."""

import contextlib
import io
import json
import os
import tempfile
import threading
import unittest
from unittest import mock

from scripts.bench.sizing import matrix


TOPO = {"name": "t", "replicas": 1, "cpu": "1", "cpu_cores": 1.0, "mem": "1Gi", "mem_gib": 1.0}
WL = {"name": "w", "warmup_s": 2, "duration_s": 10, "verify_sample": 16, "actors": 1, "hot_actors": 1}
LG = {
    "achieved_rps": 100.0, "ok_200": 1000, "verify_ok": True, "verified_actors": 16,
    "warmup_elapsed_s": 2.0, "measure_elapsed_s": 10.0, "error_rate_pct": 0.0, "status_429": 0, "read_p50_ms": 1.0, "write_p50_ms": 1.0, "p99_ms": 1.0,
}
HEALTHY = {"oom_kills": 0, "restart_count_total": 0}


def sample(t, puts):
    """Build one scrape of a single pod that has issued `puts` PUTs."""
    pod = matrix.parse_pod_metrics(f'godo_store_requests_total{{operation="put_match",purpose="publish"}} {puts}')
    return {"t": t, "per_pod": {"p0": pod}, "agg": matrix.aggregate_pods({"p0": pod})}


class SizingMatrixTest(unittest.TestCase):
    def run_one(self, lg=None, health=None, steady=None):
        harness = mock.Mock()
        harness.clean_deploy.return_value = ["p0"]
        harness.start_pod_pfs.return_value = ([], {"p0": 1})
        harness.scrape_pods.side_effect = [(sample(0, 0)["per_pod"], []), (sample(0, 5000)["per_pod"], [])]
        harness.run_loadgen.return_value = {**LG, **(lg or {})}
        harness.pod_health.return_value = health or HEALTHY
        harness.ctrl_req.return_value = {}
        harness.docker_stats_snapshot.return_value = []
        if steady is None:
            steady = {"puts_per_s": 200.0, "gets_per_s": 50.0, "lists_per_s": 0.0}
        with mock.patch.object(matrix, "compute_steady_summary", return_value=steady) as summary, \
                contextlib.redirect_stdout(io.StringIO()):
            res = matrix.run_one(harness, TOPO, WL, False)
        self.assertEqual(summary.call_args.args[-2:], (2.0, 10.0))  # loadgen's phases
        return res

    def test_run_one_fails_on_broken_invariants(self):
        self.assertEqual(self.run_one()["status"], "ok")
        for lg, health in (
            ({"verify_ok": False}, None),
            ({"verified_actors": 0}, None),
            ({"achieved_rps": 0.0}, None),
            (None, {**HEALTHY, "oom_kills": 1}),
            (None, {**HEALTHY, "restart_count_total": 1}),
            (None, {"oom_kills": -1, "restart_count_total": -1}),
        ):
            with self.subTest(lg=lg, health=health):
                res = self.run_one(lg, health)
                self.assertEqual(res["status"], "failed")
                self.assertTrue(res["failures"])
                self.assertIn("steady", res)
        self.assertEqual(self.run_one(steady={})["failures"], ["no steady-state store rates"])

    def test_incomplete_scrapes_are_not_sampled(self):
        pods = {"p0": sample(0, 0)["per_pod"]["p0"], "p1": sample(0, 0)["per_pod"]["p0"]}
        harness = mock.Mock()
        harness.clean_deploy.return_value = list(pods)
        harness.start_pod_pfs.return_value = ([], {"p0": 1, "p1": 2})
        partial = ({"p0": pods["p0"]}, ["p1:timed out"])
        sampled = threading.Event()

        def scrape(_ports):
            if harness.scrape_pods.call_count == 1:
                return pods, []
            sampled.set()
            return partial

        harness.scrape_pods.side_effect = scrape
        harness.run_loadgen.side_effect = lambda *_: sampled.wait(5) and LG
        harness.pod_health.return_value = HEALTHY
        with mock.patch.object(matrix, "compute_steady_summary", return_value={}) as summary, \
                contextlib.redirect_stdout(io.StringIO()):
            res = matrix.run_one(harness, TOPO, WL, False)
        self.assertEqual([len(s["per_pod"]) for s in summary.call_args.args[0]], [2])
        self.assertGreaterEqual(len(res["scrape_errors"]), 2)

    def test_cost_uses_steady_rates(self):
        res = self.run_one()
        self.assertEqual(res["puts_per_op"], 2.0)
        self.assertEqual(res["projected_cost"], matrix.proj_costs(2.0, 0.5))
        # 5000 PUTs over the whole run, for 1000 measured requests.
        self.assertEqual(res["whole_wall_projected_cost"], matrix.proj_costs(5.0, 0.0))

    def test_main_exit_code_and_resume(self):
        topo, wl = matrix.TOPOLOGIES[0]["name"], matrix.WORKLOADS[0]["name"]
        failed = {"status": "failed", "failures": ["oom_kills=1"]}
        old, ok = {"status": "ok"}, {"status": "ok", "failures": []}
        with tempfile.TemporaryDirectory() as td:
            env, out = os.path.join(td, "env.json"), os.path.join(td, "out.json")
            with open(env, "w", encoding="utf-8") as f:
                json.dump({"cluster_name": "c"}, f)
            argv = ["--cluster-env", env, "--out", out, "--topologies", topo, "--workloads", wl, "--resume"]
            # Each run resumes the file the previous one left.
            for result, want, calls in (
                (failed, 1, 1), (RuntimeError("boom"), 1, 1), (old, 0, 1), (ok, 0, 1), (failed, 0, 0),
            ):
                with mock.patch.object(matrix, "Harness") as harness, \
                        mock.patch.object(matrix, "run_one", side_effect=[result]) as run, \
                        contextlib.redirect_stdout(io.StringIO()):
                    harness.return_value.pod_health.return_value = HEALTHY
                    self.assertEqual(matrix.main(argv), want)
                self.assertEqual(run.call_count, calls)

    def test_steady_window_ignores_slow_verification(self):
        # 2s warmup, 10s at 100 PUT/s, then 8s of quiet verification.
        samples = [sample(t, 100 * min(max(t - 2, 0), 10)) for t in range(21)]
        steady = matrix.compute_steady_summary(samples, 20.0, 10.0, TOPO, 2.0, 10.0)
        self.assertEqual((steady["window_start_s"], steady["window_end_s"]), (3, 11))
        self.assertEqual(steady["puts_per_s"], 100.0)
        # Too few samples inside the known window: report nothing, not other phases.
        self.assertEqual(matrix.compute_steady_summary(samples[:4], 20.0, 10.0, TOPO, 2.0, 10.0), {})

    def test_topologies_and_workloads_unique(self):
        topo_names = [t["name"] for t in matrix.TOPOLOGIES]
        wl_names = [w["name"] for w in matrix.WORKLOADS]
        self.assertEqual(len(topo_names), len(set(topo_names)))
        self.assertEqual(len(wl_names), len(set(wl_names)))
        self.assertTrue(matrix.PPROF_TOPOLOGIES.issubset(set(topo_names)))
        self.assertTrue(matrix.PPROF_WORKLOADS.issubset(set(wl_names)))

    def test_render_deployment_guaranteed_qos_and_overrides(self):
        topo = next(t for t in matrix.TOPOLOGIES if t["name"] == "3x_med_tuned")
        yaml = matrix.render_deployment(topo, "3x-med-tuned-w3", "godo:test")
        self.assertIn("replicas: 3", yaml)
        self.assertIn('requests: {cpu: "2", memory: "4Gi", ephemeral-storage: 10Gi}', yaml)
        self.assertIn('limits: {cpu: "2", memory: "4Gi", ephemeral-storage: 11Gi}', yaml)
        self.assertIn('{name: MAX_CONCURRENT_UPLOADS, value: "256"}', yaml)
        self.assertIn('{name: BUCKET_URL, value: "r2://proof-bucket/3x-med-tuned-w3"}', yaml)

    def test_parse_aggregate_and_steady_summary(self):
        p0_t0 = matrix.parse_pod_metrics(
            "\n".join([
                "process_cpu_seconds_total 10.0",
                "process_resident_memory_bytes 104857600",
                "go_goroutines 500",
                "process_open_fds 1200",
                'godo_store_requests_total{operation="put_match",purpose="publish"} 100',
                'godo_store_requests_total{operation="get",purpose="route"} 20',
                'godo_pressure_score{dimension="disk"} 0.2',
                "godo_eviction_band 0",
                'godo_actor_demotions_total{tier="hot_to_warm"} 1',
            ])
        )
        p0_t1 = matrix.parse_pod_metrics(
            "\n".join([
                "process_cpu_seconds_total 14.0",
                "process_resident_memory_bytes 209715200",
                "go_goroutines 800",
                "process_open_fds 2400",
                'godo_store_requests_total{operation="put_match",purpose="publish"} 500',
                'godo_store_requests_total{operation="get",purpose="route"} 60',
                'godo_pressure_score{dimension="disk"} 0.8',
                "godo_eviction_band 2",
                'godo_actor_demotions_total{tier="hot_to_warm"} 11',
            ])
        )
        samples = [
            {"t": 0.0, "per_pod": {"p0": p0_t0}, "agg": matrix.aggregate_pods({"p0": p0_t0})},
            {"t": 5.0, "per_pod": {"p0": p0_t0}, "agg": matrix.aggregate_pods({"p0": p0_t0})},
            {"t": 10.0, "per_pod": {"p0": p0_t1}, "agg": matrix.aggregate_pods({"p0": p0_t1})},
            {"t": 12.0, "per_pod": {"p0": p0_t1}, "agg": matrix.aggregate_pods({"p0": p0_t1})},
        ]
        topo = {"replicas": 1, "cpu_cores": 1.0}
        steady = matrix.compute_steady_summary(samples, total_wall_s=12.0, duration_s=10.0, topo=topo)
        self.assertEqual(steady["cpu_cores"], 0.8)
        self.assertEqual(steady["cpu_pct_of_cluster"], 80.0)
        self.assertEqual(steady["puts_per_s"], 80.0)
        self.assertEqual(steady["gets_per_s"], 8.0)
        self.assertEqual(steady["peak_rss_pod_mib"], 200.0)
        self.assertEqual(steady["peak_eviction_band"], 2)
        self.assertEqual(steady["peak_pressure"]["disk"], 0.8)


if __name__ == "__main__":
    unittest.main()
