"""Unit tests for scripts/bench/sizing/matrix.py."""

import unittest

from scripts.bench.sizing import matrix


class SizingMatrixTest(unittest.TestCase):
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
