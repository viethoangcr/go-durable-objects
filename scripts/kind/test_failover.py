"""Unit tests for the high-concurrency failover harness helpers."""
import json
import pathlib
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import failover


class FailoverTest(unittest.TestCase):
    def test_summarize_records_percentiles_and_windows(self):
        recs = [
            {"t": -0.5, "ok": True, "code": "200", "lat_ms": 30.0},
            {"t": 0.1, "ok": False, "code": "503", "lat_ms": 5000.0},
            {"t": 0.5, "ok": True, "code": "200", "lat_ms": 40.0},
            {"t": 1.0, "ok": True, "code": "200", "lat_ms": 250.0},
            {"t": 2.0, "ok": True, "code": "200", "lat_ms": 6300.0},
            {"t": 3.0, "ok": False, "code": "ERR:ConnectionResetError", "lat_ms": 1.2},
        ]
        s = failover.summarize_records(recs)
        self.assertEqual(s["total"], 6)
        self.assertEqual(s["ok"], 4)
        self.assertEqual(s["err"], 2)
        self.assertAlmostEqual(s["error_rate_pct"], 33.33)
        self.assertEqual(s["codes"], {"200": 4, "503": 1, "ERR:ConnectionResetError": 1})
        self.assertEqual(s["slow_ok_ge_200ms"], 2)
        self.assertEqual(s["slow_ok_ge_1000ms"], 1)
        self.assertEqual(s["slow_ok_window_t"], [1.0, 2.0])
        self.assertEqual(s["err_window_t"], [0.1, 3.0])

    def test_per_reader_monotonicity_allows_cross_worker_interleaving(self):
        by_worker = {
            "r0": [{"t": 0.1, "val": 10}, {"t": 0.2, "val": 12}, {"t": 0.3, "val": None}, {"t": 0.4, "val": 15}],
            "r1": [{"t": 0.15, "val": 9}, {"t": 0.25, "val": 11}, {"t": 0.35, "val": 16}],
        }
        self.assertEqual(failover.check_per_reader_monotonicity(by_worker), [])

    def test_per_reader_monotonicity_detects_regression(self):
        by_worker = {
            "r0": [{"t": 0.1, "val": 10}, {"t": 0.2, "val": 9}],
        }
        v = failover.check_per_reader_monotonicity(by_worker)
        self.assertEqual(len(v), 1)
        self.assertEqual(v[0], {"worker": "r0", "t": 0.2, "got": 9, "prev": 10})

    def test_exact_once_check(self):
        ok = failover.check_exact_once(3, {"a": 1, "b": 2, "c": 3})
        self.assertTrue(ok["exact_once_match"])
        dup = failover.check_exact_once(4, {"a": 1, "b": 2, "c": 4})
        self.assertFalse(dup["exact_once_match"])
        lost = failover.check_exact_once(2, {"a": 1, "b": 2, "c": 2})
        self.assertFalse(lost["exact_once_match"])

    def test_every_attempt_reaches_the_checker(self):
        with patch("http.client.HTTPConnection") as connect, patch("subprocess.run") as run:
            response = connect.return_value.getresponse
            response.return_value.status = 503
            response.return_value.read.return_value = b"unavailable"
            failover.raw_post("service", "/increment", key="k")
            response.side_effect = TimeoutError()
            failover.raw_post("service", "/increment", key="k")
            response.side_effect = None
            response.return_value.status = 200
            response.return_value.read.return_value = b"7"
            failover.raw_post("service", "/get")
            with self.assertRaises(ZeroDivisionError), failover.history.checked("checker"):
                1 / 0
        lines = [json.loads(line) for line in run.call_args.kwargs["input"].splitlines()]
        self.assertEqual([(a["key"], a["status"], a["value"]) for a in lines],
                         [("k", 503, 0), ("k", 0, 0), ("", 200, 7)])
        times = [t for a in lines for t in (a["call"], a["return"])]
        self.assertEqual(times, sorted(times))

    def test_parse_prometheus_metrics(self):
        sample = """
# HELP godo_operation_seconds Operation latency
godo_operation_seconds_count{operation="invoke",outcome="ok"} 120
godo_operation_seconds_count{operation="forward",outcome="ok"} 80
godo_operation_seconds_count{operation="forward",outcome="error"} 3
godo_operation_seconds_count{operation="publish",outcome="ok"} 50
godo_store_requests_total{operation="get",outcome="ok",provider="r2",purpose="manifest"} 15
godo_store_requests_total{operation="put",outcome="ok",provider="r2",purpose="manifest"} 40
"""
        parsed = failover.parse_prometheus_metrics(sample)
        self.assertEqual(parsed["ops"], {"invoke:ok": 120, "forward:ok": 80, "forward:error": 3})
        self.assertEqual(parsed["store"], {"get:ok": 15, "put:ok": 40})


if __name__ == "__main__":
    unittest.main()
