"""Negative controls for the first-attempt and off-cluster history checks."""
import contextlib
import http.client
import os
from pathlib import Path
import sqlite3
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
with (patch.object(sys, "argv", ["rolling", "service", "control", "ledger"]),
      patch.dict(os.environ, KIND_MODE="rolling")):
    import rolling


class RollingTest(unittest.TestCase):
    def test_failure_is_never_retried(self):
        for fault in [429, 503, 504, TimeoutError(), http.client.RemoteDisconnected()]:
            with self.subTest(fault=fault), patch("http.client.HTTPConnection") as connect:
                socket = connect.return_value
                if isinstance(fault, int):
                    socket.getresponse.return_value.status = fault
                else:
                    socket.getresponse.side_effect = fault
                with self.assertRaises(AssertionError):
                    rolling.once("counter", "once")
                connect.assert_called_once()
                socket.request.assert_called_once()

    def test_late_success_fails(self):
        with (patch.object(rolling.m, "attempt", return_value=1),
              patch("time.monotonic", side_effect=[1, 11.01]), self.assertRaises(AssertionError)):
            rolling.once("counter")

    def test_stalled_traffic_or_stale_read_fails(self):
        samples = [(i*.4, i*.4+.01, 2+i//2, None if i % 2 else str(i)) for i in range(160)]
        rolling.check_traffic(samples, 1, 0, 64)
        for bad in (samples[4:], samples[:-4], samples[:80]+samples[84:]):
            with self.assertRaisesRegex(AssertionError, "traffic gap"):
                rolling.check_traffic(bad, 1, 0, 64)
        samples[-1] = (63.6, 63.61, 80, None)
        with self.assertRaises(AssertionError):
            rolling.check_traffic(samples, 1, 0, 64)

    def test_correct_counter_does_not_hide_wrong_receipts(self):
        with contextlib.closing(sqlite3.connect(":memory:")) as db:
            db.executescript("""
                create table counter(n);
                insert into counter values (1);
                create table _do_requests(key, fingerprint, result);
            """)
            expected = [rolling.receipt("a", "one", 1)]
            for row in [rolling.receipt("a", "other", 1), rolling.receipt("b", "one", 1),
                        rolling.receipt("a", "one", 2)]:
                db.execute("delete from _do_requests")
                db.execute("insert into _do_requests values (?,?,?)", row)
                with self.assertRaisesRegex(AssertionError, "receipts"):
                    rolling.check_export(db, expected)


if __name__ == "__main__":
    unittest.main()
