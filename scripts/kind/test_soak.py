"""Soak failure regressions. No Kubernetes access required."""
import contextlib
import os
from pathlib import Path
import sys
import time
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
with (patch.object(sys, "argv", ["multi", "service", "control", "ledger"]),
      patch.dict(os.environ, KIND_MODE="fleet", SOAK_SECONDS="300")):
    import fleet
    import multi


class StreamTest(unittest.TestCase):
    def test_stalled_receiver_reaped_before_forward_closes(self):
        for prefix in ("", "{"):
            with self.subTest(prefix=prefix):
                self.check_timeout(prefix)

    def check_timeout(self, prefix):
        # A real child that ignores EOF while waiting on a simulated network read.
        code = """import sys, time
sys.stdin.readline()
sys.stdin.readline()
print('{"type":"subscribed"}', flush=True)
sys.stdin.readline()
print(%r, end="", flush=True)
time.sleep(3)
""" % prefix
        reaped = []

        @contextlib.contextmanager
        def forward(*args):
            try:
                yield code
            finally:
                reaped.append(stream.proc.returncode)

        with patch.object(multi, "forward", forward), patch.object(multi, "probe", sys.executable):
            with self.assertRaisesRegex(AssertionError, "stream timed out"), contextlib.ExitStack() as stack:
                stream = multi.Stream(stack, {"name": "fake"}, "-c", 0, 0)
                start = time.monotonic()
                stream.recv(.05)
        self.assertLess(time.monotonic()-start, 1)
        self.assertIsNotNone(reaped[0])


class FaultTest(unittest.TestCase):
    def setUp(self):
        self.nodes = {"victim": {"name": "pod"}}
        with patch.object(fleet, "Monitor"):
            self.driver = fleet.Fleet(self.nodes, None)
        self.driver.pool = Mock()
        self.driver.jobs = []

    def test_released_or_replaced_sentinel_never_starts_recovery(self):
        for owner, epoch in ((multi.zero, 7), ("victim", 8)):
            with self.subTest(owner=owner, epoch=epoch), patch.object(fleet, "m") as client:
                self.driver.expected[fleet.sentinel] = 0
                client.direct.return_value = "1"
                client.manifest.side_effect = [dict(owner="victim", epoch=7), dict(owner=owner, epoch=epoch)]
                client.members.return_value = {"new": {}}
                with self.assertRaisesRegex(AssertionError, "sentinel moved"):
                    self.driver.fail(self.nodes, "victim", 0)
                client.kill.assert_called_once()
                self.driver.pool.submit.assert_not_called()

    def test_stale_recovery_cannot_pass_on_correct_counter_alone(self):
        self.driver.operation = Mock(return_value=10)
        for owner, epoch in ((multi.zero, 8), ("victim", 8), ("new", 7)):
            with self.subTest(owner=owner, epoch=epoch), patch.object(multi, "manifest", return_value=dict(owner=owner, epoch=epoch)):
                with self.assertRaisesRegex(AssertionError, "sentinel takeover"):
                    self.driver.recover(0, 0, "victim", 7)


if __name__ == "__main__":
    unittest.main()
