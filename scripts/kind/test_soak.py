"""Soak failure regressions. No Kubernetes access required."""
import contextlib
import io
import json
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
    def setUp(self):
        self.reader = multi.Stream.__new__(multi.Stream)
        self.reader.started = time.monotonic()
        self.reader.origin = "grpc worker-hostPort owner"
        self.reader.protocol = "grpc"
        self.reader._recv = Mock()

    def test_live_close_and_malformed_frames_fail_with_origin_and_position(self):
        for frame in ({"closed": "Unavailable"}, {}, {"closed": "1012", "type": "message.created"}):
            self.reader._recv.return_value = frame
            with (self.subTest(frame=frame), contextlib.redirect_stderr(io.StringIO()) as log,
                  self.assertRaises(AssertionError) as caught):
                self.reader.event(13722)
            self.assertEqual(caught.exception.args, (frame,))
            self.assertIn(self.reader.origin, log.getvalue())
            self.assertIn("message.created seq=13722", log.getvalue())

    def test_only_expected_disconnects_pass(self):
        for protocol, graceful, code in (("grpc", False, "Unavailable"), ("ws", False, "1006"),
                                         ("ws", True, "1012")):
            self.reader.protocol = protocol
            self.reader._recv.return_value = {"closed": code}
            self.reader.disconnected(graceful)
            for bad in ({"type": "message.created"}, {"closed": "1006" if graceful else "Canceled"}):
                self.reader._recv.return_value = bad
                with self.assertRaises(AssertionError):
                    self.reader.disconnected(graceful)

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

        with (patch.object(multi, "fleet_mode", False), patch.object(multi, "forward", forward),
              patch.object(multi, "probe", sys.executable)):
            with self.assertRaisesRegex(AssertionError, "stream timed out"), contextlib.ExitStack() as stack:
                stream = multi.Stream(stack, {"name": "fake"}, "-c", 0, 0)
                start = time.monotonic()
                stream.recv(.05)
        self.assertLess(time.monotonic()-start, 1)
        self.assertIsNotNone(reaped[0])


class MembersTest(unittest.TestCase):
    def test_retries_when_log_and_heartbeat_snapshots_race(self):
        node = "a"*32
        pod = {
            "metadata": {"name": "pod"},
            "spec": {"nodeName": "worker"},
            "status": {"podIP": "10.0.0.1", "containerStatuses": [
                {"ready": True, "containerID": "containerd://cid"}]},
        }
        pods = [json.dumps({"items": [pod]})]*2
        logs = f"peer {node} 10.0.0.1:7000 schema=1\n"
        beats = [{"nodes": {}}, {"nodes": {node: {"address": "10.0.0.1:7000", "max_schema_version": 1}}}]
        with (patch.object(multi, "k", side_effect=[pods[0], logs, pods[1], logs]) as k,
              patch.object(multi, "state", side_effect=beats), patch.object(multi.time, "sleep"),
              patch("builtins.print")):
            result = multi.members(count=1)
        self.assertEqual(result, {node: {
            "name": "pod", "worker": "worker", "schema": 1, "cid": "cid"}})
        self.assertEqual(k.call_count, 4)

    def test_waits_for_the_status_of_a_restarted_container(self):
        node = "b"*32
        def pods(cid):
            return json.dumps({"items": [{
                "metadata": {"name": "pod"}, "spec": {"nodeName": "worker"},
                "status": {"podIP": "10.0.0.1", "containerStatuses": [
                    {"ready": True, "containerID": "containerd://"+cid}]}}]})
        listed = [pods("old"), pods("new")]
        def k(*args):
            return listed.pop(0) if args[0] == "get" else f"peer {node} 10.0.0.1:7000 schema=1\n"
        beats = {"nodes": {node: {"address": "10.0.0.1:7000", "max_schema_version": 1}}}
        with (patch.object(multi, "killed", set()), patch.object(multi, "run"), patch.object(multi, "k", k),
              patch.object(multi, "state", return_value=beats), patch.object(multi.time, "sleep"),
              patch("builtins.print")):
            multi.kill({"worker": "worker", "cid": "old"})
            self.assertEqual(multi.members(count=1)[node]["cid"], "new")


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
