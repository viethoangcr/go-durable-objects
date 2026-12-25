"""Reusable cluster client, stream probe, ledger verification, and pod resource helpers."""
import base64
import collections
import contextlib
import http.client
import json
import os
import pathlib
import re
import select
import subprocess
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import common


def fixture_request(addr, action):
    return common.http_json(addr, "/" + action, timeout=6)


def worker_address(pod, port, run_fn=common.run):
    address = run_fn("docker", "port", pod["worker"], f"{port}/tcp")
    assert re.fullmatch(r"127\.0\.0\.1:\d+", address), address
    return address


def kill_pod(pod, run_fn=common.run):
    run_fn("docker", "exec", pod["worker"], "ctr", "-n", "k8s.io", "tasks", "kill",
           "--signal", "SIGKILL", pod["cid"])


def attempt_counter(address, actor, key=None, timeout=8, on_failure=None, history=None):
    conn = http.client.HTTPConnection(address, timeout=timeout)
    headers = {"Idempotency-Key": key} if key else {}
    method = "increment" if key else "get"
    returned = history.call(actor, key) if history is not None else lambda *_: None
    try:
        conn.request("POST", f"/v1/actors/counter/{actor}/{method}", headers=headers)
        response = conn.getresponse()
        body = response.read()
        if response.status == 200:
            value = int(body)
            returned(200, value)
            return value
        returned(response.status)
        assert response.status in (429, 503, 504), (actor, key, response.status, body)
        code = response.status
    except (OSError, http.client.HTTPException):
        code = "disconnect"
        returned(0)
    finally:
        conn.close()
    if on_failure is not None:
        on_failure(code)


def verify_ledger(ledger_path, service, invoke_fn, errors):
    expected = collections.defaultdict(dict)
    for line in pathlib.Path(ledger_path).read_text().splitlines():
        actor, key, value = line.split()
        assert key not in expected[actor]
        expected[actor][key] = int(value)
    for actor, writes in expected.items():
        assert sorted(writes.values()) == list(range(1, len(writes) + 1))
        assert invoke_fn(service, actor) == len(writes)
        for key, value in writes.items():
            assert invoke_fn(service, actor, key, False) == value
        assert invoke_fn(service, actor) == len(writes)
    print("verified", sum(map(len, expected.values())), "unique acks and exact replays",
          {a: len(w) for a, w in expected.items()}, "attempt failures", dict(errors))


def pod_usage(pod, k_fn=common.kubectl):
    # Account for unlinked LTX images and staging files as well as /data.
    sample = r"""
    awk '/VmRSS/ {print $2}' /proc/1/status
    ls /proc/1/fd | wc -l
    # Eviction can remove an entire directory while find descends into it.
    # Discard incomplete output and retry the scan once under pipefail.
    scan() {
        find /data -ignore_readdir_race -printf '%b %f\n' |
            awk '{blocks += $1; dbs += ($2 == "db.sqlite")} END {printf "%.0f %d\n", blocks, dbs}'
    }
    disk=$(scan) || disk=$(scan)
    echo "$disk"
    for f in /proc/1/fd/*; do
        case $(readlink "$f") in
            /data/*" (deleted)") stat -Lc %b "$f" || true ;;
        esac
    done
    """
    raw = k_fn("exec", pod["name"], "-c", "godo", "--", "bash", "-eo", "pipefail", "-c", sample)
    rss, fds, linked, dbs, *blocks = map(int, raw.split())
    disk = (linked + sum(blocks) + 1) // 2
    assert 0 < rss < 1536 * 1024 and 0 < fds < 4096 and 0 <= disk < 9 * 1024 * 1024, (pod, rss, fds, disk)
    return rss, fds, disk, dbs


def cluster_resources(nodes, usage_fn=pod_usage):
    results = [usage_fn(pod)[:3] for pod in nodes.values()]
    peak = tuple(map(max, zip(*results)))
    assert peak[2] > 0, "no actor storage measured"
    return peak


class StreamClient:
    """Line-delimited JSON bridge to the Go stream probe for gRPC and WebSocket streams."""

    def __init__(self, stack, pod, protocol, after, head, *,
                 probe_bin, fleet_mode, forward_fn, worker_address_fn, messages, tags=()):
        self.protocol = protocol
        self._messages = messages
        port = 9090 if protocol == "grpc" else 8080
        if fleet_mode:
            address = worker_address_fn(pod, port)
            transport = "worker-hostPort"
        else:
            address = stack.enter_context(forward_fn(pod["name"], port))
            transport = "kubectl"
        self.started = time.monotonic()
        self.origin = f"{protocol} {transport} {address}->{pod}:{port} after={after} head={head}"
        if fleet_mode:
            print("opening stream", self.origin)
        self.proc = subprocess.Popen([probe_bin, protocol, address], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        stack.push(self._close)
        self.send("subscribe", namespace="chatroom", actor_id="room", after_seq=after, tags=tags)
        ready = self.recv(expect="subscribed")
        assert ready["type"] == "subscribed" and ready.get("head_seq", 0) == head, ready
        for n in range(after + 1, head + 1):
            self.event(n)

    def _close(self, exc_type, *_):
        # Popen.__exit__ waits indefinitely if the probe is blocked in a network
        # receive. Reap it before releasing its port-forward and unwinding soak.
        try:
            if exc_type is None:
                with contextlib.suppress(BrokenPipeError):
                    self.proc.stdin.close()
                try:
                    self.proc.wait(timeout=1)
                    return
                except subprocess.TimeoutExpired:
                    pass
            self.proc.kill()
            self.proc.wait(timeout=2)
        finally:
            self.proc.stdout.close()
            with contextlib.suppress(BrokenPipeError):
                self.proc.stdin.close()

    def send(self, kind, payload=b"", **fields):
        data = dict(type=kind, payload=base64.b64encode(payload).decode(), **fields)
        self.proc.stdin.write(json.dumps(data).encode() + b"\n")
        self.proc.stdin.flush()

    def recv(self, timeout=12, expect="frame"):
        try:
            f = self._recv(timeout)
            assert isinstance(f, dict), f
            if "closed" in f:
                assert expect == "disconnect" and set(f) == {"closed"}, f
            else:
                assert f.get("type"), f
            return f
        except Exception:
            print("stream receive failed", self.origin, f"age={time.monotonic()-self.started:.2f}s",
                  f"expected={expect}", file=sys.stderr)
            raise

    def _recv(self, timeout):
        self.proc.stdin.write(b"recv\n")
        self.proc.stdin.flush()
        deadline = time.monotonic() + timeout
        frame = bytearray()
        while not frame.endswith(b"\n"):
            left = deadline - time.monotonic()
            assert left > 0 and select.select([self.proc.stdout], [], [], left)[0], "stream timed out"
            chunk = os.read(self.proc.stdout.fileno(), 65536)
            assert chunk, "stream probe exited"
            frame.extend(chunk)
        return json.loads(frame)

    def event(self, n):
        f = self.recv(expect=f"message.created seq={n}")
        assert f["type"] == "message.created" and f.get("seq") == n, (self.origin, n, f)
        assert base64.b64decode(f.get("payload", ""), validate=True) == self._messages[n], (self.origin, n, f)

    def post(self, n, readers):
        self.send("invoke", self._messages[n], method="send_message", idempotency_key="post-" + str(n))
        for client in readers:
            client.event(n)
        result = self.recv()
        assert result["type"] == "result" and result["idempotency_key"] == "post-" + str(n), result
        assert base64.b64decode(result["payload"]) == str(n).encode()

    def disconnected(self, graceful=False):
        f = self.recv(45, expect="disconnect")
        if self.protocol == "grpc":
            assert f == {"closed": "Unavailable"}, (self.origin, f)
        else:
            assert f.get("closed") in (["1012"] if graceful else ["1012", "1006"]), (self.origin, f)
        return time.monotonic()
