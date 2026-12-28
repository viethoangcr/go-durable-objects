"""External client and fault injector for the disposable single-replica cluster."""
import collections
import concurrent.futures
import http.client
import json
import os
from pathlib import Path
import random
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import common

address, node, ledger = sys.argv[1:]
operations = 10_000
clients = 32
local = threading.local()
lock = threading.Lock()
retries = collections.Counter()
disconnects = {}

run = common.run
k = common.kubectl


def pod(label="godo"):
    items = json.loads(k("get", "pods", "-l", "app=" + label, "-o", "json"))["items"]
    for item in items:
        if not item["metadata"].get("deletionTimestamp"):
            return item
    return {}


def ready(old_uid, prior, replacement):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        p = pod()
        if p and (p["metadata"]["uid"] != old_uid) == replacement:
            for s in p["status"].get("containerStatuses", []):
                if s["ready"] and s["containerID"] != prior["containerID"]:
                    if not replacement:
                        assert s["restartCount"] == prior["restartCount"] + 1, s
                        terminated = s["lastState"]["terminated"]
                        assert terminated["containerID"] == prior["containerID"], terminated
                        assert terminated["exitCode"] == 137, terminated
                        print("target exit 137, restarts", prior["restartCount"], "->", s["restartCount"],
                              prior["containerID"], "->", s["containerID"])
                    return p["metadata"]["name"]
        time.sleep(0.5)
    raise TimeoutError("expected a ready replacement" if replacement else "expected restart")


def invoke(actor, key=None):
    method = "increment" if key else "get"
    path = f"/v1/actors/counter/{actor}/{method}"
    headers = {"Idempotency-Key": key} if key else {}
    deadline = time.monotonic() + 120
    delay = 0.03
    first = True
    while time.monotonic() < deadline:
        if not hasattr(local, "conn"):
            local.conn = http.client.HTTPConnection(address, timeout=8)
        sent = None
        try:
            local.conn.request("POST", path, headers=headers)
            sent = time.monotonic()
            response = local.conn.getresponse()
            body = response.read()
            code = response.status
            if code == 200:
                return int(body)
            if code not in (429, 503, 504):
                raise RuntimeError((path, code, body))
        except (ConnectionResetError, ConnectionAbortedError, http.client.IncompleteRead):
            # Only a completed send awaiting its response can prove the
            # affected attempt disconnected. A failed reconnect cannot.
            ended = time.monotonic()
            if first and sent is not None and actor == "hot" and key:
                with lock:
                    disconnects[key] = (sent, ended)
            local.conn.close()
            code = "disconnect"
        except TimeoutError:
            local.conn.close()
            code = "timeout"
        except (OSError, http.client.HTTPException):
            local.conn.close()
            code = "transport"
        with lock:
            retries[code] += 1
        first = False
        time.sleep(random.uniform(delay / 2, delay))
        delay = min(0.5, 2 * delay)
    raise TimeoutError((actor, key, retries))


def barrier(action):
    return json.loads(k("exec", "miniflare", "--", "node", "-e",
                        f"fetch('http://127.0.0.1:8888/{action}').then(r=>r.text()).then(console.log)"))


def fault(replace):
    p = pod()
    name, uid = p["metadata"]["name"], p["metadata"]["uid"]
    prior = p["status"]["containerStatuses"][0]
    assert prior["ready"]
    if prior["restartCount"] and not replace:
        print("pre-fault termination:", prior["lastState"])
        print(k("logs", name, "--previous", "--tail=30"))
    cache = "/data/godo-cache"
    if not replace:
        k("exec", name, "--", "sh", "-ec",
          f"test -s {cache}/actor-*/db.sqlite; touch {cache}/stale /data/volume")
    else:
        k("exec", name, "--", "test", "-e", "/data/volume")

    held = barrier("arm")
    assert held and held["pending"], "no successful mutation CAS outstanding; refusing fault"
    # With OPEN_FRESH=0, TXID 1 is the empty _do_requests baseline so counter = TXID - 1.
    # With OPEN_FRESH=1 (default), TXID 1 is the first increment so counter = TXID.
    open_fresh = os.environ.get("OPEN_FRESH", "1") != "0"
    last = int(held["txid"], 16) - (0 if open_fresh else 1)
    print("holding successful manifest response", held, "counter", last)
    start = time.monotonic()
    if not replace:
        cid = prior["containerID"].split("://")[1]
        run("docker", "exec", node, "ctr", "-n", "k8s.io", "tasks", "kill",
            "--signal", "SIGKILL", cid)
    else:
        k("delete", "pod", name, "--force", "--grace-period=0", "--wait=false")
    # A force delete can start a ready replacement while the old container
    # is still terminating. Observe the original connection independently.
    while True:
        lost = barrier("status")
        assert lost and lost["operation"] == held["operation"], (held, lost)
        if not lost["pending"]:
            break
        if time.monotonic() >= start + 8:
            raise TimeoutError(("held CAS still connected", name, prior["containerID"], lost))
        time.sleep(.1)
    assert lost["disconnectMs"] < 8000, lost  # before the 10s S3 timeout
    new = ready(uid, prior, replace)
    check = "! -e" if replace else "-e"
    k("exec", new, "--", "sh", "-ec",
      f"test {check} /data/volume; test ! -e {cache}/stale")
    print("forced replacement, fresh volume" if replace else "SIGKILL, same volume, cache reset",
          name, "->", new, "CAS disconnect ms", lost["disconnectMs"])
    return last, start


def writes():
    # Only the external client records success. No server-side sequence,
    # request table or log is used to construct the expected result.
    assert barrier("arm") is None, "idle fixture falsely reported a pending publication"
    print("negative control: no barrier hit with writers stopped")
    interrupted = []
    with open(ledger, "x", buffering=1) as log:
        def write(i):
            key = f"op-{i}"
            value = invoke("hot", key)
            with lock:
                print(key, value, sep="\t", file=log)

        with concurrent.futures.ThreadPoolExecutor(clients) as pool:
            work = [pool.submit(write, i) for i in range(operations)]
            for count, done in enumerate(concurrent.futures.as_completed(work), 1):
                done.result()
                if count in (2000, 6000):
                    print("arming after", count, "acknowledgments")
                    interrupted.append(fault(count == 6000))
    print(operations, "writes acknowledged;", dict(retries))
    with open(ledger) as log:
        keys = {int(n): key for key, n in (line.split() for line in log)}
    for n, start in interrupted:
        key = keys[n]
        sent, ended = disconnects.get(key, (0, 0))
        assert 0 < sent <= start <= ended < start + 8, (key, n, sent, start, ended, retries)
        print("ambiguous mutation retried and acknowledged:", key, n, "disconnect ms", round((ended-start)*1000, 1))


def usage():
    name = pod()["metadata"]["name"]
    raw = k("exec", name, "--", "sh", "-ec",
            'cd /data/godo-cache; find . -name db.sqlite | wc -l; du -sb . | cut -f1')
    return tuple(map(int, raw.split()))


def churn():
    before = retries[429]
    barrier = threading.Barrier(clients)

    def cold(i):
        if i < clients:
            barrier.wait(timeout=10)
        assert invoke(f"cold-{i}", "once") == 1

    with concurrent.futures.ThreadPoolExecutor(clients) as pool:
        list(pool.map(cold, range(96)))
    assert retries[429] > before, "no cache backpressure"
    peak = usage()
    assert 0 < peak[0] < 97, peak
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        after = usage()
        if not after[0]:
            break
        time.sleep(1)
    assert after[0] == 0 and after[1] < peak[1], after
    print("96 cold actors; 429s:", retries[429] - before,
          "cache (databases, bytes):", peak, "->", after)
    for i in (0, 48, 95):
        assert invoke(f"cold-{i}") == 1


def verify():
    with open(ledger) as log:
        expected = {key: int(n) for key, n in (line.split() for line in log)}
    assert len(expected) == operations
    assert set(expected.values()) == set(range(1, operations + 1))
    # Cold read BEFORE retrying any acknowledged mutation: retries must not
    # repair a missing suffix. Check every persisted key/result and read again.
    assert invoke("hot") == operations

    def replay(key):
        got = invoke("hot", key)
        assert got == expected[key], (key, got, expected[key])

    with concurrent.futures.ThreadPoolExecutor(clients) as pool:
        list(pool.map(replay, expected))
    assert invoke("hot") == operations
    print("verified", operations, "unique acknowledgments and exact replays; counter =", operations)


storage = pod("miniflare")["status"]["containerStatuses"][0]["containerID"]
writes()
churn()
verify()
assert pod("miniflare")["status"]["containerStatuses"][0]["containerID"] == storage
