"""External client and fault injector for the disposable single-replica cluster."""
import collections
import concurrent.futures
import http.client
import json
import random
import subprocess
import sys
import threading
import time

address, node, ledger = sys.argv[1:]
operations = 10_000
clients = 32
local = threading.local()
lock = threading.Lock()
retries = collections.Counter()


def run(*args):
    return subprocess.check_output(args, text=True, timeout=30).strip()


def k(*args):
    return run("kubectl", *args)


def pod(label="godo"):
    items = json.loads(k("get", "pods", "-l", "app=" + label, "-o", "json"))["items"]
    for item in items:
        if not item["metadata"].get("deletionTimestamp"):
            return item
    return {}


def ready(old_uid, replacement):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        p = pod()
        if p and (p["metadata"]["uid"] != old_uid) == replacement:
            for s in p["status"].get("containerStatuses", []):
                if s["ready"] and s["restartCount"] == int(not replacement):
                    if not replacement:
                        assert s["lastState"]["terminated"]["exitCode"] == 137
                    return p["metadata"]["name"]
        time.sleep(0.5)
    raise TimeoutError("expected a ready replacement" if replacement else "expected restart")


def invoke(actor, key=None):
    method = "increment" if key else "get"
    path = f"/v1/actors/counter/{actor}/{method}"
    headers = {"Idempotency-Key": key} if key else {}
    deadline = time.monotonic() + 120
    delay = 0.03
    while time.monotonic() < deadline:
        if not hasattr(local, "conn"):
            local.conn = http.client.HTTPConnection(address, timeout=8)
        try:
            local.conn.request("POST", path, headers=headers)
            response = local.conn.getresponse()
            body = response.read()
            code = response.status
            if code == 200:
                return int(body)
            if code not in (429, 503, 504):
                raise RuntimeError((path, code, body))
        except (OSError, http.client.HTTPException):
            local.conn.close()
            code = "disconnect"
        with lock:
            retries[code] += 1
        time.sleep(random.uniform(delay / 2, delay))
        delay = min(0.5, 2 * delay)
    raise TimeoutError((actor, key, retries))


def fault(replace):
    p = pod()
    name, uid = p["metadata"]["name"], p["metadata"]["uid"]
    cache = "/data/godo-cache"
    if not replace:
        k("exec", name, "--", "sh", "-ec",
          f"test -s {cache}/actor-*/db.sqlite; touch {cache}/stale /data/volume")
        cid = p["status"]["containerStatuses"][0]["containerID"].split("://")[1]
        run("docker", "exec", node, "ctr", "-n", "k8s.io", "tasks", "kill",
            "--signal", "SIGKILL", cid)
    else:
        k("exec", name, "--", "test", "-e", "/data/volume")
        k("delete", "pod", name, "--force", "--grace-period=0", "--wait=false")
    new = ready(uid, replace)
    check = "! -e" if replace else "-e"
    k("exec", new, "--", "sh", "-ec",
      f"test {check} /data/volume; test ! -e {cache}/stale")
    print("forced replacement, fresh volume" if replace else "SIGKILL, same volume, cache reset",
          name, "->", new)


def writes():
    # Only the external client records success. No server-side sequence,
    # request table or log is used to construct the expected result.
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
                    assert sum(f.running() for f in work) > 0
                    before = sum(retries.values())
                    print("injecting fault after", count, "acknowledgments")
                    fault(count == 6000)
                    assert sum(retries.values()) > before, "fault missed active writers"
    print(operations, "writes acknowledged;", dict(retries))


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
