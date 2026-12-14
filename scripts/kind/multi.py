"""Host-side clients, independent acknowledgment ledger and targeted faults."""
import collections
import concurrent.futures
import contextlib
import http.client
import json
import os
import pathlib
import re
import select
import socket
import ssl
import subprocess
import sys
import threading
import time

service, control, ledger = sys.argv[1:]
mixed = os.environ["KIND_MODE"] == "mixed"
probe = pathlib.Path(ledger).with_name("probe")
lock = threading.Lock()
errors = collections.Counter()
zero = "0" * 32


def run(*args, timeout=30, data=None):
    return subprocess.check_output(args, text=True, timeout=timeout, input=data).strip()


def k(*args, **kw):
    return run("kubectl", *args, **kw)


def wait(check, seconds=90):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(.4)
    raise TimeoutError((check, state(), errors))


@contextlib.contextmanager
def forward(pod, port):
    with subprocess.Popen(["kubectl", "port-forward", "--address=127.0.0.1", "pod/"+pod,
                           ":"+str(port)], stdout=subprocess.PIPE, text=True) as child:
        try:
            assert select.select([child.stdout], [], [], 12)[0], pod
            line = child.stdout.readline()
            match = re.search(r"127\.0\.0\.1:\d+", line)
            assert match, line
            threading.Thread(target=child.stdout.read, daemon=True).start()
            yield match.group()
        finally:
            child.kill()


def state(action="state"):
    conn = http.client.HTTPConnection(fixture, timeout=6)
    try:
        conn.request("GET", "/"+action)
        return json.loads(conn.getresponse().read())
    finally:
        conn.close()


def manifest(actor):
    return state()["actors"][actor]


def members(count=3, exclude=None):
    def ready():
        pods = json.loads(k("get", "pods", "-l", "app=godo", "-ojson"))["items"]
        beats = state()["nodes"]
        found = {}
        for pod in pods:
            status = pod["status"]
            if pod["metadata"].get("deletionTimestamp") or not status.get("containerStatuses", [{}])[0].get("ready"):
                continue
            name = pod["metadata"]["name"]
            log = k("logs", name, "-c", "godo")
            match = re.search(r"peer ([0-9a-f]{32}) ", log)
            if not match or match[1] == exclude:
                continue
            node = match[1]
            assert beats[node]["address"] == status["podIP"]+":7000"
            found[node] = dict(name=name, worker=pod["spec"]["nodeName"],
                               schema=beats[node]["max_schema_version"],
                               cid=status["containerStatuses"][0]["containerID"].split("//")[1])
        if len(found) == count:
            return found
    result = wait(ready)
    print("boot identities", result)
    return result


def attempt(address, actor, key=None, timeout=8):
    conn = http.client.HTTPConnection(address, timeout=timeout)
    headers = {"Idempotency-Key": key} if key else {}
    method = "increment" if key else "get"
    try:
        conn.request("POST", f"/v1/actors/counter/{actor}/{method}", headers=headers)
        response = conn.getresponse()
        body = response.read()
        if response.status == 200:
            return int(body)
        assert response.status in (429, 503, 504), (actor, key, response.status, body)
        code = response.status
    except (OSError, http.client.HTTPException):
        code = "disconnect"
    finally:
        conn.close()
    with lock:
        errors[code] += 1


def acknowledge(actor, key, value):
    with lock:
        print(actor, key, value, sep="\t", file=log)


def invoke(address, actor, key=None, record=True, seconds=80):
    deadline = time.monotonic()+seconds
    while (left := deadline-time.monotonic()) > 0:
        value = attempt(address, actor, key, min(left, 10))
        if value is not None:
            assert time.monotonic() <= deadline, (actor, key, "late")
            if record and key:
                acknowledge(actor, key, value)
            return value
        time.sleep(.2)
    raise TimeoutError((actor, key, errors, state()))


def direct(addr, node, actor, key, epoch=""):
    return run(probe, addr, node, str(epoch), actor, key)


def contention(nodes):
    ids = list(nodes)[:2]
    with contextlib.ExitStack() as stack:
        addrs = [stack.enter_context(forward(nodes[n]["name"], 7000)) for n in ids]
        # Trust the peer server but withhold the client certificate.
        ctx = ssl.create_default_context(cafile=str(probe.with_name("ca.crt")))
        ctx.set_alpn_protocols(["h2"])
        with socket.create_connection(addrs[0].split(":"), timeout=4) as sock:
            try:
                with ctx.wrap_socket(sock, server_hostname="godo-peers") as tls:
                    tls.sendall(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
                    assert not tls.recv(1), "peer accepted an unauthenticated client"
            except ssl.SSLError as err:
                assert "CERTIFICATE_REQUIRED" in str(err), err
        assert direct(addrs[0], ids[1], "never", "forbidden") == "FailedPrecondition WrongNode"
        assert direct(addrs[0], ids[0], "never", "forbidden", 7) == "FailedPrecondition ActorMoved"
        assert "never" not in state()["actors"]
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            results = list(pool.map(lambda i: direct(addrs[i], ids[i], "race", "first"), range(2)))
    assert set(state()["claims"]) == set(ids), state()
    assert sorted(results) == ["1", "FailedPrecondition ActorMoved"], results
    acknowledge("race", "first", 1)
    original = manifest("race")
    assert original["epoch"] == 1
    for n, pod in nodes.items():
        if n == original["owner"]:
            continue
        with forward(pod["name"], 8080) as addr:
            with concurrent.futures.ThreadPoolExecutor(6) as pool:
                list(pool.map(lambda i: invoke(addr, "race", f"{n}-{i}"), range(24)))
            assert invoke(addr, "race", "first", False) == 1
            now = manifest("race")
            assert (now["owner"], now["epoch"]) == (original["owner"], 1)
            print("24 via nonowner", n, "->", now["owner"])
    print("concurrent conditional claims", results)


def reject(nodes, actor, previous):
    before = manifest(actor)
    owner = before["owner"]
    assert before["epoch"] > previous["epoch"] and owner != previous["owner"]
    with forward(nodes[owner]["name"], 7000) as addr:
        for bad in ("", previous["owner"]):
            assert direct(addr, bad, actor, "forbidden") == "FailedPrecondition WrongNode"
        assert direct(addr, owner, actor, "forbidden", previous["epoch"]) == "FailedPrecondition ActorMoved"
    assert before == manifest(actor)
    print("stale identity and epoch rejected", previous["epoch"], "->", before["epoch"])


def loss(nodes, worker):
    actor = "worker" if worker else "crash"
    assert invoke(service, actor, "before") == 1
    before = manifest(actor)
    old = before["owner"]
    victim = nodes[old]
    proxy = next(p for p in nodes.values() if p["worker"] != victim["worker"])
    with forward(proxy["name"], 8080) as addr:
        assert invoke(addr, actor) == 1
        if worker:
            run("docker", "pause", victim["worker"])
        else:
            run("docker", "exec", victim["worker"], "ctr", "-n", "k8s.io", "tasks", "kill",
                "--signal", "SIGKILL", victim["cid"])
        try:
            start = time.monotonic()
            seq = state()["nodes"][old]["write_seq"]
            assert attempt(addr, actor, "after", 2) is None
            assert manifest(actor) == before
            assert invoke(addr, actor, "after") == 2
            elapsed = time.monotonic()-start
            after = manifest(actor)
            assert 15 <= elapsed < 85 and after["epoch"] == before["epoch"]+1
            assert state()["nodes"][old]["write_seq"] == seq
            if worker:
                assert run("docker", "inspect", "-f", "{{.State.Paused}}", victim["worker"]) == "true"
                assert nodes[after["owner"]]["worker"] != victim["worker"]
            print(actor, "unavailable then recovered on", after["owner"], "in", round(elapsed, 2), "s")
        finally:
            if worker:
                run("docker", "unpause", victim["worker"])
    current = members(exclude=old)
    new = next(n for n, p in current.items() if p["name"] == victim["name"])
    assert current[new]["cid"] != victim["cid"]
    if not worker:
        status = json.loads(k("get", "pod", victim["name"], "-ojson"))["status"]["containerStatuses"][0]
        assert status["lastState"]["terminated"]["exitCode"] == 137
    with forward(victim["name"], 7000) as addr:
        assert direct(addr, old, actor, "wrong-boot", before["epoch"]) == "FailedPrecondition WrongNode"
    with forward(victim["name"], 8080) as addr:
        assert invoke(addr, actor, "return") == 3
    assert manifest(actor)["owner"] == after["owner"]
    reject(current, actor, before)
    return current


def bucket():
    assert invoke(service, "bucket", "before") == 1
    before = manifest("bucket")
    for method, key in (("GET", None), ("PUT", "blocked")):
        start = state("block-" + method)
        try:
            assert attempt(service, "bucket", key, 12) is None
            end = state()
            count = end["rejected"][method] - start["rejected"][method]
            assert count > 0 and end["accepted"][method] == start["accepted"][method]
            if method == "PUT":
                assert end["accepted"]["GET"] > start["accepted"]["GET"]
            assert manifest("bucket") == before
            print("rejected signed bucket manifest", method, count)
        finally:
            state("up")
        assert invoke(service, "bucket") == 1
    assert invoke(service, "bucket", "blocked") == 2
    assert state()["accepted"]["PUT"] > end["accepted"]["PUT"]
    assert invoke(service, "bucket", "blocked", False) == 2
    print("bucket GET and PUT recovered, exact blocked-key replay")


def seed(nodes, node, actor):
    with forward(nodes[node]["name"], 7000) as addr:
        assert direct(addr, node, actor, "seed") == "1"
    acknowledge(actor, "seed", 1)
    assert manifest(actor)["owner"] == node


def drain(nodes):
    victim = next(n for n,p in nodes.items() if p["schema"] == 1)
    seed(nodes, victim, "handoff")
    before = manifest("handoff")
    name = nodes[victim]["name"]
    with forward(name, 7001) as addr:
        k("delete", "pod", name, "--wait=false")
        def unready():
            conn = http.client.HTTPConnection(addr, timeout=3)
            try:
                conn.request("GET", "/ready")
                return conn.getresponse().status == 503
            finally:
                conn.close()
        wait(unready, 10)
    # No client may activate the successor until warm handoff is proven.
    wait(lambda: state()["nodes"][victim]["stopped"], 45)
    after = manifest("handoff")
    assert state()["releases"]["handoff"] == before["epoch"]
    assert after["epoch"] == before["epoch"]+1 and after["owner"] not in (zero, victim)
    assert after["latest"] == before["latest"]
    current = members(exclude=victim)
    if mixed:
        assert current[after["owner"]]["schema"] == 2
    assert invoke(service, "handoff") == 1
    assert manifest("handoff")["latest"]["head"]["Schema"] == 1
    reject(current, "handoff", before)
    print("unready -> released -> warm successor", after["owner"], "read preserved schema 1")
    return current


def canary():
    spec = json.loads(k("get", "deployment/godo", "-ojson"))["spec"]
    spec["replicas"] = 1
    spec["selector"]["matchLabels"]["track"] = "canary"
    spec["template"]["metadata"]["labels"]["track"] = "canary"
    for env in spec["template"]["spec"]["containers"][0]["env"]:
        if env["name"] == "COUNTER_SCHEMA":
            env["value"] = "2"
    deployment = dict(apiVersion="apps/v1", kind="Deployment", metadata=dict(name="canary"), spec=spec)
    k("create", "-f", "-", data=json.dumps(deployment))
    k("rollout", "status", "deployment/canary", "--timeout=90s", timeout=95)


def rollout(nodes):
    old = next(n for n,p in nodes.items() if p["schema"] == 1)
    seed(nodes, old, "rolling")
    with forward(nodes[old]["name"], 8080) as addr:
        assert invoke(addr, "handoff", "migrate") == 2
    assert manifest("handoff")["latest"]["head"]["Schema"] == 2

    for version in (2, 1):
        stop = threading.Event()

        def load():
            count = 0
            while not stop.is_set():
                invoke(service, "rolling", f"{version}-{count}", seconds=30)
                count += 1
                stop.wait(.25)
            return count

        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            job = pool.submit(load)
            try:
                k("set", "env", "deployment/godo", f"COUNTER_SCHEMA={version}")
                k("rollout", "status", "deployment/godo", "--timeout=130s", timeout=135)
                previous = nodes
                nodes = members()
                assert sorted(p["schema"] for p in nodes.values()) == [version, version, 2]
                # Deployment availability precedes SIGTERM endpoint drain.
                # Keep writing until both replaced boots finish releasing.
                retired = previous.keys() - nodes.keys()
                assert len(retired) == 2
                wait(lambda: all(state()["nodes"][n]["stopped"] for n in retired), 70)
                invoke(service, "rolling", f"end-{version}")
                committed = manifest("rolling")
                assert committed["latest"]["head"]["Schema"] == 2, committed
                assert nodes[committed["owner"]]["schema"] == 2, committed
            finally:
                stop.set()
            count = job.result()
            assert count >= 5
            print("rolling stable deployment to", version, "with", count, "acknowledged background writes")
    old = next(n for n,p in nodes.items() if p["schema"] == 1)
    with forward(nodes[old]["name"], 8080) as addr:
        assert invoke(addr, "handoff", "rollback") == 3
    assert nodes[manifest("handoff")["owner"]]["schema"] == 2
    k("scale", "deployment/canary", "--replicas=0")
    wait(lambda: manifest("handoff")["owner"] == zero, 60)
    before = manifest("handoff")
    with forward(nodes[old]["name"], 7000) as addr:
        assert direct(addr, old, "handoff", "incompatible") == "FailedPrecondition ActorMoved"
    assert manifest("handoff") == before
    k("scale", "deployment/canary", "--replicas=1")
    nodes = members()
    assert invoke(service, "handoff") == 3
    assert nodes[manifest("handoff")["owner"]]["schema"] == 2
    print("rollback: v1 refused released v2; restored after v2 returned")


def verify():
    expected = collections.defaultdict(dict)
    for line in pathlib.Path(ledger).read_text().splitlines():
        actor, key, value = line.split()
        assert key not in expected[actor]
        expected[actor][key] = int(value)
    for actor, writes in expected.items():
        assert sorted(writes.values()) == list(range(1, len(writes)+1))
        assert invoke(service, actor) == len(writes)
        for key, value in writes.items():
            assert invoke(service, actor, key, False) == value
        assert invoke(service, actor) == len(writes)
    print("verified", sum(map(len, expected.values())), "unique acks and exact replays",
          {a:len(w) for a,w in expected.items()}, "attempt failures", dict(errors))


with forward("miniflare", 8888) as fixture, open(ledger, "x", buffering=1) as log:
    if mixed:
        canary()
    nodes = members()
    assert len({p["worker"] for p in nodes.values()}) == 3
    if mixed:
        assert sorted(p["schema"] for p in nodes.values()) == [1, 1, 2]
    contention(nodes)
    bucket()
    if not mixed:
        nodes = loss(nodes, False)
        nodes = loss(nodes, True)
    nodes = drain(nodes)
    if mixed:
        rollout(nodes)
    verify()
