"""Host-side clients, independent acknowledgment ledger and targeted faults."""
import base64
import collections
import concurrent.futures
import contextlib
import hashlib
import http.client
import json
import os
import pathlib
import re
import select
import socket
import sqlite3
import ssl
import subprocess
import sys
import threading
import time

service, control, ledger = sys.argv[1:]
mixed = os.environ["KIND_MODE"] == "mixed"
fleet_mode = os.environ["KIND_MODE"] == "fleet"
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
def forward(pod, port, local=""):
    with subprocess.Popen(["kubectl", "port-forward", "--address=127.0.0.1", "pod/"+pod,
                           f"{local}:{port}"], stdout=subprocess.PIPE, text=True) as child:
        try:
            assert select.select([child.stdout], [], [], 12)[0], pod
            line = child.stdout.readline()
            match = re.search(r"127\.0\.0\.1:\d+", line)
            assert match, line
            threading.Thread(target=collections.deque, args=(child.stdout, 0), daemon=True).start()
            yield match.group()
        finally:
            child.kill()


def state(action="state"):
    # The fixture control API is pod-loopback only. Don't keep an idle tunnel
    # across hours of traffic or depend on a single kubectl process for a day.
    tunnel = forward("miniflare", 8888) if fleet_mode else contextlib.nullcontext(fixture)
    with tunnel as addr:
        return fixture_request(addr, action)


def fixture_request(addr, action):
    conn = http.client.HTTPConnection(addr, timeout=6)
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
        candidates = []
        for pod in pods:
            status = pod["status"]
            if pod["metadata"].get("deletionTimestamp") or not status.get("containerStatuses", [{}])[0].get("ready"):
                continue
            name = pod["metadata"]["name"]
            log = k("logs", name, "-c", "godo")
            match = re.search(r"peer ([0-9a-f]{32}) ", log)
            if not match or match[1] == exclude:
                continue
            candidates.append((pod, match[1]))
        if not candidates:
            return None
        # Read heartbeats after pod logs. A restart between snapshots can
        # briefly omit the new boot from both views; retry as one observation.
        beats = state()["nodes"]
        found = {}
        for pod, node in candidates:
            status = pod["status"]
            beat = beats.get(node)
            if not beat or beat["address"] != status["podIP"]+":7000":
                return None
            found[node] = dict(name=pod["metadata"]["name"], worker=pod["spec"]["nodeName"],
                               schema=beat["max_schema_version"],
                               cid=status["containerStatuses"][0]["containerID"].split("//")[1])
        if len(found) == count:
            return found
    result = wait(ready)
    print("boot identities", result)
    return result


def attempt(address, actor, key=None, timeout=8, failures=None):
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
    failed(code, failures)


def failed(code, failures=None):
    with lock:
        errors[code] += 1
        if failures is not None:
            failures[code] += 1


def acknowledge(actor, key, value):
    with lock:
        print(actor, key, value, sep="\t", file=log)


def invoke(address, actor, key=None, record=True, seconds=80, failures=None):
    deadline = time.monotonic()+seconds
    while (left := deadline-time.monotonic()) > 0:
        value = attempt(address, actor, key, min(left, 10), failures)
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
        assert direct(addrs[0], ids[1], "never", "stream") == "FailedPrecondition WrongNode"
        assert direct(addrs[0], ids[0], "never", "stream", 7) == "FailedPrecondition ActorMoved"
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


def balance(nodes):
    owner = manifest("race")["owner"]
    addresses = {n: beat["address"].split(":")[0] for n, beat in state()["nodes"].items() if n in nodes}
    with forward(nodes[owner]["name"], 7000) as addr:
        for i in range(4):
            assert direct(addr, owner, f"shard-{i}", "stream") == "subscribed"
    print(k("exec", "miniflare", "--", "/tmp/balance", *addresses.values(), timeout=50))
    # The two non-owners have each used all four shards plus control.
    remote = socket.inet_aton(addresses[owner])[::-1].hex().upper()+":1B58"
    for node, pod in nodes.items():
        if node != owner:
            raw = k("exec", pod["name"], "--", "cat", "/proc/net/tcp", "/proc/net/tcp6")
            established = [line for line in raw.splitlines() if line.split()[2].endswith(remote)
                           and line.split()[3] == "01"]
            assert len(established) == 5, (node, remote, established)
    print("verified five established peer sockets from each proxy to", owner)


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
            observed = state()
            after = observed["actors"][actor]
            # The proxy may already have observed this boot before SIGKILL.
            # Measure the lease interval on one fixture monotonic clock, from
            # the last accepted renewal to the takeover CAS, not kill return.
            quiet_ms = observed["claimed"][actor] - observed["renewed"][old]
            assert quiet_ms >= 15000 and elapsed < 85 and after["epoch"] == before["epoch"]+1, (
                actor, quiet_ms, elapsed, before["epoch"], after["epoch"])
            assert observed["nodes"][old]["write_seq"] == seq
            if worker:
                assert run("docker", "inspect", "-f", "{{.State.Paused}}", victim["worker"]) == "true"
                assert nodes[after["owner"]]["worker"] != victim["worker"]
            print(actor, "unavailable then recovered on", after["owner"], "in", round(elapsed, 2),
                  "s; renewal to takeover", round(quiet_ms/1000, 2), "s")
        finally:
            if worker:
                run("docker", "unpause", victim["worker"])
    current = members(exclude=old)
    new = next(n for n, p in current.items() if p["name"] == victim["name"])
    assert current[new]["cid"] != victim["cid"]
    status = json.loads(k("get", "pod", victim["name"], "-ojson"))["status"]["containerStatuses"][0]
    assert status["lastState"]["terminated"]["exitCode"] == (1 if worker else 137), status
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


def drain(nodes, victim):
    # Ten simultaneous releases must send at least four cold restores to
    # one of the three successors, independent of rendezvous hashing.
    targets = ["handoff"] if mixed else ["handoff", *(f"warm-{i}" for i in range(9))]
    for actor in targets:
        seed(nodes, victim, actor)
    before = state()["actors"]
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
    def stopped():
        observed = state()
        if observed["nodes"][victim]["stopped"]:
            return observed

    observed = wait(stopped, 45)
    after = observed["actors"]
    for actor in targets:
        previous, current = before[actor], after[actor]
        released = observed["releases"].get(actor)
        proof = (actor, victim, previous["epoch"], released, current["epoch"], current["owner"])
        assert previous["owner"] == victim and released == previous["epoch"], proof
        assert current["epoch"] == previous["epoch"]+1 and current["owner"] not in (zero, victim), proof
        assert current["latest"] == previous["latest"], proof
    print("verified warm transfers before client traffic", dict(collections.Counter(
        after[actor]["owner"] for actor in targets)))
    current = members(exclude=victim)
    if mixed:
        assert current[after["handoff"]["owner"]]["schema"] == 2
    assert invoke(service, "handoff") == 1
    assert manifest("handoff")["latest"]["head"]["Schema"] == 1
    reject(current, "handoff", before["handoff"])
    print("unready -> released -> warm successor", after["handoff"]["owner"], "read preserved schema 1")
    return current


# Independent payloads, stable keys and expected positions live on the host.
messages = {i: os.urandom(16384 if i <= 5 else 32) for i in range(1, 12)}


def export_room(pod, count, *target):
    path = f"/data/room-{count}.sqlite"
    result = k("exec", pod, "--", "doctl", "export", "chatroom", "room", *target, "-o", path)
    assert f"TXID {count+1} schema 1" in result, result
    data = subprocess.check_output(["kubectl", "exec", pod, "--", "cat", path], timeout=30)
    local = pathlib.Path(ledger).with_name(f"room-{count}.sqlite")
    local.write_bytes(data)
    with contextlib.closing(sqlite3.connect(local)) as db:
        assert db.execute("pragma integrity_check").fetchone() == ("ok",)
        expected = [(n, messages[n]) for n in range(1, count+1)]
        assert db.execute("select seq,body from messages order by seq").fetchall() == expected
        assert db.execute("select seq,payload from _do_events order by seq").fetchall() == expected
        keys = sorted((f"post-{n}",) for n, _ in expected)
        assert db.execute("select key from _do_requests order by key").fetchall() == keys
    print(result, "verified messages, events and idempotency ledger")


def chat(addr, n):
    def post():
        c = http.client.HTTPConnection(addr, timeout=10)
        try:
            c.request("POST", "/v1/actors/chatroom/room/send_message", messages[n],
                      {"Idempotency-Key": "post-"+str(n)})
            response = c.getresponse()
            body = response.read()
            if response.status in (429, 503, 504):
                failed(response.status)
                return False
            assert response.status == 200 and body == str(n).encode(), (response.status, body)
            return True
        except (OSError, http.client.HTTPException):
            failed("disconnect")
            return False
        finally:
            c.close()
    wait(post, 80)


def worker_address(pod, port):
    address = run("docker", "port", pod["worker"], f"{port}/tcp")
    assert re.fullmatch(r"127\.0\.0\.1:\d+", address), address
    return address


class Stream:
    def __init__(self, stack, pod, protocol, after, head, tags=()):
        self.protocol = protocol
        port = 9090 if protocol == "grpc" else 8080
        if fleet_mode:
            address = worker_address(pod, port)
            transport = "worker-hostPort"
        else:
            address = stack.enter_context(forward(pod["name"], port))
            transport = "kubectl"
        self.started = time.monotonic()
        self.origin = f"{protocol} {transport} {address}->{pod}:{port} after={after} head={head}"
        if fleet_mode:
            print("opening stream", self.origin)
        self.proc = subprocess.Popen([probe, protocol, address], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        stack.push(self._close)
        self.send("subscribe", namespace="chatroom", actor_id="room", after_seq=after, tags=tags)
        ready = self.recv(expect="subscribed")
        assert ready["type"] == "subscribed" and ready.get("head_seq", 0) == head, ready
        for n in range(after+1, head+1):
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
        self.proc.stdin.write(json.dumps(data).encode()+b"\n")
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
        deadline = time.monotonic()+timeout
        frame = bytearray()
        while not frame.endswith(b"\n"):
            left = deadline-time.monotonic()
            assert left > 0 and select.select([self.proc.stdout], [], [], left)[0], "stream timed out"
            chunk = os.read(self.proc.stdout.fileno(), 65536)
            assert chunk, "stream probe exited"
            frame.extend(chunk)
        return json.loads(frame)

    def event(self, n):
        f = self.recv(expect=f"message.created seq={n}")
        assert f["type"] == "message.created" and f.get("seq") == n, (self.origin, n, f)
        assert base64.b64decode(f.get("payload", ""), validate=True) == messages[n], (self.origin, n, f)

    def post(self, n, readers):
        self.send("invoke", messages[n], method="send_message", idempotency_key="post-"+str(n))
        for client in readers:
            client.event(n)
        result = self.recv()
        assert result["type"] == "result" and result["idempotency_key"] == "post-"+str(n), result
        assert base64.b64decode(result["payload"]) == str(n).encode()

    def disconnected(self, graceful=False):
        f = self.recv(45, expect="disconnect")
        if self.protocol == "grpc":
            assert f == {"closed": "Unavailable"}, (self.origin, f)
        else:
            assert f.get("closed") in (["1012"] if graceful else ["1012", "1006"]), (self.origin, f)
        return time.monotonic()


def kill(pod):
    run("docker", "exec", pod["worker"], "ctr", "-n", "k8s.io", "tasks", "kill",
        "--signal", "SIGKILL", pod["cid"])


def takeover_receipts(pod, stage):
    path = f"/data/takeover-{stage}.sqlite"
    result = k("exec", pod, "--", "doctl", "export", "counter", "takeover", "-o", path)
    local = pathlib.Path(ledger).with_name(pathlib.Path(path).name)
    local.write_bytes(subprocess.check_output(["kubectl", "exec", pod, "--", "cat", path], timeout=30))
    with contextlib.closing(sqlite3.connect(local)) as db:
        assert db.execute("pragma integrity_check").fetchone() == ("ok",), result
        assert db.execute("select n from counter").fetchall() == [(3,)], result
        rows = db.execute("select key,fingerprint,result from _do_requests order by key").fetchall()
        assert [row[0] for row in rows] == ["one", "three", "two"], rows
        return rows


def mid_restore(nodes):
    actor = "takeover"
    first, second, third = nodes
    keys = ["one", "two", "three"]
    with forward(nodes[first]["name"], 7000) as addr:
        for value, key in enumerate(keys, 1):
            assert direct(addr, first, actor, key) == str(value)
            acknowledge(actor, key, value)
    receipts = takeover_receipts(nodes[third]["name"], "before")
    before = manifest(actor)
    assert before["owner"] == first and before["epoch"] == 1, before
    assert state("arm-restore")["epoch"] == 2

    # Force a specific boot to do both TTL observations and the claim.
    def claim(addr, node, key):
        def call():
            result = direct(addr, node, actor, key)
            if result != "FailedPrecondition ActorMoved":
                return result
        return wait(call, 55)

    def check_claim(observed, old, new, epoch):
        current = observed["actors"][actor]
        quiet = observed["claimed"][actor] - observed["renewed"][old]
        proof = (old, new, quiet, current)
        assert (current["owner"], current["epoch"]) == (new, epoch) and quiet >= 15000, proof
        assert current["generation"] == before["generation"] and current["latest"] == before["latest"], proof
        assert actor not in observed["releases"], proof
        print("takeover", old, "->", new, "epoch", epoch, "quiet ms", round(quiet),
              "head", current["latest"]["operation"])
        return current

    kill(nodes[first])
    victim = nodes[second]
    with forward(victim["name"], 7000) as addr, concurrent.futures.ThreadPoolExecutor(1) as pool:
        job = pool.submit(claim, addr, second, "interrupted")

        def restoring():
            observed = state()
            assert not job.done(), (job.result(), observed["restore"], observed["actors"][actor])
            if observed["restore"].get("pending"):
                return observed

        observed = wait(restoring, 50)
        during = check_claim(observed, first, second, 2)
        barrier = observed["restore"]
        assert barrier["claim"] == during and barrier["published"] <= barrier["started"], barrier
        assert barrier["source"]+":7000" == observed["nodes"][second]["address"], barrier
        assert barrier["requests"] == 1, barrier
        armed = state("kill-restore")
        kill(victim)
        result = job.result(timeout=10)
        assert result.startswith("Unavailable "), (result, armed)
    wait(lambda: state()["restore"].get("disconnected"), 8)
    lost = state()
    barrier = lost["restore"]
    assert not barrier["pending"] and barrier["requests"] == 1, barrier
    assert 0 <= barrier["disconnected"] - armed["killStart"] < 8000, barrier
    assert lost["actors"][actor] == during, lost
    print("SIGKILL during snapshot", barrier["key"], "container", victim["cid"],
          "disconnect ms", round(barrier["disconnected"] - armed["killStart"]))
    with forward(nodes[third]["name"], 7000) as addr:
        assert claim(addr, third, keys[0]) == "1"
        after = check_claim(state(), second, third, 3)
        for value, key in enumerate(keys, 1):
            assert direct(addr, third, actor, key) == str(value)
        assert manifest(actor) == after
    current = members()
    assert current[third] == nodes[third] and not {first, second}.intersection(current), current
    for old in (first, second):
        pod = nodes[old]
        status = json.loads(k("get", "pod", pod["name"], "-ojson"))["status"]["containerStatuses"][0]
        death = status["lastState"]["terminated"]
        assert death["exitCode"] == 137 and death["containerID"].endswith(pod["cid"]), status
    reject(current, actor, before)
    reject(current, actor, during)
    assert takeover_receipts(nodes[third]["name"], "after") == receipts
    assert invoke(service, actor, "interrupted") == 4
    assert invoke(service, actor, "interrupted", False) == 4
    assert invoke(service, actor) == 4
    print("third boot restored exact head and three byte-identical receipts; interrupted key applied once")
    return current


def alarms(nodes):
    def change(actor, key, at=None, minimum=0):
        method = "set_alarm" if at else "delete_alarm"
        body = json.dumps(dict(at_ms=at, minimum=minimum))
        conn = http.client.HTTPConnection(service, timeout=15)
        try:
            conn.request("POST", f"/v1/actors/counter/{actor}/{method}", body, {"Idempotency-Key": key})
            response = conn.getresponse()
            assert response.status == 200, (response.status, response.read())
        finally:
            conn.close()
        return manifest(actor)["latest"]["head"].get("alarm")

    def due(actor):
        return manifest(actor)["latest"]["head"].get("alarm")

    def metrics(node):
        with forward(nodes[node]["name"], 7001) as address:
            conn = http.client.HTTPConnection(address, timeout=6)
            try:
                conn.request("GET", "/metrics")
                data = conn.getresponse().read().decode()
                assert "godo_operation_seconds_count" in data and "process_open_fds" in data
                return data
            finally:
                conn.close()

    now = lambda: int(time.time()*1000)
    # Force the actor and its shard onto different peers.
    def preferred(ns, key):
        return max(nodes, key=lambda n: hashlib.sha256(f"{ns}\0{key}\0{n}".encode()).digest())
    for i in range(128):
        actor = f"defer-{i}"
        shard = 2166136261
        ns = base64.urlsafe_b64encode(hashlib.sha256(b"go-do-ns-v1\0counter").digest()[:16]).rstrip(b"=")
        for b in ns + actor.encode():
            shard = (shard ^ b)*16777619 & 15
        scanner = preferred("_do_alarms", f"{shard:02x}")
        if preferred("counter", actor) != scanner:
            break
    change(actor, "later", now()+600000)
    early = change(actor, "earlier", now(), 1)
    owner = manifest(actor)["owner"]
    assert owner != scanner
    # An unsuccessful handler must publish a new retry, not an increment.
    wait(lambda: due(actor) != early, 25)
    assert due(actor) and invoke(service, actor) == 0
    assert invoke(service, actor, "unlock", False) == 1
    wait(lambda: not due(actor), 30)
    assert invoke(service, actor) == 2
    data = metrics(owner)
    assert 'godo_alarm_events_total{event="peer"}' in data and 'event="retry"' in data
    print("remote alarm", scanner, "->", owner, "failed, retried and applied once")
    past = now()+5000
    change("cancel", "arm", past)
    assert not change("cancel", "cancel")
    change("later", "arm", past)
    future = now()+14500
    change("later", "move", future)
    wait(lambda: now() >= past+5500)
    assert invoke(service, "cancel") == invoke(service, "later") == 0
    wait(lambda: not due("later"), 25)
    assert now() >= future and invoke(service, "later") == 1
    print("cancellation and delayed replacement verified")
    start = time.monotonic()
    change("missing", "arm", now()+8000)
    before = manifest("missing")
    victim = before["owner"]
    assert state("drop-hint") == {"removed": True}
    kill(nodes[victim])
    # Only inspect fixture metadata until the scanner publishes the result.
    wait(lambda: not due("missing"), 190)
    after = manifest("missing")
    assert after["owner"] not in (zero, victim) and after["epoch"] > before["epoch"]
    assert invoke(service, "missing") == 1 and invoke(service, "cancel") == 0
    print("missing hint, SIGKILL and idle recovery in", round(time.monotonic()-start, 2), "s")
    return members(exclude=victim)


def streams(nodes):
    chat(service, 1)
    old = manifest("room")["owner"]
    proxy, other = [n for n in nodes if n != old]
    with contextlib.ExitStack() as stack:
        direct_grpc, direct_ws, remote_grpc, remote_ws = clients = [
            Stream(stack, nodes[node], protocol, 0, 1)
            for node in (old, proxy) for protocol in ("grpc", "ws")]
        remote_ws.post(2, clients)
        remote_grpc.post(3, clients)
        chat(service, 3)
        # A non-reading client on the owner sees only a bounded prefix even
        # as the proxy continues to write to the same room.
        slow = Stream(stack, nodes[old], "grpc", 3, 3, ["slow"])
        for _ in range(96):
            remote_ws.send("ephemeral.broadcast", b"x"*16384, tag="slow")
        remote_ws.send("ping")
        assert remote_ws.recv()["type"] == "pong"
        for count in range(96):
            frame = slow.recv(expect="disconnect")
            if "closed" in frame:
                break
            assert frame["type"] == "ephemeral.broadcast" and "seq" not in frame
        assert frame == {"closed": "Unavailable"} and count < 32, count
        before = manifest("room")
        kill(nodes[proxy])
        remote_grpc.disconnected()
        remote_ws.disconnected()
        assert manifest("room")["latest"] == before["latest"]
        direct_ws.post(4, [direct_grpc, direct_ws])
        assert manifest("room")["owner"] == old and manifest("room")["epoch"] == before["epoch"]
        nodes = members(exclude=proxy)
        joined = Stream(stack, nodes[other], "grpc", 3, 4)
        observer = Stream(stack, nodes[other], "ws", 2, 4)
        direct_grpc.post(5, [joined, observer, direct_grpc, direct_ws])
        wait(lambda: manifest("room")["snapshot"]["batch"] > 1, 15)
        snap = manifest("room")["snapshot"]
        print("verified compacted snapshot", snap["batch"], snap["bytes"], snap["source_sha256"])
        print("slow reader dropped after", count, "frames; proxy SIGKILL isolated, unchanged epoch, replayed through 5")
        before = manifest("room")
        start = time.monotonic()
        kill(nodes[old])
        joined.disconnected(True)
        observer.disconnected(True)
        direct_grpc.disconnected()
        direct_ws.disconnected()
        with forward(nodes[other]["name"], 8080) as ingress:
            chat(ingress, 6)
            chat(ingress, 3)
    nodes = members(exclude=old)
    after = manifest("room")
    assert after["owner"] != old and after["epoch"] == before["epoch"]+1
    assert after["snapshot"]["batch"] >= snap["batch"]
    export_room(nodes[other]["name"], 2, "--at-txid", "3")
    export_room(nodes[other]["name"], 6)
    nonowner = next(n for n in nodes if n not in (after["owner"], other))
    with contextlib.ExitStack() as stack:
        via = Stream(stack, nodes[nonowner], "ws", 5, 6)
        full = Stream(stack, nodes[after["owner"]], "grpc", 0, 6)
        print("owner SIGKILL, recovered and replayed through 6 in", round(time.monotonic()-start, 2), "s")
        via.post(7, [via, full])
        with forward(nodes[after["owner"]]["name"], 7000) as addr:
            assert direct(addr, after["owner"], "room", "stream", before["epoch"]) == "FailedPrecondition ActorMoved"
        full.post(8, [via, full])
    return nodes


def stream_drain(nodes):
    owner = manifest("room")["owner"]
    proxy = next(n for n in nodes if n != owner)
    with contextlib.ExitStack() as stack, concurrent.futures.ThreadPoolExecutor(4) as pool:
        clients = [Stream(stack, nodes[n], protocol, 8, 8)
                   for n in (owner, proxy) for protocol in ("ws", "grpc")]
        stops = [pool.submit(c.disconnected, True) for c in clients]
        nodes = drain(nodes, owner)
        closed = [job.result() for job in stops]
        spread = max(closed)-min(closed)
        assert 3.5 <= spread < 12, spread
    assert manifest("room")["owner"] not in (zero, owner)
    chat(service, 9)
    with contextlib.ExitStack() as stack:
        ws = Stream(stack, nodes[proxy], "ws", 8, 9)
        grpc = Stream(stack, nodes[manifest("room")["owner"]], "grpc", 0, 9)
        ws.post(10, [grpc, ws])
        before = manifest("room")
        start = state("block-room")
        try:
            ws.send("invoke", messages[11], method="send_message", idempotency_key="post-11")
            # Independent subscriber: a speculative event instead of a close
            # fails the test, even if the sender reports the write failed.
            grpc.disconnected()
            end = state()
            assert end["rejected"]["PUT"] > start["rejected"]["PUT"]
            assert end["accepted"]["PUT"] == start["accepted"]["PUT"]
            assert manifest("room") == before
        finally:
            state("up")
    wait(lambda: manifest("room")["owner"] == zero, 30)
    with contextlib.ExitStack() as stack:
        watcher = Stream(stack, nodes[proxy], "grpc", 9, 10)
        chat(service, 11)
        watcher.event(11)
        watcher.send("ping")
        assert watcher.recv()["type"] == "pong"
    print("owner drain: 1012/Unavailable spread", round(spread, 2), "s, exact replay and live through 10")
    print("rejected signed room publication, no speculative delivery, cold replay then exact retry through 11")
    return nodes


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


def usage(pod):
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
    raw = k("exec", pod["name"], "-c", "godo", "--", "bash", "-eo", "pipefail", "-c", sample)
    rss, fds, linked, dbs, *blocks = map(int, raw.split())
    disk = (linked+sum(blocks)+1)//2
    assert 0 < rss < 1536*1024 and 0 < fds < 4096 and 0 <= disk < 9*1024*1024, (pod, rss, fds, disk)
    return rss, fds, disk, dbs


def resources(nodes):
    results = [usage(pod)[:3] for pod in nodes.values()]
    peak = tuple(map(max, zip(*results)))
    assert peak[2] > 0, "no actor storage measured"
    return peak


def soak(nodes, fleet=None):
    seconds = int(os.environ["SOAK_SECONDS"])
    interval = 5 if fleet else int(os.getenv("SOAK_INTERVAL_MS", "5000" if seconds >= 3600 else "250")) / 1000
    assert .05 <= interval <= 10
    fault_period = fleet.period if fleet else min(seconds/5, 3600)
    start = fleet.start if fleet else time.monotonic()
    fault_at, sample_at = start+fault_period, start
    count = faults = samples = 0
    peak = (0, 0, 0)

    def post():
        nonlocal count
        count += 1
        messages[count] = os.urandom(64)
        chat(service, count)
        print(count, messages[count].hex(), sep="\t", file=fleet.chat_log if fleet else log)

    post()
    cursors = [0, 0]
    while True:
        owner = manifest("room")["owner"]
        proxy = next(n for n in nodes if n != owner)
        print("chat readers", "elapsed", round(time.monotonic()-start, 2), "faults", faults,
              "grpc owner", owner, "ws proxy", proxy, "cursors", cursors, "head", count)
        with contextlib.ExitStack() as stack:
            readers = [Stream(stack, nodes[owner], "grpc", cursors[0], count),
                       Stream(stack, nodes[proxy], "ws", cursors[1], count)]
            if faults:
                if fleet:
                    assert time.monotonic()-lost <= 80, "chat recovery exceeded 80s"
                print("reconnected and replayed through", count, "in", round(time.monotonic()-lost, 2), "s")
            while True:
                if fleet:
                    fleet.check()
                tick = time.monotonic()
                post()
                for client in readers:
                    client.event(count)
                cursors = [count, count]
                if not fleet and tick >= sample_at:
                    current = resources(nodes)
                    samples += 1
                    peak = tuple(map(max, zip(peak, current)))
                    print("sample", samples, "elapsed", round(tick-start, 1), "acks", count, "max RSS KiB/FDs/disk KiB", current)
                    sample_at = tick + min(60, seconds/10)
                if tick >= start+seconds and faults >= 2:
                    break
                if tick >= fault_at and (fleet or faults < 2 or tick+120 < start+seconds):
                    victim = owner if faults % 2 else proxy
                    if fleet:
                        lost, current = fleet.fail(nodes, victim, faults)
                    else:
                        lost = time.monotonic()
                        kill(nodes[victim])
                    readers[1].disconnected()
                    if victim == owner:
                        readers[0].disconnected()
                    post()
                    chat(service, count)  # exact retry during recovery
                    if victim == proxy:
                        readers[0].event(count)
                        readers[0].send("ping")
                        assert readers[0].recv()["type"] == "pong"
                        cursors[0] = count
                        assert manifest("room")["owner"] == owner
                    else:
                        assert manifest("room")["owner"] != owner
                    previous = nodes.keys() - {victim}
                    nodes = current if fleet else members(exclude=victim)
                    assert previous <= nodes.keys(), "unexpected peer restart"
                    faults += 1
                    fault_at = fault_at + fault_period if fleet else lost + fault_period
                    break
                time.sleep(max(0, tick+interval-time.monotonic()))
            if min(cursors) == count:
                for client in readers:
                    client.send("ping")
                    assert client.recv()["type"] == "pong", "unexpected trailing frame"
                break
    elapsed = time.monotonic()-start
    assert count >= max(5, int(seconds/interval*.4)), count
    assert set(nodes) == set(members()), "unexpected pod restart"
    if fleet:
        assert faults == seconds//fault_period-1, faults
        assert elapsed >= seconds
        print("chat seconds", round(elapsed, 2), "acks", count, "SIGKILLs", faults)
    else:
        assert samples >= 3
        peak = tuple(map(max, zip(peak, resources(nodes))))
    export_room(nodes[owner]["name"], count)
    if fleet:
        return
    print("soak passed: seconds", round(elapsed, 2), "interval", interval, "acks", count,
          "SIGKILLs", faults, "attempt failures", dict(errors), "peak RSS KiB/FDs/disk KiB", peak)


def main():
    if mixed:
        canary()
    nodes = members()
    assert len({p["worker"] for p in nodes.values()}) == 3
    if os.environ["KIND_MODE"] == "soak":
        soak(nodes)
        sys.exit(0)
    if mixed:
        assert sorted(p["schema"] for p in nodes.values()) == [1, 1, 2]
    contention(nodes)
    bucket()
    if not mixed:
        balance(nodes)
        nodes = loss(nodes, False)
        nodes = loss(nodes, True)
        nodes = mid_restore(nodes)
        nodes = streams(nodes)
        nodes = stream_drain(nodes)
        nodes = alarms(nodes)
    else:
        nodes = drain(nodes, next(n for n,p in nodes.items() if p["schema"] == 1))
        rollout(nodes)
    verify()


if __name__ == "__main__":
    with forward("miniflare", 8888) as fixture, open(ledger, "x", buffering=1) as log:
        main()
