"""Two real releases. All measured traffic uses the same kind NodePort Service."""
import contextlib
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import multi as m


def once(actor, key=None):
    # http.client, a fresh socket and exactly one POST. Never use invoke()
    # here: it retries the ambiguous failures deliberately injected in mixed.
    start = time.monotonic()
    value = m.attempt(m.service, actor, key, timeout=10)
    end = time.monotonic()
    assert value is not None and end-start <= 10, (actor, key, end-start, m.errors)
    return start, end, value


def pods():
    return json.loads(m.k("get", "pods", "-l", "app=godo", "-ojson"))["items"]


def release(nodes, image, version):
    beats = m.state()["nodes"]
    ready = {p["metadata"]["name"]: p for p in pods() if not p["metadata"].get("deletionTimestamp")}
    assert ready.keys() == {p["name"] for p in nodes.values()}
    images = set()
    for node, pod in nodes.items():
        p = ready[pod["name"]]
        status = p["status"]["containerStatuses"][0]
        assert status["ready"] and status["restartCount"] == 0
        assert p["spec"]["containers"][0]["image"] == image
        assert beats[node]["binary_version"] == version and pod["schema"] == 1
        images.add(status["imageID"])
    assert len(images) == 1
    print(version, image, images)
    return images.pop()


def history_of(head):
    # The fields that decide which objects a restore reads. Changing the owner
    # keeps them: with one segment, no snapshot is staged for a release to install.
    return {field: head[field] for field in ("format", "generation", "snapshot", "latest", "prev_seg")}


def needs_segment(head):
    # Restore reads a compacted snapshot, then a segment for the batches after it.
    return head.get("prev_seg", {}).get("max_batch", 0) > head["snapshot"]["batch"] > 1


def leave_tail(nodes, actor):
    # Whether an actor under load needs a segment depends on timing. Write to this one
    # until its restore does, then leave it idle. Return its acknowledged writes
    # and its history, all written by the outgoing version.
    for value in range(1, 501):
        key = f"tail-{value}"
        assert once(actor, key)[2] == value
        m.acknowledge(actor, key, value)
        head = m.manifest(actor)
        if needs_segment(head):
            assert head["owner"] in nodes and head["format"] == 2 and head["epoch"] == 1
            print(actor, "idle: snapshot", head["snapshot"]["batch"], "segment", head["prev_seg"]["max_batch"],
                  "latest", head["latest"]["batch"])
            return value, history_of(head)
    raise AssertionError((actor, "never needed a segment", head))


def check_tail(nodes, actor, count, left):
    # No request has reached the actor since the rollout began, so these boots
    # had to restore it from exactly what the outgoing version wrote.
    assert history_of(m.manifest(actor)) == left, (m.manifest(actor), left)
    assert once(actor)[2] == count
    for value in range(1, count+1):
        assert once(actor, f"tail-{value}")[2] == value
    head = m.manifest(actor)
    assert history_of(head) == left and needs_segment(head), (head, left)
    assert head["owner"] in nodes and head["epoch"] > 1, (head, nodes)
    print(actor, "restored from the other version's snapshot and segment by", head["owner"], "epoch", head["epoch"])


def replace(nodes, image, version, before, tail, left):
    assert history_of(m.manifest(tail)) == left, (m.manifest(tail), left)
    start = time.monotonic()
    m.k("set", "image", "deployment/godo", "godo="+image)

    def overlap():
        ready = [p for p in pods() if not p["metadata"].get("deletionTimestamp")
                 and p["status"].get("containerStatuses", [{}])[0].get("ready")]
        return len({p["spec"]["containers"][0]["image"] for p in ready}) == 2

    m.wait(overlap, 60)
    m.k("rollout", "status", "deployment/godo", "--timeout=180s", timeout=185)
    current = m.members()
    assert nodes.keys().isdisjoint(current)
    m.wait(lambda: nodes.keys() <= {n for n, beat in m.state()["nodes"].items() if beat["stopped"]})
    m.wait(lambda: len(pods()) == 3)
    artifact = release(current, image, version)
    after = m.state()
    for actor, old in before.items():
        new = after["actors"][actor]
        assert old["epoch"] <= after["releases"][actor] < new["epoch"]
        assert new["owner"] in current and new["generation"] == old["generation"]
        assert new["latest"]["head"]["Schema"] == 1
        print(actor, "released", old["owner"], old["epoch"], "->", new["owner"], new["epoch"])
    return current, artifact, start, time.monotonic()


def check_traffic(samples, baseline, start, end):
    # Enforce cadence on actual starts, including both edges of replacement.
    # A slow handoff must not suppress offered traffic to that same actor.
    times = sorted(s for s, _, _, _ in samples if start <= s <= end)
    gap = max(b-a for a, b in zip([start]+times, times+[end]))
    assert gap < .8, ("traffic gap", gap)
    writes = [(s, e, v) for s, e, v, key in samples if key]
    reads = [(s, e, v) for s, e, v, key in samples if not key]
    for group in (writes, reads):
        assert sum(start <= s <= end for s, _, _ in group) >= 60
    assert sorted(v for _, _, v in writes) == list(range(baseline+1, baseline+1+len(writes)))
    # The increment returning n precedes all reads of n, which must precede
    # increment n+1. Equal reads commute, so order them by start. Place each
    # operation as early as possible within its own invocation/response window.
    def order(sample):
        sent, _, value, key = sample
        return value, not key, sent

    point = 0
    for sent, done, value, key in sorted(samples, key=order):
        assert baseline <= value <= baseline+len(writes), value
        point = max(point, sent)
        assert point <= done, ("impossible counter history", key, value, sent, done, point)
    return gap


def roll(nodes, actors, idle, image, version):
    tail = f"rolling-tail-{version}"
    idle[tail], left = leave_tail(nodes, tail)
    # Seed only for placement, never to drive the load. Cover every outgoing
    # boot even if earlier handoffs concentrated all actors on one successor.
    missing = nodes.keys() - {m.manifest(a)["owner"] for a in actors}
    for node in missing:
        actor = f"rolling-{len(actors)}"
        m.seed(nodes, node, actor)
        actors[actor] = 1
    before = {a: m.manifest(a) for a in actors}
    assert {p["owner"] for p in before.values()} == nodes.keys()
    samples = {a: [] for a in actors}
    jobs = []
    with ThreadPoolExecutor(32) as pool:
        def tick(i):
            for actor in actors:
                key = f"{version}-{i}" if i % 2 == 0 else None
                jobs.append((actor, key, pool.submit(once, actor, key)))
            time.sleep(max(0, origin+(i+1)*.4-time.monotonic()))

        origin = time.monotonic()
        for i in range(4):
            tick(i)
        for _, _, job in jobs:
            job.result()
        rollout = pool.submit(replace, nodes, image, version, before, tail, left)
        i = 4
        while not rollout.done():
            tick(i)
            i += 1
        current, artifact, start, end = rollout.result()
        for n in range(i, i+4):
            tick(n)
        for actor, key, job in jobs:
            s, e, value = job.result()
            samples[actor].append((s, e, value, key))
            if key:
                m.acknowledge(actor, key, value)
    gaps = [check_traffic(rows, actors[a], start, end) for a, rows in samples.items()]
    writes = sum(bool(key) for _, key, _ in jobs)
    print("to", version, round(end-start, 2), "s;", writes, "writes,", len(jobs)-writes,
          "reads; max gap", round(max(gaps), 3), "s; first-attempt failures", dict(m.errors))
    assert not m.errors
    for a, rows in samples.items():
        actors[a] += sum(bool(key) for _, _, _, key in rows)
        # This version restored the v2 journal of the other one and appended to it.
        head = m.manifest(a)
        assert before[a]["format"] == head["format"] == 2
        assert head["latest"]["epoch"] == head["epoch"] and head["latest"]["batch"] > before[a]["latest"]["batch"]
    check_tail(current, tail, idle[tail], left)
    reconcile(current, actors | idle)
    m.verify()  # replay every key, including those the other version recorded
    return current, artifact


def field(number, value):
    # Independent protobuf encoding for these short, nonempty ASCII fields.
    assert 0 < len(value) < 128
    return bytes([number*8+2, len(value)]) + value.encode("ascii")


def receipt(actor, key, value):
    request = field(1, "counter")+field(2, actor)+field(3, "increment")+field(5, key)
    return key, hashlib.sha256(request).digest(), field(1, str(value))


def check_export(db, expected):
    assert db.execute("pragma integrity_check").fetchone() == ("ok",)
    assert db.execute("select n from counter").fetchall() == [(len(expected),)]
    actual = db.execute("select key,fingerprint,result from _do_requests order by key").fetchall()
    assert actual == sorted(expected), "exported receipts differ from host acknowledgments"


def reconcile(nodes, actors):
    expected = {a: [] for a in actors}
    for line in Path(m.ledger).read_text().splitlines():
        actor, key, value = line.split()
        expected[actor].append(receipt(actor, key, value))
    pod = next(iter(nodes.values()))["name"]
    for actor, count in actors.items():
        assert len(expected[actor]) == count == once(actor)[2]
        remote = f"/data/{actor}.sqlite"
        m.k("exec", pod, "--", "doctl", "export", "counter", actor, "-o", remote, timeout=60)
        local = Path(m.ledger).with_name(f"{actor}-{count}.sqlite")
        local.write_bytes(subprocess.check_output(["kubectl", "exec", pod, "--", "cat", remote], timeout=30))
        with contextlib.closing(sqlite3.connect(local)) as db:
            check_export(db, expected[actor])
    print("exact SQLite keys, fingerprints and result bytes:", actors)


if __name__ == "__main__":
    with m.forward("miniflare", 8888) as m.fixture, open(m.ledger, "x", buffering=1) as m.log, \
            m.history.checked(m.checkhistory):
        previous = os.environ["PREVIOUS_IMAGE"]
        nodes = m.members()
        old = release(nodes, previous, "v2")
        counters, idle = {}, {}
        nodes, new = roll(nodes, counters, idle, os.environ["CURRENT_IMAGE"], "v3")
        assert old != new
        nodes, rollback = roll(nodes, counters, idle, previous, "v2")
        assert rollback == old
