"""Local, fixed-rate distributed soak. All oracles and ledgers live off-cluster."""
import collections
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import sys
import threading
import time

# The harness runs with python -I; only load siblings from this checkout.
sys.path.insert(0, str(Path(__file__).resolve().parent))
import multi as m


seconds = int(os.environ["SOAK_SECONDS"])
actors = [f"fleet-{i:03}" for i in range(192)]
sentinel = actors[31]
now = time.monotonic
gib = 1024 * 1024  # disk and RSS in KiB


def fixture_usage():
    # A replaced Miniflare blob may disappear between readdir and stat.
    sample = r"""
    find /tmp /home/node -ignore_readdir_race -name node_modules -prune -o -printf '%b\n' |
      awk '{blocks += $1} END {printf "%.0f\n", blocks}'
    """
    blocks = int(m.k("exec", "miniflare", "--", "bash", "-eo", "pipefail", "-c", sample))
    allocated = (blocks+1)//2
    free = int(m.run("df", "-k", "--output=avail", os.environ["DOCKER_ROOT"]).splitlines()[-1])
    assert 0 < allocated < 32*gib and free >= int(os.environ["FREE_GIB"])*gib, (allocated, free)
    return allocated, free


class Monitor:
    def __init__(self, nodes):
        self.nodes = nodes
        self.lock = threading.Lock()
        self.identities = {}
        self.last = now()
        self.peak = (0, 0, 0, 0)
        self.samples = 0
        self.initial = self.sample("baseline")[1]

    def identities_ok(self, victim):
        pods = json.loads(m.k("get", "pods", "-ojson"))["items"]
        expected = {p["name"]: p["cid"] for p in self.nodes.values()}
        assert {p["metadata"]["name"] for p in pods} == expected.keys() | {"miniflare"}
        for pod in pods:
            meta, status = pod["metadata"], pod["status"]
            name = meta["name"]
            assert not meta.get("deletionTimestamp") and status["phase"] == "Running", status
            container = status["containerStatuses"][0]
            cid = container["containerID"].split("//")[1]
            assert "running" in container["state"] and cid == expected.get(name, cid), status
            cpu = pod["spec"]["containers"][0]["resources"]["limits"]["cpu"]
            assert cpu == ("2" if name == "miniflare" else "1")
            identity = (meta["uid"], cid, container["restartCount"])
            if name == victim:
                uid, old, count = self.identities[name]
                terminated = container["lastState"]["terminated"]
                assert terminated["exitCode"] == 137 and terminated["reason"] == "Error", terminated
                assert terminated["containerID"] == "containerd://"+old and cid != old
                assert identity == (uid, cid, count+1), identity
            else:
                assert identity == self.identities.get(name, (meta["uid"], cid, 0)), identity
            self.identities[name] = identity

    def sample(self, label, victim=None):
        self.identities_ok(victim)
        with ThreadPoolExecutor(4) as pool:
            fixture = pool.submit(fixture_usage)
            pods = list(pool.map(m.usage, self.nodes.values()))
            disk, free = fixture.result()
        stamp = now()
        gap = stamp-self.last
        self.last = stamp
        self.samples += 1
        self.peak = tuple(map(max, zip(self.peak, *pods)))
        dbs = sum(p[3] for p in pods)
        print("sample", self.samples, label, "at", round(stamp, 2), "gap", round(gap, 2),
              "RSS KiB/FDs/data KiB/DBs", dict(zip(self.nodes, pods)), "fixture/free KiB", disk, free)
        assert gap <= 60, gap
        return dbs, disk

    def snap(self, label):
        with self.lock:
            return self.sample(label)

    def idle(self):
        time.sleep(10)  # two idle DB close periods before the eviction sweep
        m.wait(lambda: self.snap("idle")[0] == 0, 45)


class Fleet:
    def __init__(self, nodes, chat_log):
        self.chat_log = chat_log
        self.monitor = Monitor(nodes)
        self.period = {300: 100, 1800: 300, 86400: 3600}[seconds]
        self.stop = threading.Event()
        self.slots = threading.BoundedSemaphore(24)
        # Keep one operation per actor in flight, so even concurrent reads have
        # an exact oracle. Per-actor expected values never come from a response.
        self.expected = dict.fromkeys(actors, 0)

    def operation(self, actor, key=None, failures=None):
        with self.slots:
            value = m.invoke(m.service, actor, key, failures=failures)
        self.expected[actor] += int(key is not None)
        assert value == self.expected[actor], (actor, key, value, self.expected[actor])
        return now()

    def steady(self):
        pending = {}
        counts = collections.Counter()

        def reap():
            for actor, (task, lane) in list(pending.items()):
                if task.done():
                    if task.result() <= self.start+seconds:
                        counts[lane] += 1
                    del pending[actor]

        with ThreadPoolExecutor(16) as pool:
            for tick in range(4*seconds):
                due = self.start+tick/4
                if self.stop.wait(max(0, due-now())):
                    return
                reap()
                second, slot = divmod(tick, 4)
                # Three quarters hot, with staggered cold slots across lanes.
                idx = (second+second//8+slot*2) % 8
                if second % 4 == slot:
                    idx = 8+second % 23
                actor = actors[idx]
                if actor in pending or len(pending) >= 16 or now()-due >= .25:
                    continue  # never catch up a missed slot or count it as served
                key = None if slot else f"steady-{second}"
                pending[actor] = (pool.submit(self.operation, actor, key), "reads" if slot else "writes")
            self.stop.wait(max(0, self.start+seconds-now()))
        reap()
        print("steady completed in window", dict(counts), "offered", seconds, "writes", seconds*3, "reads")
        assert counts["writes"]*10 >= seconds*9 and counts["reads"]*10 >= seconds*27, counts

    def waves(self):
        interval = self.period//2 if seconds != 300 else self.period
        total = 0
        reclaimed = 0
        for i, offset in enumerate(range(interval//2, seconds, interval)):
            if self.stop.wait(max(0, self.start+offset-now())):
                return
            start = 32 + i % 5 * 32
            cohort = actors[start:start+32]
            self.monitor.snap("before-wave")
            before = m.state()["actors"]
            assert all(before[a]["owner"] == m.zero for a in cohort)
            failures = collections.Counter()
            barrier = threading.Barrier(24)

            def restore(j):
                if j < 24:
                    barrier.wait(10)
                self.operation(cohort[j], failures=failures)

            with ThreadPoolExecutor(24) as pool:
                list(pool.map(restore, range(32)))
            peak, _ = self.monitor.snap("wave")
            after = m.state()["actors"]
            assert all(after[a]["epoch"] > before[a]["epoch"] for a in cohort)
            m.wait(lambda: all_released(cohort), 30)
            idle, _ = self.monitor.snap("reclaimed")
            print("cold wave", i, cohort[0], "through", cohort[-1], dict(failures), "DBs", peak, "->", idle)
            assert now() <= self.start+seconds
            # Steady traffic can replace evicted DBs during the idle window.
            # Check every cohort's release above and physical shrink separately.
            reclaimed += int(peak > idle)
            total += failures[429]
        assert total > 0, "no restore backpressure in measured waves"
        assert reclaimed > 0, "no observed cache shrink after waves"

    def fail(self, nodes, victim, index):
        pod = nodes[victim]
        key = f"before-{index}"
        with self.monitor.lock:
            # Sampling can outlast idle eviction. Place the sentinel afterwards
            # and fence the observation on both sides of the actual kill.
            self.monitor.sample("before-kill")
            with m.forward(pod["name"], 7000) as addr:
                value = int(m.direct(addr, victim, sentinel, key))
            self.expected[sentinel] += 1
            assert value == self.expected[sentinel]
            m.acknowledge(sentinel, key, value)
            before = m.manifest(sentinel)
            assert before["owner"] == victim
            epoch = before["epoch"]
            lost = now()
            m.kill(pod)
            killed = m.manifest(sentinel)
            assert (killed["owner"], killed["epoch"]) == (victim, epoch), (
                "sentinel moved before recovery", victim, epoch, killed)
            self.jobs.append(self.pool.submit(self.recover, index, lost, victim, epoch))
            current = m.members(exclude=victim)
            assert nodes.keys()-{victim} < current.keys()
            self.monitor.nodes = current
            self.monitor.sample("restart", pod["name"])
        print("SIGKILL", "owner" if index % 2 else "proxy", victim, "replaced by", current.keys()-nodes.keys())
        return lost, current

    def recover(self, index, lost, victim, epoch):
        elapsed = self.operation(sentinel, f"after-{index}")-lost
        after = m.manifest(sentinel)
        assert after["owner"] not in (m.zero, victim) and after["epoch"] > epoch, (
            "invalid sentinel takeover", victim, epoch, after)
        print("counter recovered after fault", index, "in", round(elapsed, 2), "s",
              victim, epoch, "->", after["owner"], after["epoch"])
        assert elapsed <= 80, elapsed

    def periodic(self):
        while not self.stop.wait(30):
            self.monitor.snap("periodic")

    def check(self):
        for job in self.jobs:
            if job.done():
                job.result()

    def run(self):
        with ThreadPoolExecutor(4) as self.pool:
            self.jobs = [self.pool.submit(self.periodic)]
            try:
                with ThreadPoolExecutor(12) as seed:
                    list(seed.map(lambda a: self.operation(a, "seed"), actors))
                self.monitor.idle()
                _, baseline = self.monitor.snap("seeded")
                self.start = now()
                self.jobs.extend(self.pool.submit(f) for f in (self.waves, self.steady))
                m.soak(self.monitor.nodes, self)
                for job in self.jobs[1:]:
                    job.result()
                self.monitor.idle()
                self.reconcile()
                _, disk = self.monitor.snap("verified")
                projected = baseline + max(0, disk-baseline)*86400/seconds
                print("fixture KiB baseline/seeded/final, linear day projection", self.monitor.initial,
                      baseline, disk, round(projected), "peak per pod RSS KiB/FDs/data KiB/DBs", self.monitor.peak)
                assert disk > self.monitor.initial
                if seconds >= 1800:
                    assert projected < 32*gib, projected
            finally:
                self.stop.set()
        self.check()
        print("fleet passed", seconds, "seconds; retryable attempts", dict(m.errors))

    def reconcile(self):
        writes = collections.defaultdict(dict)
        for line in Path(m.ledger).read_text().splitlines():
            actor, key, value = line.split()
            assert key not in writes[actor] and int(value) == len(writes[actor])+1
            writes[actor][key] = int(value)
        assert {a: len(rows) for a, rows in writes.items()} == self.expected
        assert all(self.expected.values())

        def replay(actor):
            rows = list(writes[actor].items())
            for key, value in {rows[0], rows[len(rows)//2], rows[-1]}:
                assert m.invoke(m.service, actor, key, False) == value, (actor, key)
            self.operation(actor)

        with ThreadPoolExecutor(8) as pool:
            # Finish every cold read before an idempotency retry can repair a suffix.
            list(pool.map(self.operation, actors))
            list(pool.map(replay, actors))
        print("cold verified", len(writes), "actors", sum(self.expected.values()), "acks; first/middle/last retries")


def all_released(cohort):
    current = m.state()["actors"]
    return all(current[a]["owner"] == m.zero for a in cohort)


if __name__ == "__main__":
    with m.forward("miniflare", 8888) as m.fixture, open(m.ledger, "x", buffering=1) as m.log:
        nodes = m.members()
        assert len({p["worker"] for p in nodes.values()}) == 3
        with open(Path(m.ledger).with_name("chat.tsv"), "x", buffering=1) as chat_log:
            Fleet(nodes, chat_log).run()
