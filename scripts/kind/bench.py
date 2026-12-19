#!/usr/bin/env python3
"""End-to-end benchmark, validation, and profiling harness for kind + Miniflare R2."""

import concurrent.futures
import datetime
import http.client
import json
import math
import os
import re
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

ADDRESS = sys.argv[1]
PREFIX_BASE = sys.argv[2]
KUBE_CTX = os.environ["KUBE_CTX"]
CLUSTER_NAME = os.environ["CLUSTER_NAME"]
DOCTL_BIN = os.environ["DOCTL_BIN"]
CA_CRT = os.environ["CA_CRT"]
R2_KEY = os.environ["R2_ACCESS_KEY_ID"]
R2_SECRET = os.environ["R2_SECRET_ACCESS_KEY"]
OUT_DIR = os.environ["BENCH_OUT"]

METRIC_LINE_RE = re.compile(
    r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+]?[0-9]*\.?[0-9]+(?:[eE][-+]?[0-9]+)?)$'
)
LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="([^"]*)"')


def k(*args, check=True, timeout=120):
    cmd = ["kubectl", "--context", KUBE_CTX, *args]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if check and res.returncode != 0:
        raise RuntimeError(f"kubectl failed ({res.returncode}): {' '.join(args)}\n{res.stderr}\n{res.stdout}")
    return res.stdout


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def list_pods():
    raw = k("get", "pods", "-l", "app=godo", "-o", "json")
    data = json.loads(raw)
    pods = []
    for item in data["items"]:
        if item["metadata"].get("deletionTimestamp"):
            continue
        conds = {c["type"]: c["status"] for c in item.get("status", {}).get("conditions", [])}
        if conds.get("Ready") == "True":
            pods.append(item["metadata"]["name"])
    return sorted(pods)


class PortForwards:
    def __init__(self):
        self.procs = []
        self.pod_ports = {}
        self.miniflare_port = None

    def start(self, include_miniflare=True):
        self.stop()
        if include_miniflare:
            mp = free_port()
            p = subprocess.Popen(
                ["kubectl", "--context", KUBE_CTX, "port-forward", "pod/miniflare", f"{mp}:8443"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            self.procs.append(p)
            self.miniflare_port = mp
        for pod in list_pods():
            hp = free_port()
            p = subprocess.Popen(
                ["kubectl", "--context", KUBE_CTX, "port-forward", f"pod/{pod}", f"{hp}:7001"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            self.procs.append(p)
            self.pod_ports[pod] = hp
        # Wait until ports accept TCP connections.
        deadline = time.monotonic() + 20
        ports = list(self.pod_ports.values()) + ([self.miniflare_port] if self.miniflare_port else [])
        for port in ports:
            while time.monotonic() < deadline:
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=1):
                        break
                except OSError:
                    time.sleep(0.15)
            else:
                raise TimeoutError(f"port-forward did not open port {port}")

    def stop(self):
        for p in self.procs:
            p.terminate()
        for p in self.procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        self.procs.clear()
        self.pod_ports.clear()
        self.miniflare_port = None


def scrape_metrics(pf):
    totals = {
        "puts": 0.0,
        "gets": 0.0,
        "lists": 0.0,
        "deletes": 0.0,
        "other_ops": 0.0,
        "bytes_out": 0.0,
        "bytes_in": 0.0,
        "by_purpose": {},
        "clock_skew_max": 0.0,
        "goroutines": 0.0,
        "open_fds": 0.0,
        "journal_group_sum": 0.0,
        "journal_group_count": 0.0,
        "journal_seal_sum": 0.0,
        "journal_seal_count": 0.0,
        "wb_dirty_sum": 0.0,
    }
    for pod, port in pf.pod_ports.items():
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=10) as resp:
            text = resp.read().decode("utf-8", errors="replace")
        for line in text.splitlines():
            if not line or line.startswith("#"):
                continue
            m = METRIC_LINE_RE.match(line)
            if not m:
                continue
            name, lbl_str, val_str = m.groups()
            val = float(val_str)
            labels = dict(LABEL_RE.findall(lbl_str)) if lbl_str else {}
            if name == "godo_store_requests_total":
                op = labels.get("operation", "")
                purpose = labels.get("purpose", "unknown")
                key = f"{op}:{purpose}"
                totals["by_purpose"][key] = totals["by_purpose"].get(key, 0.0) + val
                if op in ("put_absent", "put_match", "put_snapshot", "put"):
                    totals["puts"] += val
                elif op in ("get", "open"):
                    totals["gets"] += val
                elif op in ("list", "walk"):
                    totals["lists"] += val
                elif op in ("delete",):
                    totals["deletes"] += val
                else:
                    totals["other_ops"] += val
            elif name == "godo_store_bytes_total":
                if labels.get("direction") in ("write", "out", "put"):
                    totals["bytes_out"] += val
                else:
                    totals["bytes_in"] += val
            elif name == "godo_clock_skew_seconds":
                totals["clock_skew_max"] = max(totals["clock_skew_max"], abs(val))
            elif name == "go_goroutines":
                totals["goroutines"] += val
            elif name == "process_open_fds":
                totals["open_fds"] += val
            elif name == "godo_journal_group_size_sum":
                totals["journal_group_sum"] += val
            elif name == "godo_journal_group_size_count":
                totals["journal_group_count"] += val
            elif name == "godo_journal_seal_entries_sum":
                totals["journal_seal_sum"] += val
            elif name == "godo_journal_seal_entries_count":
                totals["journal_seal_count"] += val
            elif name == "godo_write_behind_dirty":
                totals["wb_dirty_sum"] += val
    return totals


def diff_metrics(before, after):
    out = {
        "puts": round(after["puts"] - before["puts"], 2),
        "gets": round(after["gets"] - before["gets"], 2),
        "lists": round(after["lists"] - before["lists"], 2),
        "deletes": round(after["deletes"] - before["deletes"], 2),
        "bytes_out": round(after["bytes_out"] - before["bytes_out"], 1),
        "bytes_in": round(after["bytes_in"] - before["bytes_in"], 1),
        "by_purpose": {},
    }
    all_keys = set(before["by_purpose"]) | set(after["by_purpose"])
    for key in sorted(all_keys):
        d = after["by_purpose"].get(key, 0.0) - before["by_purpose"].get(key, 0.0)
        if d > 0:
            out["by_purpose"][key] = round(d, 2)
    jg_cnt = after["journal_group_count"] - before["journal_group_count"]
    if jg_cnt > 0:
        out["avg_journal_group_size"] = round((after["journal_group_sum"] - before["journal_group_sum"]) / jg_cnt, 2)
    js_cnt = after["journal_seal_count"] - before["journal_seal_count"]
    if js_cnt > 0:
        out["avg_journal_seal_entries"] = round((after["journal_seal_sum"] - before["journal_seal_sum"]) / js_cnt, 2)
    return out


def percentile(samples, p):
    if not samples:
        return 0.0
    s = sorted(samples)
    idx = min(len(s) - 1, max(0, int(math.ceil(p * len(s))) - 1))
    return round(s[idx], 2)


def invoke(actor, method, key=None, timeout=15, retries=6):
    path = f"/v1/actors/counter/{actor}/{method}"
    headers = {"Idempotency-Key": key} if key else {}
    t0 = time.perf_counter()
    last_err = None
    for attempt in range(retries):
        conn = http.client.HTTPConnection(ADDRESS, timeout=timeout)
        try:
            conn.request("POST", path, headers=headers)
            resp = conn.getresponse()
            body = resp.read()
            code = resp.status
            provisional = resp.getheader("X-Actor-Provisional") == "true"
            conn.close()
            if code == 200:
                ms = (time.perf_counter() - t0) * 1000.0
                return int(body), ms, provisional
            if code in (429, 503, 504):
                last_err = (code, body)
                time.sleep(min(0.5, 0.05 * (2 ** attempt)))
                continue
            raise RuntimeError(f"{path} -> {code}: {body!r}")
        except (OSError, http.client.HTTPException) as e:
            last_err = e
            conn.close()
            time.sleep(min(0.5, 0.05 * (2 ** attempt)))
    raise RuntimeError(f"{path} exhausted retries: {last_err}")


def set_mode_env(bucket_suffix, env_dict):
    pairs = [f"BUCKET_URL=r2://proof-bucket/{PREFIX_BASE}-{bucket_suffix}"]
    for key, val in env_dict.items():
        if val is None:
            pairs.append(f"{key}-")
        else:
            pairs.append(f"{key}={val}")
    print(f"\n=== Rolling deployment/godo to mode={bucket_suffix} ===")
    k("set", "env", "deployment/godo", *pairs)
    k("rollout", "status", "deployment/godo", "--timeout=180s", timeout=200)
    # Give peer discovery a moment to settle across all 3 pods.
    time.sleep(4)


def docker_stats_snapshot():
    res = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    rows = []
    if res.returncode == 0:
        for line in res.stdout.splitlines():
            try:
                obj = json.loads(line)
                if CLUSTER_NAME in obj.get("Name", ""):
                    rows.append({
                        "name": obj["Name"],
                        "cpu": obj["CPUPerc"],
                        "mem": obj["MemUsage"],
                        "net": obj["NetIO"],
                        "pids": obj["PIDs"],
                    })
            except json.JSONDecodeError:
                pass
    return rows


def collect_pprof(pf, label):
    if not pf.pod_ports:
        return {}
    pod, port = sorted(pf.pod_ports.items())[0]
    out = {"pod": pod}
    with tempfile.TemporaryDirectory() as td:
        for kind, url in [
            ("cpu", f"http://127.0.0.1:{port}/debug/pprof/profile?seconds=8"),
            ("heap", f"http://127.0.0.1:{port}/debug/pprof/heap"),
            ("goroutine", f"http://127.0.0.1:{port}/debug/pprof/goroutine"),
        ]:
            path = os.path.join(td, f"{label}-{kind}.pb.gz")
            try:
                with urllib.request.urlopen(url, timeout=20) as resp:
                    with open(path, "wb") as f:
                        f.write(resp.read())
                top = subprocess.run(
                    ["go", "tool", "pprof", "-top", "-nodecount=12", path],
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                out[kind] = top.stdout.strip() if top.returncode == 0 else top.stderr.strip()
            except Exception as e:
                out[kind] = f"error: {e}"
    return out


def run_doctl_export(bucket_suffix, actor_id, pf, extra_args, out_file):
    env = os.environ.copy()
    env.update({
        "SSL_CERT_FILE": CA_CRT,
        "BUCKET_URL": f"r2://proof-bucket/{PREFIX_BASE}-{bucket_suffix}",
        "R2_ACCESS_KEY_ID": R2_KEY,
        "R2_SECRET_ACCESS_KEY": R2_SECRET,
        "R2_ENDPOINT": f"https://127.0.0.1:{pf.miniflare_port}/cdn-cgi/local/r2/s3/",
    })
    cmd = [
        DOCTL_BIN,
        "export",
        "counter",
        actor_id,
        *extra_args,
        "-o", out_file,
    ]
    res = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=60)
    if res.returncode != 0:
        raise RuntimeError(f"doctl failed: {' '.join(cmd)}\n{res.stderr}\n{res.stdout}")
    con = sqlite3.connect(out_file)
    try:
        (val,) = con.execute("SELECT n FROM counter").fetchone()
        (integrity,) = con.execute("PRAGMA integrity_check").fetchone()
    finally:
        con.close()
    return {"value": val, "integrity": integrity, "stdout": res.stdout.strip()}


def bench_warm_single(pf, actor, count=40, prefix="ws"):
    # Warm up actor (1st write creates schema/baseline).
    invoke(actor, "increment", key=f"{prefix}-warmup")
    before = scrape_metrics(pf)
    lats = []
    t0 = time.perf_counter()
    for i in range(1, count + 1):
        v, ms, prov = invoke(actor, "increment", key=f"{prefix}-{i}")
        assert v == i + 1, f"expected {i+1}, got {v}"
        lats.append(ms)
    elapsed = time.perf_counter() - t0
    d = diff_metrics(before, scrape_metrics(pf))
    return {
        "ops": count,
        "elapsed_s": round(elapsed, 3),
        "rps": round(count / elapsed, 2),
        "p50_ms": percentile(lats, 0.50),
        "p95_ms": percentile(lats, 0.95),
        "p99_ms": percentile(lats, 0.99),
        "puts_per_op": round(d["puts"] / count, 3),
        "gets_per_op": round(d["gets"] / count, 3),
        "lists_per_op": round(d["lists"] / count, 3),
        "store_delta": d,
    }


def bench_hot_batch(pf, actor, workers=8, per_worker=20, prefix="hb"):
    invoke(actor, "increment", key=f"{prefix}-warmup")
    total = workers * per_worker
    before = scrape_metrics(pf)
    lats = []
    lock = threading.Lock()
    stop_prof = threading.Event()
    prof_holder = {}

    def bg_profile():
        time.sleep(0.3)
        if not stop_prof.is_set():
            prof_holder["pprof"] = collect_pprof(pf, prefix)

    def run_worker(wid):
        for i in range(per_worker):
            _, ms, _ = invoke(actor, "increment", key=f"{prefix}-{wid}-{i}", timeout=30)
            with lock:
                lats.append(ms)

    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(run_worker, w) for w in range(workers)]
        for f in futs:
            f.result()
    elapsed = time.perf_counter() - t0
    stop_prof.set()
    d = diff_metrics(before, scrape_metrics(pf))
    final_val, _, _ = invoke(actor, "get")
    assert final_val == total + 1, f"expected {total+1}, got {final_val}"
    return {
        "ops": total,
        "elapsed_s": round(elapsed, 3),
        "rps": round(total / elapsed, 2),
        "p50_ms": percentile(lats, 0.50),
        "p95_ms": percentile(lats, 0.95),
        "p99_ms": percentile(lats, 0.99),
        "puts_per_op": round(d["puts"] / total, 3),
        "gets_per_op": round(d["gets"] / total, 3),
        "lists_per_op": round(d["lists"] / total, 3),
        "store_delta": d,
    }


def bench_warm_reads(pf, actor, count=40):
    invoke(actor, "increment", key="wr-warmup")
    before = scrape_metrics(pf)
    lats = []
    t0 = time.perf_counter()
    for _ in range(count):
        v, ms, _ = invoke(actor, "get")
        assert v >= 1
        lats.append(ms)
    elapsed = time.perf_counter() - t0
    d = diff_metrics(before, scrape_metrics(pf))
    return {
        "ops": count,
        "elapsed_s": round(elapsed, 3),
        "rps": round(count / elapsed, 2),
        "p50_ms": percentile(lats, 0.50),
        "p95_ms": percentile(lats, 0.95),
        "p99_ms": percentile(lats, 0.99),
        "puts_per_op": round(d["puts"] / count, 3),
        "gets_per_op": round(d["gets"] / count, 3),
        "lists_per_op": round(d["lists"] / count, 3),
        "store_delta": d,
    }


def bench_cold_open_fresh(pf, actor):
    b1 = scrape_metrics(pf)
    v0, r_ms, _ = invoke(actor, "get")
    assert v0 == 0, f"expected 0 on absent actor, got {v0}"
    d_read = diff_metrics(b1, scrape_metrics(pf))
    b2 = scrape_metrics(pf)
    v1, w_ms, _ = invoke(actor, "increment", key="cf-1")
    assert v1 == 1, f"expected 1 on first write, got {v1}"
    d_write = diff_metrics(b2, scrape_metrics(pf))
    return {
        "cold_read_ms": round(r_ms, 2),
        "cold_read_delta": d_read,
        "first_write_ms": round(w_ms, 2),
        "first_write_delta": d_write,
    }


def bench_restore_and_pitr(pf, bucket_suffix, actor, total=100, do_export=False):
    mid_time = None
    for i in range(1, total + 1):
        v, _, _ = invoke(actor, "increment", key=f"rst-{i}")
        assert v == i, f"expected {i}, got {v}"
        if i == 50:
            # Exceed conservative r2ClockError (1s) so entry 50's observed_ns + 1s < mid_time.
            time.sleep(1.5)
            mid_time = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            time.sleep(0.2)

    # Wait for idle DB eviction (IDLE_DB_CLOSE_DELAY_S=5).
    time.sleep(7)
    before = scrape_metrics(pf)
    v_after, restore_ms, _ = invoke(actor, "get")
    assert v_after == total, f"post-restore expected {total}, got {v_after}"
    d_restore = diff_metrics(before, scrape_metrics(pf))

    # Verify exact idempotency replay after restore.
    v_rep, _, _ = invoke(actor, "increment", key="rst-10")
    assert v_rep == 10, f"replay rst-10 expected 10, got {v_rep}"

    res = {
        "mutations": total,
        "restore_ms": round(restore_ms, 2),
        "restore_delta": d_restore,
        "replay_ok": True,
    }
    if do_export:
        with tempfile.TemporaryDirectory() as td:
            res["export_latest"] = run_doctl_export(
                bucket_suffix, actor, pf, [], os.path.join(td, "latest.sqlite")
            )
            assert res["export_latest"]["value"] == total
            res["export_txid50"] = run_doctl_export(
                bucket_suffix, actor, pf, ["--at-txid", "50"], os.path.join(td, "txid50.sqlite")
            )
            assert res["export_txid50"]["value"] == 50
            res["export_time"] = run_doctl_export(
                bucket_suffix, actor, pf, ["--at-time", mid_time], os.path.join(td, "time50.sqlite")
            )
            assert 45 <= res["export_time"]["value"] <= 55, f"unexpected time export: {res['export_time']}"
    return res


def bench_idle_fleet(pf, seconds=15):
    before = scrape_metrics(pf)
    time.sleep(seconds)
    after = scrape_metrics(pf)
    d = diff_metrics(before, after)
    return {
        "window_s": seconds,
        "puts_per_s": round(d["puts"] / seconds, 3),
        "gets_per_s": round(d["gets"] / seconds, 3),
        "lists_per_s": round(d["lists"] / seconds, 3),
        "goroutines_total": after["goroutines"],
        "open_fds_total": after["open_fds"],
        "clock_skew_max_s": after["clock_skew_max"],
        "store_delta": d,
    }


def bench_write_behind(pf):
    actor = "wb-main"
    # First write migrates schema (durable barrier).
    v1, _, p1 = invoke(actor, "increment", key="wb-1")
    assert v1 == 1
    before = scrape_metrics(pf)
    provisional_seen = 0
    lats = []
    for i in range(2, 22):
        v, ms, prov = invoke(actor, "increment", key=f"wb-{i}")
        assert v == i, f"expected {i}, got {v}"
        if prov:
            provisional_seen += 1
        lats.append(ms)
    d_buf = diff_metrics(before, scrape_metrics(pf))
    # Verify graceful SIGTERM drain persists buffered writes.
    actor_drain = "wb-drain"
    v_d1, _, _ = invoke(actor_drain, "increment", key="wbd-1")
    assert v_d1 == 1
    for i in range(2, 12):
        v, _, _ = invoke(actor_drain, "increment", key=f"wbd-{i}")
        assert v == i
    pods = list_pods()
    # Roll pods gracefully (SIGTERM) and verify all 11 writes survived.
    k("rollout", "restart", "deployment/godo")
    k("rollout", "status", "deployment/godo", "--timeout=180s", timeout=200)
    time.sleep(3)
    pf.start()
    val_after_drain, _, _ = invoke(actor_drain, "get")
    assert val_after_drain == 11, f"expected 11 after graceful SIGTERM drain, got {val_after_drain}"

    # Verify abrupt SIGKILL bounded loss and clean recovery.
    actor_kill = "wb-kill"
    invoke(actor_kill, "increment", key="wbk-1")
    for i in range(2, 8):
        invoke(actor_kill, "increment", key=f"wbk-{i}")
    # Wait > window for durable flush? No, force-kill immediately to verify clean recovery.
    target_pod = list_pods()[0]
    k("delete", "pod", target_pod, "--grace-period=0", "--force")
    k("rollout", "status", "deployment/godo", "--timeout=180s", timeout=200)
    time.sleep(5)
    pf.start()
    val_after_kill, _, _ = invoke(actor_kill, "get", retries=50)
    assert 1 <= val_after_kill <= 7, f"unexpected value after SIGKILL: {val_after_kill}"

    puts_per_op = round(d_buf["puts"] / 20.0, 3)
    gets_per_op = round(d_buf["gets"] / 20.0, 3)
    lists_per_op = round(d_buf["lists"] / 20.0, 3)
    return {
        "buffered_ops": 20,
        "provisional_replies": provisional_seen,
        "p50_ms": percentile(lats, 0.50),
        "p95_ms": percentile(lats, 0.95),
        "p99_ms": percentile(lats, 0.99),
        "puts_per_op": puts_per_op,
        "gets_per_op": gets_per_op,
        "lists_per_op": lists_per_op,
        "projected_cost": proj_costs(puts_per_op, gets_per_op, lists_per_op),
        "buffer_store_delta": d_buf,
        "sigterm_drain_persisted": val_after_drain,
        "sigkill_recovered_value": val_after_kill,
    }


def proj_costs(puts_per_op, gets_per_op, lists_per_op=0.0):
    # Per 1M mutations: R2 ($4.50/M A, $0.36/M B), S3 ($5.00/M PUT/LIST, $0.40/M GET), Azure ($6.50/M PUT, $0.50/M GET).
    class_a = puts_per_op + lists_per_op
    r2 = class_a * 4.50 + gets_per_op * 0.36
    s3 = class_a * 5.00 + gets_per_op * 0.40
    az = class_a * 6.50 + gets_per_op * 0.50
    return {"r2_usd_per_m": round(r2, 2), "s3_usd_per_m": round(s3, 2), "az_usd_per_m": round(az, 2)}


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    results = {"cluster": CLUSTER_NAME, "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(), "modes": {}}
    pf = PortForwards()
    try:
        # ---------------- Mode 1: Baseline (v1 PITR) ----------------
        set_mode_env("baseline", {
            "JOURNAL_ENABLED": None,
            "JOURNAL_INLINE": None,
            "OPEN_FRESH": None,
            "ALARM_SHARDS": None,
            "ALARM_REPAIR_INTERVAL_S": None,
            "LEASE_BOUNDED_READS": None,
            "WRITE_BEHIND_WINDOWS": None,
            "GROUP_COMMIT_WINDOW_MS": "0",
        })
        pf.start()
        b_res = {}
        b_res["warm_single"] = bench_warm_single(pf, "b-single", count=40, prefix="bs")
        b_res["warm_single"]["projected_cost"] = proj_costs(
            b_res["warm_single"]["puts_per_op"], b_res["warm_single"]["gets_per_op"], b_res["warm_single"]["lists_per_op"]
        )
        b_res["warm_reads"] = bench_warm_reads(pf, "b-reads", count=40)
        b_res["cold_open_fresh"] = bench_cold_open_fresh(pf, "b-cold")
        b_res["idle_fleet"] = bench_idle_fleet(pf, seconds=15)
        b_res["docker_stats"] = docker_stats_snapshot()

        # Baseline hot batched (GROUP_COMMIT_WINDOW_MS=10).
        set_mode_env("baseline-batched", {
            "GROUP_COMMIT_WINDOW_MS": "10",
        })
        pf.start()
        b_res["hot_batch"] = bench_hot_batch(pf, "b-hot", workers=8, per_worker=20, prefix="bh")
        b_res["hot_batch"]["projected_cost"] = proj_costs(
            b_res["hot_batch"]["puts_per_op"], b_res["hot_batch"]["gets_per_op"], b_res["hot_batch"]["lists_per_op"]
        )
        b_res["pprof"] = collect_pprof(pf, "baseline")
        results["modes"]["baseline"] = b_res
        print("Baseline complete:", json.dumps({k: v for k, v in b_res.items() if k not in ("pprof", "docker_stats")}, indent=2))

        # ---------------- Mode 2: Optimized (v2 journal + inline + open-fresh + lease-bounded) ----------------
        set_mode_env("optimized", {
            "JOURNAL_ENABLED": "1",
            "JOURNAL_INLINE": "1",
            "OPEN_FRESH": "1",
            "ALARM_SHARDS": "1",
            "ALARM_REPAIR_INTERVAL_S": "3600",
            "LEASE_BOUNDED_READS": "1",
            "WRITE_BEHIND_WINDOWS": None,
            "GROUP_COMMIT_WINDOW_MS": "0",
        })
        pf.start()
        o_res = {}
        o_res["warm_single"] = bench_warm_single(pf, "o-single", count=40, prefix="os")
        o_res["warm_single"]["projected_cost"] = proj_costs(
            o_res["warm_single"]["puts_per_op"], o_res["warm_single"]["gets_per_op"], o_res["warm_single"]["lists_per_op"]
        )
        o_res["warm_reads"] = bench_warm_reads(pf, "o-reads", count=40)
        o_res["cold_open_fresh"] = bench_cold_open_fresh(pf, "o-cold")
        o_res["restore_and_pitr"] = bench_restore_and_pitr(pf, "optimized", "o-restore", total=100, do_export=True)
        o_res["idle_fleet"] = bench_idle_fleet(pf, seconds=15)
        o_res["docker_stats"] = docker_stats_snapshot()

        # Optimized hot batched (GROUP_COMMIT_WINDOW_MS=10).
        set_mode_env("optimized-batched", {
            "GROUP_COMMIT_WINDOW_MS": "10",
        })
        pf.start()
        o_res["hot_batch"] = bench_hot_batch(pf, "o-hot", workers=8, per_worker=20, prefix="oh")
        o_res["hot_batch"]["projected_cost"] = proj_costs(
            o_res["hot_batch"]["puts_per_op"], o_res["hot_batch"]["gets_per_op"], o_res["hot_batch"]["lists_per_op"]
        )
        # Profile while running sustained concurrent load.
        prof_stop = threading.Event()
        def load_gen():
            idx = 0
            while not prof_stop.is_set():
                idx += 1
                try:
                    invoke("o-prof", "increment", key=f"op-{idx}", timeout=10, retries=2)
                except Exception:
                    pass
        t = threading.Thread(target=load_gen, daemon=True)
        t.start()
        o_res["pprof"] = collect_pprof(pf, "optimized")
        prof_stop.set()
        t.join(timeout=5)
        results["modes"]["optimized"] = o_res
        print("Optimized complete:", json.dumps({k: v for k, v in o_res.items() if k not in ("pprof", "docker_stats")}, indent=2))

        # ---------------- Mode 3: Write-Behind (counter: 2s) ----------------
        set_mode_env("writebehind", {
            "WRITE_BEHIND_WINDOWS": '{"counter":"2s"}',
            "GROUP_COMMIT_WINDOW_MS": "10",
        })
        pf.start()
        w_res = bench_write_behind(pf)
        w_res["docker_stats"] = docker_stats_snapshot()
        results["modes"]["write_behind"] = w_res
        print("Write-behind complete:", json.dumps({k: v for k, v in w_res.items() if k != "docker_stats"}, indent=2))

    finally:
        pf.stop()

    out_json = os.path.join(OUT_DIR, "results.json")
    with open(out_json, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    print(f"\nSaved benchmark results to {out_json}")


if __name__ == "__main__":
    main()
