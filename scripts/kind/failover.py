"""High-concurrency 3-replica K8s failover harness.

Drives concurrent LB and non-owner proxy traffic against a single counter actor
across three owner fault scenarios:
  1. Clean pod termination (kubectl delete pod <owner>)
  2. Rolling deployment restart (kubectl rollout restart deployment/godo)
  3. Hard container crash (SIGKILL via containerd ctr)

Records raw first-attempt outcomes, latency percentiles, idempotent client
retries, per-reader monotonicity, manifest transitions, and per-pod Prometheus
peer-forward / object-store counters.
"""
import collections
import contextlib
import http.client
import json
import os
import pathlib
import re
import statistics
import sys
import threading
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import cluster_client
import common
from history import History

ACTOR = os.environ.get("FAILOVER_ACTOR", "actor1")
LB_WRITERS = int(os.environ.get("FAILOVER_LB_WRITERS", "12"))
LB_READERS = int(os.environ.get("FAILOVER_LB_READERS", "12"))
PROXY_WRITERS = int(os.environ.get("FAILOVER_PROXY_WRITERS", "4"))
PROXY_READERS = int(os.environ.get("FAILOVER_PROXY_READERS", "4"))
INTERVAL_S = int(os.environ.get("FAILOVER_INTERVAL_MS", "50")) / 1000.0
WARMUP_S = float(os.environ.get("FAILOVER_WARMUP_S", "5"))
POST_FAULT_S = float(os.environ.get("FAILOVER_POST_FAULT_S", "40"))
ROLLOUT_TAIL_S = float(os.environ.get("FAILOVER_ROLLOUT_TAIL_S", "25"))
RESULTS_PATH = os.environ.get("FAILOVER_RESULTS", "")
history = History()

k = common.kubectl
run = common.run
forward = common.port_forward

_METRIC_LINE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+([0-9eE.+\-]+)$')
_LABEL_PAIR = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="([^"]*)"')


def parse_prometheus_metrics(text):
    """Extract forward/invoke operation counts and store request counts from /metrics."""
    ops = collections.Counter()
    store_ops = collections.Counter()
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        m = _METRIC_LINE.match(line.strip())
        if not m:
            continue
        name, raw_labels, raw_val = m.groups()
        if name not in ("godo_operation_seconds_count", "godo_store_requests_total"):
            continue
        labels = dict(_LABEL_PAIR.findall(raw_labels or ""))
        val = int(float(raw_val))
        if name == "godo_operation_seconds_count":
            op = labels.get("operation", "")
            outcome = labels.get("outcome", "")
            if op in ("invoke", "forward"):
                ops[f"{op}:{outcome}"] += val
        elif name == "godo_store_requests_total":
            op = labels.get("operation", "").lower()
            outcome = labels.get("outcome", "")
            if op:
                store_ops[f"{op}:{outcome}"] += val
    return {"ops": dict(ops), "store": dict(store_ops)}


def scrape_cluster_metrics(nodes):
    """Best-effort scrape of /metrics (port 7001) across currently ready pods."""
    total_ops = collections.Counter()
    total_store = collections.Counter()
    per_pod = {}
    for nid, info in nodes.items():
        try:
            with forward(info["pod"], 7001) as addr:
                conn = http.client.HTTPConnection(addr, timeout=4)
                try:
                    conn.request("GET", "/metrics")
                    resp = conn.getresponse()
                    body = resp.read().decode("utf-8", errors="replace")
                finally:
                    conn.close()
            parsed = parse_prometheus_metrics(body)
            per_pod[nid[:8]] = parsed
            total_ops.update(parsed["ops"])
            total_store.update(parsed["store"])
        except Exception:
            continue
    return {"total_ops": dict(total_ops), "total_store": dict(total_store), "per_pod": per_pod}


def raw_post(address, path, key=None, timeout=12.0):
    """Single fresh-socket HTTP POST (no client-side retry)."""
    t0 = time.monotonic()
    conn = http.client.HTTPConnection(address, timeout=timeout)
    headers = {"Connection": "close"}
    if key is not None:
        headers["Idempotency-Key"] = key
    returned = history.call(ACTOR, key)
    try:
        conn.request("POST", path, headers=headers)
        resp = conn.getresponse()
        body = resp.read().decode("utf-8", errors="replace").strip()
        returned(resp.status, int(body) if resp.status == 200 else 0)
        lat = (time.monotonic() - t0) * 1000.0
        return (resp.status == 200, str(resp.status), body, lat)
    except Exception as exc:
        returned(0)
        lat = (time.monotonic() - t0) * 1000.0
        return (False, f"ERR:{type(exc).__name__}", str(exc), lat)
    finally:
        conn.close()


def percentile(sorted_vals, p):
    if not sorted_vals:
        return None
    idx = min(len(sorted_vals) - 1, int(p * (len(sorted_vals) - 1)))
    return round(sorted_vals[idx], 1)


def summarize_records(records):
    if not records:
        return {"total": 0}
    ok_recs = [r for r in records if r["ok"]]
    err_recs = [r for r in records if not r["ok"]]
    codes = collections.Counter(r["code"] for r in records)
    lats = sorted(r["lat_ms"] for r in ok_recs)
    slow_200 = [r for r in ok_recs if r["lat_ms"] >= 200.0]
    slow_1000 = [r for r in ok_recs if r["lat_ms"] >= 1000.0]
    post_err = [r for r in err_recs if r["t"] >= 0.0]
    return {
        "total": len(records),
        "ok": len(ok_recs),
        "err": len(err_recs),
        "error_rate_pct": round(100.0 * len(err_recs) / len(records), 2),
        "codes": dict(codes),
        "p50_ms": round(statistics.median(lats), 1) if lats else None,
        "p95_ms": percentile(lats, 0.95),
        "p99_ms": percentile(lats, 0.99),
        "max_ok_ms": round(lats[-1], 1) if lats else None,
        "slow_ok_ge_200ms": len(slow_200),
        "slow_ok_ge_1000ms": len(slow_1000),
        "slow_ok_window_t": (
            [round(min(r["t"] for r in slow_200), 2), round(max(r["t"] for r in slow_200), 2)]
            if slow_200 else None
        ),
        "err_window_t": (
            [round(min(r["t"] for r in post_err), 2), round(max(r["t"] for r in post_err), 2)]
            if post_err else None
        ),
    }


def check_per_reader_monotonicity(records_by_worker):
    """Verify every individual sequential reader never observes a counter regression."""
    violations = []
    for worker_id, recs in records_by_worker.items():
        last_val = -1
        for r in recs:
            val = r.get("val")
            if val is None:
                continue
            if val < last_val:
                violations.append({
                    "worker": worker_id,
                    "t": r.get("t"),
                    "got": val,
                    "prev": last_val,
                })
            else:
                last_val = val
    return violations


def check_exact_once(final_counter, committed_keys):
    total_committed = len(committed_keys)
    unique_vals = len(set(committed_keys.values()))
    return {
        "final_counter": final_counter,
        "total_committed_unique_keys": total_committed,
        "unique_counter_values_observed": unique_vals,
        "exact_once_match": (final_counter == total_committed == unique_vals),
    }


def get_fixture_state(fixture_addr):
    return cluster_client.fixture_request(fixture_addr, "state")


def get_members(fixture_addr, count=3):
    def check():
        pods = json.loads(k("get", "pods", "-l", "app=godo", "-ojson"))["items"]
        candidates = []
        for pod in pods:
            st = pod["status"]
            if pod["metadata"].get("deletionTimestamp"):
                continue
            cs = st.get("containerStatuses", [])
            if not cs or not cs[0].get("ready"):
                continue
            name = pod["metadata"]["name"]
            try:
                log = k("logs", name, "-c", "godo")
            except Exception:
                continue
            m = re.search(r"peer ([0-9a-f]{32}) ", log)
            if not m:
                continue
            candidates.append((pod, m[1]))
        if len(candidates) != count:
            return None
        beats = get_fixture_state(fixture_addr)["nodes"]
        found = {}
        for pod, node_id in candidates:
            st = pod["status"]
            beat = beats.get(node_id)
            if not beat or beat.get("address") != st["podIP"] + ":7000":
                return None
            found[node_id] = {
                "pod": pod["metadata"]["name"],
                "worker": pod["spec"]["nodeName"],
                "ip": st["podIP"],
                "cid": st["containerStatuses"][0]["containerID"].split("//")[1],
                "restarts": st["containerStatuses"][0].get("restartCount", 0),
            }
        if len(found) == count:
            return found
        return None

    return common.wait_until(check, seconds=120)


class FailoverRunner:
    def __init__(self, service_addr, fixture_addr, committed_keys):
        self.service_addr = service_addr
        self.fixture_addr = fixture_addr
        self.committed_keys = committed_keys
        self.lock = threading.Lock()
        self.monotonic_violations = []

    def run_scenario(
        self,
        name,
        trigger_fn,
        post_duration_s,
        lb_writers,
        lb_readers,
        non_owner_addr=None,
        proxy_writers=0,
        proxy_readers=0,
        wait_done_fn=None,
    ):
        total_conc = lb_writers + lb_readers + (proxy_writers + proxy_readers if non_owner_addr else 0)
        print(f"\n{'='*76}\nSCENARIO: {name} (concurrency={total_conc}: "
              f"lb_w={lb_writers}, lb_r={lb_readers}, "
              f"prox_w={proxy_writers if non_owner_addr else 0}, "
              f"prox_r={proxy_readers if non_owner_addr else 0})\n{'='*76}")

        stop_ev = threading.Event()
        t_fault = {"val": None}
        lb_w_recs = []
        lb_r_recs = []
        prox_w_recs = []
        prox_r_recs = []
        readers_by_worker = collections.defaultdict(list)
        retries_done = []
        timeline = []
        rec_lock = threading.Lock()

        start_state = get_fixture_state(self.fixture_addr)
        start_actor = start_state["actors"][ACTOR]

        def rel_t():
            now = time.monotonic()
            return (now - t_fault["val"]) if t_fault["val"] is not None else -1.0

        def write_worker(label, addr, out_list):
            seq = 0
            while not stop_ev.is_set():
                seq += 1
                key = f"{name}-{label}-{seq}"
                t_req = rel_t()
                ok, code, body, lat = raw_post(
                    addr, f"/v1/actors/counter/{ACTOR}/increment", key=key, timeout=12.0
                )
                rec = {
                    "t": round(t_req, 3),
                    "ok": ok,
                    "code": code,
                    "lat_ms": round(lat, 1),
                    "key": key,
                    "val": int(body) if ok and body.isdigit() else None,
                }
                with rec_lock:
                    out_list.append(rec)
                if ok and body.isdigit():
                    with self.lock:
                        self.committed_keys[key] = int(body)
                else:
                    # Retry with SAME Idempotency-Key to prove exact-once recovery
                    retry_attempts = 0
                    retry_t0 = time.monotonic()
                    while True:
                        retry_attempts += 1
                        time.sleep(0.25)
                        rok, rcode, rbody, _ = raw_post(
                            addr, f"/v1/actors/counter/{ACTOR}/increment", key=key, timeout=12.0
                        )
                        if rok and rbody.isdigit():
                            recovered_val = int(rbody)
                            with self.lock:
                                self.committed_keys[key] = recovered_val
                            with rec_lock:
                                retries_done.append({
                                    "worker": label,
                                    "key": key,
                                    "first_t": round(t_req, 2),
                                    "first_code": code,
                                    "recovered_t": round(rel_t(), 2),
                                    "attempts": retry_attempts,
                                    "val": recovered_val,
                                })
                            break
                        if time.monotonic() - retry_t0 > 75.0:
                            with rec_lock:
                                retries_done.append({
                                    "worker": label,
                                    "key": key,
                                    "first_t": round(t_req, 2),
                                    "first_code": code,
                                    "recovered_t": None,
                                    "attempts": retry_attempts,
                                    "last_code": rcode,
                                })
                            break
                if INTERVAL_S > 0:
                    time.sleep(INTERVAL_S)

        def read_worker(label, addr, out_list):
            local_recs = []
            while not stop_ev.is_set():
                t_req = rel_t()
                ok, code, body, lat = raw_post(
                    addr, f"/v1/actors/counter/{ACTOR}/get", key=None, timeout=12.0
                )
                val = int(body) if ok and body.isdigit() else None
                rec = {
                    "t": round(t_req, 3),
                    "ok": ok,
                    "code": code,
                    "lat_ms": round(lat, 1),
                    "val": val,
                }
                local_recs.append(rec)
                with rec_lock:
                    out_list.append(rec)
                if INTERVAL_S > 0:
                    time.sleep(INTERVAL_S)
            with rec_lock:
                readers_by_worker[label] = local_recs

        def observer():
            last_snap = None
            while not stop_ev.is_set():
                try:
                    st = get_fixture_state(self.fixture_addr)
                    act = st["actors"].get(ACTOR, {})
                    nodes_st = {
                        nid[:8]: {
                            "draining": bool(b.get("draining")),
                            "stopped": bool(b.get("stopped")),
                        }
                        for nid, b in st.get("nodes", {}).items()
                    }
                    snap = (
                        act.get("owner", "")[:8],
                        act.get("epoch"),
                        st.get("releases", {}).get(ACTOR),
                        json.dumps(nodes_st, sort_keys=True),
                    )
                    if snap != last_snap:
                        event = {
                            "t": round(rel_t(), 2),
                            "owner": act.get("owner", "")[:8],
                            "epoch": act.get("epoch"),
                            "released_epoch": st.get("releases", {}).get(ACTOR),
                            "nodes": nodes_st,
                        }
                        timeline.append(event)
                        print(
                            f"  [t={event['t']:>6.2f}s] owner={event['owner']} "
                            f"epoch={event['epoch']} rel={event['released_epoch']}"
                        )
                        last_snap = snap
                except Exception as exc:
                    print(f"  [observer err] {exc}")
                time.sleep(0.5)

        threads = [threading.Thread(target=observer, daemon=True)]
        for i in range(lb_writers):
            threads.append(threading.Thread(target=write_worker, args=(f"lbw{i}", self.service_addr, lb_w_recs), daemon=True))
        for i in range(lb_readers):
            threads.append(threading.Thread(target=read_worker, args=(f"lbr{i}", self.service_addr, lb_r_recs), daemon=True))
        if non_owner_addr:
            for i in range(proxy_writers):
                threads.append(threading.Thread(target=write_worker, args=(f"proxw{i}", non_owner_addr, prox_w_recs), daemon=True))
            for i in range(proxy_readers):
                threads.append(threading.Thread(target=read_worker, args=(f"proxr{i}", non_owner_addr, prox_r_recs), daemon=True))

        for th in threads:
            th.start()

        time.sleep(WARMUP_S)
        t_fault["val"] = time.monotonic()
        print(f"  >>> [t=  0.00s] TRIGGERING FAULT: {name}")
        trigger_info = trigger_fn()
        print(f"  >>> [t={rel_t():>6.2f}s] Fault trigger returned: {trigger_info}")

        if wait_done_fn is not None:
            wait_done_fn()
            print(f"  >>> [t={rel_t():>6.2f}s] wait_done_fn completed; running {post_duration_s}s tail...")
            time.sleep(post_duration_s)
        else:
            time.sleep(post_duration_s)

        stop_ev.set()
        for th in threads:
            th.join(timeout=85.0)

        end_state = get_fixture_state(self.fixture_addr)
        end_actor = end_state["actors"][ACTOR]

        violations = check_per_reader_monotonicity(readers_by_worker)
        for v in violations:
            v["scenario"] = name
        self.monotonic_violations.extend(violations)

        post_lb_w = [r for r in lb_w_recs if r["t"] >= 0]
        post_lb_r = [r for r in lb_r_recs if r["t"] >= 0]
        post_pw = [r for r in prox_w_recs if r["t"] >= 0]
        post_pr = [r for r in prox_r_recs if r["t"] >= 0]

        recovered_times = [r["recovered_t"] for r in retries_done if r["recovered_t"] is not None]
        unrecovered = [r for r in retries_done if r["recovered_t"] is None]

        res = {
            "scenario": name,
            "concurrency": total_conc,
            "before": {"owner": start_actor["owner"][:8], "epoch": start_actor["epoch"]},
            "after": {"owner": end_actor["owner"][:8], "epoch": end_actor["epoch"]},
            "lb_writes_post": summarize_records(post_lb_w),
            "lb_reads_post": summarize_records(post_lb_r),
            "proxy_writes_post": summarize_records(post_pw) if non_owner_addr else None,
            "proxy_reads_post": summarize_records(post_pr) if non_owner_addr else None,
            "client_retries_summary": {
                "total": len(retries_done),
                "unrecovered": len(unrecovered),
                "first_recovered_t": min(recovered_times) if recovered_times else None,
                "last_recovered_t": max(recovered_times) if recovered_times else None,
            },
            "per_reader_monotonic_violations": len(violations),
            "timeline": timeline,
            "sample_errors": {
                "lb_writes": [r for r in post_lb_w if not r["ok"]][:10],
                "lb_reads": [r for r in post_lb_r if not r["ok"]][:10],
                "proxy_writes": [r for r in post_pw if not r["ok"]][:10],
                "proxy_reads": [r for r in post_pr if not r["ok"]][:10],
            },
            "sample_slow_ok": {
                "lb_writes": sorted([r for r in post_lb_w if r["ok"] and r["lat_ms"] >= 200], key=lambda x: -x["lat_ms"])[:10],
                "lb_reads": sorted([r for r in post_lb_r if r["ok"] and r["lat_ms"] >= 200], key=lambda x: -x["lat_ms"])[:10],
                "proxy_writes": sorted([r for r in post_pw if r["ok"] and r["lat_ms"] >= 200], key=lambda x: -x["lat_ms"])[:10],
            },
        }
        print(f"  LB writes (post-fault):    {res['lb_writes_post']}")
        print(f"  LB reads (post-fault):     {res['lb_reads_post']}")
        if non_owner_addr:
            print(f"  Proxy writes (post-fault): {res['proxy_writes_post']}")
            print(f"  Proxy reads (post-fault):  {res['proxy_reads_post']}")
        print(f"  Client retries: {res['client_retries_summary']} | Per-reader monotonic violations: {len(violations)}")
        assert len(unrecovered) == 0, f"unrecovered writes in {name}: {unrecovered[:5]}"
        return res


def main():
    service_addr, _control_node, ledger = sys.argv[1:4]
    checker = pathlib.Path(ledger).with_name("checkhistory")
    with forward("miniflare", 8888) as fixture_addr, history.checked(checker):
        nodes = get_members(fixture_addr, 3)
        print("Initial 3 replicas:")
        for nid, info in nodes.items():
            print(f"  boot={nid[:8]} pod={info['pod']} worker={info['worker']} ip={info['ip']}")

        ok, code, body, _ = raw_post(service_addr, f"/v1/actors/counter/{ACTOR}/increment", key="seed-0")
        assert ok and body == "1", (ok, code, body)
        committed_keys = {"seed-0": 1}

        st = get_fixture_state(fixture_addr)
        owner_id = st["actors"][ACTOR]["owner"]
        owner_pod = nodes[owner_id]
        non_owner_id = next(nid for nid in nodes if nid != owner_id)
        non_owner_pod = nodes[non_owner_id]
        print(f"\nSeeded {ACTOR}: owner={owner_id[:8]} ({owner_pod['pod']} on {owner_pod['worker']}), "
              f"epoch={st['actors'][ACTOR]['epoch']}")
        print(f"Dedicated non-owner proxy pod: {non_owner_id[:8]} ({non_owner_pod['pod']})")

        runner = FailoverRunner(service_addr, fixture_addr, committed_keys)
        all_results = {
            "config": {
                "actor": ACTOR,
                "lb_writers": LB_WRITERS,
                "lb_readers": LB_READERS,
                "proxy_writers": PROXY_WRITERS,
                "proxy_readers": PROXY_READERS,
                "interval_ms": int(INTERVAL_S * 1000),
            },
            "initial_nodes": {k_[:8]: v for k_, v in nodes.items()},
            "scenarios": [],
        }

        # Scenario 1: Clean Pod Termination (kubectl delete pod <owner>)
        with forward(non_owner_pod["pod"], 8080) as proxy_addr:
            def trigger_terminate():
                k("delete", "pod", owner_pod["pod"], "--wait=false")
                return f"kubectl delete pod {owner_pod['pod']}"

            res1 = runner.run_scenario(
                "s1_clean_terminate",
                trigger_terminate,
                post_duration_s=POST_FAULT_S,
                lb_writers=LB_WRITERS,
                lb_readers=LB_READERS,
                non_owner_addr=proxy_addr,
                proxy_writers=PROXY_WRITERS,
                proxy_readers=PROXY_READERS,
            )
            all_results["scenarios"].append(res1)

        nodes = get_members(fixture_addr, 3)
        res1["post_metrics"] = scrape_cluster_metrics(nodes)
        st = get_fixture_state(fixture_addr)
        owner_id = st["actors"][ACTOR]["owner"]
        print(f"Post-S1 owner: {owner_id[:8]} ({nodes[owner_id]['pod']}), epoch={st['actors'][ACTOR]['epoch']}")
        print(f"Post-S1 metrics (surviving/new pods): ops={res1['post_metrics']['total_ops']} store={res1['post_metrics']['total_store']}")

        # Scenario 2: Rolling Restart (kubectl rollout restart deployment/godo)
        old_nodes = set(nodes)
        def trigger_rollout():
            k("rollout", "restart", "deployment/godo")
            return "kubectl rollout restart deployment/godo"

        def wait_rollout():
            k("rollout", "status", "deployment/godo", "--timeout=240s", timeout=245)
            common.wait_until(lambda: old_nodes <= {
                nid for nid, beat in get_fixture_state(fixture_addr)["nodes"].items() if beat["stopped"]
            }, seconds=120)

        res2 = runner.run_scenario(
            "s2_rolling_restart",
            trigger_rollout,
            post_duration_s=ROLLOUT_TAIL_S,
            lb_writers=LB_WRITERS,
            lb_readers=LB_READERS,
            non_owner_addr=None,
            wait_done_fn=wait_rollout,
        )
        all_results["scenarios"].append(res2)

        nodes = get_members(fixture_addr, 3)
        res2["post_metrics"] = scrape_cluster_metrics(nodes)
        st = get_fixture_state(fixture_addr)
        owner_id = st["actors"][ACTOR]["owner"]
        owner_pod = nodes[owner_id]
        non_owner_id = next(nid for nid in nodes if nid != owner_id)
        non_owner_pod = nodes[non_owner_id]
        print(f"Post-S2 owner: {owner_id[:8]} ({owner_pod['pod']} on {owner_pod['worker']}), epoch={st['actors'][ACTOR]['epoch']}")
        print(f"Post-S2 metrics (new pods): ops={res2['post_metrics']['total_ops']} store={res2['post_metrics']['total_store']}")

        # Scenario 3: Hard Crash (SIGKILL owner container)
        with forward(non_owner_pod["pod"], 8080) as proxy_addr:
            def trigger_sigkill():
                cluster_client.kill_pod(owner_pod, run_fn=run)
                return f"SIGKILL {owner_pod['pod']} ({owner_pod['cid'][:12]}) on {owner_pod['worker']}"

            res3 = runner.run_scenario(
                "s3_hard_crash_sigkill",
                trigger_sigkill,
                post_duration_s=POST_FAULT_S,
                lb_writers=LB_WRITERS,
                lb_readers=LB_READERS,
                non_owner_addr=proxy_addr,
                proxy_writers=PROXY_WRITERS,
                proxy_readers=PROXY_READERS,
            )
            all_results["scenarios"].append(res3)

        nodes = get_members(fixture_addr, 3)
        res3["post_metrics"] = scrape_cluster_metrics(nodes)
        print(f"Post-S3 metrics: ops={res3['post_metrics']['total_ops']} store={res3['post_metrics']['total_store']}")

        # Final consistency & exact-once verification
        ok, code, body, _ = raw_post(service_addr, f"/v1/actors/counter/{ACTOR}/get", timeout=15.0)
        assert ok and body.isdigit(), (ok, code, body)
        final_val = int(body)
        exact = check_exact_once(final_val, committed_keys)

        keys_list = list(committed_keys.keys())
        sample_keys = [keys_list[0], keys_list[len(keys_list) // 2], keys_list[-1]]
        replay_checks = []
        for sk in sample_keys:
            rok, rcode, rbody, _ = raw_post(
                service_addr, f"/v1/actors/counter/{ACTOR}/increment", key=sk, timeout=15.0
            )
            replay_checks.append({
                "key": sk,
                "expected": committed_keys[sk],
                "got": int(rbody) if rok and rbody.isdigit() else rcode,
            })

        final_st = get_fixture_state(fixture_addr)
        consistency = {
            **exact,
            "per_reader_monotonic_violations": runner.monotonic_violations,
            "idempotency_replays": replay_checks,
            "final_actor": {
                "owner": final_st["actors"][ACTOR]["owner"][:8],
                "epoch": final_st["actors"][ACTOR]["epoch"],
                "generation": final_st["actors"][ACTOR].get("generation"),
                "format": final_st["actors"][ACTOR].get("format", 0),
            },
        }
        all_results["consistency"] = consistency
        print(f"\n{'='*76}\nFINAL CONSISTENCY CHECK\n{'='*76}")
        print(json.dumps(consistency, indent=2))

        if RESULTS_PATH:
            pathlib.Path(RESULTS_PATH).parent.mkdir(parents=True, exist_ok=True)
            with open(RESULTS_PATH, "w", encoding="utf-8") as f:
                json.dump(all_results, f, indent=2)
            print(f"\nWrote full results to {RESULTS_PATH}")

        # Hard correctness invariants
        assert consistency["exact_once_match"], consistency
        assert not consistency["per_reader_monotonic_violations"], consistency["per_reader_monotonic_violations"]
        for chk in replay_checks:
            assert chk["got"] == chk["expected"], chk
        assert final_st["actors"][ACTOR]["epoch"] >= 4, final_st["actors"][ACTOR]
        assert final_st["actors"][ACTOR].get("format") == 2, final_st["actors"][ACTOR]


if __name__ == "__main__":
    main()
