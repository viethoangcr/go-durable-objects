"""Declarative @register scenario registry for the godo kind benchmark suite.

To add a new scenario:
1. Define a function accepting `(env, pf, mode, params)` returning a JSON-serializable dict.
2. Decorate it with `@register("scenario_name")`.
3. Add `"scenario_name"` to any mode's `scenarios` list in `scripts/bench/config.json`.
"""

import concurrent.futures
import datetime
import os
import tempfile
import threading
import time

from scripts.bench.metrics import diff_metrics, percentile, proj_costs, scrape_metrics

SCENARIOS = {}


def register(name):
    """Register a benchmark scenario function under `name`."""
    def decorator(fn):
        SCENARIOS[name] = fn
        return fn
    return decorator


@register("warm_single")
def run_warm_single(env, pf, mode, params):
    """Measure serial mutations against a warm actor."""
    count = int(params.get("warm_single_ops", 40))
    actor = f"{mode['name']}-single"
    prefix = f"{mode['name']}-ws"
    env.invoke(actor, "increment", key=f"{prefix}-warmup")
    before = scrape_metrics(pf.pod_ports)
    lats = []
    t0 = time.perf_counter()
    for i in range(1, count + 1):
        v, ms, _ = env.invoke(actor, "increment", key=f"{prefix}-{i}")
        assert v == i + 1, f"expected {i+1}, got {v}"
        lats.append(ms)
    elapsed = time.perf_counter() - t0
    d = diff_metrics(before, scrape_metrics(pf.pod_ports))
    puts_per_op = round(d["puts"] / count, 3)
    gets_per_op = round(d["gets"] / count, 3)
    lists_per_op = round(d["lists"] / count, 3)
    return {
        "ops": count,
        "elapsed_s": round(elapsed, 3),
        "rps": round(count / elapsed, 2),
        "p50_ms": percentile(lats, 0.50),
        "p95_ms": percentile(lats, 0.95),
        "p99_ms": percentile(lats, 0.99),
        "puts_per_op": puts_per_op,
        "gets_per_op": gets_per_op,
        "lists_per_op": lists_per_op,
        "projected_cost": proj_costs(puts_per_op, gets_per_op, lists_per_op, env.pricing),
        "store_delta": d,
    }


@register("hot_batch")
def run_hot_batch(env, pf, mode, params):
    """Measure concurrent mutations batched onto one hot actor."""
    workers = int(params.get("hot_batch_workers", 8))
    per_worker = int(params.get("hot_batch_per_worker", 20))
    total = workers * per_worker
    actor = f"{mode['name']}-hot"
    prefix = f"{mode['name']}-hb"
    env.invoke(actor, "increment", key=f"{prefix}-warmup")
    before = scrape_metrics(pf.pod_ports)
    lats = []
    lock = threading.Lock()

    def run_worker(wid):
        for i in range(per_worker):
            _, ms, _ = env.invoke(actor, "increment", key=f"{prefix}-{wid}-{i}", timeout=30)
            with lock:
                lats.append(ms)

    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(run_worker, w) for w in range(workers)]
        for fut in futs:
            fut.result()
    elapsed = time.perf_counter() - t0
    d = diff_metrics(before, scrape_metrics(pf.pod_ports))
    final_val, _, _ = env.invoke(actor, "get")
    assert final_val == total + 1, f"expected {total+1}, got {final_val}"
    puts_per_op = round(d["puts"] / total, 3)
    gets_per_op = round(d["gets"] / total, 3)
    lists_per_op = round(d["lists"] / total, 3)
    return {
        "ops": total,
        "elapsed_s": round(elapsed, 3),
        "rps": round(total / elapsed, 2),
        "p50_ms": percentile(lats, 0.50),
        "p95_ms": percentile(lats, 0.95),
        "p99_ms": percentile(lats, 0.99),
        "puts_per_op": puts_per_op,
        "gets_per_op": gets_per_op,
        "lists_per_op": lists_per_op,
        "projected_cost": proj_costs(puts_per_op, gets_per_op, lists_per_op, env.pricing),
        "store_delta": d,
    }


@register("warm_reads")
def run_warm_reads(env, pf, mode, params):
    """Measure repeated clean reads on a warm actor (strong vs lease-bounded)."""
    count = int(params.get("warm_read_ops", 40))
    actor = f"{mode['name']}-reads"
    env.invoke(actor, "increment", key=f"{mode['name']}-wr-warmup")
    before = scrape_metrics(pf.pod_ports)
    lats = []
    t0 = time.perf_counter()
    for _ in range(count):
        v, ms, _ = env.invoke(actor, "get")
        assert v >= 1
        lats.append(ms)
    elapsed = time.perf_counter() - t0
    d = diff_metrics(before, scrape_metrics(pf.pod_ports))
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


@register("cold_open_fresh")
def run_cold_open_fresh(env, pf, mode, _params):
    """Measure cold read on an absent actor followed by its first write."""
    actor = f"{mode['name']}-cold"
    b1 = scrape_metrics(pf.pod_ports)
    v0, r_ms, _ = env.invoke(actor, "get")
    assert v0 == 0, f"expected 0 on absent actor, got {v0}"
    d_read = diff_metrics(b1, scrape_metrics(pf.pod_ports))

    b2 = scrape_metrics(pf.pod_ports)
    v1, w_ms, _ = env.invoke(actor, "increment", key=f"{mode['name']}-cf-1")
    assert v1 == 1, f"expected 1 on first write, got {v1}"
    d_write = diff_metrics(b2, scrape_metrics(pf.pod_ports))
    return {
        # Lease renewals run in the background and may land in either window.
        "cold_read_puts": d_read["puts"] - d_read["by_purpose"].get("put_match:lease", 0),
        "first_write_puts": d_write["puts"] - d_write["by_purpose"].get("put_match:lease", 0),
        "cold_read_ms": round(r_ms, 2),
        "cold_read_delta": d_read,
        "first_write_ms": round(w_ms, 2),
        "first_write_delta": d_write,
    }


@register("restore_and_pitr")
def run_restore_and_pitr(env, pf, mode, params):
    """Write N mutations, wait for idle eviction, verify a cold restore, replay, and doctl PITR exports."""
    total = int(params.get("restore_mutations", 100))
    pitr_txid = int(params.get("restore_pitr_txid", 50))
    clock_sleep_s = float(params.get("restore_clock_sleep_s", 1.5))
    do_export = bool(params.get("do_export", True))
    actor = f"{mode['name']}-restore"
    prefix = f"{mode['name']}-rst"

    mid_time = None
    for i in range(1, total + 1):
        v, _, _ = env.invoke(actor, "increment", key=f"{prefix}-{i}")
        assert v == i, f"expected {i}, got {v}"
        if i == pitr_txid:
            # Stay further than the 1s clock error doctl allows from both writes.
            time.sleep(clock_sleep_s)
            mid_time = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            time.sleep(clock_sleep_s)

    env.wait_released(pf, actor)
    before = scrape_metrics(pf.pod_ports)
    v_after, restore_ms, _ = env.invoke(actor, "get")
    assert v_after == total, f"post-restore expected {total}, got {v_after}"
    d_restore = diff_metrics(before, scrape_metrics(pf.pod_ports))
    for purpose in ("get:restore", "put_match:claim"):
        assert d_restore["by_purpose"].get(purpose, 0) >= 1, f"not a cold restore, no {purpose}: {d_restore}"

    replay_idx = min(10, total)
    v_rep, _, _ = env.invoke(actor, "increment", key=f"{prefix}-{replay_idx}")
    assert v_rep == replay_idx, f"replay {prefix}-{replay_idx} expected {replay_idx}, got {v_rep}"

    res = {
        "mutations": total,
        "pitr_txid": pitr_txid,
        "restore_ms": round(restore_ms, 2),
        "restore_delta": d_restore,
        "replay_ok": True,
    }
    if do_export:
        suffix = mode["bucket_suffix"]
        with tempfile.TemporaryDirectory() as td:
            res["export_latest"] = env.run_doctl_export(
                suffix, actor, pf, [], os.path.join(td, "latest.sqlite")
            )
            assert res["export_latest"]["value"] == total
            res["export_txid50"] = env.run_doctl_export(
                suffix, actor, pf, ["--at-txid", str(pitr_txid)], os.path.join(td, "txid.sqlite")
            )
            assert res["export_txid50"]["value"] == pitr_txid
            res["export_time"] = env.run_doctl_export(
                suffix, actor, pf, ["--at-time", mid_time], os.path.join(td, "time.sqlite")
            )
            assert res["export_time"]["value"] == pitr_txid, f"unexpected time export: {res['export_time']}"
    return res


@register("idle_fleet")
def run_idle_fleet(env, pf, mode, params):
    """Measure background object-store ops, goroutines, FDs, and clock skew while idle."""
    seconds = float(params.get("idle_window_s", 15))
    # Earlier scenarios leave warm actors, whose eviction is not idle overhead.
    if any(actor.startswith(f"{mode['name']}-") for actor in env.fixture_state(pf)["actors"]):
        env.wait_released(pf, f"{mode['name']}-")
    before = scrape_metrics(pf.pod_ports)
    time.sleep(seconds)
    after = scrape_metrics(pf.pod_ports)
    d = diff_metrics(before, after)
    assert not d["by_purpose"].get("put_match:release"), f"actors were evicted during the idle window: {d}"
    return {
        "window_s": seconds,
        "puts_per_s": round(d["puts"] / seconds, 3),
        "gets_per_s": round(d["gets"] / seconds, 3),
        "lists_per_s": round(d["lists"] / seconds, 3),
        "goroutines_total": after["goroutines"],
        "open_fds_total": after["open_fds"],
        "clock_skew_max_s": after["clock_skew_max"],
        "wb_dirty_actors": after["wb_dirty_actors"],
        "wb_oldest_unpublished_s": after["wb_oldest_unpublished_s"],
        "store_delta": d,
    }


def _verify_counter(env, pf, mode, actor, key_prefix, want):
    """Check that keys 1..want replay exactly and that the offline export holds want."""
    for i in range(1, want + 1):
        got, _, _ = env.invoke(actor, "increment", key=f"{key_prefix}-{i}", retries=10)
        assert got == i, f"replay {key_prefix}-{i}: got {got}"
    # The export reads only published state, so let the last buffered write out.
    deadline = time.monotonic() + 10
    while scrape_metrics(pf.pod_ports)["wb_dirty_actors"] > 0:
        assert time.monotonic() < deadline, f"{actor} was not published within 10s"
        time.sleep(0.2)
    with tempfile.TemporaryDirectory() as td:
        exp = env.run_doctl_export(mode["bucket_suffix"], actor, pf, [], os.path.join(td, "export.sqlite"))
    assert exp["value"] == want and exp["integrity"] == "ok", f"{actor} export: {exp}, want {want}"


def _write_through_drain(env, pf, actor, key_prefix, timeout_s=120):
    """Write serially while SIGTERM drains the owner, until another pod owns the actor.

    Return the number of writes and how many were missing from the manifest when
    the old owner was last seen holding the actor. A write that the drain lost
    would make a later reply repeat an earlier value.
    """
    env.invoke(actor, "increment", key=f"{key_prefix}-1")
    pod, _, _ = env.owner_container(pf, actor)
    owner = env.fixture_state(pf)["actors"][actor]["owner"]
    env.kubectl("delete", "pod", pod, "--wait=false")
    deadline = time.monotonic() + timeout_s
    ops, unpublished, moved_at = 1, 0, None
    while moved_at is None or time.monotonic() < moved_at + 1.0:
        assert time.monotonic() < deadline, f"{pod} did not hand over {actor} within {timeout_s}s"
        ops += 1
        sent_at = time.monotonic()
        val, _, _ = env.invoke(actor, "increment", key=f"{key_prefix}-{ops}", retries=30)
        assert val == ops, f"write {ops} returned {val} while {pod} drained"
        if moved_at is None:
            manifest = env.fixture_state(pf)["actors"][actor]
            if manifest["owner"] != owner:
                moved_at = sent_at
            else:
                # Each increment is one transaction; TXIDs are hex.
                unpublished = val - int(manifest["latest"]["head"]["Pos"]["TXID"], 16)
        time.sleep(0.1)
    return ops, unpublished


@register("write_behind")
def run_write_behind(env, pf, mode, params):
    """Verify provisional replies, buffered store savings, SIGTERM drain, and SIGKILL recovery."""
    buffered_ops = int(params.get("write_behind_ops", 20))
    kill_ops = int(params.get("write_behind_kill_ops", 7))
    actor = f"{mode['name']}-main"

    v1, _, _ = env.invoke(actor, "increment", key=f"{mode['name']}-1")
    assert v1 == 1
    before = scrape_metrics(pf.pod_ports)
    provisional_seen = 0
    lats = []
    for i in range(2, buffered_ops + 2):
        v, ms, prov = env.invoke(actor, "increment", key=f"{mode['name']}-{i}")
        assert v == i, f"expected {i}, got {v}"
        if prov:
            provisional_seen += 1
        lats.append(ms)
    d_buf = diff_metrics(before, scrape_metrics(pf.pod_ports))

    replicas = len(env.list_pods())
    # The buffer timer can publish everything just before the handoff, which leaves
    # the drain nothing to prove, so try again with a fresh actor.
    for attempt in range(1, 4):
        actor_drain = f"{mode['name']}-drain-{attempt}"
        drain_ops, drain_unpublished = _write_through_drain(env, pf, actor_drain, f"{mode['name']}-d{attempt}")
        env.wait_pods_ready(min_ready=replicas)
        pf.start()
        if drain_unpublished > 0:
            break
    assert drain_unpublished > 0, f"nothing was unpublished at the handoff in {attempt} drains"
    val_after_drain, _, _ = env.invoke(actor_drain, "get", retries=20)
    assert val_after_drain == drain_ops, f"expected {drain_ops} after SIGTERM drain, got {val_after_drain}"
    _verify_counter(env, pf, mode, actor_drain, f"{mode['name']}-d{attempt}", drain_ops)

    actor_kill = f"{mode['name']}-kill"
    env.invoke(actor_kill, "increment", key=f"{mode['name']}-k-1")
    # Route every pod to the owner first: a slow lookup could outlast the buffer window.
    for _ in range(8 * replicas):
        env.invoke(actor_kill, "get")
    pod, node, cid = env.owner_container(pf, actor_kill)
    kill_provisional = 0
    for i in range(2, kill_ops + 1):
        _, _, prov = env.invoke(actor_kill, "increment", key=f"{mode['name']}-k-{i}")
        kill_provisional += prov
    dirty = scrape_metrics({pod: pf.pod_ports[pod]})["wb_dirty_actors"]
    env.sigkill(pod, node, cid)
    assert kill_provisional > 0 and dirty > 0, (
        f"{pod} had nothing unpublished to lose: provisional={kill_provisional} dirty={dirty}"
    )
    env.wait_pods_ready(min_ready=replicas)
    pf.start()
    val_after_kill, _, _ = env.invoke(actor_kill, "get", retries=100)
    durable = kill_ops - kill_provisional
    assert max(1, durable) <= val_after_kill <= kill_ops, f"unexpected value after SIGKILL: {val_after_kill}"
    _verify_counter(env, pf, mode, actor_kill, f"{mode['name']}-k", val_after_kill)

    puts_per_op = round(d_buf["puts"] / float(buffered_ops), 3)
    gets_per_op = round(d_buf["gets"] / float(buffered_ops), 3)
    lists_per_op = round(d_buf["lists"] / float(buffered_ops), 3)
    return {
        "buffered_ops": buffered_ops,
        "provisional_replies": provisional_seen,
        "p50_ms": percentile(lats, 0.50),
        "p95_ms": percentile(lats, 0.95),
        "p99_ms": percentile(lats, 0.99),
        "puts_per_op": puts_per_op,
        "gets_per_op": gets_per_op,
        "lists_per_op": lists_per_op,
        "projected_cost": proj_costs(puts_per_op, gets_per_op, lists_per_op, env.pricing),
        "buffer_store_delta": d_buf,
        "drain_ops": drain_ops,
        "sigterm_unpublished_ops": drain_unpublished,
        "sigterm_drain_persisted": val_after_drain,
        "kill_ops": kill_ops,
        "sigkill_provisional_replies": kill_provisional,
        "sigkill_recovered_value": val_after_kill,
    }


@register("pprof")
def run_pprof(env, pf, mode, params):
    """Capture CPU, heap, and goroutine pprof top summaries under sustained load."""
    seconds = int(params.get("pprof_seconds", 8))
    stop = threading.Event()
    actor = f"{mode['name']}-prof"

    def load_gen():
        idx = 0
        while not stop.is_set():
            idx += 1
            try:
                env.invoke(actor, "increment", key=f"{mode['name']}-p-{idx}", timeout=10, retries=2)
            except Exception:
                pass

    t = threading.Thread(target=load_gen, daemon=True)
    t.start()
    try:
        return env.collect_pprof(pf, mode["name"], seconds=seconds)
    finally:
        stop.set()
        t.join(timeout=5)


@register("docker_stats")
def run_docker_stats(env, _pf, _mode, _params):
    """Capture a docker stats snapshot across all containers belonging to this kind cluster."""
    return env.docker_stats_snapshot()


@register("brownout_chaos")
def run_brownout_chaos(env, pf, mode, params):
    """Verify exactness under randomized latency, 503 bursts, and drop-after-apply lost responses."""
    batch_ops = int(params.get("brownout_ops", 24))
    max_ops = int(params.get("brownout_max_ops", 240))
    workers = int(params.get("brownout_workers", 4))
    prob_503 = float(params.get("brownout_503_prob", 0.08))
    prob_drop = float(params.get("brownout_drop_after_apply_prob", 0.10))
    actor = f"{mode['name']}-brownout"
    prefix = f"{mode['name']}-bo"

    base_cfg = dict(env.net_profile_cfg)
    if not base_cfg.get("enabled"):
        # Ensure chaos runs always inject realistic non-zero latency.
        base_cfg = {
            "enabled": True,
            "profile": "brownout_default",
            "seed": env.net_seed,
            "ops": {
                "GET": {"p50_ms": 25, "p95_ms": 60, "max_ms": 300},
                "PUT": {"p50_ms": 40, "p95_ms": 120, "max_ms": 500},
                "LIST": {"p50_ms": 60, "p95_ms": 160, "max_ms": 600},
            },
        }
    chaos_cfg = dict(base_cfg)
    chaos_cfg["error_503_prob"] = max(float(base_cfg.get("error_503_prob", 0.0)), prob_503)
    chaos_cfg["drop_after_apply_prob"] = max(float(base_cfg.get("drop_after_apply_prob", 0.0)), prob_drop)
    chaos_cfg["reset_stats"] = True

    ledger = {}
    ambiguous = []
    lock = threading.Lock()
    lats = []

    def restore_netem():
        if env.net_profile_cfg.get("enabled"):
            env.set_netem(pf, {**env.net_profile_cfg, "reset_stats": False})
        else:
            env.reset_netem(pf)

    env.set_netem(pf, chaos_cfg)
    try:
        def worker(idx):
            key = f"{prefix}-{idx}"
            try:
                val, ms, _ = env.invoke(actor, "increment", key=key, timeout=20, retries=8)
                with lock:
                    ledger[key] = val
                    lats.append(ms)
            except Exception:
                with lock:
                    ambiguous.append(key)

        t0 = time.perf_counter()
        ops = 0
        chaos_stats = {}
        # Group commit leaves few PUTs per batch, so continue until both faults fired.
        while ops < max_ops and not (chaos_stats.get("errors_503") and chaos_stats.get("dropped_after_apply")):
            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
                futs = [ex.submit(worker, i) for i in range(ops + 1, ops + batch_ops + 1)]
                for fut in futs:
                    fut.result()
            ops += batch_ops
            chaos_stats = env.get_netem(pf)
        elapsed = time.perf_counter() - t0
    finally:
        restore_netem()

    assert chaos_stats["errors_503"] > 0 and chaos_stats["dropped_after_apply"] > 0, (
        f"faults did not fire in {ops} ops: {chaos_stats}"
    )

    # Settle any keys that remained ambiguous during the brownout using the exact same Idempotency-Key.
    for key in ambiguous:
        val, _, _ = env.invoke(actor, "increment", key=key, timeout=20, retries=12)
        ledger[key] = val

    assert len(ledger) == ops, f"expected {ops} committed keys, got {len(ledger)}"
    assert len(set(ledger.values())) == ops, "duplicate counter values detected under brownout!"

    final_val, _, _ = env.invoke(actor, "get", timeout=20, retries=10)
    assert final_val == ops, f"counter mismatch after brownout: got {final_val}, want {ops}"

    # Verify every acknowledged key replays its exact recorded value.
    for key, want in ledger.items():
        got, _, _ = env.invoke(actor, "increment", key=key, timeout=20, retries=10)
        assert got == want, f"replay mismatch for {key}: got {got}, want {want}"

    with tempfile.TemporaryDirectory() as td:
        exp = env.run_doctl_export(mode["bucket_suffix"], actor, pf, [], os.path.join(td, "brownout.sqlite"))
    assert exp["value"] == ops and exp["integrity"] == "ok"

    return {
        "ops": ops,
        "workers": workers,
        "elapsed_s": round(elapsed, 3),
        "p50_ms": percentile(lats, 0.50),
        "p95_ms": percentile(lats, 0.95),
        "p99_ms": percentile(lats, 0.99),
        "ambiguous_settled": len(ambiguous),
        "exact_replays": len(ledger),
        "final_counter": final_val,
        "export_ok": exp["integrity"] == "ok" and exp["value"] == ops,
        "chaos_stats": chaos_stats,
    }


@register("outage_blackout")
def run_outage_blackout(env, pf, mode, params):
    """Verify behavior across short (<LEASE_TTL) and extended (>LEASE_TTL) complete storage blackouts."""
    short_s = float(params.get("blackout_short_s", 4))
    ttl_s = env.lease_ttl_s
    assert short_s < ttl_s, f"blackout_short_s={short_s} must be below the {ttl_s}s lease"
    # Leave time to attempt a read after the lease expires and before storage returns.
    long_s = max(float(params.get("blackout_long_s", 18)), ttl_s + 6)
    replicas = len(env.list_pods())
    actor = f"{mode['name']}-outage"
    prefix = f"{mode['name']}-out"
    ledger = {}

    def restore_netem():
        if env.net_profile_cfg.get("enabled"):
            env.set_netem(pf, {**env.net_profile_cfg, "reset_stats": False})
        else:
            env.reset_netem(pf)

    try:
        # Phase A: Pre-outage baseline (5 acknowledged writes).
        for i in range(1, 6):
            key = f"{prefix}-pre-{i}"
            val, _, _ = env.invoke(actor, "increment", key=key, timeout=20, retries=10)
            ledger[key] = val

        # Phase B: Short blackout (< LEASE_TTL_S) with storage completely hung.
        env.trigger_blackout(pf, mode="hang", duration_ms=int(short_s * 1000))
        short_keys = [f"{prefix}-short-{i}" for i in range(1, 6)]
        short_errors = 0
        lock = threading.Lock()

        def try_short(key):
            nonlocal short_errors
            try:
                val, _, _ = env.invoke(actor, "increment", key=key, timeout=3, retries=1)
                with lock:
                    ledger[key] = val
            except Exception:
                with lock:
                    short_errors += 1

        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
            for fut in [ex.submit(try_short, k) for k in short_keys]:
                fut.result()
        time.sleep(short_s + 1.0)
        short_stats = env.get_netem(pf)

        for key in short_keys:
            if key not in ledger:
                val, _, _ = env.invoke(actor, "increment", key=key, timeout=20, retries=15)
                ledger[key] = val
        val_after_short, _, _ = env.invoke(actor, "get", timeout=20, retries=10)
        assert val_after_short == 10, f"expected 10 after short blackout, got {val_after_short}"

        # Phase C: Extended blackout (> LEASE_TTL_S) so pods self-fence and restart.
        # Route every pod to the owner first, so that its lease alone can serve reads.
        for _ in range(8 * replicas):
            env.invoke(actor, "get", timeout=20, retries=10)
        restarts_before = env.restart_counts()
        blackout_at = time.monotonic()
        env.trigger_blackout(pf, mode="hang", duration_ms=int(long_s * 1000))
        leased_val, _, _ = env.invoke(actor, "get", timeout=2, retries=3)
        assert leased_val == val_after_short, f"leased read during blackout: got {leased_val}"
        long_keys = [f"{prefix}-long-{i}" for i in range(1, 4)]
        long_errors = 0

        def try_long(key):
            nonlocal long_errors
            try:
                val, _, _ = env.invoke(actor, "increment", key=key, timeout=4, retries=1)
                with lock:
                    ledger[key] = val
            except Exception:
                with lock:
                    long_errors += 1

        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
            for fut in [ex.submit(try_long, k) for k in long_keys]:
                fut.result()
        time.sleep(max(0.0, blackout_at + ttl_s + 1.0 - time.monotonic()))
        try:
            expired_val, _, _ = env.invoke(actor, "get", timeout=2, retries=1)
        except RuntimeError:
            expired_val = None
        assert time.monotonic() < blackout_at + long_s, "the blackout ended before the expired read finished"
        assert expired_val is None, f"read returned {expired_val} after the lease expired"
        time.sleep(max(0.0, blackout_at + long_s + 1.0 - time.monotonic()))
        long_stats = env.get_netem(pf)
    finally:
        try:
            env.stop_blackout(pf)
        except Exception:
            pass
        try:
            restore_netem()
        except Exception:
            pass

    # Wait for any self-fenced pods to restart and become Ready, then refresh port-forwards.
    env.wait_pods_ready(min_ready=replicas, timeout_s=120)
    # A fenced pod exits, then may restart several times until storage returns.
    fenced = sum(count > restarts_before.get(pod, 0) for pod, count in env.restart_counts().items())
    assert short_stats["blackout_hits"] > 0 and long_stats["blackout_hits"] > short_stats["blackout_hits"], (
        f"blackouts hit no requests: short={short_stats} long={long_stats}"
    )
    assert fenced > 0, f"no pod fenced itself during a {long_s}s blackout with a {ttl_s}s lease"
    time.sleep(4)
    pf.start()

    # Settle keys attempted during extended blackout + add 5 post-recovery mutations.
    for key in long_keys:
        if key not in ledger:
            val, _, _ = env.invoke(actor, "increment", key=key, timeout=25, retries=25)
            ledger[key] = val
    for i in range(1, 6):
        key = f"{prefix}-post-{i}"
        val, _, _ = env.invoke(actor, "increment", key=key, timeout=25, retries=20)
        ledger[key] = val

    expected_total = 5 + 5 + 3 + 5
    final_val, _, _ = env.invoke(actor, "get", timeout=20, retries=15)
    assert final_val == expected_total, f"expected {expected_total} after extended blackout, got {final_val}"
    assert len(set(ledger.values())) == expected_total, "duplicate values detected across blackout recovery!"

    for key, want in ledger.items():
        got, _, _ = env.invoke(actor, "increment", key=key, timeout=20, retries=10)
        assert got == want, f"replay mismatch for {key}: got {got}, want {want}"

    with tempfile.TemporaryDirectory() as td:
        exp = env.run_doctl_export(mode["bucket_suffix"], actor, pf, [], os.path.join(td, "outage.sqlite"))
    assert exp["value"] == expected_total and exp["integrity"] == "ok"

    return {
        "short_blackout_s": short_s,
        "short_errors": short_errors,
        "short_blackout_hits": short_stats["blackout_hits"],
        "long_blackout_s": long_s,
        "long_errors": long_errors,
        # The proxy counts hits cumulatively.
        "long_blackout_hits": long_stats["blackout_hits"] - short_stats["blackout_hits"],
        "expired_read_refused": expired_val is None,
        "pods_fenced": fenced,
        "total_unique_commits": expected_total,
        "exact_replays": len(ledger),
        "final_counter": final_val,
        "export_ok": exp["integrity"] == "ok" and exp["value"] == expected_total,
    }


@register("stress_load")
def run_stress_load(env, pf, mode, params):
    """Drive high-RPS pooled HTTP load using Go loadgen while collecting metrics and live pprof."""
    rps = float(params.get("stress_rps", 1000))
    duration_s = float(params.get("stress_duration_s", 20))
    warmup_s = float(params.get("stress_warmup_s", 6))
    actors = int(params.get("stress_actors", 5000))
    hot_actors = int(params.get("stress_hot_actors", 0))
    dist = str(params.get("stress_dist", "zipf"))
    zipf_s = float(params.get("stress_zipf_s", 1.15))
    read_ratio = float(params.get("stress_read_ratio", 0.7))
    concurrency = int(params.get("stress_concurrency", 512))
    verify_sample = int(params.get("stress_verify_sample", 16))
    pprof_s = int(params.get("stress_pprof_seconds", 8))

    before = scrape_metrics(pf.pod_ports)
    prof_holder = {}

    def bg_pprof():
        delay = warmup_s + min(2.0, duration_s * 0.2)
        time.sleep(delay)
        if pprof_s > 0:
            prof_holder["pprof"] = env.collect_pprof(pf, mode["name"], seconds=pprof_s)

    prof_thread = threading.Thread(target=bg_pprof, daemon=True)
    prof_thread.start()
    try:
        lg = env.run_loadgen(
            rps=rps,
            duration_s=duration_s,
            warmup_s=warmup_s,
            actors=actors,
            hot_actors=hot_actors,
            dist=dist,
            zipf_s=zipf_s,
            prefix=f"{mode['name']}-st",
            read_ratio=read_ratio,
            concurrency=concurrency,
            verify_sample=verify_sample,
        )
    finally:
        prof_thread.join(timeout=max(10, pprof_s + 20))

    after = scrape_metrics(pf.pod_ports)
    d = diff_metrics(before, after)
    denom = float(lg["ok_200"]) if lg.get("ok_200", 0) > 0 else 1.0
    reads_ok = float(lg.get("reads_ok", 0))
    writes_ok = float(lg.get("writes_ok", 0))
    puts_per_op = round(d["puts"] / denom, 4)
    gets_per_op = round(d["gets"] / denom, 4)
    lists_per_op = round(d["lists"] / denom, 4)
    gets_per_read = round(d["gets"] / reads_ok, 4) if reads_ok > 0 else 0.0
    puts_per_write = round(d["puts"] / writes_ok, 4) if writes_ok > 0 else 0.0

    assert lg.get("verify_ok") is True, f"stress verification failed: {lg.get('verify_errors')}"
    return {
        **lg,
        "read_ratio": read_ratio,
        "concurrency": concurrency,
        "puts_per_op": puts_per_op,
        "gets_per_op": gets_per_op,
        "lists_per_op": lists_per_op,
        "store_gets_per_read": gets_per_read,
        "store_puts_per_write": puts_per_write,
        "projected_cost": proj_costs(puts_per_op, gets_per_op, lists_per_op, env.pricing),
        "goroutines_total": after["goroutines"],
        "open_fds_total": after["open_fds"],
        "wb_dirty_actors": after["wb_dirty_actors"],
        "wb_oldest_unpublished_s": after["wb_oldest_unpublished_s"],
        "store_delta": d,
        "pprof": prof_holder.get("pprof", {}),
    }
