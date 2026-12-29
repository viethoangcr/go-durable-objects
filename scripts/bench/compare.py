"""Compare benchmark results.json against a checked-in baseline JSON."""

import argparse
import json
import os
import shutil
import sys

DEFAULT_THRESHOLDS = {
    "max_puts_per_op_increase_pct": 15.0,
    "max_gets_per_op_increase_pct": 20.0,
    "max_lists_per_s_increase_pct": 25.0,
    "max_p50_ms_increase_pct": 35.0,
    "max_r2_usd_per_m_increase_pct": 15.0,
    "max_p99_ms_increase_pct": 100.0,
    "max_error_rate_increase_pct": 50.0,
}

# Values up to a floor are background noise, such as one lease renewal during
# 20 buffered writes or a half-second batch run, or each pod's first route
# lookup, so percentages count from the floor instead of from ~0.
NOISE_FLOORS = {
    ("warm_single", "gets_per_op"): 0.15,
    ("warm_reads", "gets_per_op"): 0.1,
    ("hot_batch", "projected_cost.r2_usd_per_m"): 0.7,
    ("write_behind", "puts_per_op"): 0.15,
    ("write_behind", "projected_cost.r2_usd_per_m"): 0.75,
    ("stress_load", "error_rate_pct"): 0.5,
}

# (scenario, dotted_path, label, lower_is_better, threshold_key_or_None)
METRIC_SPECS = [
    ("warm_single", "puts_per_op", "PUTs/op", True, "max_puts_per_op_increase_pct"),
    ("warm_single", "gets_per_op", "GETs/op", True, "max_gets_per_op_increase_pct"),
    ("warm_single", "p50_ms", "p50 (ms)", True, "max_p50_ms_increase_pct"),
    ("warm_single", "p95_ms", "p95 (ms)", True, None),
    ("warm_single", "rps", "req/s", False, None),
    ("warm_single", "projected_cost.r2_usd_per_m", "R2 $/M", True, "max_r2_usd_per_m_increase_pct"),
    ("warm_single", "projected_cost.s3_usd_per_m", "S3 $/M", True, None),
    ("warm_single", "projected_cost.az_usd_per_m", "Azure $/M", True, None),
    ("hot_batch", "puts_per_op", "PUTs/op", True, "max_puts_per_op_increase_pct"),
    ("hot_batch", "p50_ms", "p50 (ms)", True, "max_p50_ms_increase_pct"),
    ("hot_batch", "rps", "req/s", False, None),
    ("hot_batch", "projected_cost.r2_usd_per_m", "R2 $/M", True, "max_r2_usd_per_m_increase_pct"),
    ("warm_reads", "gets_per_op", "GETs/op", True, "max_gets_per_op_increase_pct"),
    ("warm_reads", "p50_ms", "p50 (ms)", True, "max_p50_ms_increase_pct"),
    ("warm_reads", "rps", "req/s", False, None),
    ("cold_open_fresh", "cold_read_puts", "cold_read_puts", True, "max_puts_per_op_increase_pct"),
    ("cold_open_fresh", "cold_read_ms", "cold_read (ms)", True, "max_p50_ms_increase_pct"),
    ("cold_open_fresh", "first_write_puts", "first_write_puts", True, "max_puts_per_op_increase_pct"),
    ("restore_and_pitr", "restore_ms", "restore (ms)", True, None),
    ("idle_fleet", "lists_per_s", "LISTs/s", True, "max_lists_per_s_increase_pct"),
    ("idle_fleet", "puts_per_s", "PUTs/s", True, None),
    ("idle_fleet", "goroutines_total", "goroutines", True, None),
    ("idle_fleet", "open_fds_total", "open_fds", True, None),
    ("write_behind", "puts_per_op", "PUTs/op", True, "max_puts_per_op_increase_pct"),
    ("write_behind", "p50_ms", "p50 (ms)", True, "max_p50_ms_increase_pct"),
    ("write_behind", "projected_cost.r2_usd_per_m", "R2 $/M", True, "max_r2_usd_per_m_increase_pct"),
    ("stress_load", "achieved_rps", "achieved_rps", False, None),
    ("stress_load", "p50_ms", "p50 (ms)", True, "max_p50_ms_increase_pct"),
    ("stress_load", "p95_ms", "p95 (ms)", True, None),
    ("stress_load", "p99_ms", "p99 (ms)", True, "max_p99_ms_increase_pct"),
    ("stress_load", "puts_per_op", "PUTs/op", True, "max_puts_per_op_increase_pct"),
    ("stress_load", "error_rate_pct", "error_rate (%)", True, "max_error_rate_increase_pct"),
]


def _get_nested(obj, path):
    cur = obj
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return None
        cur = cur[part]
    return cur


def _classify(base_val, cur_val, lower_is_better, max_reg_pct, floor=0.0):
    if base_val == cur_val or max(base_val, cur_val) <= floor:
        return "SAME", 0.0
    base_val, cur_val = max(base_val, floor), max(cur_val, floor)
    if base_val == 0:
        if (lower_is_better and cur_val > 0) or (not lower_is_better and cur_val < 0):
            return ("REGRESSION" if max_reg_pct is not None else "WARN"), None
        return "BETTER", None
    pct = ((cur_val - base_val) / abs(base_val)) * 100.0
    worse = (pct > 0) if lower_is_better else (pct < 0)
    if not worse:
        return "BETTER", pct
    bad_pct = abs(pct)
    if max_reg_pct is not None and bad_pct > max_reg_pct:
        return "REGRESSION", pct
    return "WARN", pct


def _check_proofs(modes):
    proofs = []
    opt = modes.get("optimized", {})
    rst = opt.get("restore_and_pitr")
    if isinstance(rst, dict):
        proofs.append(("optimized.restore_and_pitr.replay_ok", rst.get("replay_ok") is True))
        ops = _get_nested(rst, "restore_delta.by_purpose") or {}
        proofs.append((
            "optimized.restore_and_pitr.cold_restore",
            ops.get("get:restore", 0) >= 1 and ops.get("put_match:claim", 0) >= 1,
        ))
        for k in ("export_latest", "export_txid50", "export_time"):
            if k in rst:
                ok = isinstance(rst[k], dict) and rst[k].get("integrity") == "ok"
                proofs.append((f"optimized.restore_and_pitr.{k}", ok))
        if "export_time" in rst:
            value = _get_nested(rst, "export_time.value")
            proofs.append(("optimized.restore_and_pitr.export_time_exact", value is not None and value == rst.get("pitr_txid")))
    wb = modes.get("write_behind", {}).get("write_behind")
    if isinstance(wb, dict):
        if "buffered_ops" in wb and "provisional_replies" in wb:
            proofs.append((
                "write_behind.provisional_replies",
                wb["provisional_replies"] == wb["buffered_ops"],
            ))
        if "sigterm_drain_persisted" in wb:
            ok = wb.get("sigterm_unpublished_ops", 0) > 0 and wb["sigterm_drain_persisted"] == wb.get("drain_ops")
            proofs.append(("write_behind.sigterm_drain_persisted", ok))
        if "sigkill_recovered_value" in wb:
            unpublished = wb.get("sigkill_provisional_replies", 0)
            durable = wb.get("kill_ops", 0) - unpublished
            ok = unpublished > 0 and max(1, durable) <= wb["sigkill_recovered_value"] <= wb.get("kill_ops", 0)
            proofs.append(("write_behind.sigkill_recovered_value", ok))
    res_mode = modes.get("resilience", {})
    bo = res_mode.get("brownout_chaos")
    if isinstance(bo, dict):
        proofs.append((
            "resilience.brownout_chaos.exact_replays",
            bo.get("exact_replays") == bo.get("ops") and bo.get("export_ok") is True,
        ))
        chaos = bo.get("chaos_stats", {})
        proofs.append((
            "resilience.brownout_chaos.faults_fired",
            chaos.get("errors_503", 0) > 0 and chaos.get("dropped_after_apply", 0) > 0,
        ))
    ob = res_mode.get("outage_blackout")
    if isinstance(ob, dict):
        proofs.append((
            "resilience.outage_blackout.exact_replays",
            ob.get("exact_replays") == ob.get("total_unique_commits") and ob.get("export_ok") is True,
        ))
        proofs.append((
            "resilience.outage_blackout.fenced",
            all(ob.get(k, 0) > 0 for k in ("short_blackout_hits", "long_blackout_hits", "pods_fenced"))
            and ob.get("expired_read_refused") is True,
        ))
    for st_mode in ("stress", "stress_warm_reads", "stress_write_behind", "stress_saturation"):
        sl = modes.get(st_mode, {}).get("stress_load")
        if isinstance(sl, dict):
            ok = sl.get("verify_ok") is True and sl.get("verified_actors", 0) > 0
            proofs.append((f"{st_mode}.stress_load.verify_ok", ok))
    return proofs


def compare_results(baseline, current, thresholds=None):
    """Compare baseline and current result dicts; return structured rows, proofs, and counts."""
    th = dict(DEFAULT_THRESHOLDS)
    if thresholds:
        th.update(thresholds)
    base_modes = baseline.get("modes", {})
    cur_modes = current.get("modes", {})
    rows = []
    warnings = []
    base_net, cur_net = (r.get("net_profile", "local") for r in (baseline, current))
    if base_net != cur_net:
        # Latency also changes batching and how many background ops a run includes.
        warnings.append(f"metrics not compared: baseline net_profile={base_net}, current net_profile={cur_net}")
        base_modes = {}
    for mode_name, cur_mode in cur_modes.items():
        base_mode = base_modes.get(mode_name)
        if not isinstance(base_mode, dict):
            if base_net == cur_net:
                warnings.append(f"metrics not compared: the baseline has no {mode_name} mode")
            continue
        for scenario, path, label, lower_is_better, th_key in METRIC_SPECS:
            b_sc = base_mode.get(scenario)
            c_sc = cur_mode.get(scenario)
            if not isinstance(b_sc, dict) or not isinstance(c_sc, dict):
                continue
            b_val = _get_nested(b_sc, path)
            c_val = _get_nested(c_sc, path)
            if b_val is None or c_val is None:
                continue
            if not isinstance(b_val, (int, float)) or not isinstance(c_val, (int, float)):
                continue
            max_reg = th.get(th_key) if th_key else None
            floor = NOISE_FLOORS.get((scenario, path), 0.0)
            status, pct = _classify(float(b_val), float(c_val), lower_is_better, max_reg, floor)
            rows.append({
                "mode": mode_name,
                "scenario": scenario,
                "metric": label,
                "baseline": round(float(b_val), 3),
                "current": round(float(c_val), 3),
                "pct": round(pct, 1) if pct is not None else None,
                "status": status,
            })
    proofs = _check_proofs(cur_modes)
    regressions = sum(1 for r in rows if r["status"] == "REGRESSION")
    failed_proofs = sum(1 for _, ok in proofs if not ok)
    return {
        "baseline_cluster": baseline.get("source_cluster", baseline.get("cluster", "unknown")),
        "current_cluster": current.get("source_cluster", current.get("cluster", "unknown")),
        "net_profile": cur_net,
        "warnings": warnings,
        "rows": rows,
        "proofs": proofs,
        "regressions": regressions,
        "failed_proofs": failed_proofs,
    }


def _fmt_pct(pct):
    if pct is None:
        return "n/a"
    return f"{pct:+.1f}%"


def format_text(report):
    """Render comparison report as a readable plain-text table."""
    lines = [
        f"Baseline comparison: {report['baseline_cluster']} -> {report['current_cluster']} (net_profile={report.get('net_profile', 'local')})",
        f"{'Mode':<18} {'Scenario':<17} {'Metric':<16} {'Base':>9} {'Curr':>9} {'Delta':>8}  Status",
        "-" * 92,
    ]
    for r in report["rows"]:
        lines.append(
            f"{r['mode']:<18} {r['scenario']:<17} {r['metric']:<16} "
            f"{r['baseline']:>9.3f} {r['current']:>9.3f} {_fmt_pct(r['pct']):>8}  {r['status']}"
        )
    lines.extend(f"WARNING: {w}" for w in report["warnings"])
    if report["proofs"]:
        lines.append("")
        lines.append("Correctness proofs:")
        for name, ok in report["proofs"]:
            lines.append(f"  [{'PASS' if ok else 'FAIL'}] {name}")
    lines.append("")
    lines.append(
        f"Summary: {len(report['rows'])} metrics compared, "
        f"{report['regressions']} regressions, {report['failed_proofs']} failed proofs"
    )
    return "\n".join(lines)


def format_markdown(report):
    """Render comparison report as a GitHub-flavored Markdown table."""
    lines = [
        f"## Benchmark Comparison: `{report['baseline_cluster']}` → `{report['current_cluster']}`",
        "",
        "| Mode | Scenario | Metric | Baseline | Current | Delta | Status |",
        "| --- | --- | --- | ---: | ---: | ---: | --- |",
    ]
    for r in report["rows"]:
        lines.append(
            f"| `{r['mode']}` | `{r['scenario']}` | {r['metric']} | "
            f"{r['baseline']:.3f} | {r['current']:.3f} | {_fmt_pct(r['pct'])} | **{r['status']}** |"
        )
    for w in report["warnings"]:
        lines.extend(["", f"> **Warning:** {w}"])
    if report["proofs"]:
        lines.extend(["", "### Correctness Proofs", "", "| Check | Result |", "| --- | --- |"])
        for name, ok in report["proofs"]:
            lines.append(f"| `{name}` | **{'PASS' if ok else 'FAIL'}** |")
    lines.extend([
        "",
        f"**Summary:** {len(report['rows'])} metrics compared, "
        f"**{report['regressions']}** regressions, **{report['failed_proofs']}** failed proofs.",
    ])
    return "\n".join(lines) + "\n"


def load_json(path):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Compare benchmark results.json against a baseline.")
    parser.add_argument("--baseline", default="scripts/bench/baseline.json", help="Baseline JSON path")
    parser.add_argument("--current", required=True, help="Current run results.json path")
    parser.add_argument("--config", default="scripts/bench/config.json", help="Config JSON for thresholds")
    parser.add_argument("--markdown-out", default="", help="Optional path to write Markdown report")
    parser.add_argument("--fail-on-regression", action="store_true", help="Exit 2 on regression or failed proof")
    parser.add_argument("--update-baseline", action="store_true", help="Copy --current over --baseline")
    args = parser.parse_args(argv)

    if args.update_baseline:
        os.makedirs(os.path.dirname(os.path.abspath(args.baseline)), exist_ok=True)
        shutil.copyfile(args.current, args.baseline)
        print(f"Updated baseline {args.baseline} from {args.current}")
        return 0

    baseline = load_json(args.baseline)
    current = load_json(args.current)
    thresholds = None
    if args.config and os.path.exists(args.config):
        thresholds = load_json(args.config).get("thresholds")
    report = compare_results(baseline, current, thresholds=thresholds)
    print(format_text(report))
    if args.markdown_out:
        os.makedirs(os.path.dirname(os.path.abspath(args.markdown_out)), exist_ok=True)
        with open(args.markdown_out, "w", encoding="utf-8") as f:
            f.write(format_markdown(report))
        print(f"Wrote Markdown comparison to {args.markdown_out}")
    if args.fail_on_regression and (report["regressions"] > 0 or report["failed_proofs"] > 0):
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
