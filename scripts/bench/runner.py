"""Config-driven CLI runner for the godo kind benchmark & validation suite."""

import argparse
import datetime
import json
import os
import sys

from scripts.bench import VERSION
from scripts.bench.cluster import ClusterEnv, PortForwards
from scripts.bench.compare import compare_results, format_markdown, format_text, load_json
from scripts.bench.scenarios import SCENARIOS


def coerce_value(raw):
    """Coerce a CLI --param value string to bool, int, float, or str."""
    low = raw.lower()
    if low == "true":
        return True
    if low == "false":
        return False
    try:
        return int(raw)
    except ValueError:
        pass
    try:
        return float(raw)
    except ValueError:
        return raw


def parse_param_overrides(items):
    """Parse repeatable `key=value` CLI arguments into a dict."""
    overrides = {}
    for item in items or []:
        if "=" not in item:
            raise ValueError(f"invalid --param {item!r}; expected key=value")
        key, val = item.split("=", 1)
        key = key.strip()
        if not key:
            raise ValueError(f"invalid --param {item!r}; empty key")
        overrides[key] = coerce_value(val.strip())
    return overrides


def select_modes(cfg, modes_csv):
    """Filter configured modes by optional comma-separated list."""
    modes = cfg["modes"]
    if not modes_csv:
        return modes
    wanted = [m.strip() for m in modes_csv.split(",") if m.strip()]
    by_name = {m["name"]: m for m in modes}
    missing = [name for name in wanted if name not in by_name]
    if missing:
        raise ValueError(f"unknown mode(s): {', '.join(missing)}; available: {', '.join(by_name)}")
    return [by_name[name] for name in wanted]


def print_listing(cfg):
    """Print configured modes, registered scenarios, and default parameters."""
    print(f"godo benchmark suite v{VERSION}")
    print("\nModes:")
    for mode in cfg["modes"]:
        print(f"  - {mode['name']:<20} scenarios={','.join(mode['scenarios'])}")
        if mode.get("description"):
            print(f"    {mode['description']}")
    print("\nRegistered scenarios:")
    for name in sorted(SCENARIOS):
        doc = (SCENARIOS[name].__doc__ or "").strip().splitlines()[0]
        print(f"  - {name:<20} {doc}")
    print("\nNetwork profiles:")
    for name, prof in cfg.get("network_profiles", {}).items():
        desc = prof.get("description", "")
        print(f"  - {name:<22} {desc}")
    print("\nDefault params:")
    for key, val in cfg.get("params", {}).items():
        print(f"  {key} = {val}")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Run configurable godo kind benchmarks.")
    parser.add_argument("address", nargs="?", help="NodePort address (host:port)")
    parser.add_argument("prefix_base", nargs="?", help="Unique R2 bucket prefix base")
    parser.add_argument("--config", default="scripts/bench/config.json", help="Config JSON path")
    parser.add_argument("--modes", default="", help="Comma-separated mode names to run")
    parser.add_argument("--scenarios", default="", help="Comma-separated scenario names to run")
    parser.add_argument("--param", action="append", default=[], help="Override param as key=value")
    parser.add_argument("--out-dir", default="", help="Directory for results.json and comparison.md")
    parser.add_argument("--baseline", default="scripts/bench/baseline.json", help="Baseline JSON (empty to skip)")
    parser.add_argument("--net-profile", default="local", help="Network latency profile name from config.json")
    parser.add_argument("--net-seed", type=int, default=42, help="PRNG seed for latency/fault simulation")
    parser.add_argument("--fail-on-regression", action="store_true", help="Exit 2 on regression/failed proof")
    parser.add_argument("--list", action="store_true", help="List modes, scenarios, and default params")
    args = parser.parse_args(argv)

    cfg = load_json(args.config)
    if args.list:
        print_listing(cfg)
        return 0

    if not args.address or not args.prefix_base:
        parser.error("address and prefix_base are required unless --list is set")

    out_dir = args.out_dir or os.environ.get("BENCH_OUT") or "."
    os.makedirs(out_dir, exist_ok=True)
    param_overrides = parse_param_overrides(args.param)
    modes = select_modes(cfg, args.modes)
    scenario_filter = {s.strip() for s in args.scenarios.split(",") if s.strip()} if args.scenarios else None

    unknown_scenarios = set()
    for mode in modes:
        for name in mode["scenarios"]:
            if name not in SCENARIOS:
                unknown_scenarios.add(name)
    if unknown_scenarios:
        raise RuntimeError(f"config references unregistered scenarios: {sorted(unknown_scenarios)}")

    net_profiles = cfg.get("network_profiles", {})
    if args.net_profile not in net_profiles:
        raise ValueError(
            f"unknown --net-profile {args.net_profile!r}; available: {', '.join(sorted(net_profiles))}"
        )
    net_cfg = dict(net_profiles[args.net_profile])
    net_cfg["profile"] = args.net_profile
    net_cfg["seed"] = args.net_seed

    env = ClusterEnv(
        address=args.address,
        prefix_base=args.prefix_base,
        kube_ctx=os.environ["KUBE_CTX"],
        cluster_name=os.environ["CLUSTER_NAME"],
        doctl_bin=os.environ["DOCTL_BIN"],
        ca_crt=os.environ["CA_CRT"],
        r2_key=os.environ["R2_ACCESS_KEY_ID"],
        r2_secret=os.environ["R2_SECRET_ACCESS_KEY"],
        pricing=cfg.get("pricing"),
        net_profile_name=args.net_profile,
        net_profile_cfg=net_cfg,
        net_seed=args.net_seed,
        loadgen_bin=os.environ.get("LOADGEN_BIN", ""),
        lease_ttl_s=float(os.environ.get("LEASE_TTL_S", "15")),
        idle_close_s=float(os.environ.get("IDLE_DB_CLOSE_DELAY_S", "5")),
    )

    results = {
        "schema_version": cfg.get("schema_version", 1),
        "suite_version": VERSION,
        "cluster": env.cluster_name,
        "source_cluster": env.cluster_name,
        "source_commit": os.environ.get("SOURCE_COMMIT", ""),
        "net_profile": args.net_profile,
        "net_seed": args.net_seed,
        "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "params": {**cfg.get("params", {}), **param_overrides},
        "modes": {},
    }

    pf = PortForwards(env)
    try:
        for mode in modes:
            run_list = [s for s in mode["scenarios"] if scenario_filter is None or s in scenario_filter]
            if not run_list:
                continue
            settle_s = float(results["params"].get("rollout_settle_s", 4))
            env.set_mode_env(mode["bucket_suffix"], mode["env"], settle_s=settle_s)
            pf.start()
            if net_cfg.get("enabled"):
                env.set_netem(pf, net_cfg)
            else:
                env.reset_netem(pf)
            mode_out = {}
            for sc_name in run_list:
                sc_params = {
                    **cfg.get("params", {}),
                    **mode.get("scenario_params", {}).get(sc_name, {}),
                    **param_overrides,
                }
                print(f"  -> running {mode['name']}.{sc_name} (net_profile={args.net_profile})")
                mode_out[sc_name] = SCENARIOS[sc_name](env, pf, mode, sc_params)
            if net_cfg.get("enabled"):
                mode_out["netem_stats"] = env.get_netem(pf)
                env.reset_netem(pf)
            results["modes"][mode["name"]] = mode_out
            printable = {k: v for k, v in mode_out.items() if k not in ("pprof", "docker_stats")}
            print(f"Mode {mode['name']} complete: {json.dumps(printable, indent=2)}")
    finally:
        pf.stop()

    out_json = os.path.join(out_dir, "results.json")
    with open(out_json, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    print(f"\nSaved benchmark results to {out_json}")

    if args.baseline and os.path.exists(args.baseline):
        report = compare_results(load_json(args.baseline), results, thresholds=cfg.get("thresholds"))
        print("\n" + format_text(report))
        md_path = os.path.join(out_dir, "comparison.md")
        with open(md_path, "w", encoding="utf-8") as f:
            f.write(format_markdown(report))
        print(f"Saved comparison report to {md_path}")
        if args.fail_on_regression and (report["regressions"] > 0 or report["failed_proofs"] > 0):
            return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
