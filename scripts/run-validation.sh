#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

usage() {
  cat <<'EOF'
Usage: ./scripts/run-validation.sh [options]

Unified runner for all automated and previously manual godo validation checks,
with declarative cost benchmarks and baseline comparison.

Options:
  --suite <all|quick|fast|kind|bench>  Preset stage list (default: all)
  --stages <csv>                   Explicit comma-separated stages to run
  --out-dir <dir>                  Output directory for bench results/comparison
  --config <path>                  Bench config JSON (default: scripts/bench/config.json)
  --modes <csv>                    Bench mode subset (forwarded to bench runner)
  --scenarios <csv>                Bench scenario subset (forwarded to bench runner)
  --param <key=value>              Repeatable bench parameter override
  --baseline <path>                Baseline JSON path (default: scripts/bench/baseline.json)
  --replicas <n>                   Number of godo pods/worker nodes for bench (default: 3)
  --pod-cpu-limit <cpu>            Optional container CPU limit for bench pods (e.g., 1, 2)
  --pod-mem-limit <mem>            Optional container memory limit for bench pods (e.g., 4Gi)
  --idle-close-s <sec>             Optional IDLE_DB_CLOSE_DELAY_S override for bench pods (default: 5)
  --net-profile <name>             Latency profile (local, s3_same_region, s3_express_one_zone, r2_typical, r2_degraded)
  --net-seed <int>                 PRNG seed for latency/fault simulation (default: 42)
  --fail-on-regression             Fail bench stage if metrics regress past thresholds
  --compare-only <results.json>    Compare an existing results.json against baseline
  --update-baseline <results.json> Promote results.json to scripts/bench/baseline.json
  --list                           Show suites, stages, modes, scenarios, and default params
  -h, --help                       Show this help

Stages:
  lint          Static checks (verify lint, govulncheck, shell syntax, bench/kind unit tests)
  lint-fast     Offline static checks (verify lint, shell syntax, bench/netem/kind unit tests)
  unit          Race tests, 60% coverage gate, and build (./scripts/verify.sh test)
  unit-short    Fast race tests with -short (5 DST seeds) for tight edit-test loops
  node          Node chat-upstream, inventory contract, inventory upstream and state tests
  starter       Copy, build, test and restart the starter application
  integration   S3Mock and Azurite testcontainers suites, and the Compose tests
  r2            Signed local Miniflare R2 suite (./scripts/test-r2.sh)
  kind-single   Single-replica kind fault-injection suite
  kind-multi    3-worker kind distributed suite
  kind-rolling  Rolling upgrade/rollback against pinned commit d560705
  kind-starter  Starter application: recovery, clustering and rolling upgrade
  bench         Parameterized 3-worker kind benchmark + baseline comparison
EOF
}

suite=all
stages_csv=""
out_dir="${TMPDIR:-/tmp}/godo-validation-$(date +%Y%m%d-%H%M%S)"
bench_args=()
baseline_path="scripts/bench/baseline.json"
config_path="scripts/bench/config.json"
replicas="${REPLICAS:-}"
pod_cpu_limit="${POD_CPU_LIMIT:-}"
pod_mem_limit="${POD_MEM_LIMIT:-}"
idle_close_s="${IDLE_DB_CLOSE_DELAY_S:-}"
compare_only=""
update_baseline=""
list_only=false

while (( $# > 0 )); do
  case "$1" in
    --suite) suite=$2; shift 2 ;;
    --stages) stages_csv=$2; shift 2 ;;
    --out-dir) out_dir=$2; shift 2 ;;
    --config) config_path=$2; bench_args+=(--config "$2"); shift 2 ;;
    --modes) bench_args+=(--modes "$2"); shift 2 ;;
    --scenarios) bench_args+=(--scenarios "$2"); shift 2 ;;
    --param) bench_args+=(--param "$2"); shift 2 ;;
    --baseline) baseline_path=$2; bench_args+=(--baseline "$2"); shift 2 ;;
    --replicas) replicas=$2; shift 2 ;;
    --pod-cpu-limit) pod_cpu_limit=$2; shift 2 ;;
    --pod-mem-limit) pod_mem_limit=$2; shift 2 ;;
    --idle-close-s) idle_close_s=$2; shift 2 ;;
    --net-profile) bench_args+=(--net-profile "$2"); shift 2 ;;
    --net-seed) bench_args+=(--net-seed "$2"); shift 2 ;;
    --fail-on-regression) bench_args+=(--fail-on-regression); shift ;;
    --compare-only) compare_only=$2; shift 2 ;;
    --update-baseline) update_baseline=$2; shift 2 ;;
    --list) list_only=true; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

if $list_only; then
  echo "Suites:"
  echo "  fast  : lint-fast,unit-short"
  echo "  quick : lint,unit,node,starter,integration,r2"
  echo "  kind  : kind-single,kind-multi,kind-rolling,kind-starter,bench"
  echo "  bench : bench"
  echo "  all   : lint,unit,node,starter,integration,r2,kind-single,kind-multi,kind-rolling,kind-starter,bench"
  echo
  python3 -B -m scripts.bench.runner --config "$config_path" --list
  exit 0
fi

if [[ -n $update_baseline ]]; then
  python3 -B -m scripts.bench.compare --baseline "$baseline_path" --current "$update_baseline" --update-baseline
  exit 0
fi

if [[ -n $compare_only ]]; then
  mkdir -p "$out_dir"
  compare_flags=(--baseline "$baseline_path" --current "$compare_only" --config "$config_path" --markdown-out "$out_dir/comparison.md")
  for arg in "${bench_args[@]}"; do
    if [[ $arg == --fail-on-regression ]]; then
      compare_flags+=(--fail-on-regression)
    fi
  done
  python3 -B -m scripts.bench.compare "${compare_flags[@]}"
  exit $?
fi

if [[ -z $stages_csv ]]; then
  case "$suite" in
    fast)  stages_csv="lint-fast,unit-short" ;;
    quick) stages_csv="lint,unit,node,starter,integration,r2" ;;
    kind)  stages_csv="kind-single,kind-multi,kind-rolling,kind-starter,bench" ;;
    bench) stages_csv="bench" ;;
    all)   stages_csv="lint,unit,node,starter,integration,r2,kind-single,kind-multi,kind-rolling,kind-starter,bench" ;;
    *) echo "Unknown suite: $suite" >&2; exit 2 ;;
  esac
fi

mkdir -p "$out_dir"
IFS=',' read -r -a stages <<<"$stages_csv"

run_stage() {
  local stage=$1
  case "$stage" in
    lint)
      CGO_ENABLED=1 ./scripts/verify.sh lint
      ./scripts/verify.sh vuln
      for script in scripts/*.sh; do bash -n "$script"; done
      if command -v shellcheck >/dev/null 2>&1; then
        shellcheck scripts/*.sh
      fi
      ./scripts/test-ci-changes.sh
      python3 -B -m unittest discover -s scripts/bench -v
      node --test scripts/r2/netem.test.mjs
      python3 -I -B scripts/kind/test_soak.py
      python3 -I -B scripts/kind/test_rolling.py
      python3 -I -B scripts/kind/test_failover.py
      ;;
    lint-fast)
      CGO_ENABLED=1 ./scripts/verify.sh lint
      for script in scripts/*.sh; do bash -n "$script"; done
      if command -v shellcheck >/dev/null 2>&1; then
        shellcheck scripts/*.sh
      fi
      ./scripts/test-ci-changes.sh
      python3 -B -m unittest discover -s scripts/bench -v
      node --test scripts/r2/netem.test.mjs
      python3 -I -B scripts/kind/test_soak.py
      python3 -I -B scripts/kind/test_rolling.py
      python3 -I -B scripts/kind/test_failover.py
      ;;
    unit)
      CGO_ENABLED=1 ./scripts/verify.sh test
      ;;
    unit-short)
      local modules dir packages=()
      modules=$(./scripts/modules.sh build)
      for dir in $modules; do
        packages+=("$dir/...")
      done
      CGO_ENABLED=1 go test -short -race "${packages[@]}"
      ;;
    node)
      node --test examples/chat-upstream/server.test.ts
      node --test examples/inventory/contract/contract.test.mjs
      node --test examples/inventory-upstream/server.test.ts
      node --test examples/state/cart.test.ts
      node --test scripts/r2/netem.test.mjs
      ;;
    integration)
      ./scripts/test-integration.sh
      ./scripts/test-inventory-compose.sh
      ./scripts/test-starter.sh compose
      ;;
    starter)
      ./scripts/test-starter.sh
      ;;
    r2)
      ./scripts/test-r2.sh
      ;;
    kind-single)
      ./scripts/test-kind.sh single
      ;;
    kind-multi)
      ./scripts/test-kind.sh multi
      ;;
    kind-rolling)
      ./scripts/test-kind.sh rolling
      ;;
    kind-starter)
      ./scripts/test-kind.sh starter
      ;;
    bench)
      env_args=("BENCH_OUT=$out_dir")
      if [[ -n $replicas ]]; then env_args+=("REPLICAS=$replicas"); fi
      if [[ -n $pod_cpu_limit ]]; then env_args+=("POD_CPU_LIMIT=$pod_cpu_limit"); fi
      if [[ -n $pod_mem_limit ]]; then env_args+=("POD_MEM_LIMIT=$pod_mem_limit"); fi
      if [[ -n $idle_close_s ]]; then env_args+=("IDLE_DB_CLOSE_DELAY_S=$idle_close_s"); fi
      env "${env_args[@]}" ./scripts/test-kind-bench.sh "${bench_args[@]}"
      ;;
    *)
      echo "Unknown stage: $stage" >&2
      return 2
      ;;
  esac
}

summary=()
overall=0
for stage in "${stages[@]}"; do
  stage=${stage// /}
  [[ -n $stage ]] || continue
  echo
  echo "============================================================"
  echo "STAGE: $stage"
  echo "============================================================"
  start_ts=$(date +%s)
  # Called as an if condition, run_stage would ignore every failure but the last.
  set +e
  (set -e; run_stage "$stage")
  rc=$?
  set -e
  if (( rc == 0 )); then
    elapsed=$(( $(date +%s) - start_ts ))
    summary+=("$(printf '%-14s PASS   %4ss' "$stage" "$elapsed")")
  else
    elapsed=$(( $(date +%s) - start_ts ))
    summary+=("$(printf '%-14s FAIL   %4ss (exit %d)' "$stage" "$elapsed" "$rc")")
    overall=$rc
    break
  fi
done

echo
echo "============================================================"
echo "VALIDATION SUMMARY (out-dir: $out_dir)"
echo "============================================================"
for line in "${summary[@]}"; do
  echo "  $line"
done
exit "$overall"
