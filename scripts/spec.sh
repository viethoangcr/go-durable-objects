#!/usr/bin/env bash
# Checks the specifications in spec/ with TLC and Apalache, in a container. It needs only Docker.
#   scripts/spec.sh          short stories, the planted mistakes, and the proofs
#   scripts/spec.sh stories  only the short stories and the planted mistakes
#   scripts/spec.sh mistakes | proofs   only these
#   scripts/spec.sh large    the larger stories and proof, for a change of the rules
#   scripts/spec.sh CONFIG   one configuration, such as Files.cfg, with all that TLC says
set -euo pipefail
cd "$(dirname "$0")/.."

mode=${1:-all}
case $mode in
  all | stories | mistakes | proofs | large) ;;
  *.cfg) [[ -f spec/$mode ]] || { echo "spec/$mode does not exist" >&2; exit 2; } ;;
  *) echo "usage: $0 [stories | mistakes | proofs | large | CONFIG]" >&2; exit 2 ;;
esac

image=godo-spec
docker build -q -t "$image" spec >/dev/null
log=$(mktemp)
trap 'rm -f "$log"' EXIT

run() {
  docker run --rm --init --network none --cpus "${SPEC_CPUS:-4}" --memory 6g \
    -v "$PWD/spec:/spec:ro" "$image" "$@" >"$log" 2>&1
}

fail() { cat "$log"; echo "spec: $*" >&2; exit 1; }

# tlc CONFIG tries every order of steps within the limits of CONFIG.
tlc() {
  run java -XX:+UseParallelGC -Xmx4g tlc2.TLC -workers 4 -metadir /tmp/tlc -noGenerateSpecTE -config "$1" Files.tla
}

# right CONFIG: the rules hold.
right() {
  tlc "$1" || fail "$1: a rule is broken. The story is above."
  echo "ok       $1: $(grep 'distinct states found, 0' "$log"), $(sed -n 's/^Finished in \(.*\) at.*/\1/p' "$log")"
}

# wrong CONFIG: TLC must find the planted mistake. Exit code 12 means that a rule is broken, and nothing else.
wrong() {
  local code=0
  tlc "$1" || code=$?
  [[ $code == 12 ]] || fail "$1: the planted mistake was not found (exit code $code)"
  echo "found    $1, after $(grep -c '^State ' "$log") steps"
}

# proof MODULE ARGUMENTS... checks with Apalache, which starts from any situation and not from the first one.
proof() {
  local module=$1
  shift
  run sh -c 'JVM_ARGS=-Xmx3g apalache-mc check --out-dir=/tmp/out "$@" || { cat /tmp/out/*/*/violation1.tla; exit 1; }' \
    sh "$@" "$module.tla" || fail "$module $*: not proved"
  echo "proved   $module $*, $(sed -n 's/^Total time: \(.*sec\).*/\1/p' "$log")"
}

# A proof has three parts: the list of facts is true at the start, every step keeps it true, and what we want follows
# from it.
proofs() {
  local module=$1 bounds=$2
  proof "$module" "--cinit=$bounds" --init=Start --next=AnyStep --inv=Situation --length=0
  proof "$module" "--cinit=$bounds" --init=AnySituation --next=AnyStep --inv=Situation --length=1
  proof "$module" "--cinit=$bounds" --init=AnySituation --next=AnyStep --inv=Wanted --length=0
}

if [[ $mode == *.cfg ]]; then
  code=0
  tlc "$mode" || code=$?
  cat "$log"
  exit "$code"
fi

if [[ $mode == large ]]; then
  for config in spec/large/*.cfg; do right "${config#spec/}"; done
  proofs FilesProof MoreBounds
  exit
fi

if [[ $mode == all || $mode == stories ]]; then
  right Files.cfg
  right FilesHistory.cfg
  right FilesThreeOwners.cfg
fi
if [[ $mode != proofs ]]; then
  for config in spec/mistakes/*.cfg; do wrong "${config#spec/}"; done
fi
if [[ $mode == all || $mode == proofs ]]; then
  proofs WindowProof Bounds
  proofs FilesProof Bounds
fi
