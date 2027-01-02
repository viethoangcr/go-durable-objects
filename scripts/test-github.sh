#!/usr/bin/env bash
# Runs every test on GitHub for the pushed branch, in parallel, and waits for the result.
# It needs the gh CLI and costs nothing on this computer.
#   scripts/test-github.sh                 ci.yml, kind.yml and spec.yml
#   scripts/test-github.sh ci.yml ...      only these workflows
set -euo pipefail
cd "$(dirname "$0")/.."

workflows=("$@")
[[ $# -gt 0 ]] || workflows=(ci.yml kind.yml spec.yml)
branch=$(git branch --show-current)
commit=$(git rev-parse HEAD)
pushed=$(git ls-remote origin "refs/heads/$branch" | cut -f1)
[[ -n $branch && $pushed == "$commit" ]] || { echo "push the current branch first: GitHub tests what it has" >&2; exit 2; }

newest() {
  gh run list --workflow "$1" --branch "$branch" --commit "$commit" --event workflow_dispatch --limit 1 \
    --json databaseId --jq '.[0].databaseId // 0'
}

runs=()
for workflow in "${workflows[@]}"; do
  before=$(newest "$workflow")
  gh workflow run "$workflow" --ref "$branch" >/dev/null
  run=$before
  for _ in {1..30}; do
    [[ $run == "$before" ]] || break
    sleep 2
    run=$(newest "$workflow")
  done
  [[ $run != "$before" ]] || { echo "$workflow did not start" >&2; exit 1; }
  runs+=("$run")
  echo "$workflow: $(gh run view "$run" --json url --jq .url)"
done

failed=0
for run in "${runs[@]}"; do
  gh run watch "$run" --interval 30 --exit-status >/dev/null || failed=1
  gh run view "$run" --json workflowName,conclusion,jobs --jq '"\(.workflowName): \(.conclusion)",
    (.jobs[] | select(.conclusion != "skipped") |
      "  \(.conclusion)  \(((.completedAt | fromdate) - (.startedAt | fromdate)) / 60 | floor)m  \(.name)")'
done
exit "$failed"
