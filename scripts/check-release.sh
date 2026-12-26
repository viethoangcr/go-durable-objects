#!/usr/bin/env bash
# Check that a version is valid for the public API changes since the last tag, and
# that everything pinned to a release or Go version is current.
# gorelease accepts any change on v0; importers also need patch versions to stay
# compatible, so this rejects breaking changes there.
set -euo pipefail
cd "$(dirname "$0")/.."

version=${1:?usage: check-release.sh vX.Y.Z[-rc.N]}
module=github.com/viethoangcr/go-durable-objects

fail() { echo "release: $*" >&2; exit 1; }

number='(0|[1-9][0-9]*)'
[[ $version =~ ^v$number\.$number\.$number(-rc\.$number)?$ ]] || fail "invalid version $version"
patch=${BASH_REMATCH[3]}

# Pins that a release must move forward.
template=$(sed -n "s#^require $module ##p" examples/starter/template/go.mod.tmpl)
[[ $template == "${version%-rc.*}" ]] || fail "the starter template requires $template, not ${version%-rc.*}"
latest=$(GOWORK=off go list -m -versions -f '{{range .Versions}}{{println .}}{{end}}' "$module" | grep . | tail -n 1)
previous=$(sed -n 's/^previous=\(v[^ ]*\).*/\1/p' scripts/test-upgrade.sh)
[[ $previous == "$latest" ]] || fail "test-upgrade.sh upgrades from $previous, but the latest release is $latest"
toolchain=$(sed -n 's/^toolchain go//p' go.work)
for file in Dockerfile examples/inventory/Dockerfile examples/starter/template/Dockerfile; do
  grep -q "^FROM golang:$toolchain-" "$file" || fail "$file does not build with Go $toolchain"
done

report=$(GOWORK=off go run golang.org/x/exp/cmd/gorelease@v0.0.0-20261221221335-b60be12c2001 -version="$version") ||
  { echo "$report"; fail "gorelease rejected $version"; }
echo "$report"

breaking=$(awk -v module="$module" '
  /^# / { package = $2 }
  /^## incompatible changes/ && package !~ "^" module "/(cmd|examples)(/|$)" { print package }
' <<<"$report")
[[ $patch == 0 || -z $breaking ]] || fail "$version is a patch but breaks: $breaking"
