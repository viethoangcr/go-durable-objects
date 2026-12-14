#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cp scripts/r2/{package.json,package-lock.json,fixture.mjs} "$tmp/"
npm ci --prefix "$tmp" --no-audit --no-fund
node "$tmp/fixture.mjs"
