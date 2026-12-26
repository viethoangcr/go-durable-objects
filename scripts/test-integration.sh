#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

go -C integration test -tags=integration -count=1 -v -run '^Test(S3|Azure)DurableIntegration$' .
