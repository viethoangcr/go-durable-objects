#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
GOWORK=off go -C tools build -o "$tmp/" google.golang.org/protobuf/cmd/protoc-gen-go google.golang.org/grpc/cmd/protoc-gen-go-grpc
dir=proto/actor/v1
PATH="$tmp:$PATH" protoc --go_out="paths=source_relative:$tmp" \
  --go-grpc_out="paths=source_relative:$tmp" "$dir/actor.proto"
for file in actor.pb.go actor_grpc.pb.go; do
  # The host protoc version varies; the Go generators are pinned in tools/go.mod.
  sed -E '/^\/\/[[:space:]]+(- )?protoc[[:space:]]+v/d' "$tmp/$dir/$file" > "$tmp/$file"
  if [[ ${1:-} == --check ]]; then
    diff -u "$dir/$file" "$tmp/$file"
  else
    cp "$tmp/$file" "$dir/$file"
  fi
done
