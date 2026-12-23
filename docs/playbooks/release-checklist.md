# Playbook: Release Checklist

Pushing a `v*` tag publishes the Go module version, a signed container image
and runs the consumer smoke test. The module proxy caches tags permanently:
never move or reuse one. Fix a bad release with a new patch version, and add a
`retract` directive to `go.mod` if needed.

## Before tagging

- [ ] The commit is on `main` with the full CI matrix green.
- [ ] `./scripts/test-consumer.sh` passes, and
  `./scripts/test-consumer.sh <commit>` passes against the pushed commit
  without a replacement.
- [ ] The image builds and reports its version:

  ```sh
  docker build --build-arg VERSION=v0.1.0 -t godo-release-check .
  docker run --rm godo-release-check -version
  ```

- [ ] The Go version matches in `go.mod`, `Dockerfile`, `README.md` and
  `examples/inventory/README.md`.
- [ ] Release notes list API changes, new or renamed environment variables, and
  storage-format or rollback limits
  (see [storage format changes](storage-format-changes.md)).
- [ ] The version follows semver. While on v0, put breaking changes in a minor
  version, not a patch.

## Tag

```sh
git tag -a v0.1.0 -m v0.1.0 <commit>
git push origin v0.1.0
```

## After tagging

- [ ] Both jobs in the `Release` workflow pass: `image` and `consumer`.
- [ ] `ghcr.io/viethoangcr/go-durable-objects:0.1.0` (no `v`) can be pulled and
  `-version` prints the tag.
- [ ] The version appears on
  [pkg.go.dev](https://pkg.go.dev/github.com/viethoangcr/go-durable-objects).
- [ ] Publish the GitHub release with the notes. For the first release, replace
  the commit-hash advice in `examples/inventory/README.md`.
