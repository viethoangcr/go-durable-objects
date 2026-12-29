# Playbook: Release Checklist

Releases are made by the [`Release`](../../.github/workflows/release.yml)
workflow, never by pushing a tag. A tag publishes the Go module and the module
proxy keeps it permanently, so the workflow publishes only after `check` and
`image` pass:

1. **check**: the version is valid for the API changes, the tag is unused,
   `ci.yml` and `kind.yml` are green on the commit, there are no known
   vulnerabilities, and `./scripts/test-consumer.sh` and
   `./scripts/test-starter.sh` pass against the commit without replacements.
2. **image**: the container image is built, reports its version, and is
   published to GitHub Container Registry (GHCR) with an SBOM, provenance
   attestation, and cosign signature.
3. **publish**: the tag is pushed with the release deploy key (the only actor
   allowed to create `v*` tags, via the `release` environment) and the GitHub
   release is created on that existing tag.
4. **verify**: the consumer and starter tests pass against the tag, the image
   can be pulled without credentials, and `./scripts/verify-release.sh` finds
   the same version, commit, and digest in the tag, both `godo` and `doctl`
   `-version` outputs, the provenance, the signature, and the release notes. It
   first waits up to 35 minutes for the Go proxy and checksum database.

## Before

- [ ] The version follows [compatibility](../reference/compatibility.md).
- [ ] The [migration guide](../guides/upgrading.md#migration-guide) covers every
  breaking or deprecated API and changed default.
- [ ] Storage-format or rollback limits are known
  (see [storage format changes](storage-format-changes.md)).
- [ ] `toolchain` in `go.work` matches the `Dockerfile`,
  `examples/inventory/Dockerfile` and `examples/starter/template/Dockerfile` and
  is the latest stable Go. The `go` directive in `go.mod` follows the
  [minimum version policy](../reference/compatibility.md#minimum-go-version).
- [ ] `examples/starter/template/go.mod.tmpl` requires the version being released,
  or for a candidate the version it leads to.
- [ ] `ci.yml` and `kind.yml` ran on the latest `main` commit. A merge does not start
  `kind.yml`, and a Dependabot auto-merge starts neither: use
  `gh workflow run kind.yml --ref main` and `gh workflow run ci.yml --ref main`.
- [ ] For v1.0.0, the
  [tracker](https://github.com/viethoangcr/go-durable-objects/issues/46) has no open blocker.

`./scripts/check-release.sh <version>` checks the version and the pins (needs
network access for `gorelease`). Running the workflow below requires `gh` CLI
and permissions to dispatch workflows and approve the `release` environment.

## Release

Start with a candidate such as `v0.2.0-rc.1` when the workflow, the image or
storage changed.

```sh
gh workflow run release.yml --ref main -f version=v0.1.0
```

If a job fails before `publish`, no Go tag or GitHub release exists, but GHCR
image tags/digests may already have been pushed; rerunning with the same version
can overwrite them.

## After

- [ ] All four jobs pass. On the first release the image package may be private:
  make it public in the package settings, then rerun `verify`.
- [ ] Edit the generated notes, keeping the image digest, to link the migration guide and
  call out breaking changes, new or renamed
  environment variables, a raised minimum Go version, and storage or rollback
  limits.
- [ ] The version appears on
  [pkg.go.dev](https://pkg.go.dev/github.com/viethoangcr/go-durable-objects).
- [ ] After the first release, replace the commit-hash advice in
  `examples/inventory/README.md` and the `replace` advice in
  `docs/guides/starter.md`.

## Bad release

Never move, delete, reuse or manually push a `v*` tag (rulesets block all three,
and only the release deploy key can create one). Fix it in a new patch version,
and add a `retract` directive with the reason to `go.mod` in that patch so
`go get` avoids the bad one.
