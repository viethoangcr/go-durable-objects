# Playbook: release checklist

Use the [`Release`](../../.github/workflows/release.yml) workflow for every release. Never push a `v*` tag manually. Pushing a tag publishes the Go module permanently to the Go module proxy, so the workflow publishes only after `check` and `image` pass.

The workflow runs four jobs in order:

1. **check**: Verifies that the version matches the API changes, the tag is unused, `ci.yml` and `kind.yml` passed on the commit, no known vulnerabilities exist, and `./scripts/test-consumer.sh` and `./scripts/test-starter.sh` pass against the commit without `replace` directives.
2. **image**: Builds the container image, verifies its `-version` output, and pushes it to GitHub Container Registry (GHCR) with an SBOM, a provenance attestation, and a cosign signature.
3. **publish**: Pushes the tag using the release deploy key (the only credential allowed to create `v*` tags, guarded by the `release` environment) and creates the GitHub release on that tag.
4. **verify**: Waits up to 35 minutes for the Go proxy and checksum database, runs the consumer and starter tests against the published tag, pulls the container image without credentials, and runs `./scripts/verify-release.sh`. That script checks that the tag, `godo -version`, `doctl -version`, provenance, signature, and release notes all report the same version, commit, and digest.

## Before you release

- [ ] The version follows the [compatibility policy](../reference/compatibility.md).
- [ ] The [migration guide](../guides/upgrading.md#migration-guide) covers every breaking change, deprecated API, and changed default.
- [ ] Storage-format and rollback limits are documented (see [rolling-safe storage format changes](storage-format-changes.md)).
- [ ] The `toolchain` directive in `go.work` matches `Dockerfile`, `examples/inventory/Dockerfile`, and `examples/starter/template/Dockerfile`, and uses the latest stable Go release. The `go` directive in `go.mod` follows the [minimum Go version policy](../reference/compatibility.md#minimum-go-version).
- [ ] `examples/starter/template/go.mod.tmpl` requires the version you are releasing (or, for a release candidate, the final version it leads to).
- [ ] Both `ci.yml` and `kind.yml` passed on the latest `main` commit. Merging a PR does not start `kind.yml`, and a Dependabot auto-merge starts neither. Trigger them with `gh workflow run kind.yml --ref main` and `gh workflow run ci.yml --ref main`.
- [ ] For v1.0.0, the [v1.0.0 tracker](https://github.com/viethoangcr/go-durable-objects/issues/46) has no open blockers.

Run `./scripts/check-release.sh <version>` to verify the version and toolchain pins before dispatching the workflow (it needs network access for `gorelease`). You need the `gh` CLI and permission to dispatch workflows and approve the `release` environment.

## Run the release

Start with a release candidate such as `v0.2.0-rc.1` when the release workflow, container image, or storage format changed.

```sh
gh workflow run release.yml --ref main -f version=v0.1.0
```

If a job fails before `publish`, no Go tag or GitHub release exists yet. GHCR image tags and digests may already have been pushed, and rerunning with the same version overwrites them.

## After the release

- [ ] All four workflow jobs pass. On the first release, the GHCR package may default to private. Make it public in the GitHub package settings, then rerun only the `verify` job from the workflow run (do not re-dispatch the whole workflow, because the tag now exists).
- [ ] Edit the generated release notes while keeping the image digest. Link the migration guide and list breaking changes, new or renamed environment variables, any raised minimum Go version, and storage or rollback limits.
- [ ] Confirm that the version appears on [pkg.go.dev](https://pkg.go.dev/github.com/viethoangcr/go-durable-objects).
- [ ] After the first release, replace the commit-hash install advice in `examples/inventory/README.md` and the `replace` directive advice in `docs/guides/starter.md`.

## Handling a bad release

Never move, delete, reuse, or manually push a `v*` tag. Repository rulesets block moving, deleting, and reusing tags, and only the release deploy key can create one. Instead, fix the issue in a new patch version and add a `retract` directive with the reason to `go.mod` in that patch so `go get` skips the bad release.
