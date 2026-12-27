# Playbook: Release Checklist

Releases are made by the [`Release`](../../.github/workflows/release.yml)
workflow, never by pushing a tag. A tag publishes the Go module and the module
proxy keeps it permanently, so the workflow publishes only after `check` and
`image` pass:

1. **check**: the version is valid for the API changes, the tag is unused, CI is
   green on the commit, there are no known vulnerabilities, and the consumer
   test passes against the commit.
2. **image**: the image is built, reports its version, and is signed.
3. **publish**: the tag and GitHub release are created.
4. **verify**: the consumer test passes against the tag, and the image can be
   pulled without credentials. It first waits up to 35 minutes, because the Go proxy and
   checksum database can lag behind a new tag.

## Before

- [ ] The version follows [compatibility](../reference/compatibility.md).
- [ ] Storage-format or rollback limits are known
  (see [storage format changes](storage-format-changes.md)).
- [ ] `toolchain` in `go.work` matches the `Dockerfile`,
  `examples/inventory/Dockerfile` and `examples/starter/template/Dockerfile` and
  is the latest stable Go. The `go` directive in `go.mod` follows the
  [minimum version policy](../reference/compatibility.md#minimum-go-version).
- [ ] `examples/starter/template/go.mod.tmpl` requires the version being released,
  or for a candidate the version it leads to.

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
- [ ] Edit the generated notes to call out breaking changes, new or renamed
  environment variables, a raised minimum Go version, and storage or rollback
  limits.
- [ ] The version appears on
  [pkg.go.dev](https://pkg.go.dev/github.com/viethoangcr/go-durable-objects).
- [ ] After the first release, replace the commit-hash advice in
  `examples/inventory/README.md` and the `replace` advice in
  `docs/guides/starter.md`.

## Bad release

Never move, delete or reuse a tag. Fix it in a new patch version, and add a
`retract` directive with the reason to `go.mod` in that patch so `go get` avoids
the bad one.
