#!/usr/bin/env bash
# Check that a published tag, its image, provenance, signature and release notes
# describe the same commit and version. Needs gh, docker buildx, jq and cosign.
set -euo pipefail

version=${1:?usage: verify-release.sh vX.Y.Z[-rc.N]}
repo=viethoangcr/go-durable-objects
image=ghcr.io/$repo

fail() { echo "release: $*" >&2; exit 1; }

commit=$(gh api "repos/$repo/commits/$version" --jq .sha)
digest=$(docker buildx imagetools inspect "$image:${version#v}" --format '{{.Manifest.Digest}}')
for program in godo doctl; do
  got=$(docker run --rm --entrypoint "$program" "$image@$digest" -version)
  [[ $got == "$version" ]] || fail "$program reports $got, want $version"
done
built=$(docker buildx imagetools inspect "$image@$digest" --format '{{json .Provenance}}' |
  jq -r '.SLSA.buildDefinition.externalParameters.request.args | "\(."build-arg:VERSION") \(."label:org.opencontainers.image.revision")"')
[[ $built == "$version $commit" ]] || fail "provenance names $built, want $version $commit"
notes=$(gh release view "$version" --repo "$repo" --json body --jq .body)
[[ $notes == *"$image@$digest"* ]] || fail "the release notes do not name $digest"
cosign verify "$image@$digest" \
  --certificate-identity "https://github.com/$repo/.github/workflows/release.yml@refs/heads/main" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com >/dev/null
echo "release: $version is consistent ($digest)"
