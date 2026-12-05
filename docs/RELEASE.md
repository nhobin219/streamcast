# Releases

A `vX.Y.Z` tag runs `.github/workflows/release.yml`. The build verifies every
package version and both exact `streamcast-client` dependency pins against the tag,
checks the annotated tag message, refuses source overrides, and builds exactly the
sdist and pure wheel of `streamcast`, `streamcast-client` and `streamcast-watch`.
Only uv's `.gitignore` bookkeeping is ignored. The same six archives go to PyPI
and the GitHub release. The smoke job checks the client in isolation and against
the installed broker, and runs the installed watch CLI before publication. The `pypi`
environment requires approval;
PyPI trusts the workflow's OIDC identity, with no API token. The client uploads
first so both dependents can resolve it; retries skip files already uploaded.

The first release carrying the watch is **0.33.0**; 0.32.0 contains no watch
publication. Follow AGENTS.md's release PR procedure: bump `version` in root,
`client/` and `watch/pyproject.toml`, both exact client dependencies (root and
watch), run `uv lock` to update the workspace entries, and date the changelog.
A release PR sets all three project versions, both exact client pins, the workspace
lock entries and the chart version/appVersion to X.Y.Z, and dates the changelog
for that release. Bump the watch image tags in `README.md`, `client/README.md`,
`docs/API.md` and `watch/README.md`, the watch install pins in `watch/README.md`,
and the broker image tag in `charts/streamcast/README.md` together. The release
guard checks these documented versions against the tag so published descriptions
point to the matching images.

Before the 0.33.0 tag, a person must:

- Register a pending PyPI trusted publisher for the new **streamcast-watch** project:
  owner **nhobin219**, repository **streamcast**, workflow filename **release.yml**,
  environment **pypi**. These match the workflow identity; without the registration
  PyPI rejects the first watch upload. Keep the existing publishers and environment
  approval protection in place. No token or new repository secret is needed.
- Ensure the new GHCR package **ghcr.io/nhobin219/streamcast-watch** permits this
  repository's `GITHUB_TOKEN` to write (inherit repository permissions, or grant
  `nhobin219/streamcast` Actions write access if the package already exists). Ensure
  **public visibility for anonymous pulls**, as the published READMEs require,
  including pulls through hhr-infra's ECR pull-through cache. GHCR creates new
  packages private; for a new package, make it public immediately after the first
  workflow creates it and verify an anonymous pull of the release version.
  `read:packages` access alone does not satisfy the public installation instructions.
  The watch image is published publicly at `ghcr.io/nhobin219/streamcast-watch`;
  the controller verified this on 2026-12-05 by anonymously pulling version 0.33.0.
- Obtain review of the hhr-infra watch deployment caller and the maintainer's approval
  of the 0.33.0 release commit/tag, as AGENTS.md requires for a new public feature.
  Merge the release PR and confirm its main tree passed CI before tagging.

After approved PyPI publication, native amd64 and arm64 runners publish each image
by immutable digest. `docker/build-push-action@v6` uses the same default BuildKit
provenance for both images. Separate one-day digest artifacts prevent the watch
and broker manifests from mixing. The merge jobs tag each manifest with `X.Y.Z`
and the commit SHA:

| Image | Release job | Digest output |
| --- | --- | --- |
| `ghcr.io/nhobin219/streamcast` | Publish versioned multi-architecture image | `Merge release digests` log |
| `ghcr.io/nhobin219/streamcast-watch` | Publish versioned multi-architecture watch image | `Merge release digests` log |

Read the index digest from `pushing sha256:… to ghcr.io/nhobin219/streamcast-watch:X.Y.Z`
in the watch job's `Merge release digests` log. For the broker, read
`pushing sha256:… to ghcr.io/nhobin219/streamcast:X.Y.Z` in its corresponding step.
The `copying` lines name per-architecture or attestation manifests, not the index.
Cross-check the top-level `Digest:` from
`docker buildx imagetools inspect ghcr.io/nhobin219/streamcast-watch:X.Y.Z`
(or the broker image).
Use that digest, rather than a per-architecture build digest, for hhr-infra's
`…/streamcast-watch:X.Y.Z@sha256:…` pin. Only the broker has the existing serialized
`latest` promotion; watch deployments use the version and digest. The chart keeps
its existing publication path. Watch all release jobs through and verify all three
version-specific PyPI JSON endpoints listed in AGENTS.md after an approved release.
