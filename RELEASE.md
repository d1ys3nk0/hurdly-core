# Publishing Hurdly Core

Push a new stable semantic version tag on the tested commit. For example, to publish version 0.2.0 from the current commit, run the following commands after confirming the version is unused.

```sh
git tag -a v0.2.0 -m "Hurdly Core v0.2.0"
git push origin refs/tags/v0.2.0
```

The [CI workflow](.github/workflows/ci.yml) automatically builds and publishes the release. Use tags of the form `vMAJOR.MINOR.PATCH` with decimal components and no leading zeros. Branches, pull requests, tag deletions and manual runs cannot publish. Do not move an existing release tag.

## What runs

1. Test on Linux and macOS, including race detection. Cross-build all five CLI targets.
2. In parallel, build the release archives from the tagged Git tree, bundle vendored source and per-target notices, and generate SHA-256 checksums. Package the same Linux binaries in an OCI image for amd64 and arm64.
3. After all checks pass, publish `ghcr.io/d1ys3nk0/hurdly:<tag>`, check the public manifest against the built image and run its version command.
4. Create a GitHub Release with generated notes and the image digest, upload the five CLI archives, corresponding source and checksums, and verify downloaded assets.

Only the publish job requests write permissions. It uses GitHub's built-in workflow token. Keep the repository's Actions write access to the `hurdly` package enabled. The package must allow anonymous pulls. Review distribution and attribution requirements when dependencies or targets change.

If a transient publication step fails, rerun the failed job against its original bundle. An existing image must match the built digest. A draft can resume uploading assets. Published GitHub releases are verified without replacing their files. Use a new version for code changes.

## Rehearse without publishing

Run the workflow manually to build a `v0.0.0` rehearsal bundle. To build locally from HEAD, use Python 3.12+ and Go 1.26+ from the repository root.

```sh
work=$(mktemp -d)
python3 -B -m unittest scripts/test_release.py
python3 scripts/release.py v0.0.0 "$work/assets" --image-context "$work/image"
(cd "$work/assets" && shasum -a 256 -c SHA256SUMS)
docker buildx build --target release --platform linux/arm64,linux/amd64 --provenance=false \
  --output "type=oci,dest=$work/image.tar" "$work/image"
```

Use a multi-platform Buildx builder with OCI export support. The default container example provides a loopback-only direct HTTP proxy. Supply a portable configuration to use proxy pools.

## Rebuild from source

Extract the release's source archive, enter `app` and set `version` to the release tag. The archive includes dependencies for the five release targets. With the same Go toolchain, build the CLI offline using the following command.

```sh
GOWORK=off GOPROXY=off CGO_ENABLED=0 go build -mod=vendor -trimpath \
  -tags with_quic,with_utls -ldflags "-s -w -X main.version=$version" \
  -o hurdly ./cmd/hurdly
```
