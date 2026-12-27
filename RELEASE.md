# Publishing Hurdly Core

Use an approved, tested commit on main. Confirm the version is unused in Git tags, GitHub Releases and GHCR. Never replace a published tag. Use Python 3.12+, Go 1.26+, Docker Buildx with a multi-platform builder and the GitHub CLI. Run the following in a POSIX shell at the repository root.

```sh
set -eu
version=v0.1.0
revision=$(git rev-parse HEAD)
work=$(mktemp -d)
image=ghcr.io/d1ys3nk0/hurdly
python3 -B -m unittest scripts/test_release.py
task check
python3 scripts/release.py "$version" "$work/assets"
(cd "$work/assets" && shasum -a 256 -c SHA256SUMS)
```

The builder uses a Git archive of HEAD. It includes a vendored source archive with the revision and the build scripts. To rebuild the CLI offline with the same Go version, extract that archive, enter `app` and set `version` to the release tag.

```sh
CGO_ENABLED=0 go build -mod=vendor -trimpath -tags with_quic,with_utls \
  -ldflags "-s -w -X main.version=$version" -o hurdly ./cmd/hurdly
```

Review the target-specific notices and distribution requirements before publication. Test the native CLI with `version` and `check app/examples/shared.json`. Release archives include the GPL license, third-party notices and revision. The Darwin CLI is separate from the macOS installer.

## Container

Use the exact Linux binaries and notices from the archives. The default example is a loopback-only direct HTTP proxy. Supply a portable configuration to use pools.

```sh
mkdir "$work/image"
for arch in amd64 arm64; do
  mkdir "$work/image/$arch"
  tar -xzf "$work/assets/hurdly-$version-linux-$arch.tar.gz" -C "$work/image/$arch"
done
git show "${revision}:app/examples/docker-gateway.json" > "$work/image/gateway.json"
cat > "$work/image/Dockerfile" <<'DOCKER'
FROM --platform=$BUILDPLATFORM golang:1.26 AS certs
FROM scratch
ARG TARGETARCH
COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY ${TARGETARCH}/ /
COPY gateway.json /etc/hurdly/gateway.json
USER 65532:65532
ENTRYPOINT ["/hurdly"]
CMD ["run", "/etc/hurdly/gateway.json"]
DOCKER
```

## Publish and verify

Wait for the commit's CI checks. Prepare release notes outside the assets directory, including behavioral changes, opt-in settings, limitations and the image name. Publish the release only after verifying the image. Keep the release in draft if publication fails.

```sh
test "$(git rev-parse HEAD)" = "$revision"
git tag -a "$version" "$revision" -m "Hurdly Core $version"
git push origin "refs/tags/$version"
gh release create "$version" --verify-tag --draft --title "Hurdly Core $version" \
  --notes-file "$work/notes.md" "$work/assets/"*
docker buildx build --platform linux/amd64,linux/arm64 \
  --label org.opencontainers.image.source=https://github.com/d1ys3nk0/hurdly-core \
  --label org.opencontainers.image.revision="$revision" \
  --label org.opencontainers.image.version="$version" \
  --tag "$image:$version" --push "$work/image"
docker buildx imagetools inspect "$image:$version"
for arch in amd64 arm64; do
  docker run --pull=always --rm --platform "linux/$arch" "$image:$version" version
done
gh release edit "$version" --draft=false
gh release download "$version" --dir "$work/download"
(cd "$work/download" && shasum -a 256 -c SHA256SUMS)
cmp "$work/assets/SHA256SUMS" "$work/download/SHA256SUMS"
```

Check anonymous access separately. Record the release URL, image digest, revision and any registry access requirements. Recheck the downloaded native binary and stop if any version or checksum differs.
