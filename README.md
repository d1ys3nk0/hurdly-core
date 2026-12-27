# Hurdly Core

Hurdly is an independent proxy gateway and VPN project. The entrypoint runs an embedded sing-box engine with a portable Hurdly configuration or a raw sing-box JSON configuration. Portable configuration supports policies, pools and optional authenticated local controls; see [management controls](app/docs/management.md).

## Downloads

[GitHub releases](https://github.com/d1ys3nk0/hurdly-core/releases) provide Linux and Darwin CLI archives for amd64 and arm64, Windows amd64, source with vendored dependencies and SHA-256 checksums. Pull the matching Linux image with `docker pull ghcr.io/d1ys3nk0/hurdly:<tag>`, replacing `<tag>` with the release version including its leading `v`. Its default configuration is a loopback-only direct HTTP proxy.

For proxy pools, start with the [resilient gateway example](app/examples/resilient.json). Replace the placeholder probe targets and supply a subscription. Review the [configuration](app/docs/configuration.md) before allowing independent health checks to contact those targets directly. See [monitoring](app/docs/monitoring.md) for per-provider transfers and [management](app/docs/management.md) for pool counts and recovery liveness.

## Build and test

Install Go 1.26 or later and [Task](https://taskfile.dev/). The module lives in `app/` and has no Apple assets. From the repository root, run `task check`. To work in the application independently, run `task check` from `app/`. The resulting executable is `app/bin/hurdly`; run `app/bin/hurdly version` to inspect its version, or `app/bin/hurdly run config.json` to run a sing-box configuration in the foreground. Stop it with SIGINT or SIGTERM. The same executable supports portable Hurdly and raw sing-box configuration.

The Go module and pinned engine require Go 1.26.

The CLI provides `version`, `run`, `check`, `watchdog`, `live`, `status`, `pools`, `servers`, `events`, `select`, `resurvey`, `diagnose`, and `reload`. See [management controls](app/docs/management.md) for control commands.

Generate a portable configuration with automatic UDP checks using `hurdly config init --udp > gateway.json`. Set the subscription path and TCP health target in the generated file before running `hurdly check gateway.json`. See [UDP qualification](app/docs/udp.md) for transport admission and [Docker gateway](app/docs/docker-gateway.md) for container setup.

## Integration

The portable Go API is available at `github.com/d1ys3nk0/hurdly-core/app/core`: call `core.Load(path)`, `core.Validate(config)`, and `core.Start(ctx, config)`, then close the returned runtime. The configuration path resolves relative source files against its directory. Build with the same `with_quic,with_utls` tags as the CLI.

Build a local image with `docker build -t hurdly:local app`, then start the default gateway with `docker run --rm --read-only --network host hurdly:local`. See the [Docker gateway guide](app/docs/docker-gateway.md) for network requirements and configuration. The optional macOS integration is maintained in [hurdly-macos](https://github.com/d1ys3nk0/hurdly-macos).

## Identity and releases

The command is `hurdly`, the Go module is `github.com/d1ys3nk0/hurdly-core/app`, and the release container image is `ghcr.io/d1ys3nk0/hurdly`. Hurdly does not depend on SBM.

Releases use a single canonical `vMAJOR.MINOR.PATCH` version across components. Development builds report `dev`; release tooling must set the command's version consistently. Pushing a stable version tag automatically publishes the CLI archives, corresponding source and multi-platform image after CI passes. See [release instructions](RELEASE.md).

## License and dependencies

Hurdly is licensed under the GNU General Public License, version 3. See [LICENSE](LICENSE), reproduced from the [GNU GPL v3 text](https://www.gnu.org/licenses/gpl-3.0.txt). No SBM material is reused. Before adding an engine or other dependency, review its license, attribution, source distribution obligations, and branding restrictions for compatibility with GPLv3 and Hurdly's distribution. Do not imply affiliation with another project.

## Embedded engine build

Hurdly embeds [sing-box v1.14.11](https://github.com/SagerNet/sing-box/tree/v1.14.11), copyright 2022 nekohasekai, licensed GPL-3.0-or-later. Hurdly is not affiliated with sing-box. Its source and license are available at that link. The module versions and checksums are recorded in `app/go.mod` and `app/go.sum`. Distributors must provide the corresponding source, applicable third-party notices and build instructions with binaries under the relevant licenses, including GPLv3.

Build with `go build -tags with_quic,with_utls ./cmd/hurdly` from `app/`, or use `task build` there. The tags include Hysteria2 (QUIC) and Reality/uTLS; TUN, HTTP, SOCKS and VLESS are registered by the engine. A build without these tags lacks the corresponding features. Opening a TUN device requires appropriate platform permissions; the core does not configure the host.

The linked dependency set for the tagged Darwin arm64 build was inventoried with `go list -deps -tags with_quic,with_utls`; the module license files include GPL-3.0-or-later, MPL-2.0, Apache-2.0, BSD, MIT, ISC, Unlicense and CC0 terms. `google.golang.org/grpc` also includes a NOTICE file. sing-box's license additionally restricts derivative naming and implied association. Preserve applicable copyright, license and notice files, the sing-box naming and association condition, and corresponding source when distributing binaries. Review each release target's dependency set; this inventory is not a completed release notice bundle.
