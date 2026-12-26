---

# Standalone gateway acceptance evidence

This is a bounded fixture report, not a production or Xray compatibility certification. The source candidate was `c5558fd533dfc35d1bf0390b942131fdbe263650`. A clean `git archive` of that revision was cross-compiled for Linux arm64 with `CGO_ENABLED=0` and `-tags with_quic,with_utls`. The binary ran directly in a disposable Docker container with `--network none`, a read-only root and a temporary writable directory. Its process environment contained only an empty `PATH`; no PDM or Tailscale integration was configured. All servers and clients were synthetic loopback fixtures. The isolated engine logs reported a missing default interface, as expected in this environment, while the named tests passed.

## Observations

- A portable configuration with a DIRECT policy served one HTTP forwarding request, one CONNECT tunnel and one SOCKS5 TCP connection to a loopback HTTP server. The standalone `hurdly run` process exited successfully after SIGTERM. This is a startup and protocol smoke test; it does not demonstrate a qualified proxy pool.
- The same standalone executable ran `watchdog -once` as a separate process. It reported success through the running portable listener and failure after the gateway was stopped; no restart occurred. This proves detection of a stopped listener in this fixture, not alert delivery or detection of a broken listener while its pool remains ready.
- A separate raw sing-box configuration sent an APT-cache-shaped GET and LiteLLM- and STP-shaped POST requests through a synthetic HTTP upstream. The upstream returned a `proxy-marker`; with `NO_PROXY=127.0.0.1`, the same Python urllib clients received `direct-origin` from the local origin. Both uppercase and lowercase proxy variables were set per process, including HTTP and HTTPS proxy variables. The test used HTTP URLs only; HTTPS client behavior was not measured. These are generic request shapes, not tests of APT, LiteLLM or STP software. The proxy-shaped client probe used raw mode to provide a deterministic upstream; it did not demonstrate those requests through a qualified portable pool. Environment variable support and bypass matching are client-specific.
- On the same Linux candidate, the existing isolated engine fixtures passed `TestPortablePoolIsolation`, `TestPortableRuntimeImportsQualifiesAndProxies`, `TestPortableRuntimeHeldStreamsAcrossManualChange`, `TestRuntimeAutomaticallyRecoversAndStops`, `TestSourceSnapshotRestoresAfterFetchFailure`, `TestRuntimeRequalifiesRestoredSnapshot`, `TestRefreshSourcesReplacesOnlyQualifiedMembership`, `TestRefreshDrainsHeldTCPFlow`, `TestPortableSOCKSUDPQualifiedProxy`, and `TestSOCKSUDPRelayReleasesPortOnIdleAndControlClose`. These test runtime components, rather than the standalone binary entrypoint. Their assertions bound the evidence: they are not a throughput or endurance benchmark.

The smoke requests were sequential. No maximum capacity, sustained load, production stream duration or resource budget was measured. The temporary client scripts used for the two standalone probes were not retained as repository fixtures; those observations are not independently replayable from this document alone. The committed Go fixtures can be rerun in a network-isolated Linux environment with the tagged build, for example:

```sh
go test -tags with_quic,with_utls ./internal/engine -run '^(TestPortablePoolIsolation|TestPortableRuntimeImportsQualifiesAndProxies|TestPortableRuntimeHeldStreamsAcrossManualChange|TestRuntimeAutomaticallyRecoversAndStops|TestSourceSnapshotRestoresAfterFetchFailure|TestRuntimeRequalifiesRestoredSnapshot|TestRefreshSourcesReplacesOnlyQualifiedMembership|TestRefreshDrainsHeldTCPFlow|TestPortableSOCKSUDPQualifiedProxy|TestSOCKSUDPRelayReleasesPortOnIdleAndControlClose)$'
```

Run from `app/` in an isolated Linux environment with no external network. The fixtures use local test servers and synthetic inputs.

## Inputs and remaining boundaries

The supported source subset and rejection rules are described in [Source import boundary](sources.md): SOCKS, HTTP, VLESS and Hysteria2 links and the documented sing-box outbound subset are accepted; unsupported transports, chained outbounds, nested file paths and incompatible Xray-specific Reality options are rejected. Source refresh and requalification semantics are described in [Source refresh state](source-refresh.md). Those documents describe the implementation contract; the standalone smoke above did not exercise every format.

This report does not establish production upstream interoperability, Xray configuration compatibility, real client behavior, public UDP reachability, external packet-level leak prevention, or a capacity limit. Independent watchdog monitoring covers an HTTP proxy transfer and does not by itself prove SOCKS, UDP or external connectivity; see [Independent watchdog](watchdog.md). Packet capture, container publishing, client applications and production environments need their own evidence.
