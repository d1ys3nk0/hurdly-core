# Per-flow routing experiment

The tests in `internal/flowproof` exercise sing-box v1.14.11 as embedded by Hurdly. They are an experiment, not a scheduler or a supported configuration interface. A custom outbound receives `adapter.InboundContext` and an `onClose` callback through `ConnectionHandler` or `PacketConnectionHandler`. It selects a concrete outbound for each flow and passes that flow to sing-box's connection manager. The experiment does not change a global selector. The route tracker observes flows after route selection and is not itself a selection seam.

The TCP fixture holds an authenticated HTTP CONNECT stream through one loopback HTTP proxy while another user reaches a different proxy. It also opens SOCKS and, in the isolated Linux run, TUN concurrently. The two HTTP proxy fixtures return different markers. The test checks inbound, source, destination and username where available, close callbacks, and an unsuccessful dial callback while an existing stream remains usable.

The separate Linux UDP fixture opens two authenticated SOCKS associations. Two direct outbounds bind to different loopback addresses; an echo fixture returns the sender address to distinguish the exits. It checks replies and affinity, a callback after control-channel close, and a callback after five seconds of idle expiry. It does not test TUN UDP, UDP through upstream proxies, or a scheduler's accounting. Linux is required because the fixture uses addresses in 127/8 without adding host addresses.

The isolated TUN fixture routes only `198.18.0.0/15` into the TUN interface. Its proxy endpoints and listeners remain on loopback, outside that route. Successful transfers demonstrate that these specific engine connections avoid recapture. A synthetic direct probe also reaches a loopback upstream while TUN is active without appearing as an inbound client flow. This narrow fixture does not establish a general bypass mechanism for arbitrary engine or probe endpoints.

## Reproduce the isolated Linux checks

From `app/`, build the test executable for the Docker daemon's Linux architecture. The example uses arm64, the architecture used for the recorded run. The container has no external network; only the TUN device and `NET_ADMIN` capability are added. The test refuses to enable TUN unless it sees a Docker container with only a loopback interface.

```sh
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go test -tags with_quic,with_utls -c -o /tmp/hurdly-flowproof.test ./internal/flowproof
docker run --rm --network none --cap-drop ALL --cap-add NET_ADMIN \
  --device /dev/net/tun -e HURDLY_FLOWPROOF_TUN=1 \
  --mount type=bind,src=/tmp/hurdly-flowproof.test,dst=/flowproof,readonly \
  ubuntu:24.04 /flowproof -test.v
```

Run `task check` at the repository root for the ordinary portable checks. The TUN test is opt-in; the UDP fixture skips non-Linux hosts. The proof does not authorize configuring host networking or running the TUN fixture on a live gateway.
