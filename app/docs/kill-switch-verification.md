# Isolated kill-switch capture

`TestKillSwitchCapture` exercises the portable SOCKS listener with synthetic loopback destinations. It captures Linux loopback packets and checks destination-port payload markers for IPv4 and IPv6, TCP and UDP. The DIRECT cases must produce captured packets; BLOCK and PROXY with a missing pool must not. A separate IPv4 TCP case drives failed qualification, recovery, exhaustion and a second recovery through a real portable runtime and a controlled upstream. Its recovered markers must reach the upstream while no marker reaches the direct destination. It also checks valid and invalid policy dispatcher reloads, a retained manual pin whose node disappears during source refresh, and restoration of that node. The test refuses to run without its explicit opt-in, a container, and a single loopback interface. It also fails on capture queue overflow. No host firewall or route changes are required.

Run only against a verified local Linux Docker VM, never a remote daemon. The example uses its existing `golang:1.26` image, an ARM64 VM, and a disposable network namespace. Select the corresponding `GOARCH` for another VM architecture. The build uses the local Go module cache; prepare dependencies before disconnecting if needed.

```sh
cd /path/to/hurdly
GOOS=linux GOARCH=arm64 go test -C app -c -tags with_quic,with_utls -o /tmp/hurdly-kill-switch-capture.test ./internal/engine
docker run --rm --network none --cap-drop ALL --cap-add NET_RAW --read-only --tmpfs /tmp \
  -e HURDLY_CAPTURE_ISOLATED=1 \
  -v /tmp/hurdly-kill-switch-capture.test:/capture.test:ro \
  --entrypoint /capture.test golang:1.26 \
  -test.run '^TestKillSwitchCapture$' -test.v
```

Remove the task-owned binary after the run. The test fails if IPv6 loopback is unavailable; Docker's `none` network does not guarantee it on every runtime. Do not add host networking to work around that failure.

The lifecycle case covers IPv4 TCP only. An IPv4 TCP cold-start case holds the source connection before qualification and observes no direct marker while the pool is unready. This slice does not establish protection during cold start across every transport, management API reload, or TUN operation, nor pool failure or recovery across IPv6 or UDP. The policy reload check calls the live routing dispatcher directly. Manual pins have no expiry in this scenario. An IPv4 TCP strict-affinity case replaces the assigned node, checks that the assignment blocks before its five-second TTL expires, then verifies that the qualified replacement receives a marker after expiry; direct destination capture remains empty. An IPv4 UDP case reloads the live dispatcher from PROXY to BLOCK and back; captured destination markers and upstream relay counters prove both proxy phases work, while the BLOCK marker is absent. Because the controlled proxy itself forwards to the destination, those positive captures do not distinguish proxy forwarding from direct egress. For TCP, the marker is sent only after a successful SOCKS connection; a rejected SOCKS connection therefore shows that no payload could be sent through that connection, not a capture of an attempted payload. The bounded observation window is 500 ms. Packet capture does not prove protection outside the running application or after a crash, forced termination, shutdown, or before startup. Persistent host protection requires separately managed rules.
