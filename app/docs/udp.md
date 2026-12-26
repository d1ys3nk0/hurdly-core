# UDP listeners and qualification

Set `udp: true` on a SOCKS5 or TUN listener to enable datagrams for that listener. UDP is disabled by default. A proxy pool only selects a member for UDP after a separate request and reply succeeds through that member. TCP qualification does not prove UDP support and remains independent of the UDP result.

Add an optional `udp` object to the pool's health profile, alongside its HTTP targets:

```json
"udp": {
  "address": "127.0.0.1:5353",
  "request": "ping",
  "expected": "pong",
  "timeout_ms": 1000
}
```

The configured service must reply with exactly the expected bytes. The profile's round and success thresholds apply. The timeout defaults to five seconds. Without a UDP probe, proxy members are not eligible for UDP; direct policy decisions remain available. A failed UDP probe does not remove a member's TCP eligibility. The probe target should be an appropriate controlled service reachable through the candidate.

A SOCKS5 UDP association is bound to the destination of its first datagram. Datagrams for a different destination on that association are dropped; open another association for that destination. The relay uses an ephemeral UDP port. The current portable listener has no fixed relay-port or advertised-address setting, so a Docker port publication cannot yet provide a predictable externally reachable SOCKS UDP relay.

The current implementation uses the embedded engine's session idle timeout. Planned member draining and a configurable timeout are not yet complete.
