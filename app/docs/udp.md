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

A SOCKS5 UDP association is bound to the destination of its first datagram. Datagrams for a different destination on that association are dropped; open another association for that destination. By default the relay uses an ephemeral UDP port. To publish a predictable range, configure an inclusive range and the address reachable by clients on the SOCKS5 listener:

```json
"udp_relay": {
  "port_start": 30000,
  "port_end": 30015,
  "advertise_address": "192.0.2.10"
}
```

The range may contain at most 256 ports. The advertised address must be a unicast IP in the listener's address family. Publish the same UDP port range on the host and container and choose an address clients can reach. Each active association needs a separate port. A local loopback relay has been exercised; Docker port publication has not yet been verified.

Set `udp_timeout_seconds` on an enabled SOCKS5 or TUN listener to choose an idle timeout from 1 to 3600 seconds. Omit it or set it to zero to use the embedded engine's default. Planned member draining is not yet complete.
