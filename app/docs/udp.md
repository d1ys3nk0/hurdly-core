# UDP listeners and qualification

Set `udp: true` on a SOCKS5 or TUN listener to enable datagrams for that listener. UDP is disabled by default. TCP and UDP are qualified independently through each proxy. A server can remain available for UDP when its TCP checks fail, and vice versa.

## Automatic checks

Generate a starting configuration with:

```sh
hurdly config init --udp > gateway.json
```

The command writes JSON to stdout and setup guidance to stderr. Set the subscription path and replace the TCP health URL and expected byte count before running `hurdly check gateway.json`. The generated listeners bind to loopback. For TUN, add a listener using the address and route settings in [the shared example](../examples/shared.json) and enable UDP on it. See [Docker gateway](docker-gateway.md) for the container template.

Set `"udp": {"mode": "auto"}` in the health profile to use automatic DNS and STUN checks. A successful STUN response must match the request. DNS can help diagnose connectivity, but does not grant UDP admission in automatic mode. Explicit DNS-only checks can qualify UDP when the configured success threshold is met, although working DNS does not establish that other UDP services work.

The UDP profile accepts `strategies`, `providers`, `rounds`, `successes`, `timeout_ms` and `interval_seconds`. Defaults are three rounds, two successes, a three second timeout and a 300 second interval. To select DNS alone, set `"strategies": ["dns"]`. A custom provider list replaces the built-in catalog and must include a target for each selected strategy. Each provider has an `id`, `method` (`dns` or `stun`) and `address` in `host:port` form. Choose targets whose operators permit the expected request volume.

The built-in catalog uses [Cloudflare public STUN](https://developers.cloudflare.com/realtime/turn/), [Cloudflare Public DNS](https://developers.cloudflare.com/1.1.1.1/) and [Google Public DNS](https://developers.google.com/speed/public-dns/docs/using). The candidate proxy resolves the STUN hostname. DNS probe addresses are IP literals. Use custom STUN providers for independent STUN redundancy.

Checks use the candidate proxy directly and do not follow client routing policies or fallback. Each successful round requires a new matching response. When only one STUN provider is available, successful responses in separate rounds can meet the threshold. A server with an uncertain failure retains its previous UDP admission in a degraded state for at most three check intervals after its last successful qualification. Repeated failures and auxiliary DNS responses do not extend that period. Servers without a previous qualification remain excluded until they pass.

When no UDP member is eligible, traffic matching PROXY follows the policy's [fallback](fallback.md). The default blocks traffic. Explicit `fallback: direct` permits direct user traffic. DIRECT and BLOCK rules retain their normal meaning.

## Existing Echo profiles

Add an optional `udp` object to the pool's health profile, alongside its HTTP targets:

```json
"udp": {
  "address": "127.0.0.1:5353",
  "request": "ping",
  "expected": "pong",
  "timeout_ms": 1000
}
```

The configured service must reply with exactly the expected bytes. The profile's round and success thresholds apply. The timeout defaults to five seconds. Existing Echo configurations remain valid. Without a UDP probe, proxy members are not eligible for UDP; direct policy decisions remain available. A failed UDP probe does not remove a member's TCP eligibility. The probe target should be an appropriate controlled service reachable through the candidate.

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
