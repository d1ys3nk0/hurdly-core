# Hurdly Core v0.3.0

Hurdly Core can qualify UDP routes automatically and route TCP and UDP through independently qualified pool members.

## Getting started

- Run `hurdly config init --udp` to generate a starting profile. Fill in the subscription path and TCP health target, then run `hurdly check` on the resulting configuration.
- Set `udp: true` on a SOCKS5 or TUN listener and set `"udp": {"mode": "auto"}` on its pool's health profile. The built-in catalog uses Cloudflare STUN, Cloudflare DNS and Google Public DNS. Configure additional STUN endpoints for independent STUN redundancy.
- Automatic qualification defaults to two successful STUN rounds out of three, three seconds per request and a 300-second interval. DNS alone qualifies a route only when the profile explicitly selects DNS as its sole strategy. An inconclusive failure can retain a prior admission for up to three intervals from the last successful qualification.
- Existing Echo profiles continue to work. PROXY traffic follows the configured fallback when the UDP pool is empty. The default is `block`. Probe traffic stays on the candidate proxy regardless of user fallback.
- The Management API and Prometheus report UDP admission, latency, failures and provider status.

Linux Docker tests exercised VLESS and Hysteria2 through SOCKS5 and TUN with local DNS, STUN and Echo fixtures. The macOS CLI is included among the Core archives.

See the [UDP guide](https://github.com/d1ys3nk0/hurdly-core/blob/v0.3.0/app/docs/udp.md) for profile, fallback and Docker details.
