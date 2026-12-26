# Portable routing

`hurdly run` accepts a validated portable configuration as well as the existing raw sing-box format. A portable policy evaluates rules in order and uses its default action when none match. An omitted default is `proxy`. A proxy decision selects the listener's pool; an unavailable pool is blocked. Direct and block decisions do not use a pool.

Portable HTTP and SOCKS listeners require either users with authentication enabled or an explicit source CIDR allowlist. Restrictions are also applied when users are configured. UDP is not yet supported by the portable runtime and is rejected at startup. The command starts with no qualified pool exits: it can serve explicit direct decisions, while proxy decisions remain blocked until pool qualification is integrated.

A TUN listener requires `tun_address` and `tun_routes` prefixes. It installs routes in the process's network namespace and enables sing-box interface detection for outbound connections. Run it only where that route change is intended. In a disposable Linux internal Docker network, a narrow TUN route captured a private peer while DIRECT, a controlled DNS resolver, and two controlled proxy exits reached that same peer via the detected interface. This fixture does not establish bypass for every platform or resolver, nor for future bootstrap and management components. No persistent host firewall or host route protection is supplied.

The embedded engine accepts a snapshot of qualified HTTP or SOCKS exits keyed by pool. Source import alone does not qualify an exit. Dynamic qualification, balancing, reload and UDP are future work.

## Isolated Linux verification

On the verified local Orbstack Docker context, run `app/scripts/test-isolated-routing.sh` from the repository. It requires the already available `golang:1.27.5-alpine` image, Go, Docker and Python 3; it does not pull an image. It creates a uniquely named labelled internal bridge, checks its isolation and peer configuration, publishes no ports, and removes its peer, network and temporary files. The gateway-only container drops all capabilities and checks its own IPv4 and IPv6 route tables before, during and after startup. The TUN container receives only `NET_ADMIN` and the TUN device. It installs routes only in that disposable namespace, and tests a controlled peer, proxy exits and DNS server. The test's environment variable and interface checks alone are not a substitute for this external isolation setup.
