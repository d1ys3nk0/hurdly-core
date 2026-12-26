# Sticky affinity

Set `strategy` to `sticky` on a pool to keep new TCP connections with the same key on the same eligible member. Each pool keeps its own assignments. For example, a pool using the default source-IP key can be configured as follows, alongside its source and health profile definitions:

```json
{
  "name": "office",
  "sources": ["office-nodes"],
  "health_profile": "standard",
  "strategy": "sticky"
}
```

Set `affinity` to `source-ip` (the default), `username`, `destination`, or `source-ip-destination`. Source IPs are canonicalized, including IPv4-mapped IPv6 addresses. Destination keys include the destination host and port; IP addresses are canonicalized and domain names are lowercased with a trailing dot removed. Usernames are the exact authenticated usernames supplied by the inbound. Username affinity requires an authenticated proxy listener; it cannot be used with TUN or an unauthenticated listener. A connection missing the required identity is blocked.

Assignments expire after one hour without a successful selection by default. Set `sticky_ttl_seconds` to an integer from 1 to 86400 to change this idle expiry. Each pool holds at most 4096 unexpired assignments by default; `sticky_max_entries` can set a limit from 1 to 100000. When full, existing assignments remain usable, but a new key is blocked until an assignment expires. Expired entries are cleaned up during selection.

When a member becomes unavailable, the default behavior assigns its key to another eligible member in the same pool. That replacement remains assigned when the original member recovers. Set `sticky_strict` to `true` to block that key while its assigned member is unavailable; it can use the original member again after recovery or receive a new assignment after expiry. Other keys remain independent. Sticky selection never falls back to another pool or a direct route.

Sticky affinity currently applies to TCP connections. UDP session selection and lifecycle are not yet supported by the portable runtime.
