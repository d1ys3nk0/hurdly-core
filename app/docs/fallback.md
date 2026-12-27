# Proxy fallback

A `proxy` decision uses the inbound pool. If no eligible server can be selected, the default `fallback: block` rejects the flow; `fallback: direct` permits direct egress and exposes the destination and traffic to the direct network. Explicit DIRECT remains direct and BLOCK remains blocked. Manual and strict sticky pools block on selection failure; ordinary sticky selection may fall back only when the pool is unavailable, not when identity or capacity restrictions fail. Unavailable or retiring generations also block.

Fallback is decided before handing the flow to an outbound. Once handed off, Hurdly does not retry directly, even on a failed proxy handshake, because application data may have been sent. Recovery selects healthy proxies for new flows. Existing fallback flows remain until closure or policy reload. A valid policy reload or override update closes fallback flows before publishing the policy, including when fallback remains permitted. Explicit DIRECT and proxied flows are not closed by this mechanism; invalid updates preserve existing flows.

## Migration

The optional legacy `kill_switch` field is accepted for compatibility. Omitted fields, `kill_switch: true`, and `kill_switch: false` alone all block fallback. `kill_switch: false` with `fallback: direct` retains direct fallback. `kill_switch: true` with `fallback: direct` is invalid. New configurations should omit the legacy field and use `fallback` alone.

## Boundary and monitoring

The authenticated `/v1/status` response reports configured and effective fallback and dispatch rejection counts. These describe configuration and dispatch outcomes, not successful transfers. See [monitoring](monitoring.md). Core controls only traffic routed through the running process; it provides no OS-level kill switch and cannot prevent bypass or protect traffic when stopped. A separately managed OS-level kill switch requires its own verified enforcement and does not follow automatically from enabling fallback. See [isolated verification](fallback-verification.md) for the limits of existing evidence.
