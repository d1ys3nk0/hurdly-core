# Hurdly Core v0.2.0

This release improves resilient proxy selection, subscription handling, access control and private monitoring.

## Migration

- Proxy fallback defaults to `block`. Set a policy’s `fallback` to `direct` only when direct egress is acceptable. The legacy `kill_switch: false` alone no longer enables direct fallback; `kill_switch: true` with `fallback: direct` is invalid. Remove the legacy field in new configurations. Core does not provide an OS-level kill switch. See [fallback](app/docs/fallback.md).
- Management responses no longer include legacy `kill_switch` fields. Consumers should read the configured and effective fallback fields instead.
- HTTP source CIDR restrictions now reject unauthorized connections before CONNECT is acknowledged. Check the peer address seen through your container network and adjust `allowed_sources` as needed.
- A standalone gateway with persistent source state holds a private `<state-file>.gateway.lock` for its lifetime. A second gateway using that state path exits before serving traffic. Keep the lock file in the state directory across restarts.
- On Linux and macOS, private metrics sockets use a persistent `<socket>.lock` file alongside the socket. The directory must be private and writable. Recorded stale sockets recover after a crash; unmarked legacy sockets require manual removal after confirming their owner has stopped. See [monitoring](app/docs/monitoring.md).

## Improvements

- Explicitly opt into HTTP subscription fetching for trusted private networks with `allow_insecure_http`; HTTPS remains the default. Optional `skip_invalid` excludes malformed or unsupported entries while retaining valid entries. Persistent state retains the last working inventory after a failed refresh; state-enabled refresh defaults to 900 seconds. Set `source_refresh_interval_seconds` from 1 to 86400 to change it. The `hurdly_source_failures` gauge reports all configured sources after an atomic refresh fails, and clears on success; it does not identify an individual failed source. Protect source files and state as credentials.
- Dynamic fastest selection supports a strict configurable switching threshold. Set `dynamic_ranking_switch_threshold_percent` to `50` to switch only when the challenger median is less than half the current median. The healthy incumbent remains eligible across the active-pool cutoff until a challenger meets the threshold. Existing connections remain bound during ranking changes, and an unchanged source refresh preserves established streams.
- Authenticated metrics include source freshness and sanitized exclusion reasons, recovery liveness, selected median and switch counts. Gateway and independent watchdog metrics can use private Unix sockets.
- Policy snapshots and fallback activity improve diagnostics; policy updates fence routing changes and close active fallback flows before publication. See [policy export](app/docs/policy-export.md) and [management controls](app/docs/management.md).

See [configuration](app/docs/configuration.md), [source refresh](app/docs/source-refresh.md), and [balancing](app/docs/balancing.md) for defaults and operational details.
