# Monitoring

The optional local management listener exposes `GET /v1/metrics` as JSON. It requires the control bearer token; the separate events token cannot scrape it. The listener binds only loopback. Treat the response as operational information and protect the control token as described in [management controls](management.md).

`live` indicates the recovery process is responsive. The authenticated `GET /v1/live` endpoint returns HTTP 503 when recovery is unresponsive. `ready` means every configured pool is ready; it does not prove a client transfer. `pools` and `inbounds` follow configuration order and use numeric ordinals rather than names. Each list is limited to 4096 entries; `truncated` reports overflow. Active and reserve counts describe currently admitted members. `probe_age_seconds` is null until a measurement completes; `probe_failures_total` counts completed failed evaluations over the lifetime of the current pool instance, resetting when source refresh replaces it. Shared measurements are counted once for each evaluating pool. A failed measurement does not establish whether the provider or the candidate path caused it. `source_failures` is the current unavailable source count. `source_exclusions` counts entries skipped by tolerant import. No provider URLs, candidate identifiers, destinations or raw errors are included.

`active_tcp` and `active_udp` count inbound connections and packet associations until their close or cancellation. `active_direct` counts explicit DIRECT flows and `active_fallback` counts registered direct-fallback flows. These are aggregate in-flight dispatch counts, not proof of successful transfers. `fallback_activations_total` counts transitions from no registered fallback flows to at least one since process start. The event stream emits generic updates on fallback activation, final closure and dispatch rejection; fetch status after an update to inspect current counts and reasons. `blocked_total` counts rejected traffic. Each inbound reports its effective fallback. These are configuration state, not evidence that a transfer succeeded.

Each pool's `udp` metrics report active members, blocked UDP traffic, the latest qualification time, mean measured latency, server states, exclusion reasons and provider counts by method and state. A missing timestamp or latency means no successful measurement is available. Prometheus exposes `hurdly_pool_udp_active`, `hurdly_pool_udp_blocked_total`, `hurdly_pool_udp_last_success_timestamp_seconds`, `hurdly_pool_udp_latency_seconds`, `hurdly_pool_udp_servers`, `hurdly_pool_udp_exclusions` and `hurdly_pool_udp_providers`. Pool labels are configuration ordinals. State, reason and method labels use a fixed set of values and contain no provider addresses or server identifiers. Zero timestamps and latency require checking the server states before interpreting them as measurements.

To include independent client transfer results, run `hurdly watchdog` separately with its `-status-file` and configure the gateway with `HURDLY_WATCHDOG_STATUS_FILE` pointing to that private file. `HURDLY_WATCHDOG_MAX_AGE` is a Go duration, default `2m30s`, at most `24h`. An invalid duration or unreadable, invalid, non-private or missing status yields `absent`. `fresh` or `stale` includes the bounded transfer result, HTTP status code when observed, and completion age. A stale successful result is not current transfer success. A watchdog failure or status read failure does not alter forwarding.

## Independent provider metrics

`hurdly watchdog` can probe up to 16 providers independently through the configured HTTP proxy. Put the provider definitions in a private file readable only by the watchdog user, for example `providers.json` with mode `0600`:

```json
[
  {"name":"provider_a","target":"https://provider-a.example/probe","expected_status":200,"expected_bytes":32768},
  {"name":"provider_b","target":"https://provider-b.example/probe","expected_status":206,"expected_bytes":32768,"range":"bytes=0-32767"}
]
```

The range response must contain the matching `Content-Range` and exact body length. Both targets must return the expected status and body length for their individual checks. Names contain only ASCII letters, numbers and underscores, start with a letter, and are limited to 32 characters. Choose names that are safe to expose as metric labels. URLs, paths and proxy credentials are never included in metrics or status output. Use a private provider file even when its URLs do not contain credentials.

Create a separate private bearer-token file with at least 32 characters. Pass its path with `-metrics-token-file` and use `-metrics-listen 127.0.0.1:9118` to enable `GET /metrics`. The listener accepts only an explicit loopback IP address. Give the collector access through the same network namespace or a separately secured local proxy. Keep the token distinct from gateway control and proxy credentials. Never expose the metrics listener publicly. Example invocation:

```sh
hurdly watchdog -proxy http://127.0.0.1:8080 \
  -providers-file /run/secrets/watchdog-providers.json \
  -status-file /run/hurdly/watchdog.json \
  -metrics-listen 127.0.0.1:9118 \
  -metrics-token-file /run/secrets/watchdog-metrics-token
```

The collector sends `Authorization: Bearer <token>` over its secured local connection. The metrics include `hurdly_watchdog_up`, `hurdly_watchdog_duration_seconds`, and `hurdly_watchdog_completed_timestamp_seconds`, each labeled by provider. A zero success gauge represents the most recent failed transfer. Check the completion timestamp as well, since a previously successful transfer can become stale. The status file retains its existing JSON shape and reports success if any provider succeeds. Otherwise, it reports the first provider's failure classification. A running but failing watchdog does not alter gateway forwarding.

Alternatively, pass `-metrics-socket /run/hurdly/watchdog.sock` in place of `-metrics-listen`. This creates a mode `0600` Unix socket. A collector in another container can reach it through a shared directory when it runs as the same user. The socket directory must not be writable by group or other users. See the socket lifecycle below for recovery and cleanup. Authentication with the metrics bearer token remains required on the Unix socket.

When `HURDLY_METRICS_SOCKET` is set to an absolute path and a distinct metrics token is configured, the gateway additionally serves only `GET /v1/prometheus` through a mode 0600 Unix socket in a private directory. It requires the same metrics bearer token; control endpoints are not exposed on the socket. See the socket lifecycle below for recovery and cleanup.

The `hurdly_source_last_success_timestamp_seconds` gauge is the Unix time of the most recent successful state-managed source refresh in this process, or zero when none has succeeded or source state is disabled. Restoring a cache or failing a refresh does not advance it. An unchanged fetched inventory can advance it without a new qualification or generation; it does not establish pool health or a successful client transfer. The timestamp resets on restart. `hurdly_recovery_live` is 1 while recovery is responsive and 0 otherwise. Alert on stale source time, low active pool capacity and stalled recovery separately from independent watchdog transfer failures.

On Linux and macOS, gateway and watchdog sockets use a persistent mode `0600` `<socket>.lock` file in the same private writable directory. A clean stop removes the socket; after a crash, a recorded socket can be recovered automatically. Live, unrelated and unmarked legacy sockets are refused. If a crash occurs before the socket is recorded, confirm the prior owner has stopped before removing the stale socket manually. Windows socket behavior is unchanged.
