# Local management

The portable runtime can expose an authenticated version 1 HTTP API on a loopback IP. Set `HURDLY_CONTROL_TOKEN_FILE` to a private regular file containing a token of at least 32 characters. The file must have no group or other permissions. Set `HURDLY_CONTROL_ADDRESS` to a literal loopback IP and port if the default `127.0.0.1:8765` is unsuitable. The same settings are required by the CLI and the running process. Keep the token file private; the token is not a command argument.

Run `hurdly run CONFIG.json` with those settings to enable the API. Without the token-file setting the portable runtime runs without management. `hurdly status`, `pools`, and `servers` return a JSON snapshot with policy defaults, fallback settings, aggregate active DIRECT and fallback flows, and the number of failed source imports. `hurdly select POOL SERVER`, `resurvey POOL`, `diagnose INBOUND DESTINATION`, `reload`, and `events` call the corresponding controls. Selection requires a manual pool and a freshly verified member. Diagnostics report the policy decision and mark the observed exit as unknown when no correlated transfer is available. Events begin with a fresh snapshot; subsequent sequenced updates signal clients to fetch status again. Slow or excess subscribers are disconnected or rejected and can reconnect for a new snapshot.

Use `hurdly live` for a supervisor check with a five-second timeout. It requests `GET /v1/live` with the control token. HTTP 200 means the recovery loop is responsive or no recovery work is scheduled. HTTP 503 indicates stalled recovery. A process can be live with zero eligible servers. Check readiness and the independent watchdog separately before routing traffic.

The authenticated `GET /v1/metrics` response includes `source_exclusions`, the aggregate number of skipped entries in the latest import, separately from `source_failures`, the count of unavailable sources.

The status snapshot reports `tcp_available` and `udp_available` for each server. The existing `available` field continues to report TCP availability. When a UDP result exists, `udp` includes the method, state, reason, failures, successful and attempted qualification requests, and the last success, latency and expiry when available. A server may appear with UDP availability while TCP is unavailable. Each pool reports `udp_active`, `udp_blocked_total`, `udp_last_success` and provider states. Provider IDs are opaque; an `unconfirmed` state means no successful response was observed and does not identify the failing component.

Reload accepts policy changes only. Invalid configurations or changes to other resources fail without replacing the active policy. Source import failures and incomplete pool qualification remain visible through readiness; they do not prove an end-to-end transfer.

Optional `HURDLY_HOOK_START` and `HURDLY_HOOK_STOP` name absolute executable paths. Each runs without a shell or inherited environment, with output discarded and a five-second limit. On Darwin and Linux, the process group is terminated when the hook completes or times out. Hooks are unsupported on other platforms. A start-hook failure prevents managed startup; a stop-hook failure produces a generic warning. Hook programs must not detach from their process group.

Optionally set `HURDLY_EVENTS_TOKEN_FILE` on the running process to a separate private token file with the same validation rules. This token authorizes only `GET /v1/events`; it must differ from the control token.

## Read-only Prometheus access

Set `HURDLY_METRICS_TOKEN_FILE` alongside the control token file to enable `GET /v1/prometheus` on the same loopback listener. Use a distinct private token file with the same permissions as the control token. Configure the collector to send only the metrics bearer token. This token cannot read control responses, subscribe to events or change routing.

The gauges `hurdly_pool_active` and `hurdly_pool_reserve` use the zero-based configuration order as the `pool` label. For example, `hurdly_pool_active{pool="0"} < 3` detects low capacity in the first pool. The counts measure admitted members. Check [watchdog transfers](monitoring.md) for actual reachability. The unlabeled gauges `hurdly_source_failures` and `hurdly_source_exclusions` report source refresh failures and skipped entries.

For a private cross-namespace scrape, `HURDLY_METRICS_SOCKET` enables a separate metrics-only Unix socket with the same metrics token. See [monitoring](monitoring.md) for socket ownership, cleanup and freshness semantics.

The `hurdly_source_exclusions_by_reason` gauge separates `malformed` and `unsupported` entries without exposing subscription contents. For dynamic ranking, `hurdly_pool_selected_median_seconds` reports the selected member’s recent median, `hurdly_pool_selection_available` indicates whether that measurement is available, and `hurdly_pool_selection_switches_total` counts switches. These use pool ordinals and reset with process or pool state. A zero median without availability does not represent a measured transfer.

A failed source refresh sets `hurdly_source_failures` to the number of configured sources because a refresh is an atomic operation. This includes failed import, qualification, and persistence; it does not identify individual failed inputs. The next successful refresh clears the gauge. Cancelled refreshes do not alter it.
