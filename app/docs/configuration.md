# Portable configuration

`hurdly check CONFIG.json` validates a portable Hurdly configuration without starting the engine. `hurdly run` still accepts the separate sing-box JSON format; portable configuration is loaded by the runtime. See the Docker gateway guide for deployment and working source configuration.

The input must be one JSON object no larger than 1 MiB, with no unknown or duplicate fields and at most 64 nested levels. Use `hurdly run --config-env` or `hurdly check --config-env` to read portable JSON from `HURDLY_CONFIG_BASE64`. Supply single-line standard Base64 with padding when required. The size limit applies after decoding. Restart the process to change environment-backed configuration. Relative source paths resolve against the configuration file's directory in file mode and the startup working directory in environment mode.

- `sources` have unique names and specify exactly one of `path` or `env_base64`. Set `env_base64` to the name of an environment variable that holds a Base64-encoded subscription URL or inline subscription payload. The decoded payload is limited to 1 MiB. Validation checks the source declaration without reading the file or environment payload. `source_refresh_interval_seconds` sets the shared refresh period from 1 to 86400 seconds; zero or omission defaults to 900 seconds. Refresh requires persistent source state and atomically reconciles all configured sources.
- `health_profiles` have unique names and positive `rounds` and `successes`, with successes no greater than rounds.
- `pools` have unique names, one health profile, and a nonempty list of distinct source names. Optional `affinity` is `source-ip`, `username`, `destination`, or `source-ip-destination`.
- `policies` have unique names. Optional `fallback` is `block` or `direct`; omission defaults to block. `direct` explicitly permits direct egress when eligible proxy selection fails. See [fallback](fallback.md) for restrictions and legacy migration.
- Each listener references a pool and a policy independently. Names and socket addresses must be unique. Types are `http`, `socks5`, and `tun`; HTTP and SOCKS5 use an IP literal and port in `listen`, while at most one TUN listener may omit it. Wildcard addresses conflict with any address on the same port. UDP is permitted only for SOCKS5 and TUN. A proxy listener using username affinity must enable `authentication`; TUN cannot use username affinity.

Validation checks the declared structure without proving that external destinations are reachable.

A health profile may include `targets`, each with an HTTP(S) `url`, expected body `bytes`, optional `status` (default 200), `timeout_ms` (default 5000, maximum 600000), and `required` (default true). For a range request, specify both `range` and the exact expected `content_range`. Required targets each need the profile's number of successful rounds; optional targets are measured without affecting eligibility. Profiles without targets remain valid for compatibility but cannot yet be evaluated. Profiles with targets are scheduled for candidate qualification and recovery.

For UDP listeners, set `"udp": {"mode": "auto"}` in the health profile and `"udp": true` on the SOCKS5 or TUN listener. See [UDP qualification](udp.md) for the admission rules and legacy Echo configuration. Generate a starting configuration with `hurdly config init --udp` and replace its subscription path and TCP target before use.

Health profiles support at most 100 rounds and 100 targets. Measurement reuse retains at most 1024 entries per monitor; a zero freshness setting disables storage and reuse. Candidate and reference comparisons require the caller to supply equivalent, fresh independent measurements; provider-wide arbitration is handled by recovery policy.

A health profile may opt into `any_required`, which counts a round as successful when any required target passes. `direct_reference` permits independent checks over the host network for recovery only. This reference never handles client traffic. `dynamic_ranking` updates the fastest strategy using recent successful transfer times. These fields default to false. With dynamic ranking, `dynamic_ranking_switch_threshold_percent` optionally sets the strict challenger-to-incumbent duration threshold (1–99); omission or zero preserves the default ranking behavior.

When `direct_reference` is enabled, three consecutive complete failures confirmed by a healthy reference trigger a fresh survey of all candidates. When providers also fail, recovery continues checking without assuming that every candidate is broken.

## Pool capacity and checks

See [the resilient gateway example](../examples/resilient.json). Replace the reserved example hostnames and mount your subscription before running it. Enabling `direct_reference` sends health probes to the configured endpoints outside the proxy. Use only endpoints approved for direct monitoring.

Each pool accepts `active_limit` (default 5, maximum 4096), `probe_parallelism` (default 4, maximum 100) and `survey_timeout_seconds` (default 900, maximum 86400). Zero selects the default. Allow enough time for the configured number of candidates, targets and rounds. One eligible active server is sufficient to continue forwarding. Use the [management gauges](management.md) to track spare capacity.

For portable HTTP listeners, `allowed_sources` is evaluated against the socket peer before parsing or acknowledging CONNECT. Configure it for the addresses actually seen by the process; proxies and container networking can change those addresses. Validate the deployed network path independently.
