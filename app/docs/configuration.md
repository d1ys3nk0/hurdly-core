# Portable configuration

`hurdly check CONFIG.json` validates a portable Hurdly configuration without starting the engine. `hurdly run` still accepts the separate sing-box JSON format; portable configuration is not yet activated or enforced by the runtime. The examples describe configuration only and do not provide Docker deployment or working source files.

The input must be one JSON object no larger than 1 MiB, with no unknown or duplicate fields and at most 64 nested levels. Relative source paths resolve against the configuration file's directory. Validation does not read those files.

- `sources` have unique names and file paths.
- `health_profiles` have unique names and positive `rounds` and `successes`, with successes no greater than rounds.
- `pools` have unique names, one health profile, and a nonempty list of distinct source names. Optional `affinity` is `source-ip`, `username`, `destination`, or `source-ip-destination`.
- `policies` have unique names. `kill_switch` defaults to true. Optional `fallback` is `block` or `direct`; direct requires an explicitly disabled kill switch. Omitting fallback does not authorize direct fallback.
- Each listener references a pool and a policy independently. Names and socket addresses must be unique. Types are `http`, `socks5`, and `tun`; HTTP and SOCKS5 use an IP literal and port in `listen`, while at most one TUN listener may omit it. Wildcard addresses conflict with any address on the same port. UDP is permitted only for SOCKS5 and TUN. A proxy listener using username affinity must enable `authentication`; TUN cannot use username affinity.

These fields express validation intent only. Authentication, UDP forwarding, affinity, fallback and kill-switch enforcement are future runtime work. Do not rely on this check for traffic protection.
