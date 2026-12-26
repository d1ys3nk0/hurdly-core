# Routing overrides

Set `HURDLY_OVERRIDES_FILE` to a private writable file path before starting the managed runtime to enable authenticated `POST /v1/overrides` updates. Its parent directory must exist and be writable. The state file is written with private permissions and restored on restart. When the setting is absent, update requests return unavailable and do not change routes. Policy reload retains valid overrides.

Diagnostics report the most recently handed-off candidate for the normalized host or IP and inbound under the current route generation. This host-level evidence spans ports and does not establish reachability; port-qualified queries report an unknown observed exit.
