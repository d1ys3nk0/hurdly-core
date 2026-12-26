# Independent watchdog

Run a separate `hurdly watchdog` process to exercise a client-facing HTTP proxy listener. It does not query internal health or restart the gateway. Configure a controlled transfer endpoint that returns a nonempty body and the expected status. HTTPS targets retain normal certificate verification. HTTP targets are useful for controlled fixtures. The listener and target must not contain credentials; supply proxy authentication with `-proxy-auth-file` pointing to a private 0600 JSON file containing `username` and `password`; avoid sensitive target URLs in process arguments.

```sh
hurdly watchdog -proxy http://127.0.0.1:8080 -target https://example.com/health -status-file /private/shared/watchdog.json
```

The timeout defaults to 10 seconds, the maximum body to 1 MiB and the interval between completions to one minute. Use `-timeout`, `-max-body`, `-interval` and `-expected-status` to change these bounds. Set `-expected-bytes` to the known response size to reject a different-sized response. This checks length rather than content identity. Redirects are not followed. `-once` performs one measurement and exits nonzero on failure; continuous mode continues after failed transfers. Only HTTP proxy listeners are supported by this watchdog.

Each completed attempt writes a JSON event containing completion time, result and, when available, HTTP status. Results distinguish success, timeout, unexpected provider status (`rejected`) and other failures. CONNECT failures without an HTTP response exposed to the client are `failed`. Logs omit the proxy and target URLs and error details. The status file is replaced atomically with mode 0600; its containing directory must exist and be accessible to both watchdog and the protected metrics reader. Treat a missing or invalid file as absent and a completion older than the configured freshness threshold as stale. Freshness describes the watchdog process, not gateway readiness. The file is readable by its owner only, so the reader must run as that user; do not make the file public.
