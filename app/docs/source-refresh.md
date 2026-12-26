---

# Source refresh state

The portable runtime uses `internal/sourcestate` when `HURDLY_SOURCE_STATE_FILE` names a file in an existing private directory. It refreshes source inventory at startup and every 15 minutes. A pool resurvey only remeasures that pool; it does not refresh sources. Without the variable, startup imports sources without persistent state or periodic source refresh.

`internal/sourcestate` also provides a reusable boundary for other consumers. Open it with a private existing directory and a state file path, then call `Refresh` for a manual refresh or `Run` for an immediate refresh followed by periodic refreshes. `InputsFromConfig` reads the explicitly configured source files: a single HTTPS URL is fetched as a subscription; other contents are imported inline. Reload inputs and open a manager again when configuration or source files change.

Every refresh imports all inputs before publishing. Failed or cancelled imports leave the previous snapshot in place. The state file is written with private permissions through a temporary file and renamed only after the complete write. A restart restores a validated cache only for the identical input set. Concurrent refreshes publish complete snapshots; the last completed write wins. A private directory is required and the state file contains sensitive candidate options and labels. Do not log snapshots or source input values.

Candidates returned by `Snapshot` are unqualified, including freshly imported candidates. Consumers must perform a fresh health check before admitting any candidate to traffic. `ResolvePin` returns only the exact candidate and source membership, or a missing result with no fallback; a missing pin must remain blocked until recovery or an explicit change. The runtime freshly qualifies prospective candidates before publication. If fetching, validation or qualification fails, the current generation stays active. The runtime commits fetched inventory only after every configured pool passes fresh qualification. A failed qualification leaves the prior matching snapshot intact, and every restored candidate is qualified again on restart.

When a qualified replacement is published, new flows use it and existing TCP flows and UDP sessions retain their old batch for up to 30 seconds. Remaining flows are closed at the deadline without replay. Manual pins and sticky assignments are carried forward; a missing pin remains unavailable.

Only one manager may own a canonical state path at a time. `Open` fails while another manager holds its advisory lock. Stop `Run` and call `Close` to release ownership; process exit also releases the lock. The private lock file remains in place and must not be removed while a manager may be running.

On Linux and macOS, publication syncs the containing directory after rename. If that sync fails, `Refresh` returns `ErrDurability`: the new snapshot is already visible in memory and on disk, but its survival after a crash is uncertain. After this post-publication error, runtime refresh activates the prepared generation and reports the durability uncertainty. Windows builds do not perform a directory sync.
