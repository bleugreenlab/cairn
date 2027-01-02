# cairn-core-base

Shared application data and infrastructure below the orchestration engine:
database routing, repository helpers, browser persistence and bridge
operations, terminal services, and record operations for jobs, issues, messages,
and threads. Engine and surface crates use these operations directly without
taking a dependency on orchestration, delivery, or authorization policy.

## Caller interfaces

- [`db::DbState`](src/db.rs) holds application database and search state.
  [`routing`](src/routing.rs) provides owning-database lookups;
  [`storage`](src/storage/mod.rs) re-exports database storage APIs and
  adds check-lane adoption queries.
- [`run_context::RunContext`](src/run_context.rs) and
  `lookup_run_routed` resolve callback requests to their run context.
- [`browsers`](src/browsers.rs) exposes `JobBrowser`,
  `ensure_open_browser`, and `render_page`. The terminal primitives
  `PtyState` and `PtyFactory` live in
  [`services::pty`](src/services/pty.rs).
- [`git`](src/git/mod.rs) and [`jj`](src/jj/) expose application-facing
  repository helpers; `cairn-vcs` implements the underlying repository
  operations.
- [`merge_requests`](src/merge_requests/mod.rs) holds merge-request records: context
  lookups, the landing journal, submissions, cached conflict probes, and the
  main-checkout merge gate.
- [`backup`](src/backup/mod.rs) resolves the backup destinations in force, checks
  destination folders and their markers, and runs database compaction and clone
  splits in a child process (`compact_helper`).
- [`quiesce`](src/quiesce.rs) is the gate that stops new work for a reset or a
  move. [`keychain_items`](src/keychain_items.rs) lists and deletes an
  installation's keychain items.
- [`ingress`](src/ingress.rs) holds the event endpoint and received event rows.
- [`threads`](src/threads/mod.rs) holds thread databases: the SQL
  [`namespace`](src/threads/namespace/mod.rs), the
  [`db_store`](src/threads/db_store.rs) that applies writes, headlines,
  aliases, eras, and compaction records.
- [`resource_support`](src/resource_support/mod.rs) holds the SQL policy,
  schema, paging, payload-key, and affordance helpers shared by the callback
  host and the `cairn://` resource surface.

## Dependency boundaries

Principal direct callers include `cairn-core`, `cairn-checks`,
`cairn-fleet`, `cairn-mcp`, `cairn-pr`, `cairn-resources`,
`cairn-export-project`, and the runtime hosts and transport. Core decides
lifecycle and delivery; `cairn-db` owns the database schema and storage.
The private test `desktop_and_bootstrap_crates_do_not_depend_on_runtime`
guards against pulling this infrastructure into the desktop or bootstrap
dependency graphs.

Normal direct workspace dependencies in [`Cargo.toml`](Cargo.toml):
`cairn-attention`, `cairn-checkenv`, `cairn-codec`, `cairn-common`, `cairn-config`,
`cairn-db`, `cairn-domain`, `cairn-models`, `cairn-object-serve`,
`cairn-platform`, `cairn-sandbox`, `cairn-storage`, `cairn-tls`,
`cairn-uri`, and `cairn-vcs`. `cairn-session` is test-only.

Start with [`lib.rs`](src/lib.rs) for the module map. The private repository's
`docs/cairn-core-shape-map.md` covers application ownership.

## Tests

From the repository root, run a focused browser persistence test in the mirror:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-core-base --lib ensure_open_browser_is_idempotent_and_reuses_one_row
```

Tests live alongside their modules, for example in [`browsers.rs`](src/browsers.rs)
and [`db.rs`](src/db.rs). For the full crate suite, including tests that read
fixtures outside the mirror, use the private source tree only:
`bun run test:rust -p cairn-core-base`.
