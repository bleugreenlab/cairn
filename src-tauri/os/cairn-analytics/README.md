# cairn-analytics

Computes agent economics from persisted facts: token use, cost and spend, tool activity, and lead time. It owns pricing, extraction, rollup maintenance, and reporting queries; `cairn-db` owns persistence, and callers own runtime policy and presentation.

## Interfaces and callers

- [The crate exports](src/lib.rs) provide queries such as `cost_timeseries`, `spend_by_thread`, and `target_breakdown` over a `LocalDb` and report parameters such as `Scope`, `TimeRange`, and `Bucket`. The transport's analytics commands call these functions directly.
- [queries.rs](src/queries.rs) contains rollup maintenance used by `cairn-session` when ingesting events. `cairn-core` calls historical backfill, reads [drain inputs](src/drain_inputs.rs), and reconciles subscription periods; `cairn-resources` exposes analytics-derived data at resource boundaries.
- Start with [cost.rs](src/cost.rs) and [pricing.rs](src/pricing.rs) for cost reporting, or [tool_extract.rs](src/tool_extract.rs) for tool facts extracted from events.

Direct workspace dependencies in [Cargo.toml](Cargo.toml): `cairn-common`, `cairn-db`, and `cairn-models-types`; tests enable `cairn-db/test-utils`. There is no dependency on `cairn-core`.

Private design reference: docs/database.md.

## Tests

From the repository root: `cargo test --manifest-path src-tauri/Cargo.toml -p cairn-analytics`. [Database-backed tests](src/tests.rs) cover rollup updates, time ranges, project scope, cost inputs, and tool extraction.

Private source repository only: `bun run test:rust -p cairn-analytics`.
