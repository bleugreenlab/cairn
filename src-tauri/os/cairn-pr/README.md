# cairn-pr

Owns pull-request publication, refresh, merge and close actions, and reconciliation with the forge. The engine owns the port and landing transactions; this crate implements forge-facing behavior above the engine. `cairn-vcs` supplies repository operations, not PR workflow policy.

## Interfaces and callers

- [PrHost](src/lib.rs) implements [cairn-core's PrPort](../cairn-core/src/merge_requests/port.rs) for PR workflow nodes, job PR actions, publication input revisions, and externally observed resolutions. The transport installs the host and starts `spawn_approved_merge_reconcile`.
- [actions](src/actions/mod.rs) and [close](src/close.rs) also expose operations directly. Transport routes call operator merge, refresh, and close; `cairn-resources` resolves PR artifact context and dispatches artifact actions; `cairn-mcp` gates PR artifact writes and completes deferred synchronization after publication.
- [lane_snapshot](src/lane_snapshot.rs) assembles the check lanes a resolution records, [forge_read](src/forge_read.rs) reads pull requests, checks and run logs from GitHub, and [submission](src/submission.rs) renders a node's submission line.
- Start with [action_node.rs](src/action_node.rs) for the workflow entry, [actions/refresh.rs](src/actions/refresh.rs) for snapshots and external resolutions, and [actions/forge_wait.rs](src/actions/forge_wait.rs) for settlement.

Direct workspace dependencies in [Cargo.toml](Cargo.toml): `cairn-core` (`internal-api`), `cairn-core-base`, `cairn-checks`, `cairn-fleet`, `cairn-common`, `cairn-db`, `cairn-uri`, `cairn-vcs`, `cairn-workflow`, `cairn-codec`, and `cairn-platform`. Additional workspace dev dependencies are `cairn-checkenv` and `cairn-config`; tests also enable fixtures from several regular dependencies.

Private design reference: docs/github-integration.md.

## Tests

From the public mirror root, run the integration target: `cargo test --manifest-path src-tauri/Cargo.toml -p cairn-pr --features test-utils --test main`. [PR action integration tests](tests/main/pr_actions.rs) exercise publication and refresh with test ports; [lane projection](tests/main/lane_projection.rs) and [handoff lane](tests/main/handoff_lanes.rs) tests check recorded lanes against real check verdicts; [landed-wave unit tests](src/landed_wave_tests.rs) cover landing reconciliation.

In the private source repository, select the crate suite with: `bun run test:rust -p cairn-pr`.
