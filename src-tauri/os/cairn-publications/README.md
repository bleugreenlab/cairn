# cairn-publications

Runs desktop release, executor and tool-pin publications. It validates and records a start, places each leg on an executor, records progress and logs, and reports release results. `cairn-db` owns the ledger; the engine owns check placement and the accepted requests that start a release.

## Interfaces and callers

- [`PublicationsHost`](src/host.rs) implements the engine's [`PublicationPort`](../cairn-core/src/publication_port.rs) for boot, base advances and accepted release starts. The transport installs it.
- [`start`, `recent` and `leg_log_tail`](src/lib.rs) serve direct callers: `cairn-resources` starts publications, and the transport lists them and reads their logs.
- [`desktop.rs`](src/desktop.rs) drives desktop releases, [`plan.rs`](src/plan.rs) chooses builders and reads leg results, and [`progress.rs`](src/progress.rs) records a running leg.
- [`heartbeat.json`](src/heartbeat.json) sets the heartbeat interval, which `scripts/publish-leg.ts` also reads.

Private design reference: `docs/releases.md`.

## Tests

From the private source repository root:

```sh
bun run test:rust -p cairn-publications
```
