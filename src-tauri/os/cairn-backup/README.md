# cairn-backup

Backs up an installation, moves it to another machine, and removes it. The three share how they copy the database, the repositories and the sealed secret store.

## Interfaces and callers

- [`backup`](src/backup/mod.rs) runs the backup schedule and its database, repository and secret-store streams, lists and restores snapshots, and reports a summary. The transport starts [`scheduler::spawn`](src/backup/scheduler.rs); `cairn-resources` renders the summary.
- [`backup::migrate`](src/backup/migrate/mod.rs) exports a whole home and restores it on another host.
- [`installation_move`](src/installation_move/mod.rs) takes a move from its check through approval, export and key release, and brings an installation back. `cairn-orch` and the transport call it.
- [`teardown`](src/teardown/mod.rs) runs a workspace reset or uninstall, and writes the workspace export. [`schema_policy.txt`](src/teardown/export/schema_policy.txt) says what the export does with every column.

## Boundary

`cairn-core` keeps everything that reads the sealed secret store or a live credential: this crate receives sealed bytes, descriptions, and a scrubber that only answers whether text holds a secret. Core also keeps the state the orchestrator holds and opens backup destinations through the secret broker. `cairn-core-base` owns destination checks and the compaction child process. Snapshot formats belong to `cairn-storage`.

A binary that runs a database pass answers `compact_helper::dispatch` at the top of `main`.

Private design references: `docs/database.md`, `docs/execution-fabric.md` and `docs/security/operator-act-encoding.md`.

## Tests

From the private source repository root:

```sh
bun run test:rust -p cairn-backup
```
