# cairn-vcs

`cairn-vcs` owns repository operations and publication transactions. It
keeps Jujutsu and Git backend dependencies in the repository layer;
callers work with repository paths, object IDs, and operation results.

## Interfaces

- [`lib.rs`](src/lib.rs) exposes `resolve_coordinate` for revision lookup
  and `publish_logical_head`, `publish_logical_mutations`, and
  `publish_logical_revert` for updating logical branch heads.
- [`history`](src/history.rs) provides ancestry, log, and annotation
  queries. [`checkout`](src/checkout.rs) classifies and repairs repository
  checkout state.
- [`jj`](src/jj/mod.rs) groups Jujutsu workspace, bookmark, and publication
  operations. [`parse_gate`](src/parse_gate.rs) checks proposed source
  before publication.

## Boundaries

The workspace dependencies are `cairn-common` and `cairn-platform`.
`cairn-core` and `cairn-resources` call this layer; orchestration and
database storage remain with their respective owners.
[`tests/dependencies.rs`](tests/dependencies.rs) checks that the
repository and fixture dependency graph stays independent of the
orchestration runtime and database.

See `docs/worktrees.md` in the private repository for the design of logical
heads and publication.

## Testing

From the public mirror root, with Git on PATH and Jujutsu 0.42.0 on PATH
or supplied through `CAIRN_JJ_BIN`:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-vcs
```

[Jujutsu fixtures](src/jj/testing.rs) may skip tests when no executable is
resolved. The dependency integration test can be run separately with
`--test dependencies` and does not require a Jujutsu executable. The
`test-utils` feature exposes fixtures for downstream tests; it is not
needed to run this crate's tests.

Private source repository only: `bun run test:rust suite -p cairn-vcs`.
