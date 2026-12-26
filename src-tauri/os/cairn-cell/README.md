# cairn-cell

`cairn-cell` is the leaf crate for build-cell policy and filesystem primitives.
It owns checkout population without depending on an executor or any other
workspace crate, so configuration and protocol types can share the same policy.

## Population

`PopulateConfig` holds the `materialization.populate.copy` globs from
`.cairn/config.yaml`. `populate` and its cancellable variant `populate_until`
warm a newly materialized cell with Git-ignored artifacts and return a
`PopulateResult`. The `PopulateBackend` trait makes the filesystem boundary
testable without a real checkout.

Population copies ignored paths that match a copy rule and leaves the rest to
setup commands. It excludes `.cairn`, preserves existing destinations, and
treats individual entry failures as best-effort results. Invalid globs are
fatal. Population does not create links back to the source checkout. A link
already inside a copied tree, such as an entry in `node_modules/.bin`, is
reproduced as a link, never followed. Configuration with nonempty
`populate.symlink` patterns is rejected with a message pointing to `copy`.

## Boundaries and reading order

Start in [`src/lib.rs`](src/lib.rs) for configuration decoding, population and
the recursive copy helper. [`cairn-domain`](../cairn-domain/Cargo.toml)
re-exports the config type and [`cairn-common`](../cairn-common/Cargo.toml)
uses it in executor requests. The executor's `cairn-exec` crate supplies the
real Git and filesystem backend through `populate_real` and
`populate_real_until`; it also owns provisioning, checkout integrity checks,
repair, adoption and reclaim sweeps. See `docs/execution-fabric.md` in the
private repository for cell materialization.

## Testing

The unit tests in [`src/lib.rs`](src/lib.rs) use a fake backend to verify copy
rules, destination preservation, cancellation and error handling.

From the repository root in the public mirror:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-cell
```

From the private source repository only:

```sh
bun run test:rust -p cairn-cell
```
