# cairn-credentials

This crate owns provider account records, credential persistence, and
account selection. The account layer can use the shared model vocabulary
without depending on the protocol clients or the model-call implementation.

## Interfaces and reading path

- [`lib.rs`](src/lib.rs) defines `ProviderAccount`, `ProviderAuth`,
  `AccountInfo`, and `CredentialStore`. Start at `CredentialStore`
  for account mutations, overrides, and `select_routed_account`.
- [`handle.rs`](src/handle.rs) implements `CredentialStoreHandle`,
  the shared handle for reading and updating the store.
- [`store.rs`](src/store.rs) exposes persistence and snapshot reads.
  The crate also re-exports the `lease` module from `cairn-secret-store`.

## Boundaries

Direct workspace dependencies are `cairn-models-types`, `cairn-domain`,
`cairn-common`, and `cairn-secret-store`. `cairn-models` re-exports
this crate as `accounts`; model requests and provider transports belong
to the model and wire crates, and the underlying secret-store abstraction
belongs to `cairn-secret-store`.
[`tests/facet_boundary.rs`](tests/facet_boundary.rs) checks the dependency graph.

The account design lives in `docs/backends.md` in Cairn's private repository.

## Testing

Account operation and selection tests are in [`src/lib.rs`](src/lib.rs);
persistence tests are in [`src/store.rs`](src/store.rs). The integration
test checks the dependency graph.

From the public mirror's repository root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-credentials
```

From the private source repository root only:

```sh
bun run test:rust -p cairn-credentials
```
