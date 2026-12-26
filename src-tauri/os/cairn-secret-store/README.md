# cairn-secret-store

Owns sealed credential persistence and custody of the store's data key. The storage layer is shared so higher-level credential and broker code can use the same store without owning its on-disk format or platform custody.

## Interfaces and ownership

- [`src/lib.rs`](src/lib.rs) exports `SecretBackend`, `SealedFileStore`, `Transaction`, and the typed slot and reference values used to read and write the store.
- [`src/custody/mod.rs`](src/custody/mod.rs) defines the `KeyCustody` interface and selects the platform implementation.
- [`src/lease.rs`](src/lease.rs) defines `CredentialLease`. The `recovery` and `restore` modules expose store recovery and restore operations.

`cairn-common` is the only direct workspace dependency. `cairn-credentials` and `cairn-core` depend on the store; credential selection and the policy governing use belong to those callers.

The store and custody design is in `docs/secret-redaction.md` in the private repository.

## Testing

From the public mirror root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-secret-store
```

From the private repository root, the private-source-only wrapper is:

```sh
bun run test:rust -p cairn-secret-store
```

[`src/tests.rs`](src/tests.rs) and [`src/restore_tests.rs`](src/restore_tests.rs) exercise the store and restore paths with test fixtures. The key-file and store symlink tests in `src/tests.rs` run only on Unix. Downstream tests can enable `test-utils` to use `custody::MemoryCustody`.
