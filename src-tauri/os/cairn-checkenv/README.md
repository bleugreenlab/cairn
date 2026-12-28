# cairn-checkenv

`cairn-checkenv` defines the identities used to describe where a check ran
and which implementation produced its verdict. Both check consumers and
build scripts use the same definitions without importing execution or
persistence logic.

## Interfaces and boundaries

Start in [`src/lib.rs`](src/lib.rs) for the process-installed
`implementation_identity` and `check_semantics_identity`, the
`toolchain_identity_in` runtime probe, and `verdict_environment_hash` and
`fingerprint` for composing check keys.
[`src/source_identity.rs`](src/source_identity.rs) defines the source inputs
and hashes for the two build identities.

The only workspace dependency is [`cairn-common`](../cairn-common/Cargo.toml).
[`cairn-build-id`](../cairn-build-id/Cargo.toml) computes and installs the
build identities in host binaries.
[`cairn-checks`](../cairn-checks/Cargo.toml) consumes these identities when
deciding how to key and reuse verdicts; it owns verdict storage and reuse
policy. See `docs/checks-requests.md` in the private repository for those keys and
how they affect reuse.

## Testing

Unit tests in [`src/lib.rs`](src/lib.rs) cover identity inputs, key
composition and toolchain probes. The `test-utils` feature exposes
`install_test_identity` to other crates' tests; this crate's own unit tests
do not need the feature.

From the repository root in the public mirror:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-checkenv
```

From the private source repository only:

```sh
bun run test:rust -p cairn-checkenv
```
