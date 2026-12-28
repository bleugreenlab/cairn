# cairn-build-id

Computes two build-time identities for check-producing binaries: a workspace source identity and a narrower identity for the code that determines check verdicts. Keeping the source-sensitive build script in a separate crate lets reusable libraries depend on `cairn-checkenv` without rebuilding whenever workspace sources change.

## Interfaces and ownership

[`src/lib.rs`](src/lib.rs) exports `IMPLEMENTATION_ID`, `CHECK_SEMANTICS_ID`, and `install()`, which registers both identities with `cairn-checkenv`. [`build.rs`](build.rs) selects and watches the build inputs using [`cairn-checkenv/src/source_identity.rs`](../cairn-checkenv/src/source_identity.rs).

`cairn-checkenv` is the only direct workspace dependency. Binary-only packages such as `cairn-orch`, `cairn-server`, and `cairn-exec-bin` link the installer; reusable libraries read the installed values through `cairn-checkenv`. [`tests/installers.rs`](tests/installers.rs) enforces the binary-only dependency and checks installation at entry points. [`tests/check_semantics_scope.rs`](tests/check_semantics_scope.rs) checks that the narrower source set covers the runtime modules that determine check verdicts.

The design is in `docs/checks-requests.md` in the private repository.

## Testing

From the public mirror root, run the installation unit test:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-build-id --lib
```

The private-source-only wrapper runs the full crate suite from the private repository root:

```sh
bun run test:rust -p cairn-build-id
```

The `installers` integration target requires the full private workspace graph, including `cairn-orch`, `cairn-server`, and `cairn-exec-bin`, which are outside the mirror.
