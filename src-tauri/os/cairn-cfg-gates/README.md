# cairn-cfg-gates

`cairn-cfg-gates` reads Rust source to find modules, tests and items gated
to a requested operating system. It is a separate library and command-line
tool so check selection can inspect source without compiling the target
crate or importing the engine.

## Interfaces and boundaries

Start in [`src/lib.rs`](src/lib.rs). Pass a crate root and a `ReadSource`
such as `FsSource` to `gated_spans` to get `GatedSpan` entries.
`nextest_filterset` converts those spans into a test selector;
`changes_touch_os` classifies whether changed lines touch an OS gate.

The binary in [`src/main.rs`](src/main.rs) takes `--os` and `--root`;
`--format` selects `nextest-filterset` (the default) or `json`.

There are no workspace dependencies.
[`cairn-checks`](../cairn-checks/Cargo.toml) and
[`cairn-core`](../cairn-core/Cargo.toml) consume the source classification.
The calling check runner decides what to schedule and runs the resulting
test selection. See `docs/checks.md` in the private repository for OS-gated
test selection.

## Testing

[`src/tests.rs`](src/tests.rs) covers synthetic module trees and walks
`cairn-core` source and integration-test trees as text. Those fixtures are
in the mirror. The tests neither compile `cairn-core` nor require macOS.

From the repository root in the public mirror:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-cfg-gates
```

From the private source repository only:

```sh
bun run test:rust -p cairn-cfg-gates
```
