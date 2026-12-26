# cairn-common

Defines shared contracts and host utilities for Cairn's tools, resources, and
processes. It supplies vocabulary and codecs to the components on each side of a
boundary; it does not route tool requests, render resources, or run the engine.
[`cairn-uri`](../cairn-uri/src/lib.rs) owns URI parsing, while this crate owns
the resource contract keyed by parsed addresses.

## Interfaces

- [Resource contracts](src/contract/mod.rs) and the [registry](src/contract/registry.rs)
  describe resources, query and action inputs, and affordances; the resource
  host consumes them when dispatching and rendering.
- [Callback protocol](src/protocol.rs) defines `CallbackRequest` and
  `CallbackResponse` for the command-line client, wire server, and engine.
- [Executor protocol](src/executor_protocol.rs) defines messages shared by the
  runner and executor; [desktop protocol](src/desktop_protocol/mod.rs) contains
  types shared with desktop clients. These modules define the data, not the
  transport implementations.

Start with [src/lib.rs](src/lib.rs) for the module map. Private design references
are `docs/uri-scheme.md`, `docs/mcp-server.md`, and `docs/execution-fabric.md`.
The only direct workspace dependencies are `cairn-uri`, `cairn-cell`, and
`cairn-procmem`; see [Cargo.toml](Cargo.toml).

## Tests

From the public mirror root, run the approvals contract target:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-common --test approvals_contract
```

The [approvals contract integration tests](tests/approvals_contract.rs) check
shared wire fixtures. Unit tests live with the contracts and protocol code,
including the [executor protocol](src/executor_protocol.rs).

The full suite uses fixtures and source files from the private checkout: `bun run test:rust -p cairn-common`.
