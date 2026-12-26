# cairn-js-cell

Executes the bounded, in-process JavaScript cells behind `read({js})` and
`run({js})`. The VM exposes no ambient filesystem, network, or process access.
The cell owns evaluation, limits, and the binding protocol; the caller owns
binding implementations and admission. Executor commands and persistent REPLs
are separate from cells.

[`execute`](src/lib.rs) takes a `Profile` and dispatches typed `Binding` calls
through a host-supplied function. [`cairn-mcp`](../cairn-mcp/src/dispatch/js.rs)
uses it to wire cells to admitted callbacks; `cairn-sim-helper` uses the same
entry point for simulation. [`ask`](src/ask.rs) provides
`AskCell`, `AskArgs`, and `answer` for completion budgets and view handling
while the caller supplies the completion transport. [`read_targets`](src/targets.rs)
handles target arguments for batched reads. The private design reference is
`docs/mcp-server.md`, “In-process JavaScript cells.”

Direct workspace dependencies are `cairn-common`, `cairn-domain`, and
`cairn-models-types`; see [Cargo.toml](Cargo.toml).

## Tests

From the repository root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-js-cell
```

The VM tests in [src/lib.rs](src/lib.rs) include
`no_ambient_io_globals`, `imports_and_dynamic_compilation_are_denied`, and
`read_profile_mutation_stubs_and_ordered_image_binding`. Completion and view
tests live in [src/ask.rs](src/ask.rs).

Private source repository only: `bun run test:rust -p cairn-js-cell`.
