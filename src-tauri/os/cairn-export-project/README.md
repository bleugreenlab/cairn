# cairn-export-project

Runs the project history exporter offline without starting a Cairn server. It is a binary, not a library consumed by other crates.

[The entry point](src/main.rs) accepts `export_project <path-to-cairn.db> <project-key> <absolute-destination-dir>`. It opens `LocalDb`, registers the [MCP archived file renderer](../cairn-mcp/src/handlers/read/mod.rs), and calls [cairn-core-base's export_project](../cairn-core-base/src/projects/export.rs). The shared export implementation owns project selection, history reconstruction, and output; the binary only wires it to the command line.

Direct workspace dependencies in [Cargo.toml](Cargo.toml): `cairn-build-id` for process identity, `cairn-core-base` for storage and export, and `cairn-mcp` for the archived file renderer.

Private design reference: docs/database.md.

## Tests

From the repository root: `cargo test --manifest-path src-tauri/Cargo.toml -p cairn-export-project --bin export_project` builds the binary test target; it has no test cases of its own. To exercise export behavior, run `cargo test --manifest-path src-tauri/Cargo.toml -p cairn-core-base --features test-utils --lib projects::export::tests`. The [shared exporter tests](../cairn-core-base/src/projects/export.rs) cover project scoping, packed history, and destination validation.

Private source repository only: `bun run test:rust -p cairn-core-base --lib -- projects::export::tests` runs the shared exporter tests.
