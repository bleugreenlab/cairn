# cairn-cmd

Builds the `cairn-cmd` binary, the `cairn` command used by agents and scripts.
Its interfaces are the command line and the `mcp` stdio subcommand, not a Rust
library. It forwards commands to a runner rather than hosting the engine.
The [engine's MCP launch configuration](../cairn-core/src/config/mcp_setup.rs)
starts the binary in stdio mode for local agent sessions; agents and scripts also
call the CLI directly.

Start with [command parsing](src/main.rs), [CLI operations](src/cli.rs), or the
[`HttpCallbackSink`](src/http_sink.rs). The CLI hosts the shared
[`CairnMcpServer`](../cairn-mcp-server/src/lib.rs) via a fixed caller and
forwards requests to the runner. The private design reference is
`docs/mcp-server.md`.

Direct workspace dependencies are `cairn-common`, `cairn-uri`, and
`cairn-mcp-server`, plus `cairn-gui-client` on Unix; see
[Cargo.toml](Cargo.toml).

## Tests

From the repository root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-cmd
```

Command parsing tests live in [src/main.rs](src/main.rs), sink tests in
[src/http_sink.rs](src/http_sink.rs), and binary-level credential handling tests
in [tests/client_key_file.rs](tests/client_key_file.rs).

Private source repository only: `bun run test:rust -p cairn-cmd`.
