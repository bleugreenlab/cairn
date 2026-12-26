# cairn-mcp-server

Defines Cairn's MCP tool schemas and serves the same tool surface over stdio and
streamable HTTP. It translates wire calls to callback requests; it does not
execute tool requests or render Cairn resources.

Hosts construct [`CairnMcpServer`](src/server.rs) with a `Caller` mode and a
[`CallbackSink`](src/sink.rs). The sink is the boundary for forwarding a
`CallbackRequest` and returning a `CallbackOutcome`.
[`cairn-cmd`](../cairn-cmd/src/http_sink.rs) uses a fixed caller and an HTTP
callback sink behind its stdio server; the runner's HTTP transport supplies an
authenticated caller per request and an in-process sink. `cairn-sim-helper`
uses `served_tools` to inspect the wire schemas without starting a server.
[`classic_stdio_transport`](src/lifecycle.rs) adapts the stdio handshake.

Start with [tool schemas](src/schemas.rs), [request dispatch](src/server.rs),
and [result formatting](src/output.rs). The private design reference is
`docs/mcp-server.md`. The only direct workspace dependencies are
`cairn-common` and `cairn-uri`; see [Cargo.toml](Cargo.toml).

## Tests

From the repository root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-mcp-server
```

[Transport tests](src/transport_tests.rs) include
`http_and_stdio_serve_identical_tools_results_and_callbacks` and
`a_client_chosen_thread_id_never_reaches_the_host_over_http`.

Private source repository only: `bun run test:rust -p cairn-mcp-server`.
