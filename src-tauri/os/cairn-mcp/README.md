# cairn-mcp

Hosts engine callbacks in process. It dispatches admitted tool invocations,
provides terminal and REPL handlers, runs the gateway for external MCP servers,
and hosts messaging channels. [`cairn-mcp-server`](../cairn-mcp-server/src/lib.rs) owns the incoming MCP
wire and tool schemas; [`cairn-resources`](../cairn-resources/src/lib.rs) renders
and mutates `cairn://` resources behind the engine's separate resource port.

## Interfaces

The host installs [`CallbackHost`](src/lib.rs) as core's
[`CallbackPort`](../cairn-core/src/callback/port.rs) for tool
dispatch, approval replay, and terminal lifecycle operations. The orchestrator
and transport runtime wire that port. The transport also installs
`CallbackHost::archived_file_renderer` on the database before indexing archived
events; [`cairn-export-project`](../cairn-export-project/src/main.rs) uses the
same renderer through the read handler. `cairn-resources` calls this crate for
REPL lifecycle, terminal wake subscriptions, nested runs, write planning,
search filtering for logs and transcripts, and channel status.

Start with [dispatch](src/dispatch.rs), [JavaScript binding admission](src/dispatch/js.rs),
and the [external MCP gateway](src/mcp_gateway.rs). The [channels module](src/channels/mod.rs)
exposes provider supervision and runtime status. The [host](src/channels/host.rs)
starts providers, the [router](src/channels/router.rs) routes incoming messages,
and the [iMessage adapter](src/channels/imessage.rs) implements `ChannelProvider`
from `cairn-channels`. Private design references: `docs/mcp-server.md`,
`docs/run-verb.md`, `docs/write-verb.md` and `docs/channels.md`.

## Workspace dependencies

Runtime: `cairn-attention`, `cairn-channels`, `cairn-codec`, `cairn-common`,
`cairn-config`, `cairn-core`, `cairn-core-base`, `cairn-db`, `cairn-fleet`,
`cairn-inference-host`, `cairn-js-cell`, `cairn-models`, `cairn-packs`, `cairn-platform`, `cairn-pr`,
`cairn-sandbox`, `cairn-session`, `cairn-symbols`, `cairn-tls`, `cairn-uri`,
`cairn-vcs`, and `cairn-web`. Tests add `cairn-checkenv` and enable test helpers
on other dependencies; see [Cargo.toml](Cargo.toml).

## Tests

From the public mirror root, run the dispatcher admission test:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-mcp --lib the_dispatcher_refuses_a_scoped_call_before_any_handler
```

The dispatcher test
[`the_dispatcher_refuses_a_scoped_call_before_any_handler`](src/dispatch.rs)
checks the admission boundary. Other unit tests sit with their handlers. The
[integration harness](tests/main/main.rs) installs the real callback port for
[watch attention](tests/main/watch_attention.rs) and
[resolution backoff](tests/main/resolution_backoff.rs).

The full suite uses bundled packs and the workflow runtime package from the private checkout: `bun run test:rust -p cairn-mcp`.
