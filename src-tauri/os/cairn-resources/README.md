# cairn-resources

Resolves reads and writes on the `cairn://` resource surface. It renders resource
bodies, affordances, and status views, and dispatches resource mutations to the
services that own the underlying records. It does not serve the MCP wire protocol
or admit incoming tool calls.

## Interfaces

The host installs [`ResourcesHost`](src/host.rs) as the engine's
[`ResourcePort`](../cairn-core/src/resource_support/port.rs). Core uses that port for
read and status production, mutation planning and dispatch, and resource-backed
operations such as scoped SQL reads. The orchestrator and its transport runtime
wire the host; [`cairn-mcp`](../cairn-mcp/src/lib.rs) handles incoming callbacks
and reaches resources through the engine port. The transport also calls helpers in [`grants`](src/grants.rs) and
[`navigation`](src/navigation.rs) directly.

Start with [read dispatch](src/read/body.rs), [mutation dispatch](src/mutations/dispatch.rs),
and the shared [resource contract](../cairn-common/src/contract/mod.rs). The
private design reference is `docs/uri-scheme.md`.

## Workspace dependencies

Runtime: `cairn-analytics`, `cairn-attention`, `cairn-channels`, `cairn-checkenv`,
`cairn-codec`, `cairn-common`, `cairn-config`, `cairn-core`, `cairn-core-base`,
`cairn-db`, `cairn-fleet`, `cairn-impact`, `cairn-inference`, `cairn-inference-host`, `cairn-mcp`,
`cairn-models`, `cairn-packs`, `cairn-platform`, `cairn-pr`,
`cairn-publications`, `cairn-search`, `cairn-symbols`,
`cairn-tls`, `cairn-tokenize`, `cairn-uri`, `cairn-vcs`, `cairn-web`, and
`cairn-workflow`.
Tests additionally use `cairn-exec`, `cairn-object-serve`, `cairn-procmem`,
`cairn-sandbox`, and `cairn-session`. See [Cargo.toml](Cargo.toml) for features.

## Tests

The mirror builds the library, not its tests: the tests require the unpublished
executor runtime. From the private source repository root only:

```sh
bun run test:rust -p cairn-resources
```

[`record_reads_issue_their_declared_key_steps`](src/address_wiring_tests.rs)
checks the handoff from resource reads to the declared key steps. The
[integration harness](tests/main/main.rs) exercises resource and callback flows
with the host ports installed.
