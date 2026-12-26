# cairn-channels

Defines the messaging transport contract and implements the Telegram adapter. The adapter handles provider polling, sends, and text formatting. Channel delivery and reply routing policy live in the engine and its host, not in the adapter.

## Interfaces and callers

- [ChannelProvider](src/lib.rs) defines send, subscription, health, and capabilities using `OutboundMessage`, `InboundEvent`, and related types. [address.rs](src/address.rs) holds conversation address types.
- [TelegramProvider](src/telegram.rs) implements the contract. [The MCP channel host](../cairn-mcp/src/channels/host.rs) constructs and starts it and owns the [iMessage adapter](../cairn-mcp/src/channels/imessage.rs), which implements the same `ChannelProvider` contract. `cairn-core` consumes the shared contract, and `cairn-resources` uses the adapter's text limit and overflow calculation for operator messages.

Direct workspace dependencies in [Cargo.toml](Cargo.toml): `cairn-common` and `cairn-tls`. The Telegram SDK stays behind this crate.

Private design reference: docs/channels.md.

## Tests

From the repository root: `cargo test --manifest-path src-tauri/Cargo.toml -p cairn-channels`. [Adapter tests](src/telegram.rs) exercise formatting, polling recovery, and reply parameters against a fake server where network behavior matters. [provider_and_test_graph_do_not_depend_on_runtime](tests/dependencies.rs) checks the adapter's dependency closure and keeps `teloxide` out of the core manifest.

Private source repository only: `bun run test:rust -p cairn-channels`.
