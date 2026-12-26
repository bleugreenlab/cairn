# cairn-tls

`cairn-tls` loads the platform root store once per process and shares that
trust configuration across HTTP and WebSocket clients. It has no workspace
dependencies, so protocol crates can share trust without importing the engine.

## Interfaces and boundaries

Start in [`src/lib.rs`](src/lib.rs). Call `preload` to start the background
load, or await `ready` before constructing a client on an async worker.
`root_store`, `http_config` and `websocket_config` expose the shared store
and transport-specific configurations. `client_builder` and
`blocking_client_builder` construct Reqwest builders; `client` returns the
shared async client. `load_report` describes the completed root load.

[`cairn-llm-wire`](../cairn-llm-wire/Cargo.toml),
[`cairn-image-wire`](../cairn-image-wire/Cargo.toml) and
[`cairn-speech-wire`](../cairn-speech-wire/Cargo.toml) consume this crate;
they own their individual protocol requests and responses.
[`facet_boundary.rs`](../cairn-models/tests/facet_boundary.rs) checks the
models dependency graph, including the requirement that this crate remain a
leaf. See `docs/backends.md` in the private repository for shared TLS trust.

## Testing

[`tests/ready.rs`](tests/ready.rs), [`tests/loads_once.rs`](tests/loads_once.rs)
and [`tests/cold_access.rs`](tests/cold_access.rs) run in separate processes so
each starts with an unloaded root store.

From the repository root in the public mirror:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-tls
```

From the private source repository only:

```sh
bun run test:rust -p cairn-tls
```
