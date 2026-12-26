# cairn-llm-wire

This crate implements language-model wire protocols. Keeping their request
and response types, parsers, and clients here lets a protocol consumer use
them without the model catalog, account store, or session runtime.

## Interfaces

[`lib.rs`](src/lib.rs) exports HTTP protocol modules for Anthropic Messages,
OpenAI-compatible Chat Completions, Responses, decisions, and embeddings,
alongside the CLI stream modules `claude_stream` and `codex_app_server`
and the `agy_acp` protocol module. The common surface includes
`GenerationConfig`, `Generation`, `CompletionError`, and `ReplayEvent`.
[`stream::StreamSink`](src/stream.rs) is the callback interface for streamed
output.

## Boundaries and reading path

`cairn-tls` is the sole workspace dependency. `cairn-models` re-exports
this library as `wire`; its completion adapter selects and invokes the
appropriate protocol. Provider and account selection belong to the facet
above this crate.

Start with [replay types](src/replay.rs) and
[the Chat Completions client](src/openai_compat/http.rs).
[`tests/facet_boundary.rs`](tests/facet_boundary.rs) checks the dependency
boundary. The design lives in `docs/backends.md` in Cairn's private repository.

## Testing

Unit tests live beside the protocol code. Integration tests cover
[CLI streams](tests/cli_streams.rs), [stream sinks](tests/stream_sink.rs),
and the dependency graph.

From the public mirror's repository root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-llm-wire
```

From the private source repository root only:

```sh
bun run test:rust -p cairn-llm-wire
```
