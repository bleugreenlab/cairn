# cairn-speech-wire

This crate implements speech provider protocols. Its synchronous HTTP and
WebSocket interfaces serve callers that need speech transport without
pulling in model selection, credential storage, or language-model wires.

## Interfaces

- [`elevenlabs`](src/elevenlabs/mod.rs) implements the stream-input
  WebSocket. `ElevenLabsEndpoint`, `ElevenLabsOpen`, and
  `ElevenLabsSocket` describe the connection; `ServerEvent` represents
  decoded messages.
- [`openai_speech`](src/openai_speech/mod.rs) implements
  OpenAI-compatible `audio/speech`. Start with `post_clip` and
  `ClipStream` for sending a request and reading its audio.
- [`lib.rs`](src/lib.rs) defines the shared `SpeechWireError`.

## Boundaries

`cairn-tls` is the sole workspace dependency. `cairn-models` re-exports
this crate as `speech_wire` and owns the speech-call interface and provider
routing. The wire crate owns protocol framing, not voice selection policy
or playback. [`tests/facet_boundary.rs`](tests/facet_boundary.rs) checks the
dependency graph.

The speech design lives in `docs/backends.md` in Cairn's private repository.

## Testing

Protocol and fixture tests live under [`src/elevenlabs`](src/elevenlabs)
and [`src/openai_speech`](src/openai_speech), alongside the integration
test for the dependency graph.

From the public mirror's repository root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-speech-wire
```

From the private source repository root only:

```sh
bun run test:rust -p cairn-speech-wire
```
