# cairn-models

Cairn's model-facing library brings the provider catalog, accounts, model
calls, session adapters, and usage reporting together. It is the entry point
for consumers such as `cairn-session` and `cairn-core`. The protocol clients,
shared data, and account store live in smaller crates so consumers that only
need one of those pieces can avoid pulling in the whole library.

## Interfaces

- [`interface::Models`](src/interface/mod.rs) is the host's read interface
  for catalogs, accounts, usage, request records, and sessions.
- [`interface::complete::Complete`](src/interface/complete.rs) is the
  completion transport interface. [`complete::HttpComplete`](src/complete.rs)
  dispatches calls to the appropriate HTTP wire.
- [`decide`](src/decide/mod.rs), [`embed`](src/embed/mod.rs),
  [`image`](src/image/mod.rs), and [`speak`](src/speak/mod.rs) implement the
  corresponding model operations. Image and speech have their own
  `ImageTransport` and `SpeechTransport` interfaces.
- [`interface::session`](src/interface/session.rs) defines `SessionHost`,
  `SessionProvider`, and `SessionControl` for launching and controlling
  provider sessions.
- [`subscription`](src/subscription.rs) defines the host-implemented
  `Subscriptions` port and the `ModelHost` interface it receives. Hosts
  without subscription support can use `Unsubscribed`.
- [`lib.rs`](src/lib.rs) re-exports the constituent crates as `wire`,
  `image_wire`, `speech_wire`, `types`, and `accounts`.

## Boundaries and reading path

The re-exports point to `cairn-llm-wire`, `cairn-image-wire`,
`cairn-speech-wire`, `cairn-models-types`, and `cairn-credentials`.
Other direct workspace dependencies are `cairn-domain`, `cairn-platform`,
`cairn-common`, `cairn-uri`, and `cairn-tls`. Start with the interface,
then follow [catalog construction](src/catalog.rs), the completion dispatch,
or [usage reporting](src/usage/mod.rs). Edit wire formats in the corresponding
wire crate and account persistence in `cairn-credentials`. Workflow and job
orchestration belong to the host, not to this library.

The integration test in [`tests/facet_boundary.rs`](tests/facet_boundary.rs)
checks the model crates' dependency graph. The design lives in
`docs/backends.md` in Cairn's private repository.

## Testing

The public suite includes unit tests beside the implementations, the graph
checks, and the Unix-only
[`tool_resolution`](tests/tool_resolution.rs) integration target.
`test-utils` enables the helpers required by that target. The commands below
exclude the separate live contract targets: `codex_contract`,
`claude_contract` (Unix only), and `agy_contract`. They require the
`codex-contract`, `claude-contract`, and `agy-contract` features,
respectively. The private-source runners stage pinned Codex and Claude
executables; live Antigravity probes require an installed, signed-in
Antigravity CLI and spend real model quota.

From the public mirror's repository root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-models --features test-utils
```

From the private source repository root only:

```sh
bun run test:rust -p cairn-models
```
