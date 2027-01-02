# cairn-session

Runs the provider process protocols used by agent sessions. It owns process
registries, stream handling, turn completion signals, and storage helpers for
sessions, runs, and transcripts. Provider runtime code depends on host
interfaces rather than on the application orchestrator.

## Interfaces

- [Process state](src/agent_process/process.rs) exposes `AgentProcessState`,
  `RunRegistry`, and `ProcessRegistry`. [Completion types](src/agent_process/completion.rs)
  describe turn outcomes that the host applies to the workflow.
- The provider readers take host implementations: [ClaudeHost](src/backends/claude/runtime.rs),
  [AgyHost](src/backends/agy.rs), and [CodexHost](src/backends/codex/runtime/host.rs).
  [PoolHost](src/backends/codex/pool.rs) supplies the Codex pool's host services.
- [TranscriptHost](src/transcripts/mod.rs) mediates event insertion, stream
  finalization, and publication. [Session storage](src/sessions/mod.rs) exposes
  `create_with_id_and_lineage` and `get` for persisted sessions.

## Boundaries

Direct workspace dependencies: `cairn-analytics`, `cairn-attention`,
`cairn-common`, `cairn-uri`, `cairn-db`, `cairn-models`, `cairn-domain`,
`cairn-platform`, `cairn-procmem`, `cairn-tokenize`, and `cairn-toks`.

`cairn-core` implements the host interfaces and owns launch policy, tool
execution, and the application HTTP turn loop. `cairn-models` supplies model
protocols and routing. Other direct consumers are `cairn-core-base`,
`cairn-mcp`, and `cairn-resources`.

See `docs/sessions.md` and `docs/backends.md` in the private repository.

## Tests

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-session
```

Reader and process tests sit alongside their implementations, with replay
fixtures under [tests/fixtures](tests/fixtures). The integration tests
`session_runtime_and_tests_do_not_depend_on_application_hosts` in
[dependencies.rs](tests/dependencies.rs) and
`the_public_models_facet_keeps_its_boundary` in
[facet_boundary.rs](tests/facet_boundary.rs) guard the dependency boundaries.

Private source checkout only: `bun run test:rust -p cairn-session`.
