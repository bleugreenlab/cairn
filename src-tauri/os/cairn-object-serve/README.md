# cairn-object-serve

Serves the Git objects needed for an authorized commit fetch as a stream of bounded packs. The runner and executor object mirrors share pack construction, in-flight build coalescing, and a cache of completed packs through this crate.

## Interfaces and ownership

- [`src/source.rs`](src/source.rs) defines `PackSource` and its Git-directory implementation, `GitDirPackSource`.
- [`src/coalescer.rs`](src/coalescer.rs) defines `AuthorizedFetch`, `PackRequest`, and `Coalescer`. `Coalescer::open` serves a request and shares a build with equivalent fetches.
- [`src/lib.rs`](src/lib.rs) exports `RunnerFetchStream::into_response` and `object_fetch_refusal` for HTTP handlers.

The direct workspace dependencies are `cairn-codec` for pack construction and `cairn-common` for protocol types and stream framing. `cairn-core-base` uses the coalescer; `cairn-transport` and `cairn-exec` use the serving interface. Callers decide which fetches are authorized and supply the source and authorization to this crate.

The object transfer design is in `docs/executor.md` in the private repository.

## Testing

From the public mirror root, with Git on `PATH`:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-object-serve
```

From the private repository root, the private-source-only wrapper is:

```sh
bun run test:rust -p cairn-object-serve
```

[`src/tests.rs`](src/tests.rs) exercises pack limits, concurrent fetches, cancellation, and cache integrity. The manifest enables `cairn-codec/test-utils` for the Git fixtures.
