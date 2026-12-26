# cairn-uri-wasm

`cairn-uri-wasm` is the JavaScript-facing adapter for [cairn-uri](../cairn-uri). It publishes the existing URI grammar as a WebAssembly module rather than implementing another parser in the frontend. The desktop and shared UI consume the generated bindings through `packages/ui/src/uri.ts` in the private repository.

## Interfaces and boundaries

- `parse` returns a JSON representation of the typed resource. `label`, `surface`, `canonical`, `home` and `thread_home` expose projections of an address to the frontend. `build_uri`, `anchor_address`, `parse_query` and `with_query` expose building, anchoring and query operations at the JavaScript boundary.
- The library depends on `cairn-uri` with `serde`, `serde_json` and `wasm-bindgen`. The native `rlib` supports tests and examples; the `cdylib` is built for `wasm32-unknown-unknown` for the frontend. Schema support belongs to the dev-dependencies used to emit types.
- Grammar and typed addresses belong in `cairn-uri`; this adapter owns their JavaScript-facing representation. Resource dispatch remains with the host.

## Where to start

Read [the bindings](src/lib.rs), [the fixture emitter](examples/emit_fixture.rs), and [the type emitter](examples/emit_types.rs). The address reference is `docs/uri-scheme.md` in the private repository, which also holds the frontend build script `scripts/build-uri-wasm.ts`.

## Testing

From the public mirror repository root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-uri-wasm
```

Private-source-only wrapper: `bun run test:rust -p cairn-uri-wasm`.

[Native tests](src/tests.rs) cover JSON, labels, canonicalization and address-building round trips without a browser or a WebAssembly toolchain. The private repository's `bun run test:uri-wasm` checks the generated frontend module.
