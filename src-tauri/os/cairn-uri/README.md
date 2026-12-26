# cairn-uri

`cairn-uri` defines the grammar and typed representation of `cairn://` resource addresses. It is a standalone library so native callers and WebAssembly clients can share the same grammar without sharing the host's resource services.

## Interfaces and boundaries

- `parse_uri` parses an address into a `CairnResource`; `classify_uri` exposes the grammar's refusal information. `ResourceKind` identifies the resource variant.
- `CairnResource` exposes the typed address and its presentation, including its label and `Surface`. `resolve_relative` and `anchor_address` take explicit context when resolving relative addresses. The `query` module handles query values.
- The crate has no workspace dependencies. The optional `serde` feature supplies the serialized form, and `schema` adds JSON Schema. Native callers include `cairn-common` and `cairn-resources`; [cairn-uri-wasm](../cairn-uri-wasm) adapts the same grammar for JavaScript. Resource lookup and authorization belong to the host.

## Where to start

Start with [the exports](src/lib.rs), [address variants](src/types.rs), [parsing](src/parse.rs), and [relative addressing](src/relative.rs). The full address reference is `docs/uri-scheme.md` in the private repository.

## Testing

From the public mirror repository root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-uri --lib
```

Private-source-only wrapper: `bun run test:rust -p cairn-uri`.

[Library tests](src/tests.rs) exercise the grammar on the host's native target. The [`doc_addresses`](tests/doc_addresses.rs) integration target needs the private repository's `docs/` and `.cairn/skills/` trees. The WebAssembly adapter tests its own serialized contract separately.
