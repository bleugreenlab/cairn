# cairn-models-types

This crate is the shared model vocabulary: provider and model identifiers,
capabilities and catalog records, usage, and pooled capacity. It is a
workspace leaf so callers that only need data and calculations can use them
without the provider HTTP clients or account store.

## Interfaces and reading path

- [`provider_id.rs`](src/provider_id.rs) defines the `ApiProvider` enum,
  re-exported at the crate root.
- [`catalog.rs`](src/catalog.rs) holds the shipped provider catalog and
  `ProviderModelCatalog`. [`identity.rs`](src/identity.rs) is the entry
  point for model identity and offer data.
- [`usage.rs`](src/usage.rs) defines `ProviderUsageWindow` and
  `ProviderUsageSnapshot`. [`pool.rs`](src/pool.rs) exposes
  `build_provider_pool` and `ProviderPoolSnapshot`.
- [`lib.rs`](src/lib.rs) lists the modality-specific data modules for
  decisions, embeddings, images, and speech.

## Boundaries

There are no workspace dependencies. `cairn-config` uses the catalog
vocabulary, `cairn-inference` consumes shared model types, and
`cairn-models` re-exports the crate as `types`. Look in `cairn-models`
for live discovery or usage collection and in `cairn-credentials` for
stored accounts and selection rather than adding those concerns here.
[`tests/facet_boundary.rs`](tests/facet_boundary.rs) checks the leaf dependency rule, which permits shared TLS infrastructure.

The design lives in `docs/backends.md` in Cairn's private repository.

## Testing

Unit tests live beside the data and calculations in `src/`. The integration
test checks the dependency graph.

From the public mirror's repository root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-models-types
```

From the private source repository root only:

```sh
bun run test:rust -p cairn-models-types
```
