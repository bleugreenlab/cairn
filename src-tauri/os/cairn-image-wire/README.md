# cairn-image-wire

This crate handles image-generation HTTP protocols and image byte inspection.
Its protocol-local request and response types let clients use the image
endpoints without bringing in language-model transports, catalog data, or
account selection.

## Interfaces

- [`openai`](src/openai/mod.rs) builds JSON generations and multipart edits;
  start with `post_generations` and `post_edits`.
- [`openrouter`](src/openrouter/mod.rs) sends image requests with
  `post_images` and exposes model discovery in `discovery`.
- [`lib.rs`](src/lib.rs) defines `ImagesEndpoint` and re-exports
  `ImageWireError`. [`sniff`](src/sniff.rs) reads media type and dimensions
  from image bytes.

## Boundaries

`cairn-tls` is the only workspace dependency. `cairn-models` re-exports
this crate as `image_wire` and owns the mapping between these protocol
types and model-facing image calls. Catalog capabilities and account routing
belong outside the wire crate. [`tests/facet_boundary.rs`](tests/facet_boundary.rs)
checks the dependency graph.

The image design lives in `docs/backends.md` in Cairn's private repository.

## Testing

Start with the unit tests in [`src/openai`](src/openai) and
[`src/openrouter`](src/openrouter), and the dependency graph integration test.

From the public mirror's repository root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-image-wire
```

From the private source repository root only:

```sh
bun run test:rust -p cairn-image-wire
```
