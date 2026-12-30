# cairn-image-shape

`cairn-image-shape` fits an image into the limits a client places on images in
a tool result, keeping as much readable detail as those limits allow. It holds
pure functions over bytes, with no workspace dependencies and no I/O.

## Interfaces and boundaries

Start in [`src/lib.rs`](src/lib.rs). `shape` returns the first of these forms
that fits `Limits`:

1. the original bytes;
2. the whole image at full resolution, re-encoded;
3. an overview followed by full-detail tiles;
4. an overview alone.

`Shaped::note` says in words what was sent and how to read any part at full
detail. `crop` cuts one `Region` out as a lossless PNG. Re-encoding prefers an
indexed PNG, which keeps interface text sharp at a small size, and falls back to
JPEG for photographs ([`src/encode.rs`](src/encode.rs),
[`src/palette.rs`](src/palette.rs)).

Decoding costs memory in proportion to pixels, not file size, so an image over
`MAX_PIXELS` is refused from its header. Callers run these functions off async
worker threads.

## Testing

From the repository root in the public mirror:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-image-shape
```

From the private source repository only:

```sh
bun run test:rust -p cairn-image-shape
```
