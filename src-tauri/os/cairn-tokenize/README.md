# cairn-tokenize

An offline Rust port of the v4.7 and v5 counting model from
sanderland/ctok, pinned at commit 70872fd4981dc5990267923235b4114535bb4473.
ctok is a reconstructed estimator, not Anthropic's proprietary tokenizer.

## Interfaces and boundaries

Start in [`src/lib.rs`](src/lib.rs). `Family` selects `V4_7` or `V5`.
`count` estimates the framed token count; `cut` returns a `Cut` with a
byte offset into the original text and the estimated body-token cost, without
frame overhead.

The library embeds its vocabulary and has no workspace dependencies. That
keeps estimation available offline to
[`cairn-session`](../cairn-session/Cargo.toml) and
[`cairn-core`](../cairn-core/Cargo.toml) without the provider transport.
Callers own where to estimate and how to interpret the estimate; provider
usage is not measured here. See `docs/token-counting.md` in the private
repository for how callers select and use a token meter.

## Vocabulary and provenance

[`data/pieces_v4_7.json`](data/pieces_v4_7.json) is a reduced projection of
that commit's v4.7 vocabulary: the piece strings, the byte-prefix keys and the
contraction suffixes, with upstream's witness metadata (the probe that pins
each piece) omitted. v5 reuses the same measured vocabulary under its own
six-token frame and free whitespace tail, matching upstream; v3 is
deliberately not imported.

Two examples check a vocabulary repin. From this crate directory,
`cargo run --example vocab -- <ctok checkout>` rewrites the reduced file with
`--write` and otherwise checks the embedded copy against a checkout, comparing
the piece, byte-prefix and contraction sets independently and the commit the
data claims against the one the checkout is on.
`cargo run --example audit` reads `{"text", "v47", "v5"}` rows of upstream
counts on stdin and reports where this port disagrees.

The implementation and reduced data are derivative works under upstream's MIT
license, retained as [`LICENSE-ctok`](LICENSE-ctok). Cairn's surrounding code
remains BUSL-1.1.

## Testing

The unit tests in [`src/lib.rs`](src/lib.rs) exercise counting and source
offsets and compare against the embedded
[`tests/fixtures/held_out.jsonl`](tests/fixtures/held_out.jsonl) corpus. Only
the vocabulary example needs a separate ctok checkout.

From the repository root in the public mirror:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-tokenize
```

From the private source repository only:

```sh
bun run test:rust -p cairn-tokenize
```
