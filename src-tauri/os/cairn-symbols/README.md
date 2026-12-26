# cairn-symbols

`cairn-symbols` provides on-demand structural code navigation, AST pattern
search, outlines, and rename planning. The crate holds the ast-grep
implementation and its compiled tree-sitter grammars so callers can use
these operations without owning the parsing machinery.

## Interfaces

- [`symbols`](src/symbols/mod.rs) exports `SymbolOp` for navigation and
  `LocationHit` and `Rendered` for results. Start with
  [`nav::query_bytes`](src/symbols/nav.rs) for navigation over supplied bytes
  or [`nav::query`](src/symbols/nav.rs) for navigation over a directory.
- [`search`](src/symbols/search.rs), [`outline`](src/symbols/outline.rs),
  and [`rename`](src/symbols/rename.rs) implement structural search,
  signature outlines, and rename edits.
- [`search_util`](src/search_util.rs) shares glob matching and grep-style
  result ordering and rendering with callers.

## Boundaries

The workspace dependencies are `cairn-uri` and the vendored
`ast-grep-outline` data model. `cairn-core` and `cairn-resources` consume
this library. Resource dispatch and repository revision selection are host
responsibilities; structural operations can take already-loaded source.

See `docs/symbols.md` in the private repository for the design.

## Testing

From the public mirror root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-symbols -- \
  --skip symbols::syntax::tests::typical_files_are_checked_within_two_milliseconds
```

The mirror uses Cargo's default unoptimized dependency builds, so the
command skips the two-millisecond timing assertion. The private source
suite below includes it.

Unit tests cover the operations in their own modules, including navigation
in [`nav.rs`](src/symbols/nav.rs) and outlines in
[`outline.rs`](src/symbols/outline.rs).

Private source repository only: `bun run test:rust suite -p cairn-symbols`.
