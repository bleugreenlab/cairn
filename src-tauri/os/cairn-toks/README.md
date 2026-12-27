# cairn-toks

`cairn-toks` wraps Actual Computer's toks library for exact token counts, encodings and token-budget cuts. It owns the native linking and the Rust interface so consumers can use one API regardless of target.

## Interfaces and boundaries

- `Tokenizer::from_json` and `Tokenizer::from_dir` load a tokenizer; `o200k` loads the embedded tokenizer. `Tokenizer::count` and `Tokenizer::encode` measure or encode text; `Tokenizer::cut` returns a `Cut` containing a byte offset and the token count of the retained prefix.
- `NATIVE` reports whether the build links toks. On unsupported targets, the stub reports `LoadError::UnsupportedTarget`; selection of a fallback belongs to the caller.
- `cairn-session` uses this interface for token metering. It selects the meter; model tokenizer retrieval belongs to `cairn-models`, which is only a dev-dependency here. This crate has no Cairn runtime dependencies.

## Counting files

From `src-tauri/`, this prints each file's token count and the SHA-256 of the tokenizer that counted it, as one JSON object. Without `--tokenizer` it uses the embedded o200k tokenizer. Special-token strings in a file count as ordinary text.

```sh
cargo run -q -p cairn-toks --example count_tokens -- [--tokenizer tokenizer.json] FILE...
```

## Where to start

Read [the public interface](src/lib.rs), [the native implementation](src/native.rs), and [the build script](build.rs), which selects and verifies the pinned bundle. `docs/token-counting.md` in the private repository describes meter selection and budgeting.

## Testing

From the public mirror repository root, on macOS arm64 or glibc Linux x86-64 or arm64:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-toks --test fixtures
```

Private-source-only wrapper: `bun run test:rust -p cairn-toks --test fixtures`.

The native build needs the pinned release bundle from [the build-assets registry](../../build-assets.json). The build script can download it with `curl` or use a verified local archive supplied via `TOKS_BUNDLE_DIR` or the asset cache. The [fixture tests](tests/fixtures.rs) compare encodings against checked-in reference data and check the cut contract; they select no tests on stub targets. The separate [fleet test](tests/fleet.rs) is also native-only and ignored by default: it needs Hugging Face access for any pinned tokenizer missing from its cache.

## Licensing

The prebuilt toks library is Apache-2.0; see [LICENSE-toks](LICENSE-toks) and [NOTICE-toks](NOTICE-toks). This wrapper's terms are in [LICENSE](LICENSE).
