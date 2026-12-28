# cairn-workspace-hack

Makes scoped Rust test builds resolve dependency features like the full private workspace build with `test-utils`, so the two builds can reuse compiled artifacts. The test runner selects this crate beside the packages under test rather than adding it as an application dependency.

## Interfaces and ownership

[`Cargo.toml`](Cargo.toml) is the generated interface: `ws-<crate>` features forward to optional workspace dependencies and enable the corresponding features. Registry dependency pins and their target-specific feature sets complete the selection. For example, `ws-cairn-checkenv` enables `cairn-checkenv` and its `test-utils` feature. The only target is an empty benchmark, [`benches/feature_universe.rs`](benches/feature_universe.rs), so selecting this crate sets features without a test build compiling it or its dependencies.

The generator is `scripts/workspace-hack.ts` in the private repository, invoked there by `bun run workspace-hack:generate`. Make changes at the generator or its inputs rather than editing the generated manifest. The scoped build design is in `docs/checks-results.md` in the private repository.

## Checking

There are no tests and nothing to measure. From the public mirror root, a build check of the generated package is:

```sh
cargo check --manifest-path src-tauri/Cargo.toml -p cairn-workspace-hack --benches
```

From the private repository root, the private-source-only check verifies generated inputs and scoped feature parity on the current platform:

```sh
bun run check:workspace-hack
```

The parity check needs the private generator and full workspace, including workspace members outside the public mirror.
