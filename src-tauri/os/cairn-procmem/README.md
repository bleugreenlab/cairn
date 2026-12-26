# cairn-procmem

Reads kernel process identity and measures process trees. It gives executor and runner consumers a shared sampler that can take one machine census per tick and reuse it across watched trees.

## Interfaces and ownership

- [`src/identity.rs`](src/identity.rs) defines `ProcessIdentity` and `StartKey`, which distinguish a process from a later occupant of the same PID.
- [`src/sampler.rs`](src/sampler.rs) defines `ProcessTreeSampler`, `ProcessTreeWatch`, and `TreeReading` for watching trees and reading their measurements.
- [`src/census.rs`](src/census.rs) defines `Census` and `CensusRow`. [`src/platform/mod.rs`](src/platform/mod.rs) selects the native process queries. The `cpu_detail` and `fd_census` modules expose more specific readings.

The crate has no direct workspace dependencies. `cairn-exec`, `cairn-core`, and `cairn-common` are direct consumers. The crate owns process observation and tree membership; callers decide how to apply readings to resource accounting or lifecycle policy.

The process measurement design is in `docs/executor.md` in the private repository.

## Testing

From the public mirror root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-procmem
```

From the private repository root, the private-source-only wrapper is:

```sh
bun run test:rust -p cairn-procmem
```

Sampler unit tests live in `src/sampler.rs`. Native tests run on their matching host: Linux, macOS, or Windows. Descriptor census tests cover Linux and macOS. Downstream tests that import `test_support` enable this crate's `test-utils` feature.
