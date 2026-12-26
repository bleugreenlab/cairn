# cairn-platform

`cairn-platform` provides host filesystem, process and runtime primitives.
It keeps operating-system details below the engine so the executor and crates
such as [`cairn-core-base`](../cairn-core-base/Cargo.toml) can share them.

## Interfaces and boundaries

- [`src/services/process.rs`](src/services/process.rs) defines
  `ProcessSpawner` and `ChildProcess`, with `RealProcessSpawner` for host
  subprocesses. Enable `test-utils` in a downstream test crate to use
  `RecordingProcessSpawner`.
- [`src/services/fs.rs`](src/services/fs.rs) contains guarded filesystem
  operations, including `guarded_copy_file`. [`src/process.rs`](src/process.rs)
  and [`src/process_tree.rs`](src/process_tree.rs) handle subprocess launch and bounded output collection, and process-tree
  sampling, respectively.
- [`src/env.rs`](src/env.rs) prepares launch environments and tool shims.
  [`src/lib.rs`](src/lib.rs) lists the other host modules, including clock,
  CPU, scheduling priority and runtime coordination.

Its workspace dependencies are [`cairn-common`](../cairn-common/Cargo.toml)
and [`cairn-sandbox`](../cairn-sandbox/Cargo.toml). Sandbox policy and OS
enforcement belong to `cairn-sandbox`; this crate prepares and manages host
operations. See `docs/environment.md` in the private repository for launch
environments.

## Testing

Unit tests live beside their modules. Some are OS-specific, so a test run
covers only the platform-gated cases for that host. This crate's own unit
tests do not require `test-utils`.

From the repository root in the public mirror:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-platform
```

From the private source repository only:

```sh
bun run test:rust -p cairn-platform
```
