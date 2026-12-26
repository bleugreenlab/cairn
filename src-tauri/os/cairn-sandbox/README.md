# cairn-sandbox

`cairn-sandbox` owns the operating-system boundary for running confined
commands. Keeping that policy and its platform implementations here lets
hosts use the same launch interface without depending on the orchestration
engine.

## Interfaces and boundaries

Start in [`src/lib.rs`](src/lib.rs). `SandboxPolicy` describes the scope for a
launch, `wrap_argv` and `install_pre_exec` prepare commands, and
`sandbox_capability_evidence` reports what the host can enforce.
[`src/macos.rs`](src/macos.rs) and [`src/linux.rs`](src/linux.rs) implement
the platform-specific launch behavior.

The only workspace dependency is [`cairn-common`](../cairn-common/Cargo.toml),
which defines shared evidence types. [`cairn-platform`](../cairn-platform/Cargo.toml)
and the executor use the launch helpers; their callers own workload admission
and decide which scope to request. In the private repository,
`docs/worktree-fence.md` describes the confinement boundary and
`docs/security/executor-containment.md` maps the containment layers.

## Testing

The public command below exercises a policy unit test from
[`src/lib.rs`](src/lib.rs) without launching a confined process. Live tests
depend on host sandbox support. The macOS
`bun_starts_under_the_isolated_profile_live` test in
[`src/isolated.rs`](src/isolated.rs) requires nested sandbox support and a
staged `bun-*` binary in `src-tauri/binaries/`, which the public mirror does
not ship. In the private source repository, drop the `--lib` and `-E`
selectors from the wrapper command to run the full suite on a supported host.

From the repository root in the public mirror:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-sandbox --lib for_run_keeps_cwd_writable_and_readable
```

From the private source repository only:

```sh
bun run test:rust -p cairn-sandbox --lib -E 'test(=tests::for_run_keeps_cwd_writable_and_readable)'
```
