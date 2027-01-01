# cairn-fleet

Executor fleet runtime: connections and admission, executor and model
placement, execution queues and journals, leases, recovery, and project
services. The runtime owns placement state while taking application-specific
policy and operations through host interfaces rather than importing core.

## Caller interfaces

- [`Fleet<H>`](src/lib.rs) is a shared handle to
  [`FleetRuntime<H>`](src/runtime.rs), which exposes admission and journal
  operations. Read [`placement_dispatch.rs`](src/placement_dispatch.rs) for
  placement and executor offers.
- [`FleetHost`, `ResidencyHost`, and `GrantBinding`](src/host.rs)
  cover application context, resident requests, and binding work at grant
  time. Core's orchestrator implements `FleetHost` and supplies the
  residency host. [`CallbackSink`](src/callback_sink.rs) is the callback
  delivery interface, and `CheckProgress` is the check progress sink
  implemented by `cairn-checks`.
- [`handle`](src/handle/mod.rs) holds the operations callers use on a
  `Fleet`: dispatch, residency acquisition, selection, health and drains.
- [`management`](src/management.rs) enrolls, renames, drains and removes
  machines through `ManagementHost`.
- [`models`](src/models/mod.rs) places model deployments and keeps their
  records. A host starts and stops them through `DeploymentControl`.
- [`project_services`](src/project_services/mod.rs) contains the contracts
  and runtime pieces for declaring, starting, and calling services.

## Dependency boundaries

Principal direct callers are `cairn-core`, `cairn-checks`,
`cairn-inference-host`, `cairn-transport`, `cairn-orch`, `cairn-mcp`, `cairn-pr`, and
`cairn-resources`. Core prepares application check waves; checks interprets and
stores verdict evidence. Fleet places and tracks requests, while
`cairn-exec` runs them on the executor. The private test
`desktop_and_bootstrap_crates_do_not_depend_on_runtime` guards the desktop and
bootstrap dependency graphs.

Normal direct workspace dependencies in [`Cargo.toml`](Cargo.toml):
`cairn-attention`, `cairn-checkenv`, `cairn-codec`, `cairn-common`,
`cairn-config`, `cairn-core-base`, `cairn-db`, `cairn-domain`,
`cairn-inference`, `cairn-models-types`, `cairn-packs`, `cairn-platform`,
`cairn-sandbox`, `cairn-uri`, and `cairn-vcs`.

Start with [`runtime.rs`](src/runtime.rs) for runtime state and
[`host.rs`](src/host.rs) for the engine boundary. The design reference is
`docs/execution-fabric.md` in the private repository.

## Tests

From the repository root, run a focused memory-fit test in the mirror:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-fleet --lib a_ten_gib_process_fits_a_large_machine_and_not_a_small_one
```

Unit tests live near the policies they exercise, such as
[`process_fit_tests.rs`](src/process_fit_tests.rs). The consumer test
[`linking_test_utils_does_not_open_default_admission`](../cairn-core/tests/fleet_admission.rs)
checks the default admission boundary with test helpers enabled. For the full
crate suite, including placement simulations with checkout fixtures, use the
private source tree only: `bun run test:rust -p cairn-fleet`.
