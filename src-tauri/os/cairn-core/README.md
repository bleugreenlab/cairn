# cairn-core

Cairn's application engine assembles agent launches, workflow execution, and
session handling. It owns application policy for tool admission, repository
work, and notifications. The engine has no Tauri dependency: runtime hosts
compose it, and application surfaces attach through ports.

## Caller interfaces

- [`internal::orchestrator`](src/orchestrator/mod.rs) exposes `Orchestrator`
  and `OrchestratorBuilder` through the `internal-api` feature.
  `cairn-transport` constructs the orchestrator for the runner and server.
- [`execution`](src/execution/mod.rs) exposes application operations for job
  creation, delegation, check scheduling, status queries, and teardown.
  [`workflow_host`](src/workflow_host.rs) connects the application to the
  workflow runtime.
- [`SurfacePorts`](src/surface_ports.rs) bundles
  [`ResourcePort`](src/resource_support/port.rs),
  [`CallbackPort`](src/callback/port.rs),
  [`InferencePort`](src/inference_port.rs),
  [`PrPort`](src/merge_requests/port.rs),
  [`PublicationPort`](src/publication_port.rs),
  [`SearchPort`](src/search_port.rs), and
  [`UpstreamPort`](src/upstream/port.rs). Transport installs implementations
  from `cairn-resources` (resource dispatch and rendering), `cairn-mcp`
  (callback and tool hosting), `cairn-inference-host` (local model
  deployments), `cairn-pr` (forge operations),
  `cairn-publications` (publications), `cairn-search` (search), and
  `cairn-upstream` (upstream contributions).
- [`fleet_host.rs`](src/orchestrator/fleet_host.rs) implements fleet's
  `FleetHost` for the orchestrator and supplies its residency host.

## Dependency boundaries

Use `cairn-core-base` for shared data and service operations, `cairn-db` for
storage and migrations, `cairn-checks` for check selection and evidence, and
`cairn-fleet` for executor placement and queue state. `cairn-workflow` owns
durable workflow advancement; `cairn-session` owns the provider session
runtime. Core supplies those engines with application context and policy.

Principal direct callers are `cairn-transport`, `cairn-orch`, `cairn-server`,
`cairn-resources`, `cairn-mcp`, `cairn-backup`, `cairn-inference-host`, `cairn-ingress`, `cairn-pages`, `cairn-pr`,
`cairn-publications`, `cairn-routes`, `cairn-search`, and `cairn-upstream`. In the private tree,
`desktop_and_bootstrap_crates_do_not_depend_on_runtime` in
`src-tauri/tests/desktop_dependencies.rs` guards the desktop and bootstrap
dependency graphs.

The normal direct workspace dependencies in [`Cargo.toml`](Cargo.toml) are
`cairn-analytics`, `cairn-attention`, `cairn-cell`, `cairn-cfg-gates`,
`cairn-channels`, `cairn-checkenv`, `cairn-checks`, `cairn-codec`,
`cairn-common`, `cairn-config`, `cairn-core-base`, `cairn-db`,
`cairn-domain`, `cairn-fleet`, `cairn-impact`, `cairn-inference`,
`cairn-models`, `cairn-object-serve`, `cairn-packs`, `cairn-platform`,
`cairn-procmem`, `cairn-sandbox`, `cairn-secret-store`, `cairn-session`,
`cairn-storage`, `cairn-symbols`, `cairn-tls`, `cairn-tokenize`,
`cairn-uri`, `cairn-vcs`, `cairn-web`, `cairn-workflow`, and
`cairn-workflow-core`. In the private tree, `cairn-exec` is a test-only
dependency.

## Where to start

Start with [`lib.rs`](src/lib.rs) for exports and
[`orchestrator/mod.rs`](src/orchestrator/mod.rs) for runtime assembly.
The design and ownership map lives in `docs/cairn-core-shape-map.md` in the
private repository.

## Tests

The core test suite requires the private source tree: the mirror omits the
`cairn-exec` dev-dependency used by core's test code. From the private
repository root, the wrapper enables the required `test-utils` feature:

```sh
bun run test:rust -p cairn-core
```

Unit tests live under [`src/`](src/); integration tests live under
[`tests/`](tests/). The
[`fleet_admission`](tests/fleet_admission.rs) target checks that enabling
test helpers does not open default fleet admission.
