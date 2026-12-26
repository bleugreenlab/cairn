# cairn-workflow

The durable recipe engine advances execution graphs, projects job state, and
records and reduces effects for actions, conditions, and checkpoints. It owns
the database transactions and ordering; `cairn-workflow-core` makes the pure
lifecycle decisions and `cairn-core` performs host work.

## Interfaces

- [Runtime](src/runtime.rs): construct a `WorkflowRuntime` with a
  `WorkflowHost`. The host routes database access, resolves repository
  coordinates, executes workloads, evaluates decisions, and publishes lifecycle
  changes. `WorkflowRuntime::enqueue_advance` records an advancement request.
- [Advancement](src/advancement/mod.rs) exposes
  `advance_execution_with_actions`, readiness queries, and job recomputation.
  [Effects](src/effects/run.rs) exposes the worker's `execute_effects` entry
  point. [Transitions](src/transitions/mod.rs) applies lifecycle changes to
  stored records.
- [Pull request node ports](src/ports.rs) expose `fire_pr_node_port` and
  `fire_pr_node_port_for_owner` for recording a recipe port firing. These are
  graph operations, distinct from the `WorkflowHost` integration interface.

## Boundaries

Direct workspace dependencies: `cairn-attention`, `cairn-common`, `cairn-uri`,
`cairn-config`, `cairn-db`, `cairn-models-types`, `cairn-domain`,
`cairn-workflow-core`, and `cairn-platform`.

`cairn-core` implements the host and drives advancement. `cairn-pr` uses the
recipe's pull request operations, and `cairn-resources` reads action and
publication records for resource views. Provider processes belong to
`cairn-session`, not to the recipe engine.

The private repository's `docs/recipe-execution.md` covers execution;
`docs/cairn-core-shape-map.md` maps the host boundary.

## Tests

From the repository root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-workflow
```

[Runtime tests](src/runtime_tests.rs) exercise advancement and effects with a
test host. [The dependency test](tests/dependencies.rs),
`workflow_runtime_and_tests_do_not_depend_on_application_hosts`, guards the
runtime and test dependency graph. Gate store tests in
[src/gates/store.rs](src/gates/store.rs) include
`no_production_gate_insert_bypasses_the_helper`.

Private source checkout only: `bun run test:rust -p cairn-workflow`.
