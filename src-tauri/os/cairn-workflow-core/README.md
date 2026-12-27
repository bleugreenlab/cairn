# cairn-workflow-core

Pure workflow decisions over facts supplied by the caller. The only direct
workspace dependency is `cairn-workflow-types`; the functions return decisions without
reading or writing storage. `cairn-workflow` applies them during durable
advancement and transitions, and `cairn-core` also calls them from host
lifecycle paths. Database transactions and effect sequencing belong to
`cairn-workflow`; execution of host work belongs to `cairn-core`.

## Decision interfaces

- [job](src/job.rs): `JobFacts`, `derive_job_status`, `valid_job_transition`,
  and `job_ready` for job status, transitions, and eligibility.
- [readiness](src/readiness.rs): `node_requirements` and `classify_dependency`
  for graph requirements and dependency outcomes.
- [execution](src/execution.rs): `ExecutionFacts` and
  `derive_execution_status` for execution projection.
- [run](src/run.rs): `run_settlement` for run transitions.
- [turn](src/turn.rs): `start`, `outcome`, `interrupt`, and `create` for
  turn lifecycle guards.

The private repository's `docs/state-machines.md` describes these lifecycles.

## Tests

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-workflow-core
```

Unit tests sit alongside the decisions in `job`, `execution`, `run`, and
`turn`. Private source checkout only: `bun run test:rust -p cairn-workflow-core`.
