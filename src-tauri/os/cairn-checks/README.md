# cairn-checks

Check planning, status, and evidence below the application engine. The crate
selects check inputs, interprets runner results, and stores and looks up
verdict evidence without depending on the orchestrator.

## Caller interfaces

- [`selection::plan_checks`](src/selection.rs) produces `CheckPlan`s.
  [`check_identity`](src/check_identity.rs) describes which inputs a result
  covers; [`check_placement`](src/check_placement.rs) resolves check-specific
  executor selectors.
- [`check_evidence::reconcile_evidence`](src/check_evidence.rs) reconciles
  runner evidence. [`cache`](src/cache.rs) provides `store_check_result` and
  `get_reusable_check_result`.
- [`board::CheckStatusBoard`](src/board.rs) tracks lane progress and
  implements `cairn_fleet::CheckProgress`. [`render`](src/render.rs) words
  placement waits and a `CheckOutcome` for people.
- [`base_attribution`](src/base_attribution.rs) says which failures main
  already had at a branch's base, reading rows through
  [`cadence_rows`](src/cadence_rows.rs). The caller supplies the checks
  contract at that base.
- [`main_cadence`](src/main_cadence.rs) runs the declared checks on the default
  branch and reports what they find. It reaches the application through
  [`ChecksHost`](src/host.rs), always as a trait object, so the cadence compiles
  once, in this crate.
- [`run`](src/run.rs) submits a sealed check, records its observation and
  settles its claim. [`run::runner`](src/run/runner.rs) is the entry point
  every cadence uses.
- [`write_wave`](src/write_wave.rs) plans a write wave, replans it onto a fix,
  and bounds how long a call waits for it.
- [`status`](src/status.rs) turns recorded rows into lane statuses, their
  wording, and whether a node's lanes have settled.
- [`lane_snapshot`](src/lane_snapshot.rs) defines the check lanes a pull-request
  resolution records; `cairn-pr` assembles them.

## Dependency boundaries

`cairn-core` is the principal caller. It resolves requests
into sealed contracts, drives check waves, implements `ChecksHost`, and owns
publication policy. This crate decides check-specific placement
requirements; `cairn-fleet` handles executor admission and placement.

Normal direct workspace dependencies in [`Cargo.toml`](Cargo.toml):
`cairn-cfg-gates`, `cairn-checkenv`, `cairn-codec`, `cairn-common`,
`cairn-config`, `cairn-core-base`, `cairn-db`, `cairn-domain`, `cairn-fleet`,
`cairn-platform`, `cairn-procmem`, `cairn-uri`, and `cairn-vcs`. The private test
`desktop_and_bootstrap_crates_do_not_depend_on_runtime` guards the desktop and
bootstrap dependency graphs.

Start with [`selection.rs`](src/selection.rs) for planning or
[`check_evidence.rs`](src/check_evidence.rs) for result interpretation.
The design reference is `docs/checks.md` in the private repository.

## Tests

From the repository root, run a focused evidence test in the mirror:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-checks --lib compile_blocked_zero_selected_and_uninstrumented_stay_distinct
```

Unit tests live with their modules, including inline tests in
[`check_evidence.rs`](src/check_evidence.rs) and
[`board/tests.rs`](src/board/tests.rs). For the full crate suite, including
tests that read private checkout inputs, use the private source tree only:
`bun run test:rust -p cairn-checks`.
