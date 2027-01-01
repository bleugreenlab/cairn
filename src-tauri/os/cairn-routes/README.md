# cairn-routes

Runs routes above the engine. It indexes the fact log, dispatches matching routes to their sinks, delivers the wakes a fact owes, and records whether each routing decision was right.

## Interfaces and callers

- [`spawn_fact_log_worker`](src/worker/mod.rs) starts two separate loops: one indexes facts and flushes wakes, and one dispatches routes. The transport starts it.
- [`spawn_attention_minter`](src/lifecycle.rs) and [`feedback::spawn`](src/feedback/mod.rs) turn attention events into facts and sweep routing feedback. `cairn-mcp` starts both with the channels.
- [`dispatcher`](src/dispatcher/mod.rs) walks a route and fires its message, label and issue sinks. `test_definition` runs the same walk without firing them.
- `cairn-resources` and the transport call the explain, reference-check, labelling and post-routing functions directly.

`cairn-core` keeps route definitions, predicates, the trigger index and minting. It also owns the only provenance task-local: sinks fire inside `cairn_core::routes::with_provenance`, so a fact a route causes is marked and never triggers another route.

Private design reference: `docs/routes.md`.

## Tests

From the private source repository root:

```sh
bun run test:rust -p cairn-routes
```
