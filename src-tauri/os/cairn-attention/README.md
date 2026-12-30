# cairn-attention

Owns durable attention for agents: pushes, subscriptions, recipient matching,
mute policy, catch-up digests, scheduled, conditional and rebuild wakes,
measures, metrics, and stored provider holds. Delivery
policy works over stored state; the application host provides the live
recipient and delivery capabilities.

## Interfaces

- [Runtime](src/runtime.rs) defines `AttentionRuntime`, `RecipientHost`, and
  `AttentionHost`. The host establishes or checks recipient sessions, routes
  databases, supplies application content, and handles live delivery through
  `DeliveryRequest` and `DeliveryOutcome`.
- [Measurement host](src/wakes/measurement_host.rs) defines `ReadingHost`,
  `MeasurementHost`, and `MeasurementRuntime` for measures, metrics, and rebuild
  wakes.
- [Events](src/events.rs) defines `AttentionFact` and `AttentionEvent`.
  [Delivery](src/delivery.rs) exposes `push_to_audience` and
  `push_to_issue_watchers`; [direct](src/direct.rs) provides
  `insert_direct_message_conn` for callers already in a transaction.
- Start in [wakes](src/wakes/mod.rs) for subscription storage, recipient
  resolution, matching, routing, and condition and schedule evaluation.

## Boundaries

Direct workspace dependencies: `cairn-common`, `cairn-uri`, `cairn-db`,
`cairn-domain`, `cairn-models-types`, and `cairn-platform`.

`cairn-core` implements the runtime host and manages agent launches.
`cairn-core-base`, `cairn-fleet`, `cairn-mcp`, `cairn-resources`,
`cairn-session`, and `cairn-workflow` are also direct consumers. Attention
decides what to queue and route; workflow state changes belong to
`cairn-workflow`, and provider process handling belongs to `cairn-session`.

See `docs/wakes.md` in the private repository.

## Tests

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-attention
```

[Delivery tests](src/delivery_tests.rs) and [runtime tests](src/runtime_tests.rs)
exercise host-backed behavior. [The dependency test](tests/dependencies.rs),
`attention_runtime_and_tests_do_not_depend_on_application_hosts`, guards
the dependency graph.

Private source checkout only: `bun run test:rust -p cairn-attention`.
