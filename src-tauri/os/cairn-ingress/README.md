# cairn-ingress

Receives external events above the engine. It polls the relay, records each delivery as a fact, manages the endpoints that receive them, and runs the GitHub App and Linear integrations.

## Interfaces and callers

- [`sync::spawn`](src/sync.rs) starts the relay loop, the doorbell socket and webhook maintenance. [`linear::spawn`](src/linear/mod.rs) starts the Linear delivery loops. The transport starts both.
- [`consume`](src/consume.rs) checks one delivery, stores it and mints its fact.
- [`endpoints`](src/endpoints.rs) mints, rotates, revokes and refreshes endpoints on the relay. `cairn-resources` and the transport call it directly.
- [`github`](src/github/mod.rs) keeps the App's webhook pointed at the relay, handles its events and reports repository coverage.
- [`linear`](src/linear/mod.rs) connects a project to its Linear app, routes agent sessions to threads and posts replies.

`cairn-core` keeps the relay channel and its keys, endpoint secrets, the GitHub API client and credentials, and the signals the orchestrator holds. `cairn-core-base` owns the endpoint and event rows. Chat transports belong to `cairn-channels` and `cairn-mcp`.

Private design reference: `docs/ingress.md`.

## Tests

From the private source repository root:

```sh
bun run test:rust -p cairn-ingress
```
