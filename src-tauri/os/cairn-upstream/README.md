# cairn-upstream

Owns a forked project's contributions to its upstream repository: stewarding an open pull request, cutting fork landings into a new one, stacking cuts, and the upstream ledger. It also owns the `upstream_contribution` operator request. The engine owns the port, the contract types, and the reads and writes its own transactions run.

## Interfaces and callers

- [UpstreamHost](src/lib.rs) implements [cairn-core's UpstreamPort](../cairn-core/src/upstream/port.rs) for issue filing, the PR step, operator requests and contribution checks. Transport installs the host and starts the poll.
- [filing.rs](src/filing.rs), [cut.rs](src/cut.rs), [ledger.rs](src/ledger.rs) and [requests/supply.rs](src/requests/supply.rs) are also called directly by `cairn-resources` and `cairn-transport`.
- [requests](src/requests/mod.rs) registers the request consumer; each act has its own module. [poll.rs](src/poll.rs) drives observation, settlement and the ledger scan.
- [gh.rs](src/gh.rs) builds every `gh` command that addresses the upstream repository.

Private design reference: docs/github-integration.md.

## Tests

`cargo test --manifest-path src-tauri/Cargo.toml -p cairn-upstream --features test-utils`. In the private source repository: `bun run test:rust -p cairn-upstream`.
