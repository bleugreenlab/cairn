# Cairn

The Rust crates of [Cairn](https://cairn.computer), an agent orchestration
engine, published from Cairn's private source repository.

This repository is a path-preserving subset of that one. It holds every crate
under `src-tauri/os/`, and, at their original paths, exactly the files outside
`os/` those crates compile in: database migrations, output schemas, bundled
pack definitions, two frontend action manifests, and test fixtures. Because
the paths are the source repository's own, every crate builds here unchanged.
The workspace root at `src-tauri/Cargo.toml` and its `Cargo.lock` are generated
for this repository: every crate under `src-tauri/os/` is a member, pinned to
the dependency versions Cairn ships.

## Crates

**Engine**

| Crate | Purpose |
|---|---|
| [`cairn-core`](src-tauri/os/cairn-core/README.md) | Orchestration engine: recipe-based DAG execution, agent backend processes, configuration resolution, memory capture, and the business logic, with no Tauri dependency |
| `cairn-buckets` | Thread buckets below the engine: write leases, uploads and downloads, transfer tickets, batch projections, provenance history, and garbage collection |
| `cairn-embeddings` | Embedding provider admission, vector spaces and storage, corpus sweeps, semantic retrieval, position and vibe computation |
| `cairn-judgment` | Automatic judgments below the engine: token forecasts at filing and check-in risk scoring, with their answerers, calibration and backfill |
| `cairn-tenets` | Tenet proposals, verdicts, revisions, the tenet tree, and tenet evidence |
| [`cairn-core-base`](src-tauri/os/cairn-core-base/README.md) | Application data and infrastructure below the engine: storage, repository operations, terminal services, and browser persistence |
| [`cairn-checks`](src-tauri/os/cairn-checks/README.md) | Check substrate below the engine: placement policy, status boards, input selection, result parsing and failure evidence, verdict storage and reuse, lint baselines, platform coverage, lane bookkeeping, sealed check execution and recording, lane status and settlement, and the main cadence |
| [`cairn-fleet`](src-tauri/os/cairn-fleet/README.md) | Executor connections and admission, executor and model placement, execution queue and journal, durable check recovery, and project service infrastructure below the engine |
| [`cairn-resources`](src-tauri/os/cairn-resources/README.md) | The `cairn://` resource surface: read and write dispatch and every resource renderer, above `cairn-core`, which calls it through its `ResourcePort` |
| [`cairn-pages`](src-tauri/os/cairn-pages/README.md) | Thread pages and the database browser above the engine: page storage, gated reads and row writes, badges, and headless rendering |
| [`cairn-search`](src-tauri/os/cairn-search/README.md) | Search query execution, indexing sources, stored results and attribution above the engine; implements its search port |
| [`cairn-upstream`](src-tauri/os/cairn-upstream/README.md) | Upstream contributions of a forked project above the engine: stewardship rounds, cuts, stacks, the upstream ledger and their operator requests; implements its upstream port |
| [`cairn-workflow`](src-tauri/os/cairn-workflow/README.md) | Durable recipe advancement, effect processing, and workflow persistence |
| [`cairn-session`](src-tauri/os/cairn-session/README.md) | Agent session runtime and provider process protocols |
| [`cairn-attention`](src-tauri/os/cairn-attention/README.md) | Durable agent attention, wake subscriptions, and delivery policy |
| [`cairn-db`](src-tauri/os/cairn-db/README.md) | Database records, domain conversions, and Turso + Tantivy storage |
| [`cairn-domain`](src-tauri/os/cairn-domain/README.md) | Domain values, serialization, and pure transformations |
| [`cairn-workflow-core`](src-tauri/os/cairn-workflow-core/README.md) | Pure workflow lifecycle decisions |
| [`cairn-workflow-types`](src-tauri/os/cairn-workflow-types/README.md) | Shared workflow lifecycle values |
| `cairn-voice-service` | Voice component installation, speech engine supervision, and transcription and dictation sessions |
| [`cairn-config`](src-tauri/os/cairn-config/README.md) | Configuration files, defaults, validation, and preset resolution |
| [`cairn-packs`](src-tauri/os/cairn-packs/README.md) | Pack schemas, ownership, and filesystem installation |
| [`cairn-channels`](src-tauri/os/cairn-channels/README.md) | Channel message contracts and the Telegram transport adapter |
| [`cairn-analytics`](src-tauri/os/cairn-analytics/README.md) | Agent-economics SQL aggregates, pricing, and tool extraction |
| [`cairn-mcp`](src-tauri/os/cairn-mcp/README.md) | The callback host: serves the engine's callback port and provides the archived-file renderer |
| [`cairn-js-cell`](src-tauri/os/cairn-js-cell/README.md) | The sandboxed JavaScript cell behind `read({js})` and `run({js})`, with the budget and view rules of `cairn.ask` |
| [`cairn-export-project`](src-tauri/os/cairn-export-project/README.md) | Standalone offline project history exporter |
| [`cairn-mcp-server`](src-tauri/os/cairn-mcp-server/README.md) | The tool schema and MCP protocol server over stdio and streamable HTTP |
| [`cairn-pr`](src-tauri/os/cairn-pr/README.md) | The pull-request host: serves the engine's PR port and starts forge reconciliation |
| [`cairn-inference-host`](src-tauri/os/cairn-inference-host/README.md) | Local model deployments in operation, above the engine: starts and stops, verification, profile generation, runs, and the served model API; implements its inference port |
| [`cairn-backup`](src-tauri/os/cairn-backup/README.md) | Backups, workspace teardown and export, and installation moves above the engine |
| [`cairn-ingress`](src-tauri/os/cairn-ingress/README.md) | The external event runtime above the engine: the relay loop, event endpoints, GitHub App events, and project Linear apps |
| [`cairn-publications`](src-tauri/os/cairn-publications/README.md) | The publication actor for desktop releases, executor builds and tool pins, above the engine; implements its publication port |
| [`cairn-routes`](src-tauri/os/cairn-routes/README.md) | The route runtime above the engine: indexes the fact log, runs routes, delivers wakes, and records routing feedback |
| [`cairn-cmd`](src-tauri/os/cairn-cmd/README.md) | The `cairn` command-line helper agents and scripts use |
| [`cairn-common`](src-tauri/os/cairn-common/README.md) | Shared contracts and host utilities for resources, authentication, callback and executor protocols, and processes |
| [`cairn-box-setup`](src-tauri/os/cairn-box-setup/README.md) | Installer-linkable TLS pairing, signed image staging and box approval verification |
| [`cairn-box-setup-app`](src-tauri/os/cairn-box-setup-app/README.md) | The desktop's side of setting up a cairnos box: discovery, setup sticks and images, and the relay to the box |
| `cairn-box-setup-host` | The orchestrator's side of pairing a cairnos box: setup record, one-use stick tokens, approval and ticket order. No shipped binary links it |
| [`cairn-uri`](src-tauri/os/cairn-uri/README.md) | Grammar, parser, and typed representation of `cairn://` resource addresses |
| [`cairn-uri-wasm`](src-tauri/os/cairn-uri-wasm/README.md) | WebAssembly bindings for the shared URI grammar and resource address projections |

**The models facet**, hostable outside Cairn

| Crate | Purpose |
|---|---|
| [`cairn-models`](src-tauri/os/cairn-models/README.md) | HTTP protocols, provider vocabulary, accounts and routing, and usage as data |
| [`cairn-llm-wire`](src-tauri/os/cairn-llm-wire/README.md) | Model wires: HTTP protocol families with generation assembly and replay, and the Claude and Codex CLI streams |
| [`cairn-image-wire`](src-tauri/os/cairn-image-wire/README.md) | Image wires: OpenRouter's Image API and the OpenAI Images API, with image sniffing |
| [`cairn-speech-wire`](src-tauri/os/cairn-speech-wire/README.md) | Speech wires: ElevenLabs' stream-input WebSocket and OpenAI-compatible `audio/speech` |
| [`cairn-models-types`](src-tauri/os/cairn-models-types/README.md) | Facet vocabulary: provider ids, the provider catalog, usage windows and snapshots, pooled capacity |
| [`cairn-credentials`](src-tauri/os/cairn-credentials/README.md) | Provider accounts, credential storage, leases, and selection |
| [`cairn-inference`](src-tauri/os/cairn-inference/README.md) | Local model deployment inventory, serving capabilities, launch descriptions, and lifecycle transitions |

Subscription mechanics (CLI sign-in, account-home placement, token refresh) are
not published; `cairn-models` defines the `Subscriptions` seam a host implements.

**Utilities**

| Crate | Purpose |
|---|---|
| [`cairn-codec`](src-tauri/os/cairn-codec/README.md) | Tagged event-payload compression, and the in-process git object, packfile, and diff substrate |
| [`cairn-symbols`](src-tauri/os/cairn-symbols/README.md) | Structural code intelligence over ast-grep |
| [`cairn-impact`](src-tauri/os/cairn-impact/README.md) | A repository's change-impact graph: co-change history and imports, ranked for a set of changed files, with a branch's changes applied in memory |
| [`ast-grep-outline`](src-tauri/os/ast-grep-outline/README.md) | Code outline model for ast-grep (a vendored subset) |
| [`cairn-tokenize`](src-tauri/os/cairn-tokenize/README.md) | Offline Claude token-count estimator derived from ctok |
| [`cairn-vcs`](src-tauri/os/cairn-vcs/README.md) | Repository operations and publication transactions; its public boundary uses paths and hexadecimal object ids, so no jj-lib or gix type reaches `cairn-core`, and it never imports core or its database |
| [`cairn-cell`](src-tauri/os/cairn-cell/README.md) | Shared build-cell policy and filesystem primitives |
| [`cairn-sandbox`](src-tauri/os/cairn-sandbox/README.md) | OS-level filesystem sandbox applied where commands are spawned |
| [`cairn-platform`](src-tauri/os/cairn-platform/README.md) | Filesystem and process support shared by Cairn hosts |
| [`cairn-tls`](src-tauri/os/cairn-tls/README.md) | The process's one TLS client trust configuration: the platform root store, loaded once, and the HTTP and WebSocket client configs built on it |
| [`cairn-gui-client`](src-tauri/os/cairn-gui-client/README.md) | Holder-authenticated client of a runner's remote GUI listener: pinned TLS with exporter binding, signed requests, device state and key rotation, and the content-hashed GUI bundle cache |
| [`cairn-checkenv`](src-tauri/os/cairn-checkenv/README.md) | Check execution provenance and source-sensitive implementation identity |
| [`cairn-cfg-gates`](src-tauri/os/cairn-cfg-gates/README.md) | Rust source gated to one operating system, found from a crate's module tree |
| [`cairn-build-id`](src-tauri/os/cairn-build-id/README.md) | Build-time workspace and check-verdict implementation identities |
| [`cairn-object-serve`](src-tauri/os/cairn-object-serve/README.md) | Authorized Git object fetches with bounded pack streams, coalescing, and caching |
| [`cairn-procmem`](src-tauri/os/cairn-procmem/README.md) | Kernel process identity and shared process-tree sampling |
| [`cairn-secret-store`](src-tauri/os/cairn-secret-store/README.md) | Sealed credential persistence and platform custody of the store's data key |
| [`cairn-storage`](src-tauri/os/cairn-storage/README.md) | Object storage, disposable local content caching, and reusable backup primitives |
| [`cairn-image-shape`](src-tauri/os/cairn-image-shape/README.md) | Fits an image into a client's delivery limits: region crops, palette and JPEG re-encoding, overviews and full-detail tiles |
| [`cairn-toks`](src-tauri/os/cairn-toks/README.md) | Exact token counts, encodings, and token-budget cuts through the toks library |
| [`cairn-web`](src-tauri/os/cairn-web/README.md) | Shared page-to-Markdown pipeline for HTTP reads and already-fetched bodies, including rendered HTML |
| [`cairn-workspace-hack`](src-tauri/os/cairn-workspace-hack/README.md) | Dependency feature unification so scoped Rust tests can reuse full-workspace build artifacts |

## Using these crates

Depend on a crate by git, pinned to a commit or a release tag:

```toml
[dependencies]
cairn-models = { git = "https://github.com/bleugreenlab/cairn", rev = "<commit>" }
```

Cargo finds the crate by name anywhere in the repository. Copying
`src-tauri/Cargo.lock` into your own workspace pins the versions Cairn builds
against; Cargo prunes the copy to what you use.

To build everything here:

```bash
cargo check --manifest-path src-tauri/Cargo.toml --workspace
```

Every library and binary builds. The `cairn-core` and `cairn-resources` test
suites require the private executor runtime. Some `cairn-core` unit tests also
read private repository configuration.

## Documentation

- [URI System](src-tauri/os/docs/uri-system.md): `cairn://` resource addressing
  and parser internals.
- [`src-tauri/os/docs/archive/`](src-tauri/os/docs/archive) holds superseded
  design documents, kept for history and labeled as retired.

Cairn's engineering documentation lives in the private repository and is not
published here.

## How this repository is updated

It is mirrored from the private repository's `main` branch on every change to
the published crates or the files they compile in, so it trails `main` by one
sync. Each commit's `Source-Commit:` trailer names the private commit it was
assembled from. Release tags (`v*`) mark the sources of each desktop release.

## License

The crates are licensed under the Business Source License 1.1. The Licensor is
Bleugreen Lab LLC.

The Additional Use Grant lets you use the code for any purpose, including in
production, except to provide an Agent Orchestration Service: a product,
service, or platform that uses the code to offer agent orchestration to third
parties other than your own employees and contractors. On the Change Date,
**2029-03-22**, or on the fourth anniversary of a version's first public
distribution if that comes first, the code becomes available under the Apache
License, Version 2.0.

The legal text is each crate's `LICENSE` file, and [LICENSE](LICENSE) for the
repository as a whole. Two exceptions are MIT-licensed: `ast-grep-outline`, and
the portion of `cairn-tokenize` derived from ctok (`LICENSE-ctok`). `cairn-toks`
links the prebuilt toks library, which is Apache-2.0; its `LICENSE` and `NOTICE`
ship beside the crate as `LICENSE-toks` and `NOTICE-toks`.
