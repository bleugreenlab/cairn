# cairn-inference-host

Operates local model deployments for the engine: it starts and stops them, verifies profiles, generates and re-verifies profiles, runs a model on request, and answers the served model API. `cairn-inference` holds the storage-free model of a deployment, and the engine keeps the inventory, keys, routes and placement.

## Interfaces and callers

- [`InferenceHost`](src/host.rs) implements the engine's [`InferencePort`](../cairn-core/src/inference_port.rs) for boot, job and issue endings, launch admission, artifact confirmation, and the starts and stops placement asks for. The transport installs it.
- [`inference_control`](src/inference_control.rs) moves a deployment through its phases, [`inference_verify`](src/inference_verify.rs) runs verifications, and [`inference_generate`](src/inference_generate.rs) owns profile generations.
- [`inference_overview`](src/inference_overview.rs) and [`inference_run`](src/inference_run.rs) serve the transport's inference commands; `cairn-resources` renders [`inference_view`](src/inference_view.rs) and calls the write operations directly. `cairn-mcp` asks [`scope`](src/inference_generate/scope.rs) what a generation's agent may do.
- [`served_api`](src/served_api/mod.rs) lists, resolves and relays requests for the transport's served model API. Its clients and listener stay in the engine.

The rows these modules write are read through the engine's [`inference_records`](../cairn-core/src/orchestrator/inference_records/mod.rs), which also holds the gate that decides whether a profile may start.

Private design reference: `docs/inference.md`.

## Tests

From the private source repository root:

```sh
bun run test:rust -p cairn-inference-host
```
