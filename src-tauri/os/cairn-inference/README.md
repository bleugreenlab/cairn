# cairn-inference

`cairn-inference` describes local model deployments as data. It validates an inventory of models, inference profiles, deployments and machines, calculates what deployments can serve, and turns profiles and observed lifecycle events into launch descriptions and state transitions. The host persists the inventory and executes the resulting work; keeping those responsibilities outside this crate lets another application host the same logic.

## Interfaces and boundaries

- `Inventory`, `Model`, `InferenceProfile`, `Deployment` and `MachineRecord` are the main record types. `served_models` and `resolve_capabilities` derive the serving view from inventory and runtime observations.
- `control::request` and `control::observe` take lifecycle inputs and produce `Phase` transitions. `render::render` produces a `Rendered` deployment description rather than starting processes.
- The only Cairn runtime dependency is `cairn-models-types`, which supplies shared model vocabulary. `cairn-core` hosts orchestration, `cairn-fleet` consumes the deployment and machine records, and `cairn-resources` exposes inference resources. The [facet boundary test](tests/facet_boundary.rs) checks the workspace dependency graph through the same helper as `cairn-models`.

## Where to start

Read [the exports](src/lib.rs), [inventory validation](src/inventory.rs), and [profile records](src/profile.rs) before changing records. For lifecycle changes, start with [control](src/control.rs) and [rendering](src/render.rs). The “cairn-inference facet” section of `docs/backends.md` in the private repository owns the design.

## Testing

From the public mirror repository root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-inference
```

Private-source-only wrapper: `bun run test:rust -p cairn-inference`.

Unit tests live beside the implementation; tracked [fixtures](tests/fixtures) supply profile import, model metadata and render snapshot inputs. Run the shell-backed render tests on Unix with Bash and standard command-line utilities (including `sha256sum`) available; one launch test is Linux-only. The `facet_boundary` integration target uses Cargo metadata to check the dependency boundary.
