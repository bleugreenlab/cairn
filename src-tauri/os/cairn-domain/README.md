# cairn-domain

Defines shared domain values, serialization, and pure transformations. It does not persist those values or execute recipes. `cairn-db` owns row mappings, `cairn-config` loads configuration, and `cairn-core` runs the engine.

## Interfaces and callers

Start with [the crate exports](src/lib.rs) for values such as `Project`, `Issue`, `Run`, `Event`, and `Execution`. [RecipeFile::validate](src/recipe_file.rs) checks compiled graph structure; [snapshot types and merge_agent_patch](src/snapshot.rs) represent and transform captured execution inputs. Principal callers include `cairn-db` for row conversions, `cairn-config` for definition types and helpers, and `cairn-core` and `cairn-workflow` for orchestration and workflow values.

Direct workspace dependencies in [Cargo.toml](Cargo.toml): `cairn-common`, `cairn-cell`, `cairn-models-types`, and `cairn-workflow-types`. The domain API re-exports the shared workflow lifecycle values.

Private design reference: docs/cairn-core-shape-map.md.

## Tests

From the repository root: `cargo test --manifest-path src-tauri/Cargo.toml -p cairn-domain`. Recipe validation tests live in [recipe_file.rs](src/recipe_file.rs). [models_and_test_graph_do_not_depend_on_storage_or_runtime](tests/dependencies.rs) checks that the domain library and its tests do not pull in the named storage and runtime packages.

Private source repository only: `bun run test:rust -p cairn-domain`.
