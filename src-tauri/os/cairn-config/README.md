# cairn-config

Reads, validates, resolves, and updates Cairn's file-backed configuration.
Workspace settings, project configuration, and definition lookup share this
layer without taking a dependency on the application runtime or database.

## Interfaces

- [Settings](src/settings.rs): `SettingsFile`, `load_settings`,
  `save_settings`, and `load_settings_file_with_revision` for workspace
  settings and their versioned reads.
- [Project settings](src/project_settings.rs): `ProjectSettingsFile` and
  `parse_project_settings` define the project file boundary; the modules under
  `src/project_settings/` hold each section. [Project source](src/project_source.rs)
  exposes `ProjectConfigSource` and `Revision`; callers implement
  `TreeReader` or `WorkspaceSnapshotAccess` to supply versioned content.
- [Library](src/library.rs) defines `LibraryRoots`, `LibraryRef`, and
  `LibraryItem`. For a caller-facing lookup, start with
  [agents::resolve_agent](src/agents.rs) or [addons::resolve_addon](src/addons.rs).
- [Skills](src/skills.rs) and [workflows](src/workflows.rs) load, validate and
  write their packages. [MCP tools](src/mcp_tools.rs) stores tool catalogs bound
  to the configuration they were read under.
- [Keybinds](src/keybinds.rs) checks shortcuts against an action table that
  [build.rs](build.rs) generates from the UI action manifest.

## Boundaries

Direct workspace dependencies: `cairn-models-types`, `cairn-domain`,
`cairn-common`, `cairn-uri`, `cairn-platform`, `cairn-packs`,
`cairn-symbols`, and `cairn-sandbox`.

`cairn-packs` owns pack installation and manifests; this crate re-exports it
as `pack` and resolves definitions from the installed layers. Application
state reconciliation and live credential resolution belong to `cairn-core`.
Other direct consumers include `cairn-checks`, `cairn-core-base`,
`cairn-fleet`, `cairn-impact`, `cairn-mcp`, `cairn-resources`, and
`cairn-workflow`.

See `docs/settings.md` and `docs/project-config.md` in the private repository.

## Tests

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-config
```

Unit tests live with the parsers and settings implementations and under
[src/library/tests.rs](src/library/tests.rs). Tests that read this project's
live configuration skip in the mirror. The integration test
`configuration_and_test_graph_do_not_depend_on_storage_or_runtime` in
[tests/dependencies.rs](tests/dependencies.rs) guards the crate boundary.

Private source checkout only: `bun run test:rust -p cairn-config`.
