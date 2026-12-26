# cairn-packs

Owns pack manifests, item ownership, installed snapshots, and filesystem
installation. The same pack operations are available to configuration readers
and application hosts without depending on either.

## Interfaces and boundaries

- [Manifest](src/manifest.rs): `PackManifest`, `PackItemKind`, and `load`
  expose the pack format. [Crate root](src/lib.rs) exports pack discovery.
- [Install](src/install.rs): `sync_one_pack`, `sync_resolved_pack`, and
  `uninstall_pack` apply changes using `cairn-platform` filesystem and Git
  interfaces. [Lock](src/lock.rs) records ownership and installed state.
- [Library](src/library/mod.rs) handles catalog sources and staged content.
  Its [derivation](src/library/derive.rs) accepts a `GitFetch` implementation;
  [verification](src/library/verify.rs) exposes `verify_index` and
  `verify_staged`.

Direct workspace dependencies: `cairn-common` and `cairn-platform`.
`cairn-config` builds definition lookup on top of installed layers.
`cairn-core`, `cairn-fleet`, `cairn-mcp`, and `cairn-resources` also
consume pack operations or types. Runtime use of installed definitions is a
caller responsibility.

See `docs/resource-packs.md` in the private repository.

## Tests

From the repository root, run the self-contained discovery test:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-packs shipped_packs_are_discovered_sorted_and_bad_ones_skipped
```

Unit tests sit beside the implementations, including discovery in
[src/lib.rs](src/lib.rs), installation in [src/install.rs](src/install.rs),
and provider declarations in [src/provider/tests.rs](src/provider/tests.rs).
The full suite reads bundled pack fixtures that are outside the mirror.

Private source checkout only: `bun run test:rust -p cairn-packs`.
