# cairn-codec

`cairn-codec` supplies tagged event-payload compression and the Git object,
pack, and diff operations used by session archives and other repository
readers. It keeps zstd and the focused gix object and pack dependencies
behind one library shared by storage and repository consumers.

## Interfaces

- [`codec`](src/codec.rs) compresses payload bytes and decodes them by codec
  tag. `decompress_bounded` limits the decoded output.
- [`objects`](src/objects.rs) exposes `ObjectStore` for reading objects from
  a repository or an in-memory pack. [`diff`](src/diff.rs) renders commit
  and range patches against that store.
- [`packfile`](src/packfile.rs) builds archive packs;
  [`transfer`](src/transfer.rs) handles pack transfer and installation.
  [`scratch_tree`](src/scratch_tree.rs) provides `ScratchRepo` for building
  temporary Git trees.

## Boundaries

The workspace dependency is `cairn-common`. `cairn-db` uses the payload
codec but owns the event schema. `cairn-core` uses the library for archival
and `cairn-impact` uses the object reader for graph inputs. Repository
bookmark and publication transactions belong to `cairn-vcs`.

For the archival design, see `docs/sessions.md` in the private repository.

## Testing

From the public mirror root, with Git on PATH:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-codec
```

Unit tests live alongside the modules. The
[`process_temp_unwritable`](tests/process_temp_unwritable.rs) integration
test is Unix-only. The `test-utils` feature exposes fixture helpers to
other crates; it is not needed to run this crate's tests.

Private source repository only: `bun run test:rust suite -p cairn-codec`.
