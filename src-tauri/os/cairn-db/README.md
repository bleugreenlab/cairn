# cairn-db

Owns persisted records and their conversion to domain values, the embedded Turso database, and the Tantivy search index. Domain values live in `cairn-domain`; object encoding lives in `cairn-codec`. The database supplies storage primitives, not orchestration or resource rendering policy.

## Interfaces and callers

- [Storage exports](src/storage/mod.rs) provide `LocalDb`, row and connection helpers, migrations, search indexing, and event reconstruction. Start with [connection management](src/storage/local_db.rs), [search indexing](src/storage/search_index.rs), or [stored records](src/db_records/mod.rs).
- [ContentStore](src/storage/content_store.rs) is the object storage interface. `LocalDb::set_archived_file_renderer` takes the rendering implementation from its caller; for example, the [MCP read handler](../cairn-mcp/src/handlers/read/mod.rs) provides an archived file renderer without putting resource rendering inside the database.
- `cairn-core-base` exposes the storage facade used by the engine; `cairn-storage` layers storage services over the database. `cairn-session` persists run events, `cairn-analytics` queries stored facts, and `cairn-resources` uses storage to serve resource reads and writes.

Direct workspace dependencies in [Cargo.toml](Cargo.toml): `cairn-common`, `cairn-domain`, `cairn-uri`, `cairn-platform`, and `cairn-codec` (also a dev dependency with fixtures enabled). Callers use [this crate's Turso re-export](src/lib.rs) to share the engine pin.

Private design reference: docs/database.md.

## Tests

From the repository root: `cargo test --manifest-path src-tauri/Cargo.toml -p cairn-db`. Tests live with the storage modules; see [history reconstruction tests](src/storage/events/history_tests.rs) and [history pack tests](src/storage/history_pack/tests.rs). The `test-utils` feature exposes `migrated_test_db` and storage fixtures to other crates.

Private source repository only: `bun run test:rust -p cairn-db`.
