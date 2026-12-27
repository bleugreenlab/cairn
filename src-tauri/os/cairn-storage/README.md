# cairn-storage

Provides object storage, disposable local content caching, and reusable backup primitives. Keeping these in one crate lets application code choose what to archive and when while sharing the same backend contract, transport, and cache.

## Interfaces and ownership

- [`src/backend.rs`](src/backend.rs) defines `BlobBackend` for operations such as reading, writing, and listing objects. The implementations include `file::FileBackend`, `local_cas::LocalCasBackend`, and `s3::S3Backend`.
- [`src/signing.rs`](src/signing.rs) defines `S3RequestSigner`, the caller-supplied signing interface.
- [`src/tiered.rs`](src/tiered.rs) defines `TieredContentStore`, which treats the remote backend as authoritative and the local content cache as disposable.
- [`src/backup/mod.rs`](src/backup/mod.rs) leads to the backup manifests, pipeline, tree, and retention primitives.

The direct workspace dependencies are `cairn-db` for content-store interfaces and `cairn-tls` for TLS. `cairn-core-base` composes storage into its archival services, and `cairn-core` uses it from application flows. Application backup scheduling and credential policy stay with callers.

In the private repository, the content storage design is in `docs/retention.md` and the backup design is in `docs/database.md`.

## Testing

From the public mirror root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-storage
```

From the private repository root, the private-source-only wrapper is:

```sh
bun run test:rust -p cairn-storage
```

[`src/contract.rs`](src/contract.rs) exercises the backend contract against memory, file, local content-addressed storage, and a loopback S3 fixture. S3 and backup tests live alongside their implementations. The `test-utils` feature exposes `testing::MemoryBackend` and `testing::MockS3` to downstream tests.
