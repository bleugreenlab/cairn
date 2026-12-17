//! Broker-signable object transport and a disposable remote-backed content cache.
//!
//! # Boundaries
//!
//! [`backend::BlobBackend`] is an object transport, not an archive lifecycle or
//! authorization service. This crate depends on the database's content-store
//! interface; the database never depends on this crate. Configuration describes
//! intent independently and does not instantiate a backend.
//!
//! [`signing::S3RequestSigner`] is injected by the caller. Production storage
//! neither loads nor retains raw credentials. The broker's signer
//! (`broker::slot::s3_signer` in cairn-core) validates the exact final request
//! origin and its standing grant on every signing call, including after
//! configuration changes. Path-style and virtual-hosted bucket origins are
//! different audiences, not a wildcard permission.
//!
//! # Integrity and publication
//!
//! Complete canonical blob reads verify SHA-256. A streaming read is verified
//! only after successful EOF: callers must stage bytes until then, and dropping
//! the stream proves nothing. Range reads validate the response range, but cannot
//! establish the integrity of a complete object.
//!
//! The tiered store's local root is a bounded, disposable cache, never an archive
//! to reconnect. Remote durability precedes local admission, and local eviction
//! never deletes remote objects. Nothing here activates S3 for LocalDb or
//! migrates archive bytes: cairn-core's `install_private_archive` puts a tiered
//! store under the private database when `storage.backend` is S3, and its
//! `archival::remote_migration` pass drains the file archive into it.
//!
//! # Backups
//!
//! [`backup`] holds the snapshot formats, retention and transfer pipelines that
//! know nothing about what they back up; cairn-core schedules them and owns
//! the sources.
//!
//! # Backends
//!
//! [`s3::S3Backend`] is the remote transport; [`file::FileBackend`] keeps
//! objects in a local directory under the same key and integrity contract.
//! [`testing`] (test builds and `test-utils`) holds an in-memory backend and a
//! stateful S3 server that storage consumers' tests run against.
pub mod backend;
pub mod backup;
#[cfg(test)]
mod contract;
pub mod file;
pub mod keys;
pub mod s3;
pub mod signing;
#[cfg(any(test, feature = "test-utils"))]
pub mod testing;
pub mod tiered;
