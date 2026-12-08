//! Post-quantum cryptography: the one Rust home for each primitive, so every
//! surface migrated by cairn/8340 shares one implementation. The threat model,
//! inventory, parameters and wire conventions live in
//! `docs/security/post-quantum.md`; the shared vectors in `fixtures/pq/`.
//!
//! The signature half (`sig`, `keyset`, `release_keys`) sits behind the
//! `pq-sig` feature because it links aws-lc-rs, which only the desktop, the
//! orchestrator and the release signer need. It also compiles under
//! `cfg(test)`, so `cargo test -p cairn-common` runs its tests without the
//! feature.

#[cfg(any(test, feature = "pq-sig"))]
pub mod keyset;
#[cfg(any(test, feature = "pq-sig"))]
pub mod release_keys;
#[cfg(any(test, feature = "pq-sig"))]
pub mod sig;
pub mod xwing_hpke;
