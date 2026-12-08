//! Post-quantum cryptography: the one Rust home for each primitive, so every
//! surface migrated by cairn/8340 shares one implementation. The threat model,
//! inventory, parameters and wire conventions live in
//! `docs/security/post-quantum.md`; the shared vectors in `fixtures/pq/`.

pub mod xwing_hpke;
