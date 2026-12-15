//! The source-sensitive check identities of this build.
//!
//! `build.rs` computes two (`cairn_checkenv::source_identity`), each equal on
//! every machine and checkout path for equal sources:
//!
//! - [`IMPLEMENTATION_ID`] hashes every Rust source, `Cargo.toml` and
//!   `Cargo.lock` under `src-tauri`. It names the build: the runner build id
//!   recorded on every verdict, rollout and build skew carry it
//!   (`cairn_checkenv::implementation_identity`).
//! - [`CHECK_SEMANTICS_ID`] hashes only the sources that decide what a check
//!   verdict means. Verdict reuse keys carry it
//!   (`cairn_checkenv::check_semantics_identity`), so a rebuild that leaves
//!   those sources alone keeps stored verdicts reusable.
//!
//! The hash reruns on any edit, so it lives in this leaf crate that only
//! bin-only packages depend on, never as a dev-dependency: Cargo dependencies
//! belong to a package, so a package with a library, or a dev-dependency (which
//! every test target takes), would recompile those targets on every edit. Each
//! binary hands the values to `cairn-checkenv` with [`install`] first in `main`;
//! the libraries that read them never compile against them, and an edit outside
//! them leaves them fresh.

/// This build's implementation identity, `source-v1:` and a 64-bit FNV-1a hash.
pub const IMPLEMENTATION_ID: &str = env!("CAIRN_CHECK_IMPLEMENTATION_ID");

/// This build's check-semantics identity, `semantics-v1:` and a 64-bit FNV-1a
/// hash.
pub const CHECK_SEMANTICS_ID: &str = env!("CAIRN_CHECK_SEMANTICS_ID");

/// Install [`IMPLEMENTATION_ID`] and [`CHECK_SEMANTICS_ID`] as this process's
/// identities. Every binary that links `cairn-checkenv` calls it first in
/// `main` (`tests/installers.rs` holds them to it).
pub fn install() {
    cairn_checkenv::set_implementation_identity(IMPLEMENTATION_ID);
    cairn_checkenv::set_check_semantics_identity(CHECK_SEMANTICS_ID);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn install_hands_checkenv_the_build_scripts_identities() {
        install();
        assert_eq!(cairn_checkenv::implementation_identity(), IMPLEMENTATION_ID);
        assert_eq!(
            cairn_checkenv::check_semantics_identity(),
            CHECK_SEMANTICS_ID
        );
        assert!(
            IMPLEMENTATION_ID.starts_with("source-v1:"),
            "{IMPLEMENTATION_ID}"
        );
        assert!(
            CHECK_SEMANTICS_ID.starts_with("semantics-v1:"),
            "{CHECK_SEMANTICS_ID}"
        );
        // Installing the same values again is harmless.
        install();
    }
}
