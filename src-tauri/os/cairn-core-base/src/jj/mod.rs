//! Repository operations with Cairn's checkout repair policy.
pub use cairn_vcs::jj::*;

mod request_branch;
pub use request_branch::*;
mod trailers;
pub use trailers::*;

// The main checkout can carry persistent tracked lockfile churn while the Dev
// terminal or `bun dev:instance` runs from the project checkout. It is generated
// by Cargo's two-workspace lockfile behavior and is safe to discard when a merge
// advances the default branch. Keep this list deliberately tiny: every other
// tracked change should stop or skip checkout mutation before reconcile can
// hard-reset it.
pub const CHECKOUT_REPAIR_POLICY: cairn_vcs::checkout::CheckoutRepairPolicy =
    cairn_vcs::checkout::CheckoutRepairPolicy {
        regenerable_paths: &["src-tauri/Cargo.lock"],
    };

/// Resolve a driver with the application's checkout repair policy.
pub fn environment(bundled_bin: &str, config_dir: &std::path::Path) -> JjEnv {
    JjEnv::resolve(bundled_bin, config_dir).with_checkout_repair_policy(CHECKOUT_REPAIR_POLICY)
}

/// Use a previously snapshotted executable with the same repair policy.
pub fn environment_with_binary(bin: impl Into<String>, config_dir: &std::path::Path) -> JjEnv {
    JjEnv::with_binary(bin, config_dir).with_checkout_repair_policy(CHECKOUT_REPAIR_POLICY)
}

// The repository reads a check projection derives its keys from. They shadow
// the glob above so a test can count them per repository and prove that a
// derivation was not repeated; outside tests they are the plain reads.

pub fn tree_entries(
    jj: &JjEnv,
    ws: &std::path::Path,
    treeish: &str,
) -> Result<Vec<(String, String)>, String> {
    #[cfg(any(test, feature = "test-utils"))]
    read_counter::bump(ws);
    cairn_vcs::jj::tree_entries(jj, ws, treeish)
}

pub fn logical_tree_hash(
    jj: &JjEnv,
    repository: &std::path::Path,
    commit: &str,
) -> Result<String, String> {
    #[cfg(any(test, feature = "test-utils"))]
    read_counter::bump(repository);
    cairn_vcs::jj::logical_tree_hash(jj, repository, commit)
}

pub fn logical_changed_files(
    jj: &JjEnv,
    repository: &std::path::Path,
    base: &str,
    head: &str,
) -> Result<Vec<GraphFileChange>, String> {
    #[cfg(any(test, feature = "test-utils"))]
    read_counter::bump(repository);
    cairn_vcs::jj::logical_changed_files(jj, repository, base, head)
}

pub fn read_blobs(
    jj: &JjEnv,
    ws: &std::path::Path,
    ids: &[&str],
) -> Result<std::collections::HashMap<String, Vec<u8>>, String> {
    #[cfg(any(test, feature = "test-utils"))]
    read_counter::bump(ws);
    cairn_vcs::jj::read_blobs(jj, ws, ids)
}

/// How many counted reads each repository has served, keyed by path so tests
/// running in parallel over their own stores never see each other's reads.
#[cfg(any(test, feature = "test-utils"))]
mod read_counter {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{LazyLock, Mutex};

    static READS: LazyLock<Mutex<HashMap<PathBuf, u64>>> = LazyLock::new(Default::default);

    pub(super) fn bump(repository: &Path) {
        *READS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(repository.to_path_buf())
            .or_default() += 1;
    }

    pub(super) fn reads(repository: &Path) -> u64 {
        READS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(repository)
            .copied()
            .unwrap_or_default()
    }
}

/// Tree listings, tree hashes, changed-file diffs and blob reads served for
/// `repository` since the process started.
#[cfg(any(test, feature = "test-utils"))]
pub fn repository_reads(repository: &std::path::Path) -> u64 {
    read_counter::reads(repository)
}

#[cfg(any(test, feature = "test-utils"))]
pub use cairn_vcs::jj::testing as tests;
#[cfg(test)]
mod checkout_policy_tests;
