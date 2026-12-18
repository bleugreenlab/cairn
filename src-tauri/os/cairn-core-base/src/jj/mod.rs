pub use cairn_vcs::jj::*;

mod request_branch;
pub use request_branch::*;
mod trailers;
pub use trailers::*;

pub const CHECKOUT_REPAIR_POLICY: cairn_vcs::checkout::CheckoutRepairPolicy =
    cairn_vcs::checkout::CheckoutRepairPolicy {
        regenerable_paths: &["src-tauri/Cargo.lock"],
    };

pub fn environment(bundled_bin: &str, config_dir: &std::path::Path) -> JjEnv {
    JjEnv::resolve(bundled_bin, config_dir).with_checkout_repair_policy(CHECKOUT_REPAIR_POLICY)
}

pub fn environment_with_binary(bin: impl Into<String>, config_dir: &std::path::Path) -> JjEnv {
    JjEnv::with_binary(bin, config_dir).with_checkout_repair_policy(CHECKOUT_REPAIR_POLICY)
}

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

#[cfg(any(test, feature = "test-utils"))]
pub fn repository_reads(repository: &std::path::Path) -> u64 {
    read_counter::reads(repository)
}

#[cfg(any(test, feature = "test-utils"))]
pub use cairn_vcs::jj::testing as tests;
#[cfg(test)]
mod checkout_policy_tests;
