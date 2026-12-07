//! The one rule for reading a path that names no file as the file it most
//! plausibly means. Compilers, linters and test runners print paths relative
//! to their own workspace (`os/cairn-core/src/lib.rs` under `src-tauri/`), so
//! the path an agent has in hand is often a tracked path with its leading
//! directories missing. A read that misses resolves through this rule when
//! exactly one tracked path qualifies; the file read and the store's blame
//! both use it, so the two can never disagree about what a path means.

/// Whether `candidate` is `entered` with leading directories added: it ends
/// in `entered` on a path-component boundary. A path equal to `entered` is not
/// a suffix match (it would have been found), and a path that climbs (`..`)
/// names no suffix.
pub fn ends_in_path(candidate: &str, entered: &str) -> bool {
    !entered.is_empty()
        && !entered.contains("..")
        && candidate
            .strip_suffix(entered)
            .is_some_and(|head| head.ends_with('/'))
}

#[cfg(test)]
mod tests {
    use super::ends_in_path;

    #[test]
    fn a_suffix_matches_only_on_a_component_boundary() {
        assert!(ends_in_path("src-tauri/os/a/b.rs", "os/a/b.rs"));
        assert!(ends_in_path("x/b.rs", "b.rs"));
        assert!(!ends_in_path("x/ab.rs", "b.rs"), "mid-name is no boundary");
        assert!(
            !ends_in_path("b.rs", "b.rs"),
            "the path itself is no suffix"
        );
        assert!(!ends_in_path("a/../b.rs", "../b.rs"), "a climbing path");
        assert!(!ends_in_path("a/b.rs", ""));
    }
}
