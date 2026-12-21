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
