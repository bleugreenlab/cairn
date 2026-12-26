use cairn_core::execution::artifact_reads::*;

mod tests {
    use super::*;

    #[test]
    fn the_diff_is_headed_by_the_two_versions() {
        let diff = version_diff(1, "# Plan\n\nstep one", 2, "# Plan\n\nstep two");
        assert!(diff.starts_with("--- v1\n+++ v2\n@@"), "{diff}");
        assert!(diff.contains("-step one\n+step two\n"), "{diff}");
    }
}
