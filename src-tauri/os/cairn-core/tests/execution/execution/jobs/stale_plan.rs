use cairn_core::execution::jobs::stale_plan::*;
use cairn_vcs::history;
use cairn_vcs::history::PlannedPathChanges;

mod tests {
    use super::*;
    use history::{CommitInfo, PlannedFileChanges};

    fn commit(id: &str, subject: &str) -> CommitInfo {
        CommitInfo {
            commit_id: id.into(),
            parents: vec![],
            author_name: "Test".into(),
            author_email: "test@example.invalid".into(),
            author_time: 0,
            committer_time: 0,
            description: subject.into(),
        }
    }

    #[test]
    fn seed_names_changed_planned_files_but_no_change_has_no_warning() {
        let report = PlannedPathChanges {
            written_commit: commit("aaaaaaaaaaaa", "plan base"),
            prepared_start_commit: "bbbbbbbbbbbb".into(),
            range_commit_count: 1,
            named_files: vec!["src/a.rs".into(), "src/b.rs".into()],
            changed_files: vec![PlannedFileChanges {
                path: "src/a.rs".into(),
                commits: vec![commit("cccccccccccc", "cairn/42 change A")],
                omitted_commits: 2,
            }],
        };
        let moved = render_notice(3, &report, 86_400);
        assert!(moved.contains("src/a.rs"));
        assert!(moved.contains("cccccccccccc"));
        assert!(!moved.contains("src/b.rs"));
    }
}
