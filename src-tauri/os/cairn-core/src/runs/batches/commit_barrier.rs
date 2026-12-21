use cairn_vcs::PublicationIdentity;

pub(crate) struct CommitBarrierOutcome {
    pub message: String,
    pub worktree_changed: bool,
    pub committed: bool,
}

const LEFT_IN_PLACE_NOTE: &str = "the changes were left in place, because Cairn never reverts \
     this checkout: a revert would take every uncommitted change with it, not just this run's. \
     Review them (`git status`) and commit or discard them yourself.";

pub(crate) const MARKER_ESCAPE_KEY: &str = "conflict_markers_reason";

// WHY: Content is read back off disk, not from the patch's added lines: a marker the batch
// did not author (a materialized conflict, an inherited generated file) slips past a patch scan.
fn working_tree_conflict_markers(
    checkout_path: &std::path::Path,
    patch: Option<&str>,
) -> Vec<cairn_common::conflict_scaffolding::ConflictMarkerHit> {
    let Some(patch) = patch else {
        return Vec::new();
    };
    cairn_core_base::jj::parse_git_patch(patch)
        .iter()
        .map(|change| change.path.clone())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .filter_map(|path| {
            let content = std::fs::read(checkout_path.join(&path)).ok()?;
            Some(cairn_common::conflict_scaffolding::conflict_markers_in_content(&path, &content))
        })
        .flatten()
        .collect()
}
pub(super) struct CommittedChanges<'a> {
    pub sha: &'a str,
    pub stat: Option<(i32, i32)>,
    pub item_failed: bool,
    pub notes: Vec<String>,
}

// WHY: `run_commit_sha` and the frontend's sha and stat extractors anchor on
// `Committed changes (<sha>)`, with the stat outside the parens.
pub(super) fn committed_changes_line(committed: CommittedChanges<'_>) -> String {
    use cairn_core_base::git::commit_report::{COMMITTED_DESPITE_FAILURE_MARKER, COMMITTED_MARKER};

    let marker = if committed.item_failed {
        COMMITTED_DESPITE_FAILURE_MARKER
    } else {
        COMMITTED_MARKER
    };
    let mut line = format!("{marker}{})", committed.sha);
    if let Some((add, del)) = committed.stat.filter(|&(add, del)| add > 0 || del > 0) {
        line.push_str(&format!(" +{add}/-{del}"));
    }
    if committed.item_failed {
        line.push_str(" — despite item failure");
    }
    for note in &committed.notes {
        line.push_str(&format!(" — {note}"));
    }
    line
}

pub(super) fn aggregate_diff_stat(patch: &str) -> (i32, i32) {
    cairn_core_base::jj::parse_git_patch(patch)
        .iter()
        .fold((0, 0), |(add, del), change| {
            (add + change.additions, del + change.deletions)
        })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_commit_barrier(
    vcs: &dyn cairn_core_base::git::worktree_vcs::WorktreeVcs,
    checkout_path: &std::path::Path,
    commit_msg: Option<&str>,
    all_ok: bool,
    before: Option<&cairn_core_base::git::worktree_vcs::VcsSnapshot>,
    author: Option<&PublicationIdentity>,
    marker_escape: Option<&str>,
) -> CommitBarrierOutcome {
    let mut message = String::new();
    let mut committed = false;

    match commit_msg {
        Some(commit_msg) => {
            if !matches!(vcs.is_dirty(checkout_path), Ok(false)) {
                // WHY: Captured before the seal empties `@`, so the commit can report its line counts.
                let patch = vcs.capture_patch(checkout_path);

                let marker_hits = working_tree_conflict_markers(checkout_path, patch.as_deref());
                if !marker_hits.is_empty() {
                    match marker_escape {
                        Some(reason) => {
                            log::warn!(
                                "run: conflict-marker guard bypassed on {} — {reason}",
                                marker_hits
                                    .iter()
                                    .map(|hit| hit.path.as_str())
                                    .collect::<std::collections::BTreeSet<_>>()
                                    .into_iter()
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            );
                            message.push_str(
                                &cairn_common::conflict_scaffolding::conflict_marker_bypass_note(
                                    &marker_hits,
                                    reason,
                                ),
                            );
                            message.push('\n');
                        }
                        None => {
                            message.push_str(
                                &cairn_common::conflict_scaffolding::conflict_marker_refusal(
                                    "commit this batch",
                                    &marker_hits,
                                    MARKER_ESCAPE_KEY,
                                    cairn_common::conflict_scaffolding::MarkerSource::WorkingTree,
                                ),
                            );
                            return CommitBarrierOutcome {
                                message,
                                worktree_changed: false,
                                committed: false,
                            };
                        }
                    }
                }

                match vcs.seal_all(checkout_path, commit_msg, author) {
                    Ok(commit_result) => {
                        committed = true;
                        let notes = commit_result
                            .pr_number
                            .map(|pr| format!("updated PR#{pr}"))
                            .into_iter()
                            .chain(commit_result.amend_note.clone())
                            .collect();
                        message.push_str(&committed_changes_line(CommittedChanges {
                            sha: &commit_result.sha,
                            stat: patch.as_deref().map(aggregate_diff_stat),
                            item_failed: !all_ok,
                            notes,
                        }));
                    }
                    Err(e) if e.contains("nothing to commit") => {
                        log::info!("run commit_msg given but nothing to commit: {}", e);
                    }
                    Err(e)
                        if cairn_core_base::git::worktree_vcs::is_cairn_residence_refusal(&e) =>
                    {
                        message.push_str(&format!("\u{26a0}\u{fe0f} {e}"));
                    }
                    Err(e) => message.push_str(&format!(
                        "\u{26a0}\u{fe0f} Failed to commit: {e}; {LEFT_IN_PLACE_NOTE}"
                    )),
                }
            }
        }
        None => {
            if let (true, Some(before)) = (all_ok, before) {
                match vcs.changed_since(checkout_path, before) {
                    Ok(true) => message.push_str(&format!(
                        "\u{26a0}\u{fe0f} Run changed this checkout but no commit_msg was given; {LEFT_IN_PLACE_NOTE}"
                    )),
                    Err(e) if cairn_core_base::git::worktree_vcs::is_cairn_residence_refusal(&e) => {
                        message.push_str(&format!("\u{26a0}\u{fe0f} {e}"));
                    }
                    Ok(false) | Err(_) => {}
                }
            }
        }
    }

    CommitBarrierOutcome {
        message,
        worktree_changed: committed,
        committed,
    }
}

#[cfg(test)]
mod commit_barrier_tests {
    use super::*;
    use cairn_core_base::git::worktree_vcs::{FakeVcs, VcsSnapshot};
    use std::path::Path;

    fn wt() -> &'static Path {
        Path::new("/tmp/fake-worktree")
    }

    fn patch_naming(path: &str) -> String {
        format!(
            "diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n@@ -1 +1 @@\n-old\n+new\n"
        )
    }

    const CONFLICTED: &str =
        "fn main() {\n<<<<<<< HEAD\n    ours();\n=======\n    theirs();\n>>>>>>> main\n}\n";

    #[test]
    fn marker_bearing_files_cannot_be_sealed_and_are_left_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("src/main.rs");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, CONFLICTED).unwrap();

        let vcs = FakeVcs::new()
            .dirty(Ok(true))
            .capture(Some(patch_naming("src/main.rs")));
        let out = run_commit_barrier(
            &vcs,
            dir.path(),
            Some("resolve conflict"),
            true,
            None,
            None,
            None,
        );

        assert_eq!(vcs.seals(), 0, "a marker-bearing tree is never sealed");
        assert!(!out.committed);
        assert!(!out.worktree_changed, "Cairn mutated nothing");
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            CONFLICTED,
            "the marker-bearing file must survive the refusal untouched"
        );
    }

    #[test]
    fn marker_free_content_seals_normally() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.rs"), "fn main() {}\n").unwrap();
        let vcs = FakeVcs::new()
            .dirty(Ok(true))
            .capture(Some(patch_naming("a.rs")));
        let out = run_commit_barrier(&vcs, dir.path(), Some("edit a"), true, None, None, None);
        assert_eq!(vcs.seals(), 1);
        assert!(out.committed);
    }

    #[test]
    fn the_reason_bearing_escape_commits_and_is_audited() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("docs/x.md"), "").ok();
        std::fs::create_dir_all(dir.path().join("docs")).unwrap();
        std::fs::write(dir.path().join("docs/x.md"), CONFLICTED).unwrap();
        let vcs = FakeVcs::new()
            .dirty(Ok(true))
            .capture(Some(patch_naming("docs/x.md")));
        let out = run_commit_barrier(
            &vcs,
            dir.path(),
            Some("document marker syntax"),
            true,
            None,
            None,
            Some("documenting conflict-marker syntax"),
        );
        assert_eq!(vcs.seals(), 1, "an explained bypass commits");
        assert!(out.committed);
    }

    #[test]
    fn a_path_that_no_longer_exists_is_not_a_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let vcs = FakeVcs::new()
            .dirty(Ok(true))
            .capture(Some(patch_naming("gone.rs")));
        let out = run_commit_barrier(&vcs, dir.path(), Some("delete"), true, None, None, None);
        assert_eq!(vcs.seals(), 1);
        assert!(out.committed);
    }

    #[test]
    fn commit_msg_commits_dirty_worktree_even_on_partial_failure() {
        let vcs = FakeVcs::new()
            .dirty(Ok(true))
            .capture(Some(patch_naming("x.rs")));
        let out = run_commit_barrier(&vcs, wt(), Some("add file"), false, None, None, None);
        assert_eq!(vcs.seals(), 1, "a dirty worktree must be sealed");
        assert!(out.worktree_changed);
        assert!(out.committed, "a real commit must set committed");
        assert_eq!(
            out.message,
            "\u{26a0}\u{fe0f} Committed changes (abc123) +1/-1 — despite item failure"
        );
        assert!(!out.message.contains('\u{2713}'), "{}", out.message);
    }

    #[test]
    fn an_all_success_seal_keeps_the_success_mark() {
        let vcs = FakeVcs::new()
            .dirty(Ok(true))
            .capture(Some(patch_naming("x.rs")));
        let out = run_commit_barrier(&vcs, wt(), Some("edit"), true, None, None, None);
        assert_eq!(out.message, "\u{2713} Committed changes (abc123) +1/-1");
    }

    #[test]
    fn a_failed_batch_without_a_seal_claims_no_commit() {
        let clean = FakeVcs::new().dirty(Ok(false));
        let out = run_commit_barrier(&clean, wt(), Some("x"), false, None, None, None);
        assert!(!out.committed);
        assert!(out.message.is_empty(), "{}", out.message);

        let refused = FakeVcs::new()
            .dirty(Ok(true))
            .seal(Err("pre-commit hook failed".to_string()));
        let out = run_commit_barrier(&refused, wt(), Some("x"), false, None, None, None);
        assert!(!out.committed);
        assert!(
            !out.message.contains("Committed changes"),
            "{}",
            out.message
        );
        assert_eq!(
            cairn_core_base::git::commit_report::run_commit_sha(&out.message),
            None
        );
    }

    #[test]
    fn the_failure_line_keeps_stat_and_notes() {
        let line = committed_changes_line(CommittedChanges {
            sha: "0123abcd",
            stat: Some((2, 1)),
            item_failed: true,
            notes: vec!["amended as a new commit".into()],
        });
        assert_eq!(
            line,
            "\u{26a0}\u{fe0f} Committed changes (0123abcd) +2/-1 — despite item failure — amended as a new commit"
        );
        assert_eq!(
            cairn_core_base::git::commit_report::run_commit_sha(&line).as_deref(),
            Some("0123abcd")
        );
    }

    #[test]
    fn commit_message_carries_aggregate_diff_stat() {
        let patch =
            "diff --git a/x.rs b/x.rs\n--- a/x.rs\n+++ b/x.rs\n@@ -1,2 +1,3 @@\n a\n-b\n+c\n+d\n";
        let vcs = FakeVcs::new()
            .dirty(Ok(true))
            .capture(Some(patch.to_string()));
        let out = run_commit_barrier(&vcs, wt(), Some("edit x"), true, None, None, None);
        assert!(out.committed);
        assert!(
            out.message.contains(") +2/-1"),
            "message must carry the aggregate stat after the sha: {}",
            out.message
        );
    }

    #[test]
    fn commit_msg_with_clean_worktree_is_noop() {
        let vcs = FakeVcs::new().dirty(Ok(false));
        let out = run_commit_barrier(&vcs, wt(), Some("nothing"), true, None, None, None);
        assert_eq!(vcs.seals(), 0, "a clean worktree is not sealed");
        assert!(!out.worktree_changed);
        assert!(!out.committed, "a clean no-op must not set committed");
    }

    #[test]
    #[allow(clippy::single_element_loop)]
    fn a_failed_seal_is_reported_and_left_in_place() {
        for failure in ["pre-commit hook failed"] {
            let vcs = FakeVcs::new()
                .dirty(Ok(true))
                .seal(Err(failure.to_string()));
            let out = run_commit_barrier(&vcs, wt(), Some("will fail"), true, None, None, None);
            assert_eq!(vcs.seals(), 1, "{failure}");
            assert!(!out.committed, "{failure}");
            assert!(!out.worktree_changed, "{failure}: Cairn mutated nothing");
        }
    }

    #[test]
    fn none_commit_msg_warns_about_new_changes_and_leaves_them() {
        let before = VcsSnapshot("entry".to_string());
        let vcs = FakeVcs::new().changed(Ok(true));
        let out = run_commit_barrier(&vcs, wt(), None, true, Some(&before), None, None);
        assert_eq!(vcs.seals(), 0);
        assert!(!out.worktree_changed, "Cairn mutated nothing");
        assert!(!out.committed);
    }
}
