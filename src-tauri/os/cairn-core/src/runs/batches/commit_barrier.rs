use cairn_vcs::PublicationIdentity;

#[doc(hidden)]
pub struct CommitBarrierOutcome {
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
#[doc(hidden)]
pub struct CommittedChanges<'a> {
    pub sha: &'a str,
    pub stat: Option<(i32, i32)>,
    pub item_failed: bool,
    pub notes: Vec<String>,
}

// WHY: `run_commit_sha` and the frontend's sha and stat extractors anchor on
// `Committed changes (<sha>)`, with the stat outside the parens.
#[doc(hidden)]
pub fn committed_changes_line(committed: CommittedChanges<'_>) -> String {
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
#[doc(hidden)]
pub fn run_commit_barrier(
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
