use crate::services::GitClient;
use cairn_vcs::checkout::{
    classify_checkout_changes, repair_checkout, repair_checkout_patiently,
    stale_with_edits_recovery, CheckoutChanges, RepairOutcome, LOCK_PATIENCE,
};
use std::path::Path;
use std::time::Duration;

pub fn assert_main_checkout_clean_for_default_merge(
    git: &dyn GitClient,
    repo_path: &str,
    default_branch: &str,
) -> Result<(), String> {
    main_checkout_merge_gate(git, repo_path, default_branch, LOCK_PATIENCE)
}

// WHY: PR renders and polls use this read while the operator may be mid-operation; only landing may
// reset the checkout.
pub fn read_main_checkout_for_default_merge(
    git: &dyn GitClient,
    repo_path: &str,
    default_branch: &str,
) -> Result<Option<String>, String> {
    Ok(
        judge_main_checkout(git, repo_path, default_branch)?.map(|_| {
            format!(
                "Your checkout's files are behind {default_branch} after a Cairn landing; Cairn \
                 updates them when you merge"
            )
        }),
    )
}

fn uncommitted_refusal(repo_path: &str, paths: &[String]) -> String {
    format!(
        "Refusing to merge: your project checkout at {repo_path} has uncommitted changes to {files}. Commit or discard them, then retry.",
        files = paths.join(", ")
    )
}

fn judge_main_checkout(
    git: &dyn GitClient,
    repo_path: &str,
    default_branch: &str,
) -> Result<Option<Vec<String>>, String> {
    let repo = Path::new(repo_path);
    match classify_checkout_changes(git, repo, default_branch, crate::jj::CHECKOUT_REPAIR_POLICY)? {
        CheckoutChanges::Clean => Ok(None),
        CheckoutChanges::Edits(paths) => Err(uncommitted_refusal(repo_path, &paths)),
        CheckoutChanges::StaleWithEdits { edits, .. } => Err(format!(
            "Refusing to merge: your checkout's files are behind {default_branch} after a Cairn \
             landing, and you have also edited {files} in {repo_path}, so Cairn will not update \
             them over your edits. {recovery}",
            files = edits.join(", "),
            recovery = stale_with_edits_recovery(repo, default_branch),
        )),
        CheckoutChanges::StaleAfterLanding { paths, .. } => Ok(Some(paths)),
    }
}

fn main_checkout_merge_gate(
    git: &dyn GitClient,
    repo_path: &str,
    default_branch: &str,
    patience: &[Duration],
) -> Result<(), String> {
    let repo = Path::new(repo_path);
    let policy = crate::jj::CHECKOUT_REPAIR_POLICY;
    match judge_main_checkout(git, repo_path, default_branch)? {
        None => Ok(()),
        Some(paths) => {
            match repair_checkout_patiently(git, repo, default_branch, policy, patience) {
                Ok(RepairOutcome::Repaired | RepairOutcome::Current) => Ok(()),
                Ok(RepairOutcome::OnOtherBranch | RepairOutcome::DeclinedDirty) => {
                    Err(uncommitted_refusal(repo_path, &paths))
                }
                Ok(RepairOutcome::DeclinedUntracked(files)) => Err(format!(
                    "Refusing to merge: your checkout's files are behind {default_branch} after a \
                     Cairn landing, and updating them would overwrite {files} in {repo_path}, \
                     which git does not track. Move them aside, then retry.",
                    files = files.join(", "),
                )),
                Ok(RepairOutcome::DeclinedUnknown(why)) => Err(format!(
                    "Refusing to merge: your checkout's files are behind {default_branch} after a \
                     Cairn landing, and Cairn could not tell whether updating them would \
                     overwrite files git does not track ({why}). Check `git -C {repo_path} \
                     status`, then retry."
                )),
                Err(error) => {
                    log::warn!(
                        "Updating checkout {repo_path} after a Cairn landing failed: {error}"
                    );
                    Err(format!(
                        "Refusing to merge: your checkout's files are behind {default_branch} \
                         after a Cairn landing; Cairn is updating them. Merge again in a moment."
                    ))
                }
            }
        }
    }
}

pub fn reconcile_main_checkout_after_merge(
    git: &dyn GitClient,
    repo_path: &str,
    default_branch: &str,
    pull: bool,
) -> Result<Option<LeftBehind>, String> {
    let repo = Path::new(repo_path);
    let left = match repair_checkout(git, repo, default_branch, crate::jj::CHECKOUT_REPAIR_POLICY)?
    {
        RepairOutcome::OnOtherBranch => {
            log::info!("Main repo not on default '{default_branch}'; leaving checkout untouched");
            return Ok(None);
        }
        RepairOutcome::DeclinedDirty => Some(LeftBehind::TrackedEdits),
        RepairOutcome::DeclinedUntracked(paths) => Some(LeftBehind::Untracked(paths)),
        RepairOutcome::DeclinedUnknown(why) => Some(LeftBehind::Unknown(why)),
        RepairOutcome::Repaired => {
            log::info!("Reconciled main repo at {repo_path} onto {default_branch}");
            None
        }
        RepairOutcome::Current => None,
    };
    if let Some(why) = left {
        log::warn!("Left main repo at {repo_path} as it was: {why:?}");
        return Ok(Some(why));
    }
    if pull {
        git.pull(repo, "origin", default_branch)?;
    }
    Ok(None)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeftBehind {
    LocalDefaultWork,
    TrackedEdits,
    Untracked(Vec<String>),
    Unknown(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::services::testing::MockGitClient;
    use crate::services::GitOutput;

    fn git_output(success: bool, stdout: &str, stderr: &str) -> GitOutput {
        GitOutput {
            success,
            stdout: stdout.to_string(),
            stderr: stderr.to_string(),
        }
    }

    fn expect_head(git: &mut MockGitClient, branch: Option<&'static str>) {
        git.expect_run()
            .withf(|_, args| *args == ["symbolic-ref", "--quiet", "HEAD"])
            .returning(move |_, _| {
                Ok(match branch {
                    Some(branch) => git_output(true, &format!("refs/heads/{branch}"), ""),
                    None => git_output(false, "", ""),
                })
            });
    }

    fn expect_git(git: &mut MockGitClient, args: &'static [&'static str], times: usize) {
        git.expect_run()
            .withf(move |_, actual| actual.as_slice() == args)
            .times(times)
            .returning(|_, _| Ok(git_output(true, "", "")));
    }

    const RESET: &[&str] = &["reset", "--hard", "refs/heads/main"];
    const ATTACH: &[&str] = &["symbolic-ref", "HEAD", "refs/heads/main"];

    fn expect_nothing_added(git: &mut MockGitClient) {
        expect_git(
            git,
            &["merge-base", "--is-ancestor", "HEAD", "refs/heads/main"],
            1,
        );
        git.expect_run()
            .withf(|_, args| args.first().map(String::as_str) == Some("diff"))
            .returning(|_, _| Ok(git_output(true, "", "")));
    }

    #[test]
    fn reconcile_skips_if_on_non_default_branch() {
        let mut git = MockGitClient::new();
        expect_head(&mut git, Some("feature-branch"));
        git.expect_status().never();
        git.expect_pull().never();

        let result = reconcile_main_checkout_after_merge(&git, "/repo", "main", true);
        assert!(result.is_ok());
    }

    #[test]
    fn reconcile_attached_pulls_clean_tree() {
        let mut git = MockGitClient::new();
        expect_head(&mut git, Some("main"));
        git.expect_status().returning(|_| Ok(String::new()));
        git.expect_pull().times(1).returning(|_, _, _| Ok(()));
        expect_git(&mut git, RESET, 0);

        let result = reconcile_main_checkout_after_merge(&git, "/repo", "main", true);
        assert!(result.is_ok());
    }

    #[test]
    fn reconcile_reattaches_detached_head_local_merge() {
        let mut git = MockGitClient::new();
        expect_head(&mut git, None);
        git.expect_status().returning(|_| Ok(String::new()));
        expect_nothing_added(&mut git);
        expect_git(&mut git, RESET, 1);
        expect_git(&mut git, ATTACH, 1);
        git.expect_pull().never();

        let result = reconcile_main_checkout_after_merge(&git, "/repo", "main", false);
        assert!(result.is_ok());
    }

    #[test]
    fn reconcile_reattaches_detached_head_then_pulls_remote_merge() {
        let mut git = MockGitClient::new();
        expect_head(&mut git, None);
        git.expect_status().returning(|_| Ok(String::new()));
        expect_nothing_added(&mut git);
        expect_git(&mut git, RESET, 1);
        expect_git(&mut git, ATTACH, 1);
        git.expect_pull().times(1).returning(|_, _, _| Ok(()));

        let result = reconcile_main_checkout_after_merge(&git, "/repo", "main", true);
        assert!(result.is_ok());
    }

    #[test]
    fn reconcile_detached_dirty_reset_does_not_stash() {
        let mut git = MockGitClient::new();
        expect_head(&mut git, None);
        git.expect_status()
            .returning(|_| Ok(" M src-tauri/Cargo.lock\n".to_string()));
        expect_nothing_added(&mut git);
        expect_git(&mut git, RESET, 1);
        expect_git(&mut git, ATTACH, 1);
        git.expect_pull().never();

        let result = reconcile_main_checkout_after_merge(&git, "/repo", "main", false);
        assert!(result.is_ok());
    }

    #[test]
    fn reconcile_fails_loud_when_the_tree_update_fails() {
        let mut git = MockGitClient::new();
        expect_head(&mut git, None);
        git.expect_status().returning(|_| Ok(String::new()));
        expect_nothing_added(&mut git);
        git.expect_run()
            .withf(|_, args| args.as_slice() == RESET)
            .times(1)
            .returning(|_, _| Ok(git_output(false, "", "fatal: boom")));
        expect_git(&mut git, ATTACH, 0);

        let result = reconcile_main_checkout_after_merge(&git, "/repo", "main", false);
        assert!(result.is_err());
    }

    #[test]
    fn reconcile_detached_dirty_with_pull_skips_pull_and_leaves_detached() {
        let mut git = MockGitClient::new();
        expect_head(&mut git, None);
        git.expect_status()
            .returning(|_| Ok(" M src/main.rs\n".to_string()));
        expect_git(&mut git, RESET, 0);
        expect_git(&mut git, ATTACH, 0);
        git.expect_pull().never();

        let result = reconcile_main_checkout_after_merge(&git, "/repo", "main", true);
        assert!(result.is_ok());
    }

    use crate::merge_requests::testing::StaleCheckout;

    #[test]
    fn the_merge_gate_heals_a_stale_index_and_lets_the_merge_proceed() {
        let checkout = StaleCheckout::new();
        assert_ne!(checkout.git(&["status", "--porcelain"]), "");
        assert_eq!(
            main_checkout_merge_gate(
                &crate::services::RealGitClient,
                checkout.path(),
                "main",
                &[]
            ),
            Ok(())
        );
        assert_eq!(checkout.git(&["status", "--porcelain"]), "");
        assert_eq!(checkout.git(&["rev-parse", "HEAD"]), checkout.tip);
        assert_eq!(checkout.git(&["symbolic-ref", "--short", "HEAD"]), "main");
    }

    #[test]
    fn the_merge_gate_says_cairn_is_updating_a_stale_index_it_could_not_reset_yet() {
        let checkout = StaleCheckout::new();
        let lock = std::path::Path::new(checkout.path()).join(".git/index.lock");
        std::fs::write(&lock, "").unwrap();
        let refusal = main_checkout_merge_gate(
            &crate::services::RealGitClient,
            checkout.path(),
            "main",
            &[],
        )
        .unwrap_err();
        std::fs::remove_file(&lock).unwrap();
        assert_eq!(
            refusal,
            "Refusing to merge: your checkout's files are behind main after a Cairn landing; \
             Cairn is updating them. Merge again in a moment."
        );
    }

    #[test]
    fn the_merge_gate_names_a_stale_index_under_user_edits_and_leaves_it() {
        let checkout = StaleCheckout::new();
        checkout.write("kept.txt", "the user's edit\n");
        let status = checkout.git(&["status", "--porcelain"]);
        let refusal = main_checkout_merge_gate(
            &crate::services::RealGitClient,
            checkout.path(),
            "main",
            &[],
        )
        .unwrap_err();
        assert!(
            refusal.contains("your checkout's files are behind main after a Cairn landing"),
            "{refusal}"
        );
        assert!(refusal.contains("edited kept.txt"), "{refusal}");
        assert!(
            refusal.contains("Do not commit the staged changes"),
            "{refusal}"
        );
        assert!(!refusal.contains("uncommitted changes"), "{refusal}");
        assert_eq!(checkout.git(&["status", "--porcelain"]), status);
    }
}
