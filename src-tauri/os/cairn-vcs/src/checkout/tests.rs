use super::*;
use cairn_platform::services::{MockGitClient, RealGitClient};
use std::cell::Cell;
use std::path::PathBuf;

const NO_PATIENCE: &[Duration] = &[];
const SHORT_PATIENCE: &[Duration] = &[Duration::ZERO, Duration::ZERO];
const INDEX_LOCK_HELD: &str = "fatal: Unable to create '/repo/.git/index.lock': File exists.\n\n\
     Another git process seems to be running in this repository";

fn output(success: bool, stdout: &str, stderr: &str) -> GitOutput {
    GitOutput {
        success,
        stdout: stdout.into(),
        stderr: stderr.into(),
    }
}

struct LockedOnce {
    verb: &'static str,
    failures: Cell<usize>,
}

impl LockedOnce {
    fn failing(verb: &'static str, failures: usize) -> Self {
        Self {
            verb,
            failures: Cell::new(failures),
        }
    }
}

impl CheckoutGit for LockedOnce {
    fn checkout_status(&self, repo: &Path) -> Result<String, String> {
        RealGitClient.checkout_status(repo)
    }

    fn checkout_run(&self, repo: &Path, args: Vec<String>) -> Result<GitOutput, String> {
        if args.first().map(String::as_str) == Some(self.verb) && self.failures.get() > 0 {
            self.failures.set(self.failures.get() - 1);
            return Ok(output(false, "", INDEX_LOCK_HELD));
        }
        RealGitClient.checkout_run(repo, args)
    }
}

struct ExportedCheckout {
    _temp: tempfile::TempDir,
    repo: PathBuf,
    before: String,
    tip: String,
}

impl ExportedCheckout {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().to_path_buf();
        let checkout = Self {
            _temp: temp,
            repo,
            before: String::new(),
            tip: String::new(),
        };
        checkout.git(&["init", "-q", "-b", "main"]);
        checkout.git(&["config", "core.logAllRefUpdates", "true"]);
        checkout.write("kept.txt", "kept\n");
        checkout.write("landed.txt", "before\n");
        checkout.commit("before");
        let before = checkout.git(&["rev-parse", "HEAD"]);
        checkout.git(&["checkout", "-q", "--detach"]);
        checkout.write("landed.txt", "after\n");
        checkout.write("added.txt", "new\n");
        checkout.commit("landing");
        let tip = checkout.git(&["rev-parse", "HEAD"]);
        checkout.git(&["checkout", "-q", &before]);
        checkout.git(&[
            "update-ref",
            "-m",
            JJ_EXPORT_REFLOG_MESSAGE,
            "refs/heads/main",
            &tip,
            &before,
        ]);
        Self {
            before,
            tip,
            ..checkout
        }
    }

    fn poisoned() -> Self {
        let checkout = Self::new();
        checkout.git(&["symbolic-ref", "HEAD", "refs/heads/main"]);
        checkout
    }

    fn git(&self, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .args(["-c", "user.email=a@b", "-c", "user.name=a"])
            .args(args)
            .current_dir(&self.repo)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    }

    fn write(&self, path: &str, content: &str) {
        std::fs::write(self.repo.join(path), content).unwrap();
    }

    fn commit(&self, message: &str) {
        self.git(&["add", "-A"]);
        self.git(&["commit", "-q", "-m", message]);
    }

    fn head(&self) -> String {
        self.git(&["rev-parse", "HEAD"])
    }

    fn attached_branch(&self) -> Option<String> {
        let out = std::process::Command::new("git")
            .args(["symbolic-ref", "--quiet", "--short", "HEAD"])
            .current_dir(&self.repo)
            .output()
            .unwrap();
        out.status
            .success()
            .then(|| String::from_utf8(out.stdout).unwrap().trim().to_string())
    }

    fn status(&self) -> String {
        self.git(&["status", "--porcelain"])
    }

    fn repair(
        &self,
        git: &impl CheckoutGit,
        patience: &[Duration],
    ) -> Result<RepairOutcome, String> {
        repair_checkout_patiently(git, &self.repo, "main", Default::default(), patience)
    }
}

#[test]
fn a_detached_checkout_is_brought_to_the_tip_and_attached() {
    let checkout = ExportedCheckout::new();
    assert_eq!(
        checkout.repair(&RealGitClient, NO_PATIENCE),
        Ok(RepairOutcome::Repaired)
    );
    assert_eq!(checkout.attached_branch().as_deref(), Some("main"));
    assert_eq!(checkout.head(), checkout.tip);
    assert_eq!(checkout.status(), "");
}

#[test]
fn a_tree_update_lost_to_index_lock_leaves_a_clean_detached_checkout() {
    let checkout = ExportedCheckout::new();
    let git = LockedOnce::failing("reset", usize::MAX);
    let error = checkout.repair(&git, SHORT_PATIENCE).unwrap_err();
    assert!(error.contains("index.lock"), "{error}");
    assert_eq!(
        checkout.attached_branch(),
        None,
        "HEAD must not be attached to a tip its tree does not match"
    );
    assert_eq!(checkout.head(), checkout.before);
    assert_eq!(
        checkout.status(),
        "",
        "behind, never showing phantom changes"
    );

    assert_eq!(
        checkout.repair(&RealGitClient, NO_PATIENCE),
        Ok(RepairOutcome::Repaired)
    );
    assert_eq!(checkout.attached_branch().as_deref(), Some("main"));
    assert_eq!(checkout.head(), checkout.tip);
}

#[test]
fn lock_contention_is_waited_out() {
    let checkout = ExportedCheckout::new();
    let git = LockedOnce::failing("reset", 1);
    assert_eq!(
        checkout.repair(&git, SHORT_PATIENCE),
        Ok(RepairOutcome::Repaired)
    );
    assert_eq!(checkout.attached_branch().as_deref(), Some("main"));
    assert_eq!(checkout.head(), checkout.tip);
    assert_eq!(checkout.status(), "");
    assert_eq!(
        std::fs::read_to_string(checkout.repo.join("landed.txt")).unwrap(),
        "after\n"
    );
}

#[test]
fn a_failure_that_is_not_lock_contention_is_not_retried() {
    let mut git = MockGitClient::new();
    git.expect_run()
        .withf(|_, args| *args == ["symbolic-ref", "--quiet", "HEAD"])
        .returning(|_, _| Ok(output(false, "", "")));
    git.expect_status().returning(|_| Ok(String::new()));
    git.expect_run()
        .withf(|_, args| *args == ["merge-base", "--is-ancestor", "HEAD", "refs/heads/main"])
        .returning(|_, _| Ok(output(true, "", "")));
    git.expect_run()
        .withf(|_, args| args.first().map(String::as_str) == Some("diff"))
        .returning(|_, _| Ok(output(true, "", "")));
    git.expect_run()
        .withf(|_, args| args.first().map(String::as_str) == Some("reset"))
        .times(1)
        .returning(|_, _| Ok(output(false, "", "fatal: boom")));
    let error = repair_checkout_patiently(
        &git,
        Path::new("/repo"),
        "main",
        Default::default(),
        SHORT_PATIENCE,
    )
    .unwrap_err();
    assert!(error.contains("fatal: boom"), "{error}");
}

#[test]
fn the_stale_index_of_an_interrupted_repair_is_recognised_and_reset() {
    let checkout = ExportedCheckout::poisoned();
    assert!(
        checkout.status().contains("landed.txt"),
        "the landing's reverse shows as staged: {}",
        checkout.status()
    );
    assert_eq!(
        classify_checkout_changes(&RealGitClient, &checkout.repo, "main", Default::default()),
        Ok(CheckoutChanges::StaleAfterLanding {
            from: checkout.before.clone(),
            paths: vec!["added.txt".into(), "landed.txt".into()],
        })
    );
    assert_eq!(
        checkout.repair(&RealGitClient, NO_PATIENCE),
        Ok(RepairOutcome::Repaired)
    );
    assert_eq!(checkout.attached_branch().as_deref(), Some("main"));
    assert_eq!(checkout.head(), checkout.tip);
    assert_eq!(checkout.status(), "");
}

#[test]
fn a_stale_index_with_user_edits_is_named_and_left_alone() {
    let checkout = ExportedCheckout::poisoned();
    checkout.write("kept.txt", "the user's edit\n");
    let before_status = checkout.status();
    assert_eq!(
        classify_checkout_changes(&RealGitClient, &checkout.repo, "main", Default::default()),
        Ok(CheckoutChanges::StaleWithEdits {
            from: checkout.before.clone(),
            paths: vec!["added.txt".into(), "kept.txt".into(), "landed.txt".into()],
            edits: vec!["kept.txt".into()],
        })
    );
    assert_eq!(
        checkout.repair(&RealGitClient, NO_PATIENCE),
        Ok(RepairOutcome::DeclinedDirty)
    );
    assert_eq!(checkout.status(), before_status);
    assert_eq!(
        std::fs::read_to_string(checkout.repo.join("kept.txt")).unwrap(),
        "the user's edit\n"
    );
}

#[test]
fn an_untracked_file_where_the_reset_would_write_is_an_edit() {
    let checkout = ExportedCheckout::poisoned();
    checkout.write("added.txt", "the user's own file\n");
    assert!(matches!(
        classify_checkout_changes(&RealGitClient, &checkout.repo, "main", Default::default()),
        Ok(CheckoutChanges::StaleWithEdits { edits, .. }) if edits == ["added.txt"]
    ));
}

#[test]
fn non_fast_forward_exports_do_not_repair_the_checkout() {
    for diverged in [false, true] {
        let checkout = ExportedCheckout::new();
        checkout.git(&["checkout", "-q", "main"]);
        let target = if diverged {
            checkout.git(&["checkout", "-q", "--detach", &checkout.before]);
            checkout.write("landed.txt", "upstream\n");
            checkout.commit("divergent landing");
            let target = checkout.head();
            checkout.git(&["checkout", "-q", "main"]);
            target
        } else {
            checkout.before.clone()
        };
        checkout.git(&[
            "update-ref",
            "-m",
            JJ_EXPORT_REFLOG_MESSAGE,
            "refs/heads/main",
            &target,
            &checkout.tip,
        ]);
        let index = checkout.git(&["write-tree"]);
        assert!(matches!(
            classify_checkout_changes(&RealGitClient, &checkout.repo, "main", Default::default()),
            Ok(CheckoutChanges::Edits(_))
        ));
        assert_eq!(
            checkout.repair(&RealGitClient, NO_PATIENCE),
            Ok(RepairOutcome::DeclinedDirty)
        );
        assert_eq!(checkout.head(), target);
        assert_eq!(checkout.git(&["write-tree"]), index);
        assert_eq!(
            std::fs::read_to_string(checkout.repo.join("landed.txt")).unwrap(),
            "after\n"
        );
    }
}

#[test]
fn staged_changes_matching_no_export_origin_are_edits() {
    let checkout = ExportedCheckout::new();
    assert_eq!(
        checkout.repair(&RealGitClient, NO_PATIENCE),
        Ok(RepairOutcome::Repaired)
    );
    checkout.write("landed.txt", "the user's\n");
    checkout.git(&["add", "landed.txt"]);
    assert_eq!(
        classify_checkout_changes(&RealGitClient, &checkout.repo, "main", Default::default()),
        Ok(CheckoutChanges::Edits(vec!["landed.txt".into()]))
    );
}

#[test]
fn an_attached_clean_checkout_is_current() {
    let checkout = ExportedCheckout::new();
    checkout.git(&["checkout", "-q", "main"]);
    assert_eq!(
        checkout.repair(&RealGitClient, NO_PATIENCE),
        Ok(RepairOutcome::Current)
    );
}

#[test]
fn a_checkout_on_another_branch_is_not_touched() {
    let mut git = MockGitClient::new();
    git.expect_run()
        .withf(|_, args| *args == ["symbolic-ref", "--quiet", "HEAD"])
        .returning(|_, _| Ok(output(true, "refs/heads/feature", "")));
    git.expect_status().never();
    assert_eq!(
        repair_checkout_patiently(
            &git,
            Path::new("/repo"),
            "main",
            Default::default(),
            NO_PATIENCE
        ),
        Ok(RepairOutcome::OnOtherBranch)
    );
}

fn detached_mock(status: &'static str) -> MockGitClient {
    let mut git = MockGitClient::new();
    git.expect_run()
        .withf(|_, args| *args == ["symbolic-ref", "--quiet", "HEAD"])
        .returning(|_, _| Ok(output(false, "", "")));
    git.expect_status().returning(move |_| Ok(status.into()));
    git
}

#[test]
fn default_policy_preserves_generated_files_too() {
    let git = detached_mock(" M generated.txt\n");
    assert_eq!(
        repair_checkout(&git, Path::new("/repo"), "main", Default::default()),
        Ok(RepairOutcome::DeclinedDirty)
    );
}

#[test]
fn configured_generated_path_does_not_allow_an_unrelated_edit() {
    let git = detached_mock(" M generated.txt\n M source.rs\n");
    assert_eq!(
        repair_checkout(
            &git,
            Path::new("/repo"),
            "main",
            CheckoutRepairPolicy {
                regenerable_paths: &["generated.txt"]
            }
        ),
        Ok(RepairOutcome::DeclinedDirty)
    );
}

#[test]
fn dirty_tracked_paths_parses_only_tracked_porcelain_entries() {
    let paths = dirty_tracked_paths_from_porcelain(
        " M src/lib.rs\n?? scratch.txt\n!! ignored.log\nR  old.rs -> new.rs\nA  src-tauri/Cargo.lock\n",
    );
    assert_eq!(
        paths,
        vec![
            "src/lib.rs".to_string(),
            "new.rs".to_string(),
            "src-tauri/Cargo.lock".to_string(),
        ]
    );
}

#[test]
fn lock_contention_is_recognised_from_git_stderr() {
    assert!(is_lock_contention(INDEX_LOCK_HELD));
    assert!(is_lock_contention(
        "fatal: Unable to create '/r/.git/HEAD.lock': File exists."
    ));
    assert!(!is_lock_contention("fatal: ambiguous argument 'main'"));
}
