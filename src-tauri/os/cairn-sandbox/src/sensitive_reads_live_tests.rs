use std::path::{Path, PathBuf};
use std::process::Command;

use cairn_common::executor_protocol::CrossingAccess;

use crate::sensitive_reads::{HiddenWhen, SENSITIVE_HOME_READS};
use crate::{default_deny_read_in, SandboxPolicy};

struct Home {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

impl Home {
    fn new() -> Self {
        let dir = crate::approved_crossing::outside_cairn_state();
        let path = dir.path().canonicalize().unwrap().join("home");
        std::fs::create_dir(&path).unwrap();
        Self { _dir: dir, path }
    }

    fn write(&self, relative: &str, text: &str) -> PathBuf {
        let path = self.path.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, text).unwrap();
        path
    }

    fn policy(&self, worktree: &Path) -> SandboxPolicy {
        let mut policy = SandboxPolicy::for_run(worktree, &[], default_deny_read_in(&self.path));
        // WHY: the account temp directory may hold this home and is writable, hence readable.
        policy.writable_extra.clear();
        policy
    }
}

fn reads(policy: &SandboxPolicy, path: &Path) -> bool {
    let (program, args) = crate::wrap_argv("/bin/cat", &[path.display().to_string()], policy);
    Command::new(program)
        .args(args)
        .output()
        .unwrap()
        .status
        .success()
}

fn secret_for(relative: &str) -> &'static str {
    match relative {
        ".npmrc" => "//registry.npmjs.org/:_authToken=abc\n",
        ".pypirc" => "[pypi]\npassword = abc\n",
        _ => r#"{"auths":{"ghcr.io":{"auth":"dTpw"}}}"#,
    }
}

#[test]
fn every_default_path_is_refused_and_an_approval_reopens_one_live() {
    if crate::skip_without_nested_sandbox(
        "every_default_path_is_refused_and_an_approval_reopens_one_live",
    ) {
        return;
    }
    let worktree = tempfile::tempdir().unwrap();
    let home = Home::new();
    let stores: Vec<PathBuf> = SENSITIVE_HOME_READS
        .iter()
        .map(|(relative, when)| match when {
            HiddenWhen::HoldsSecret(_) => home.write(relative, secret_for(relative)),
            HiddenWhen::Always => home.write(relative, "secret"),
        })
        .collect();
    let nested = {
        let kube = home.path.join(".kube");
        std::fs::remove_file(&kube).unwrap();
        home.write(".kube/config", "secret")
    };
    let model = home.write(".cache/huggingface/hub/model/config.json", "{}");
    let policy = home.policy(worktree.path());

    let kube = home.path.join(".kube");
    for path in stores.iter().filter(|path| **path != kube).chain([&nested]) {
        assert!(!reads(&policy, path), "{} was readable", path.display());
    }
    assert!(reads(&policy, &model), "the model cache stays readable");

    let token = home.path.join(".cache/huggingface/token");
    let mut approved = policy.clone();
    approved
        .grant_crossing(&token, CrossingAccess::Read)
        .unwrap_or_else(|reason| panic!("{reason}"));
    assert!(reads(&approved, &token), "the approved file reopens");
    assert!(
        !reads(
            &approved,
            &home.path.join(".cache/huggingface/stored_tokens")
        ),
        "its sibling stays hidden"
    );
}

#[test]
fn configs_without_a_secret_stay_readable_live() {
    if crate::skip_without_nested_sandbox("configs_without_a_secret_stay_readable_live") {
        return;
    }
    let worktree = tempfile::tempdir().unwrap();
    let home = Home::new();
    let plain = [
        home.write(".npmrc", "registry=http://cache.lan/npm/\n"),
        home.write(
            ".docker/config.json",
            r#"{"auths":{"ghcr.io":{}},"credsStore":"desktop"}"#,
        ),
    ];
    let policy = home.policy(worktree.path());
    for path in &plain {
        assert!(reads(&policy, path), "{} was refused", path.display());
    }
}

#[test]
fn a_linked_secret_is_refused_through_the_link_and_the_target_live() {
    if crate::skip_without_nested_sandbox(
        "a_linked_secret_is_refused_through_the_link_and_the_target_live",
    ) {
        return;
    }
    let worktree = tempfile::tempdir().unwrap();
    let home = Home::new();
    let target = home.write("dotfiles/npmrc", secret_for(".npmrc"));
    let link = home.path.join(".npmrc");
    std::os::unix::fs::symlink(&target, &link).unwrap();
    let policy = home.policy(worktree.path());
    for path in [&link, &target] {
        assert!(!reads(&policy, path), "{} was readable", path.display());
    }
}
