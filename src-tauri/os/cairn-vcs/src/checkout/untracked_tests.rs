//! The untracked-file guard of [`repair_checkout`], against real repositories.

use super::*;
use cairn_platform::services::RealGitClient;

fn git_in(dir: &Path, args: &[&str]) {
    let out = std::process::Command::new("git")
        .args(["-c", "user.name=t", "-c", "user.email=t@t"])
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(out.status.success(), "{args:?}: {out:?}");
}

/// A real repository whose `main` is one commit ahead of a detached HEAD:
/// the base commit holds `seed`, and `change` makes the next one from the
/// working tree (everything not ignored is committed).
fn detached_behind(seed: &[(&str, &str)], change: impl FnOnce(&Path)) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    git_in(root, &["init", "-q", "-b", "main"]);
    for (path, text) in seed {
        let file = root.join(path);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, text).unwrap();
    }
    git_in(root, &["add", "-A"]);
    git_in(root, &["commit", "-q", "-m", "seed"]);
    change(root);
    git_in(root, &["add", "-A"]);
    git_in(root, &["commit", "-q", "-m", "change"]);
    git_in(root, &["checkout", "-q", "--detach", "HEAD~1"]);
    dir
}

fn rev_parse(dir: &Path, rev: &str) -> String {
    let out = std::process::Command::new("git")
        .args(["rev-parse", rev])
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

/// The residue of an interrupted repair: an export moved `main` from the
/// commit holding `seed` to the one `change` makes (the reflog records it),
/// and HEAD is attached at that tip while the index and files are still the
/// earlier commit's.
fn stale_behind(seed: &[(&str, &str)], change: impl FnOnce(&Path)) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    git_in(root, &["init", "-q", "-b", "main"]);
    git_in(root, &["config", "core.logAllRefUpdates", "true"]);
    for (path, text) in seed {
        let file = root.join(path);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, text).unwrap();
    }
    git_in(root, &["add", "-A"]);
    git_in(root, &["commit", "-q", "-m", "before"]);
    let before = rev_parse(root, "HEAD");
    git_in(root, &["checkout", "-q", "--detach"]);
    change(root);
    git_in(root, &["add", "-A"]);
    git_in(root, &["commit", "-q", "-m", "landing"]);
    let tip = rev_parse(root, "HEAD");
    git_in(root, &["checkout", "-q", &before]);
    git_in(
        root,
        &[
            "update-ref",
            "-m",
            JJ_EXPORT_REFLOG_MESSAGE,
            "refs/heads/main",
            &tip,
            &before,
        ],
    );
    git_in(root, &["symbolic-ref", "HEAD", "refs/heads/main"]);
    dir
}

fn adds_landed_txt(root: &Path) {
    std::fs::write(root.join("added.txt"), "landed\n").unwrap();
}

fn repair(dir: &tempfile::TempDir, branch: &str) -> Result<RepairOutcome, String> {
    repair_checkout_patiently(&RealGitClient, dir.path(), branch, Default::default(), &[])
}

/// What any landing onto the default branch meets when the operator holds
/// an untracked file at a path the landed commit adds: the repair declines
/// rather than `reset --hard` over his file, and names it.
#[test]
fn an_untracked_file_the_branch_adds_blocks_the_repair() {
    let dir = detached_behind(&[("seed.txt", "seed\n")], adds_landed_txt);
    std::fs::write(dir.path().join("added.txt"), "mine\n").unwrap();
    assert_eq!(
        repair(&dir, "main"),
        Ok(RepairOutcome::DeclinedUntracked(vec!["added.txt".into()]))
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join("added.txt")).unwrap(),
        "mine\n"
    );
}

/// The same untracked file with the landed bytes loses nothing, so the
/// repair goes ahead.
#[test]
fn an_untracked_file_matching_what_the_branch_adds_does_not_block() {
    let dir = detached_behind(&[("seed.txt", "seed\n")], adds_landed_txt);
    std::fs::write(dir.path().join("added.txt"), "landed\n").unwrap();
    assert_eq!(repair(&dir, "main"), Ok(RepairOutcome::Repaired));
}

/// An ignored file at a path the branch force-adds is the operator's too.
#[test]
fn an_ignored_file_the_branch_adds_blocks_the_repair() {
    let dir = detached_behind(&[(".gitignore", "cfg.local\n")], |root| {
        std::fs::write(root.join("cfg.local"), "landed\n").unwrap();
        git_in(root, &["add", "-f", "cfg.local"]);
    });
    std::fs::write(dir.path().join("cfg.local"), "mine\n").unwrap();
    assert_eq!(
        repair(&dir, "main"),
        Ok(RepairOutcome::DeclinedUntracked(vec!["cfg.local".into()]))
    );
}

/// An untracked file standing where an added path needs a folder, and an
/// untracked file inside a folder the branch turns into a file, would both
/// be destroyed.
#[test]
fn untracked_files_in_the_way_of_a_type_change_block_the_repair() {
    let dir = detached_behind(&[("seed.txt", "seed\n")], |root| {
        std::fs::create_dir_all(root.join("tool")).unwrap();
        std::fs::write(root.join("tool/run.sh"), "run\n").unwrap();
    });
    std::fs::write(dir.path().join("tool"), "mine\n").unwrap();
    assert_eq!(
        repair(&dir, "main"),
        Ok(RepairOutcome::DeclinedUntracked(vec!["tool".into()]))
    );

    let dir = detached_behind(&[("lib/a.rs", "a\n")], |root| {
        std::fs::remove_dir_all(root.join("lib")).unwrap();
        std::fs::write(root.join("lib"), "file\n").unwrap();
    });
    std::fs::write(dir.path().join("lib/extra.txt"), "mine\n").unwrap();
    assert_eq!(
        repair(&dir, "main"),
        Ok(RepairOutcome::DeclinedUntracked(vec![
            "lib/extra.txt".into()
        ]))
    );
}

/// Ordinary refactors on a clean checkout are repaired: git holds every
/// tracked file the reset replaces, whatever the type change or case
/// alias (`lstat` finds `readme.md` for `README.md` on a case-insensitive
/// filesystem).
#[test]
fn tracked_type_changes_and_case_renames_are_repaired() {
    let file_to_folder = detached_behind(&[("tool", "x\n")], |root| {
        std::fs::remove_file(root.join("tool")).unwrap();
        std::fs::create_dir_all(root.join("tool")).unwrap();
        std::fs::write(root.join("tool/run.sh"), "run\n").unwrap();
    });
    let folder_to_file = detached_behind(&[("lib/a.rs", "a\n")], |root| {
        std::fs::remove_dir_all(root.join("lib")).unwrap();
        std::fs::write(root.join("lib"), "file\n").unwrap();
    });
    let case_rename = detached_behind(&[("readme.md", "old\n")], |root| {
        std::fs::remove_file(root.join("readme.md")).unwrap();
        std::fs::write(root.join("README.md"), "new\n").unwrap();
    });
    for dir in [&file_to_folder, &folder_to_file, &case_rename] {
        assert_eq!(repair(dir, "main"), Ok(RepairOutcome::Repaired));
    }
}

/// Long path lists are split under the command-line bound, keeping order
/// and dropping nothing.
#[test]
fn batches_stay_under_the_argument_bound() {
    let paths: Vec<String> = (0..2_000).map(|n| format!("{:060}", n)).collect();
    let runs = batches(&paths, 11);
    assert!(runs.len() > 1);
    for run in &runs {
        assert!(run.iter().map(|path| path.len() + 11).sum::<usize>() <= ARGUMENT_BYTES);
    }
    assert_eq!(runs.concat(), paths);
}

/// In the stale state HEAD is already at the tip, so what the reset adds is
/// judged from the commit the files hold. An ignored file at a path the
/// landing force-adds, which status does not list, still declines.
#[test]
fn a_stale_checkout_keeps_an_ignored_file_the_landing_adds() {
    let dir = stale_behind(&[(".gitignore", "cfg.local\n")], |root| {
        std::fs::write(root.join("cfg.local"), "landed\n").unwrap();
        git_in(root, &["add", "-f", "cfg.local"]);
    });
    std::fs::write(dir.path().join("cfg.local"), "mine\n").unwrap();
    assert_eq!(
        repair(&dir, "main"),
        Ok(RepairOutcome::DeclinedUntracked(vec!["cfg.local".into()]))
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join("cfg.local")).unwrap(),
        "mine\n"
    );
}

/// The same for an untracked file standing where an added path needs a folder.
#[test]
fn a_stale_checkout_keeps_an_untracked_file_where_the_landing_needs_a_folder() {
    let dir = stale_behind(&[("seed.txt", "seed\n")], |root| {
        std::fs::create_dir_all(root.join("tool")).unwrap();
        std::fs::write(root.join("tool/run.sh"), "run\n").unwrap();
    });
    std::fs::write(dir.path().join("tool"), "mine\n").unwrap();
    assert_eq!(
        repair(&dir, "main"),
        Ok(RepairOutcome::DeclinedUntracked(vec!["tool".into()]))
    );
}

/// With nothing in the way, the stale checkout is repaired onto the tip.
#[test]
fn a_stale_checkout_with_nothing_in_the_way_is_repaired() {
    let dir = stale_behind(&[("seed.txt", "seed\n")], adds_landed_txt);
    assert_eq!(repair(&dir, "main"), Ok(RepairOutcome::Repaired));
    assert_eq!(
        std::fs::read_to_string(dir.path().join("added.txt")).unwrap(),
        "landed\n"
    );
}

/// A branch git cannot compare against declines, saying why.
#[test]
fn an_unlistable_branch_declines_without_naming_files() {
    let dir = detached_behind(&[("seed.txt", "seed\n")], adds_landed_txt);
    assert!(matches!(
        repair(&dir, "no-such-branch"),
        Ok(RepairOutcome::DeclinedUnknown(_))
    ));
}
