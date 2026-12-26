use super::testing::identity_request;
use super::*;

#[test]
fn an_unmoved_amend_selects_managed_amend_publication() {
    let (mode, converted) = publication_mode("^", None);
    assert_eq!(mode, cairn_vcs::PublicationMode::Amend);
    assert!(!converted);
}

#[test]
fn the_inspection_commands_work_from_either_state_a_straddle_leaves() {
    for still_dirty in [false, true] {
        let repo = tempfile::tempdir().unwrap();
        let path = std::fs::canonicalize(repo.path()).unwrap();
        cairn_core_base::jj::tests::git(&path, &["init", "-q", "-b", "main"]);
        cairn_core_base::jj::tests::git(&path, &["config", "user.email", "p@e.com"]);
        cairn_core_base::jj::tests::git(&path, &["config", "user.name", "p"]);
        std::fs::write(path.join("shared.rs"), "one\ntwo\nthree\n").unwrap();
        cairn_core_base::jj::tests::git(&path, &["add", "-A"]);
        cairn_core_base::jj::tests::git(&path, &["commit", "-q", "-m", "base"]);
        let base = cairn_core_base::jj::tests::git_stdout(&path, &["rev-parse", "HEAD"]);

        std::fs::write(path.join("shared.rs"), "one\nTHE BRANCH\nthree\n").unwrap();
        cairn_core_base::jj::tests::git(&path, &["add", "-A"]);
        cairn_core_base::jj::tests::git(&path, &["commit", "-q", "-m", "a sibling lands"]);
        let head = cairn_core_base::jj::tests::git_stdout(&path, &["rev-parse", "HEAD"]);

        cairn_core_base::jj::tests::git(&path, &["checkout", "-q", "--detach", &base]);
        std::fs::write(path.join("shared.rs"), "one\nTHE BATCH\nthree\n").unwrap();
        cairn_core_base::jj::tests::git(&path, &["add", "-A"]);
        cairn_core_base::jj::tests::git(&path, &["commit", "-q", "-m", "the batch"]);
        let delta = cairn_core_base::jj::tests::git_stdout(&path, &["rev-parse", "HEAD"]);

        cairn_core_base::jj::tests::git(&path, &["checkout", "-q", "--detach", &head]);
        if still_dirty {
            std::fs::write(path.join("shared.rs"), "one\nTHE BATCH\nthree\n").unwrap();
        }

        for command in straddle_inspection_commands(&head, &delta) {
            let output = std::process::Command::new("sh")
                .args(["-c", &command])
                .current_dir(&path)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "`{command}` failed (dirty={still_dirty}): {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(
                String::from_utf8_lossy(&output.stdout).contains("THE BATCH"),
                "`{command}` did not show the batch's own version (dirty={still_dirty})"
            );
        }
    }
}
#[test]
fn publication_identity_keeps_project_and_repository_ids_distinct() {
    let request = identity_request("project", "repository");
    assert!(validate_publication_identity("project", &request).is_ok());
    assert!(validate_publication_identity("other-project", &request).is_err());
}
