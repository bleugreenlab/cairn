use cairn_checks::main_ancestry::*;
use cairn_checks::main_cadence::*;

#[test]
#[serial_test::serial(jj)]
fn the_landing_clock_counts_main_advances_not_a_merged_branchs_old_commits() {
    let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
        return;
    };
    const DAY: u64 = 86_400;
    let base_at = 1_800_000_000;
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path();
    cairn_core_base::jj::tests::init_project(repo);
    let commit = |args: &[&str], at: u64| {
        let stamp = format!("@{at} +0000");
        let out = cairn_platform::env::git()
            .args(args)
            .current_dir(repo)
            .env("GIT_AUTHOR_DATE", &stamp)
            .env("GIT_COMMITTER_DATE", &stamp)
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?}: {out:?}");
    };
    let head = || cairn_core_base::jj::tests::git_stdout(repo, &["rev-parse", "HEAD"]);
    let covered = head();
    commit(&["checkout", "-q", "-b", "side"], base_at);
    std::fs::write(repo.join("side.rs"), "side\n").unwrap();
    commit(&["add", "-A"], base_at);
    commit(
        &["commit", "-q", "-m", "written a day before it lands"],
        base_at + DAY,
    );
    commit(&["checkout", "-q", "main"], base_at);
    commit(
        &["merge", "-q", "--no-ff", "side", "-m", "land side"],
        base_at + 2 * DAY,
    );
    let merged = head();
    std::fs::write(repo.join("later.rs"), "later\n").unwrap();
    commit(&["add", "-A"], base_at);
    commit(
        &["commit", "-q", "-m", "a later landing"],
        base_at + 2 * DAY + 60,
    );
    let tip = head();

    let jj = cairn_core_base::jj::environment(&bin, home.path());
    let store = cairn_core_base::jj::coordinate_repository(&jj, home.path(), repo).unwrap();
    assert_eq!(
        landings_since(&jj, &store, &covered, &tip).unwrap(),
        [
            (base_at + 2 * DAY + 60) * 1_000,
            (base_at + 2 * DAY) * 1_000
        ],
        "each landing once, the merge's at its landing, not its second parent's authoring"
    );
    assert_eq!(
        landings_since(&jj, &store, &merged, &tip).unwrap(),
        [(base_at + 2 * DAY + 60) * 1_000]
    );
    assert!(landings_since(&jj, &store, &tip, &tip).unwrap().is_empty());
}

#[test]
#[serial_test::serial(jj)]
fn immutable_main_ancestry_preserves_a_split_operation_log() {
    let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    cairn_core_base::jj::tests::init_project(project.path());
    let jj = cairn_core_base::jj::environment(&bin, home.path());
    let store =
        cairn_core_base::jj::coordinate_repository(&jj, home.path(), project.path()).unwrap();
    let head = cairn_core_base::jj::bookmark_commit(&jj, &store, "main").unwrap();
    let before = first_parent_ancestry(&jj, &store, &head).unwrap();
    let cairn_vcs::SettledOperation::Single(operation) =
        cairn_vcs::settled_operation(&store).unwrap()
    else {
        panic!("fixture is settled");
    };
    for name in ["left-read", "right-read"] {
        jj.run(
            &store,
            &[
                "--at-op",
                &operation,
                "bookmark",
                "create",
                "-r",
                &head,
                name,
                "--ignore-working-copy",
            ],
            "fork main ancestry fixture",
        )
        .unwrap();
    }
    assert!(jj.pin_settled_read(&store).is_err());
    let after = first_parent_ancestry(&jj, &store, &head).unwrap();
    assert_eq!(after.depth, before.depth);
    assert!(
        matches!(cairn_vcs::settled_operation(&store).unwrap(), cairn_vcs::SettledOperation::Split(heads) if heads.len() == 2)
    );
}
