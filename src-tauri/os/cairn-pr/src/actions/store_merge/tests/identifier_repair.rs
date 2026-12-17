//! The identifier repair end to end on a store backed by a remote: a merge
//! outside Cairn leaves a `NEXT_` migration and a `Version NEXT` heading on
//! `main`, and the repair binds them in one landed commit.

use super::*;
use cairn_core::internal::orchestrator::landing::{bind::BIND_SUBJECT, repair};

const PROJECT: &str = "proj-1";
const DIR: &str = "migrations";
const PROTOCOL: &str = "protocol.rs";
const CONFIG: &str = "landing:\n  identifiers:\n    migration:\n      kind: numbered-file\n      directory: migrations\n      width: 4\n    executor-protocol:\n      kind: version-heading\n      file: protocol.rs\n      anchor: EXECUTOR_PROTOCOL_VERSION\n";
const ROWID_SQL: &str = "CREATE TABLE placements (id INTEGER PRIMARY KEY);\n";

fn protocol(headings: &[&str]) -> String {
    let block = headings
        .iter()
        .map(|heading| format!("/// Version {heading}.\n"))
        .collect::<Vec<_>>()
        .join("///\n");
    format!(
        "{block}pub const EXECUTOR_PROTOCOL_VERSION: u32 = derived::EXECUTOR_PROTOCOL_VERSION;\n"
    )
}

/// A project whose base declares the identifier rules and holds migration
/// 0001 and protocol version 1.
async fn fixture(bin: &str) -> MergeFixture {
    let first = format!("{DIR}/0001_first.sql");
    let base_protocol = protocol(&["1 a"]);
    setup_clean_merge_seeded(
        bin,
        cairn_core::internal::services::RealGitClient,
        &[
            (".cairn/config.yaml", CONFIG),
            (&first, "SELECT 1;\n"),
            (PROTOCOL, &base_protocol),
        ],
    )
    .await
}

/// Commit `files` onto origin's `main` from a clone of its own, as a merge on
/// GitHub would. Returns the new commit.
fn merge_on_github(fx: &MergeFixture, files: &[(&str, &str)]) -> String {
    let clone = tempfile::tempdir().unwrap();
    let checkout = clone.path().join("outside");
    git(
        clone.path(),
        &["clone", "-q", &fx.origin_path.to_string_lossy(), "outside"],
    );
    git(&checkout, &["config", "user.email", "o@e.com"]);
    git(&checkout, &["config", "user.name", "O"]);
    for (name, content) in files {
        std::fs::write(checkout.join(name), content).unwrap();
    }
    git(&checkout, &["add", "-A"]);
    git(&checkout, &["commit", "-q", "-m", "merged on GitHub"]);
    git(&checkout, &["push", "-q", "origin", "main"]);
    git_stdout(&checkout, &["rev-parse", "HEAD"])
}

/// The store takes origin's `main`, as the base-branch poll does once it sees
/// origin ahead.
fn take_origin_main(fx: &MergeFixture, commit: &str) {
    git(fx._proj.path(), &["fetch", "-q", "origin", "main"]);
    let local = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let (recorded, _) = cairn_vcs::recorded_origin_bookmark(&fx.store, "main").unwrap();
    cairn_vcs::record_origin_bookmarks(
        &fx.store,
        &[cairn_vcs::OriginRecord {
            branch: "main".to_string(),
            expected: recorded,
            target: Some(commit.to_string()),
            advance_local_from: Some(vec![local]),
        }],
        "test: take origin's main",
    )
    .unwrap();
    assert_eq!(
        cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
        Some(commit)
    );
}

fn show(fx: &MergeFixture, rev: &str, path: &str) -> String {
    git_stdout(&fx.origin_path, &["show", &format!("{rev}:{path}")])
}

fn names_in(fx: &MergeFixture, rev: &str) -> Vec<String> {
    git_stdout(
        &fx.origin_path,
        &["ls-tree", "--name-only", rev, &format!("{DIR}/")],
    )
    .lines()
    .map(|line| line.trim_start_matches(&format!("{DIR}/")).to_string())
    .collect()
}

fn bind_commits(fx: &MergeFixture) -> Vec<String> {
    git_stdout(&fx.origin_path, &["log", "--format=%H %s", "main"])
        .lines()
        .filter_map(|line| line.split_once(' '))
        .filter(|(_, subject)| subject.starts_with(BIND_SUBJECT))
        .map(|(commit, _)| commit.to_string())
        .collect()
}

/// An outside merge carrying a NEXT migration and a NEXT heading: the
/// observation path binds both to the next free values in one commit on top
/// of the merge, the migration byte-identical, and looking again (at the
/// repaired tip, or the same tip twice) repairs nothing more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_outside_merge_carrying_next_identifiers_is_bound_once() {
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let repo = fx._proj.path().to_path_buf();
    let merged_protocol = protocol(&["1 a", "NEXT (cairn/8783) b"]);
    let next = format!("{DIR}/NEXT_rowid.sql");
    let merged = merge_on_github(&fx, &[(&next, ROWID_SQL), (PROTOCOL, &merged_protocol)]);
    take_origin_main(&fx, &merged);

    for _ in 0..3 {
        repair::check(&fx.orch, &fx.orch.db.local, PROJECT, &repo, "main").await;
    }

    let binds = bind_commits(&fx);
    assert_eq!(binds.len(), 1, "exactly one bind commit: {binds:?}");
    let bind = &binds[0];
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), *bind);
    assert_eq!(
        cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
        Some(bind.as_str())
    );
    assert_eq!(parents_of(&fx, bind), vec![merged.clone()]);
    assert_eq!(names_in(&fx, bind), ["0001_first.sql", "0002_rowid.sql"]);
    assert_eq!(
        show(&fx, bind, &format!("{DIR}/0002_rowid.sql")),
        show(&fx, &merged, &next),
        "the migration moved byte-identical"
    );
    assert_eq!(
        show(&fx, bind, PROTOCOL),
        merged_protocol
            .replace("Version NEXT", "Version 2")
            .trim_end()
    );
}

/// A landing already in flight takes migration 0002 and version 2 between the
/// repair's seal and its landing: the sealed commit is stale, nothing of it
/// lands, and the repair binds the next free values after that landing's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_repair_raced_by_a_landing_binds_past_its_numbers() {
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let repo = fx._proj.path().to_path_buf();
    let next = format!("{DIR}/NEXT_rowid.sql");
    let merged = merge_on_github(
        &fx,
        &[
            (&next, ROWID_SQL),
            (PROTOCOL, &protocol(&["1 a", "NEXT b"])),
        ],
    );
    take_origin_main(&fx, &merged);

    let landed_first = format!("{DIR}/0002_landed.sql");
    let raced_protocol = protocol(&["1 a", "2 (cairn/2) landed", "NEXT b"]);
    let racer = {
        let origin = fx.origin_path.clone();
        let landed_first = landed_first.clone();
        let raced_protocol = raced_protocol.clone();
        move || {
            let clone = tempfile::tempdir().unwrap();
            let checkout = clone.path().join("racer");
            git(
                clone.path(),
                &["clone", "-q", &origin.to_string_lossy(), "racer"],
            );
            git(&checkout, &["config", "user.email", "r@e.com"]);
            git(&checkout, &["config", "user.name", "R"]);
            std::fs::write(checkout.join(&landed_first), "SELECT 2;\n").unwrap();
            std::fs::write(checkout.join(PROTOCOL), &raced_protocol).unwrap();
            git(&checkout, &["add", "-A"]);
            git(&checkout, &["commit", "-q", "-m", "in-flight landing"]);
            git(&checkout, &["push", "-q", "origin", "main"]);
        }
    };
    *repair::AFTER_SEAL.lock().unwrap() = Some(Box::new(racer));

    let outcome =
        repair::repair(&fx.orch, &fx.orch.db.local, PROJECT, &repo, "main", &merged).await;
    let repair::Repair::Landed {
        commit, base, plan, ..
    } = outcome
    else {
        panic!("the repair lands after the race: {outcome:?}");
    };
    assert_ne!(base, merged, "sealed again on the raced tip");
    assert_eq!(parents_of(&fx, &commit), vec![base.clone()]);
    assert_eq!(plan.summary(), "migration 0003_rowid, executor-protocol 3");
    assert_eq!(
        names_in(&fx, &commit),
        ["0001_first.sql", "0002_landed.sql", "0003_rowid.sql"]
    );
    assert_eq!(
        show(&fx, &commit, PROTOCOL),
        raced_protocol
            .replace("Version NEXT", "Version 3")
            .trim_end()
    );
    assert_eq!(bind_commits(&fx), vec![commit]);
}
