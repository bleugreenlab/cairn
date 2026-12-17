use super::*;
use jj_lib::git::{self, GitImportOptions};
use jj_lib::workspace::Workspace;
use std::process::Command;

fn git(dir: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_AUTHOR_DATE", "2026-01-01T00:00:00Z")
        .env("GIT_COMMITTER_DATE", "2026-01-01T00:00:00Z")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

fn commit_all(dir: &Path, message: &str) -> String {
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-qm", message]);
    git(dir, &["rev-parse", "HEAD"])
}

fn lines(range: std::ops::Range<usize>, tag: &str) -> String {
    range.map(|n| format!("{tag} {n}\n")).collect()
}

/// The graph every test reads:
///
/// ```text
/// c0 ─ c1 ─ c2 ─ merge     (main)
///   ╲ f1 ─ f2 ╱            (feature)
/// ```
///
/// `c0` adds `a.txt` (ten lines) and `b.txt`; `c1` edits `b.txt`; `c2`
/// rewrites the first five lines of `a.txt`; `f1` and `f2` add and edit
/// `dir/c.txt`.
struct Fixture {
    dir: tempfile::TempDir,
    c0: String,
    c1: String,
    c2: String,
    f1: String,
    f2: String,
    merge: String,
}

async fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    git(path, &["init", "-q", "-b", "main"]);
    git(path, &["config", "user.email", "test@cairn.local"]);
    git(path, &["config", "user.name", "Cairn Test"]);
    std::fs::write(path.join("a.txt"), lines(1..11, "original")).unwrap();
    std::fs::write(path.join("b.txt"), "b\n").unwrap();
    let c0 = commit_all(path, "c0: seed");
    std::fs::write(path.join("b.txt"), "b edited\n").unwrap();
    let c1 = commit_all(path, "c1: edit b");
    let rewritten = lines(1..6, "rewritten") + &lines(6..11, "original");
    std::fs::write(path.join("a.txt"), rewritten).unwrap();
    let c2 = commit_all(path, "c2: rewrite half of a\n\nbody line");
    git(path, &["checkout", "-q", "-b", "feature", &c0]);
    std::fs::create_dir_all(path.join("dir")).unwrap();
    std::fs::write(path.join("dir/c.txt"), "c\n").unwrap();
    let f1 = commit_all(path, "f1: add c");
    std::fs::write(path.join("dir/c.txt"), "c edited\n").unwrap();
    std::fs::write(path.join("dir/new.txt"), "added\n").unwrap();
    let f2 = commit_all(path, "f2: edit c");
    git(path, &["checkout", "-q", "main"]);
    git(
        path,
        &["merge", "-q", "--no-ff", "-m", "merge feature", "feature"],
    );
    let merge = git(path, &["rev-parse", "HEAD"]);
    init_store(path).await;
    Fixture {
        dir,
        c0,
        c1,
        c2,
        f1,
        f2,
        merge,
    }
}

async fn init_store(path: &Path) {
    let settings = crate::jj_settings(None).unwrap();
    let (_, repo) = Workspace::init_external_git(&settings, path, &path.join(".git"))
        .await
        .unwrap();
    let mut tx = repo.start_transaction();
    git::import_refs(
        tx.repo_mut(),
        &GitImportOptions {
            abandon_unreachable_commits: false,
            record_synthetic_predecessors: false,
            remote_auto_track_bookmarks: HashMap::new(),
        },
    )
    .await
    .unwrap();
    tx.commit("import fixture").await.unwrap();
}

const LIMIT: Duration = Duration::from_secs(30);

fn ids(page: &LogPage) -> Vec<&str> {
    page.entries.iter().map(|e| e.commit_id.as_str()).collect()
}

#[tokio::test]
async fn ancestry_reports_fork_point_containment_and_both_counts() {
    let f = fixture().await;
    let diverged = ancestry(f.dir.path(), &f.c2, &f.f2, 10_000, LIMIT)
        .await
        .unwrap();
    assert_eq!(diverged.merge_base.as_deref(), Some(f.c0.as_str()));
    assert!(!diverged.from_in_to && !diverged.to_in_from);

    let merged = ancestry(f.dir.path(), &f.f2, &f.merge, 10_000, LIMIT)
        .await
        .unwrap();
    assert_eq!(merged.merge_base.as_deref(), Some(f.f2.as_str()));
    assert!(merged.from_in_to, "the merge contains the feature tip");
    assert!(!merged.to_in_from);
    assert_eq!(merged.ahead.count, 3, "c1, c2 and the merge");
    assert_eq!(merged.behind.count, 0);

    let capped = ancestry(f.dir.path(), &f.f2, &f.merge, 2, LIMIT)
        .await
        .unwrap();
    assert!(!capped.behind.capped);
}

/// The candidates an ambiguous prefix could mean are every visible commit
/// under it, in either case.
#[tokio::test]
async fn commits_with_prefix_names_every_visible_commit_under_it() {
    let f = fixture().await;
    let path = f.dir.path();
    let (shown, total) = commits_with_prefix(path, &f.c2[..12].to_ascii_uppercase(), 5, LIMIT)
        .await
        .unwrap();
    assert_eq!(total, 1);
    assert_eq!(shown[0].commit_id, f.c2);
    assert_eq!(shown[0].subject(), "c2: rewrite half of a");
    let known = [&f.c0, &f.c1, &f.c2, &f.f1, &f.f2, &f.merge];
    for id in known {
        let prefix = &id[..1];
        let (shown, total) = commits_with_prefix(path, prefix, 20, LIMIT).await.unwrap();
        assert_eq!(total, shown.len());
        assert!(shown.iter().all(|info| info.commit_id.starts_with(prefix)));
        for expected in known.iter().filter(|known| known.starts_with(prefix)) {
            assert!(shown.iter().any(|info| &&info.commit_id == expected));
        }
    }
}

#[tokio::test]
async fn an_unknown_commit_is_an_error_not_a_panic() {
    let f = fixture().await;
    let unknown = "0123456789abcdef0123456789abcdef01234567";
    assert_eq!(
        ancestry(f.dir.path(), unknown, &f.merge, 10, LIMIT).await,
        Err(HistoryError::UnknownCommit(unknown.to_string()))
    );
    assert_eq!(
        ancestry(f.dir.path(), "not-hex", &f.merge, 10, LIMIT).await,
        Err(HistoryError::UnknownCommit("not-hex".to_string()))
    );
}

#[tokio::test]
async fn log_walks_the_full_dag_newest_first_and_pages() {
    let f = fixture().await;
    let query = |from: Option<&str>, path: Option<&str>, limit, offset| LogQuery {
        to: f.merge.clone(),
        from: from.map(str::to_string),
        path: path.map(str::to_string),
        limit,
        offset,
    };
    let all = log(f.dir.path(), query(None, None, 30, 0), LIMIT)
        .await
        .unwrap();
    assert_eq!(all.entries.len(), 6, "every commit except jj's root");
    assert_eq!(all.entries[0].commit_id, f.merge);
    assert_eq!(all.entries[0].parents, vec![f.c2.clone(), f.f2.clone()]);
    assert_eq!(all.entries.last().unwrap().commit_id, f.c0);
    assert!(!all.more);

    let page = log(f.dir.path(), query(None, None, 2, 1), LIMIT)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 2);
    assert_eq!(page.entries[0].commit_id, all.entries[1].commit_id);
    assert!(page.more);

    let range = log(f.dir.path(), query(Some(&f.c2), None, 30, 0), LIMIT)
        .await
        .unwrap();
    let mut range_ids = ids(&range);
    range_ids.sort();
    let mut expected = vec![f.merge.as_str(), f.f1.as_str(), f.f2.as_str()];
    expected.sort();
    assert_eq!(
        range_ids, expected,
        "c2..merge is the merge and the side branch"
    );
    let subject = all
        .entries
        .iter()
        .find(|entry| entry.commit_id == f.c2)
        .unwrap();
    assert_eq!(subject.subject(), "c2: rewrite half of a");
    assert_eq!(subject.author_name, "Cairn Test");
}

#[tokio::test]
async fn a_path_filter_skips_commits_that_do_not_touch_the_path() {
    let f = fixture().await;
    let query = |path: &str, from: Option<&str>| LogQuery {
        to: f.merge.clone(),
        from: from.map(str::to_string),
        path: Some(path.to_string()),
        limit: 30,
        offset: 0,
    };
    let a = log(f.dir.path(), query("a.txt", None), LIMIT)
        .await
        .unwrap();
    assert_eq!(ids(&a), vec![f.c2.as_str(), f.c0.as_str()]);
    let bounded = log(f.dir.path(), query("a.txt", Some(&f.c0)), LIMIT)
        .await
        .unwrap();
    assert_eq!(ids(&bounded), vec![f.c2.as_str()]);
    let directory = log(f.dir.path(), query("dir/", None), LIMIT).await.unwrap();
    assert_eq!(ids(&directory), vec![f.f2.as_str(), f.f1.as_str()]);
    let b = log(f.dir.path(), query("b.txt", None), LIMIT)
        .await
        .unwrap();
    assert_eq!(ids(&b), vec![f.c1.as_str(), f.c0.as_str()]);

    let report = planned_path_changes(
        f.dir.path(),
        &f.c1,
        &f.c2,
        "Edit `a.txt:2:3` and file:b.txt. Also `missing.rs`.",
        LIMIT,
    )
    .await
    .unwrap();
    assert_eq!(report.named_files, vec!["a.txt", "b.txt"]);
    assert_eq!(report.range_commit_count, 1);
    assert_eq!(report.written_commit.commit_id, f.c1);
    assert_eq!(report.written_commit.committer_time, 1767225600);
    assert_eq!(report.changed_files.len(), 1);
    assert_eq!(report.changed_files[0].path, "a.txt");
    assert_eq!(report.changed_files[0].commits[0].commit_id, f.c2);
    assert_eq!(report.changed_files[0].omitted_commits, 0);
    let unchanged = planned_path_changes(f.dir.path(), &f.c2, &f.c2, "`a.txt`", LIMIT)
        .await
        .unwrap();
    assert!(unchanged.changed_files.is_empty());
    assert_eq!(unchanged.range_commit_count, 0);
    let absent = planned_path_changes(f.dir.path(), &f.c0, &f.merge, "file:dir/", LIMIT)
        .await
        .unwrap();
    assert!(
        absent.named_files.is_empty(),
        "directory did not exist when written"
    );
    assert_eq!(absent.range_commit_count, 5);
    let directory =
        planned_path_changes(f.dir.path(), &f.f1, &f.f2, "file:dir/ and `c.txt`", LIMIT)
            .await
            .unwrap();
    assert_eq!(directory.named_files, vec!["dir/c.txt", "dir/new.txt"]);
    assert_eq!(directory.changed_files.len(), 2);
    assert_eq!(directory.changed_files[0].commits[0].commit_id, f.f2);
    assert_eq!(directory.changed_files[1].path, "dir/new.txt");
    assert_eq!(directory.changed_files[1].commits[0].commit_id, f.f2);
}

#[tokio::test]
async fn annotate_attributes_a_half_rewritten_file_line_by_line() {
    let f = fixture().await;
    let blame = annotate(f.dir.path(), &f.merge, "a.txt", 1 << 20, LIMIT)
        .await
        .unwrap();
    assert_eq!(blame.lines.len(), 10);
    for (index, line) in blame.lines.iter().enumerate() {
        let number = index + 1;
        if number <= 5 {
            assert_eq!(line.commit_id, f.c2, "line {number}");
            assert_eq!(line.text, format!("rewritten {number}"));
        } else {
            assert_eq!(line.commit_id, f.c0, "line {number}");
            assert_eq!(line.text, format!("original {number}"));
        }
        assert_eq!(line.original_line, number);
    }
    assert_eq!(blame.commits.len(), 2);
    assert_eq!(blame.commits[&f.c2].subject(), "c2: rewrite half of a");
}

#[tokio::test]
async fn annotate_refuses_what_it_should_not_attribute() {
    let f = fixture().await;
    assert!(matches!(
        annotate(f.dir.path(), &f.merge, "missing.txt", 1 << 20, LIMIT).await,
        Err(HistoryError::PathAbsent { .. })
    ));
    assert!(matches!(
        annotate(f.dir.path(), &f.merge, "dir", 1 << 20, LIMIT).await,
        Err(HistoryError::Refused(_))
    ));
    assert!(matches!(
        annotate(f.dir.path(), &f.merge, "a.txt", 8, LIMIT).await,
        Err(HistoryError::Refused(_))
    ));
}

/// The path a compiler prints is relative to its own workspace, so it is a
/// tracked path with its leading directories missing. One tracked file ending
/// in it is that file; several are named rather than guessed between.
#[tokio::test]
async fn annotate_reads_a_missing_path_as_the_one_tracked_file_ending_in_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    git(path, &["init", "-q", "-b", "main"]);
    git(path, &["config", "user.email", "test@cairn.local"]);
    git(path, &["config", "user.name", "Cairn Test"]);
    let checks = path.join("src-tauri/os/cairn-core/src/execution");
    std::fs::create_dir_all(&checks).unwrap();
    std::fs::write(checks.join("checks.rs"), lines(1..4, "check")).unwrap();
    for twin in ["one", "two"] {
        std::fs::create_dir_all(path.join(twin)).unwrap();
        std::fs::write(path.join(twin).join("mod.rs"), "twin\n").unwrap();
    }
    let head = commit_all(path, "seed");
    init_store(path).await;

    let blame = annotate(
        path,
        &head,
        "os/cairn-core/src/execution/checks.rs",
        1 << 20,
        LIMIT,
    )
    .await
    .unwrap();
    assert_eq!(
        blame.path,
        "src-tauri/os/cairn-core/src/execution/checks.rs"
    );
    assert_eq!(blame.lines.len(), 3);
    assert_eq!(blame.lines[0].text, "check 1");

    match annotate(path, &head, "mod.rs", 1 << 20, LIMIT).await {
        Err(HistoryError::PathAmbiguous {
            candidates, total, ..
        }) => {
            assert_eq!(candidates, ["one/mod.rs", "two/mod.rs"]);
            assert_eq!(total, 2);
        }
        other => panic!("an ambiguous suffix names its candidates: {other:?}"),
    }
    assert!(matches!(
        annotate(path, &head, "execution/nope.rs", 1 << 20, LIMIT).await,
        Err(HistoryError::PathAbsent { .. })
    ));
}

#[tokio::test]
async fn a_walk_past_its_deadline_times_out_instead_of_answering_partially() {
    let f = fixture().await;
    assert_eq!(
        annotate(f.dir.path(), &f.merge, "a.txt", 1 << 20, Duration::ZERO).await,
        Err(HistoryError::TimedOut {
            limit: Duration::ZERO
        })
    );
}

/// A path that never matches walks the whole range without yielding a single
/// entry, so the deadline must be consulted per commit walked, not per commit
/// returned; otherwise a typo'd path is an unbounded walk.
#[tokio::test]
async fn a_path_that_never_matches_is_still_bounded_by_the_deadline() {
    let f = fixture().await;
    let query = |offset| LogQuery {
        to: f.merge.clone(),
        from: None,
        path: Some("no/such/path".to_string()),
        limit: 30,
        offset,
    };
    assert_eq!(
        log(f.dir.path(), query(0), LIMIT).await.unwrap().entries,
        Vec::new()
    );
    assert!(matches!(
        log(f.dir.path(), query(0), Duration::ZERO).await,
        Err(HistoryError::TimedOut { .. })
    ));
}

#[tokio::test]
async fn indexed_containment_distinguishes_descendants_siblings_and_missing_objects() {
    let fx = fixture().await;
    let path = fx.dir.path();
    assert!(contains(path, &fx.c0, &fx.merge).await.unwrap());
    assert!(contains(path, &fx.f2, &fx.merge).await.unwrap());
    assert!(contains(path, &fx.c2, &fx.c2).await.unwrap());
    assert!(!contains(path, &fx.merge, &fx.c0).await.unwrap());
    assert!(!contains(path, &fx.c2, &fx.f2).await.unwrap());
    assert!(matches!(
        contains(path, &"f".repeat(40), &fx.merge).await,
        Err(HistoryError::UnknownCommit(_))
    ));
}

#[test]
fn planned_paths_parse_coordinates_and_resolve_exact_or_unique_suffix() {
    let tokens = planned_tokens(
        "`a.rs:12:4` file:src/ `not code here` https://example.org `../bad.rs` `foo()`",
    );
    assert_eq!(tokens, BTreeSet::from(["a.rs".into(), "src".into()]));
    let files = BTreeSet::from([
        "a.rs".into(),
        "src/a.rs".into(),
        "src/b.rs".into(),
        "other/b.rs".into(),
        "nested/unique/c.rs".into(),
    ]);
    assert_eq!(
        resolve_planned_files(&BTreeSet::from(["a.rs".into()]), &files),
        vec!["a.rs"]
    );
    assert!(resolve_planned_files(&BTreeSet::from(["b.rs".into()]), &files).is_empty());
    assert_eq!(
        resolve_planned_files(&BTreeSet::from(["unique".into()]), &files),
        vec!["nested/unique/c.rs"]
    );
    assert_eq!(
        resolve_planned_files(&BTreeSet::from(["src".into(), "src/a.rs".into()]), &files),
        vec!["src/a.rs", "src/b.rs"]
    );
}

#[test]
fn large_receipt_persists_with_cairn_settings_at_capacity() {
    futures::executor::block_on(async {
        use jj_lib::backend::CommitId;
        use jj_lib::object_id::ObjectId;
        use jj_lib::op_store::RefTarget;
        use jj_lib::ref_name::RefName;
        use jj_lib::repo::Repo;
        let fixture = fixture().await;
        fn bytes(path: &Path) -> u64 {
            std::fs::read_dir(path)
                .unwrap()
                .map(|entry| {
                    let path = entry.unwrap().path();
                    if path.is_dir() {
                        bytes(&path)
                    } else {
                        std::fs::metadata(path).unwrap().len()
                    }
                })
                .sum()
        }
        let extras = fixture.dir.path().join(".jj/repo/store/extra");
        for count in [300 * 65, 32_768] {
            let extras_before = bytes(&extras);
            let started = std::time::Instant::now();
            let repo = crate::load_repo_at_head(fixture.dir.path()).await.unwrap();
            let parent = repo
                .store()
                .get_commit(&CommitId::try_from_hex(&fixture.merge).unwrap())
                .unwrap();
            let expected = (1..=count)
                .map(|n| CommitId::try_from_hex(format!("{n:040x}")).unwrap())
                .collect::<Vec<_>>();
            let mut tx = repo.start_transaction();
            let commit = tx
                .repo_mut()
                .new_commit(vec![parent.id().clone()], parent.tree())
                .set_description(format!("capacity {count}"))
                .set_predecessors(expected.clone())
                .write()
                .await
                .unwrap();
            let id = commit.id().clone();
            tx.repo_mut()
                .set_local_bookmark_target(RefName::new("capacity"), RefTarget::normal(id.clone()));
            tx.commit("persist capacity receipt").await.unwrap();
            drop(commit);
            drop(repo);
            let reopened = crate::load_repo_at_head(fixture.dir.path()).await.unwrap();
            assert_eq!(
                reopened
                    .store()
                    .get_commit(&id)
                    .unwrap()
                    .store_commit()
                    .predecessors,
                expected
            );
            use jj_lib::stacked_table::{TableSegment, TableStore};
            let table = TableStore::load(extras.clone(), 20).get_head().unwrap();
            let encoded_extras = table.get_value(id.as_bytes()).unwrap().len();
            eprintln!("receipt count={count} encoded_extras_bytes={encoded_extras}");
            let encoded = git(fixture.dir.path(), &["cat-file", "-s", &id.hex()]);
            eprintln!(
                "receipt count={count} extra_table_bytes_delta={}",
                bytes(&extras) - extras_before
            );
            eprintln!(
                "receipt count={count} git_commit_bytes={encoded} construct_and_reopen={:?}",
                started.elapsed()
            );
        }
    });
}
