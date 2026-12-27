use cairn_core::upstream_contributions::ledger::*;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::storage::fork_ledger::{self as store, Cursor, Mark, Method, NewMark, Source};
use cairn_db::storage::upstream_contributions::{self as contributions, ContributionRow};
use cairn_vcs::jj::StoreGit;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

fn git(repo: &Path, args: &[&str]) -> String {
    let out = cairn_platform::env::git()
        .current_dir(repo)
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

fn commit(repo: &Path, path: &str, body: &str) -> String {
    fs::write(repo.join(path), body).unwrap();
    git(repo, &["add", path]);
    git(repo, &["commit", "-m", path]);
    git(repo, &["rev-parse", "HEAD"])
}

struct Fixture {
    root: tempfile::TempDir,
    repo: PathBuf,
    store: PathBuf,
    base: String,
    l1: String,
    l2: String,
    l3: String,
    edited: String,
    squash: String,
    cherry_pick: String,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let repo = root.path().join("checkout");
        let store = root.path().join("store");
        fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-b", "main"]);
        git(&repo, &["config", "user.name", "Ledger test"]);
        git(&repo, &["config", "user.email", "ledger@example.invalid"]);
        git(&repo, &["config", "commit.gpgSign", "false"]);
        git(&repo, &["config", "gc.auto", "0"]);
        let base = commit(&repo, "base", "base\n");
        let l1 = commit(&repo, "one", "one\n");
        let l2 = commit(&repo, "two", "two\n");
        let l3 = commit(&repo, "three", "three\n");
        let edited = commit(&repo, "edited", "fork version\n");
        git(&repo, &["checkout", "-b", "upstream", &base]);
        git(&repo, &["cherry-pick", "--no-commit", &l1, &l2]);
        git(&repo, &["commit", "-m", "Squash one and two"]);
        let squash = git(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["cherry-pick", &l3]);
        let cherry_pick = git(&repo, &["rev-parse", "HEAD"]);
        commit(&repo, "edited", "upstream version\n");
        git(&repo, &["checkout", "main"]);
        git(
            &repo,
            &[
                "merge",
                "--no-ff",
                "-X",
                "ours",
                "-m",
                "Sync upstream",
                "upstream",
            ],
        );
        let pointer = store.join(".jj/repo/store");
        fs::create_dir_all(&pointer).unwrap();
        fs::write(
            pointer.join("git_target"),
            repo.join(".git").as_os_str().as_encoded_bytes(),
        )
        .unwrap();
        Self {
            root,
            repo,
            store,
            base,
            l1,
            l2,
            l3,
            edited,
            squash,
            cherry_pick,
        }
    }

    fn history(&self) -> History {
        let h = self.tips();
        let fork = git(&self.repo, &["rev-parse", "main"]);
        assert!(h.git.is_ancestor(&h.upstream, &fork).unwrap());
        h
    }

    fn tips(&self) -> History {
        History::read(
            StoreGit::of(&self.store).unwrap(),
            &git(&self.repo, &["rev-parse", "main"]),
            git(&self.repo, &["rev-parse", "upstream"]),
        )
        .unwrap()
    }

    async fn reopen(&self, db: LocalDb) -> LocalDb {
        drop(db);
        LocalDb::open_migrated_for_test(self.root.path().join("ledger.db"))
            .await
            .unwrap()
    }

    fn sources(&self) -> Vec<Source> {
        [&self.l1, &self.l2]
            .into_iter()
            .map(|id| Source {
                fork_commit: id.clone(),
                issue_id: None,
            })
            .collect()
    }

    async fn db(&self) -> LocalDb {
        let db = LocalDb::open_migrated_for_test(self.root.path().join("ledger.db"))
            .await
            .unwrap();
        for sql in [
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1)",
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','w','P','p','/tmp/ledger',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
        db
    }

    async fn contribution(
        &self,
        db: &LocalDb,
        state: &str,
        merged: Option<&str>,
    ) -> ContributionRow {
        db.execute(
            "INSERT INTO upstream_contributions
             (id,project_id,upstream_full_name,pr_number,head_repository,head_ref,base_ref,
              base_sha_at_open,provenance,state,state_observed_at_ms,merged_sha,last_known_head_sha,created_at_ms)
             VALUES('c','p','owner/repo',42,'fork/repo','feature','main',?1,'opened',?2,1,?3,?4,1)",
            cairn_db::turso::params![self.base.clone(), state.to_owned(), merged.map(str::to_owned), self.l2.clone()],
        ).await.unwrap();
        contributions::get(db, "c").await.unwrap().unwrap()
    }
}

async fn scan_fixture(f: &Fixture, db: &LocalDb) -> Result<(), String> {
    scan_history(db, "p", "owner/repo", "main".into(), f.history()).await
}

async fn scan_tips(f: &Fixture, db: &LocalDb) -> Result<(), String> {
    scan_history(db, "p", "owner/repo", "main".into(), f.tips()).await
}

async fn live(db: &LocalDb, commit: &str) -> Option<Mark> {
    store::live_mark(db, "p", commit).await.unwrap()
}

async fn evidence(db: &LocalDb, commit: &str) -> (String, String) {
    let mark = live(db, commit).await.expect("landing is marked");
    (mark.method, mark.upstream_sha)
}

async fn scanned_through(db: &LocalDb) -> String {
    store::cursor(db, "p")
        .await
        .unwrap()
        .unwrap()
        .scanned_through
}

async fn mark_rows(db: &LocalDb) -> i64 {
    db.query_opt("SELECT count(*) FROM fork_landing_upstreams", (), |r| {
        r.i64(0)
    })
    .await
    .unwrap()
    .unwrap()
}

async fn fork_reapplies_upstream_patch(
    f: &Fixture,
    db: &LocalDb,
    padding: usize,
) -> (String, String) {
    git(&f.repo, &["checkout", "upstream"]);
    let upstream_change = commit(&f.repo, "upstream-change", "upstream change\n");
    for i in 0..padding {
        commit(&f.repo, "padding", &format!("{i}\n"));
    }
    git(&f.repo, &["branch", "-f", "main", &f.base]);
    git(&f.repo, &["checkout", "main"]);
    git(&f.repo, &["merge", "--ff-only", "upstream"]);
    git(&f.repo, &["revert", "--no-edit", &upstream_change]);
    let reverted = git(&f.repo, &["rev-parse", "HEAD"]);
    let landing = commit(&f.repo, "upstream-change", "upstream change\n");
    let h = f.history();
    assert_eq!(h.commits, [landing.as_str(), reverted.as_str()]);
    assert!(store::mark_upstreamed(
        db,
        NewMark {
            project_id: "p",
            fork_commit: &reverted,
            issue_id: None,
            contribution_id: None,
            upstream_full_name: "owner/repo",
            upstream_sha: &upstream_change,
            method: Method::Manual,
            evidence: "Exclude the revert from patch comparison",
            marked_by: "operator",
            marked_at_ms: 1,
        },
    )
    .await
    .unwrap());
    (landing, upstream_change)
}

#[tokio::test]
async fn scan_matches_reapplied_patch_at_synced_upstream_tip() {
    let f = Fixture::new();
    let db = f.db().await;
    let (landing, upstream_change) = fork_reapplies_upstream_patch(&f, &db, 0).await;
    scan_fixture(&f, &db).await.unwrap();
    assert_eq!(
        evidence(&db, &landing).await,
        (Method::PatchId.as_str().to_owned(), upstream_change)
    );
}

#[tokio::test]
async fn scan_matches_reapplied_patch_after_upstream_advances() {
    let f = Fixture::new();
    let db = f.db().await;
    let (landing, upstream_change) = fork_reapplies_upstream_patch(&f, &db, 0).await;
    git(&f.repo, &["checkout", "upstream"]);
    let tip = commit(&f.repo, "unrelated", "unrelated upstream change\n");

    scan_tips(&f, &db).await.unwrap();

    assert_eq!(
        evidence(&db, &landing).await,
        (Method::PatchId.as_str().to_owned(), upstream_change)
    );
    assert_eq!(scanned_through(&db).await, tip);
}

#[tokio::test]
async fn scan_retries_legacy_coverage_after_upstream_advances() {
    let f = Fixture::new();
    let db = f.db().await;
    let (landing, upstream_change) = fork_reapplies_upstream_patch(&f, &db, 0).await;
    store::advance_cursor(
        &db,
        "p",
        &Cursor {
            upstream_branch: "main".into(),
            scanned_through: upstream_change.clone(),
            scanned_at_ms: 1,
        },
        std::slice::from_ref(&landing),
        &[],
    )
    .await
    .unwrap();

    git(&f.repo, &["checkout", "upstream"]);
    commit(&f.repo, "unrelated", "unrelated upstream change\n");
    scan_tips(&f, &db).await.unwrap();

    assert_eq!(
        evidence(&db, &landing).await,
        (Method::PatchId.as_str().to_owned(), upstream_change)
    );
    let coverage = store::coverage(&db, "p").await.unwrap();
    assert!(!coverage.contains(&landing));
    assert!(coverage.contains(&format!("v2:{landing}")));
}

#[tokio::test]
async fn scan_caps_the_fallback_and_only_compares_covered_landings_with_new_commits() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let f = Fixture::new();
    let db = f.db().await;
    let (landing, _) = fork_reapplies_upstream_patch(&f, &db, 256).await;
    store::advance_cursor(
        &db,
        "p",
        &Cursor {
            upstream_branch: "main".into(),
            scanned_through: f.base.clone(),
            scanned_at_ms: 1,
        },
        &[],
        &[],
    )
    .await
    .unwrap();
    let batches = Arc::new(AtomicUsize::new(0));
    let scan = || {
        let mut h = f.tips();
        let batches = Arc::clone(&batches);
        h.after_chunk = Some(Arc::new(move || {
            batches.fetch_add(1, Ordering::Relaxed);
        }));
        scan_history(&db, "p", "owner/repo", "main".into(), h)
    };

    scan().await.unwrap();
    assert!(live(&db, &landing).await.is_none());
    assert_eq!(
        batches.swap(0, Ordering::Relaxed),
        1 + 256_usize.div_ceil(CHUNK_SIZE)
    );

    scan().await.unwrap();
    assert_eq!(batches.swap(0, Ordering::Relaxed), 0);

    git(&f.repo, &["checkout", "upstream"]);
    let tip = commit(&f.repo, "upstream-change-two", "unrelated patch\n");
    scan().await.unwrap();
    assert_eq!(batches.load(Ordering::Relaxed), 2);
    assert_eq!(scanned_through(&db).await, tip);
    assert!(live(&db, &landing).await.is_none());
}

#[tokio::test]
async fn record_marks_the_squash_sources_and_repeats_idempotently() {
    let f = Fixture::new();
    let db = f.db().await;
    let row = f.contribution(&db, "merged", Some(&f.squash)).await;
    let mut sources = f.sources();
    for source in &mut sources {
        source.issue_id = Some("source-issue".into());
    }
    db.execute(
        "UPDATE upstream_contributions SET opened_by_request_id='open-request' WHERE id='c'",
        (),
    )
    .await
    .unwrap();
    store::record_sources(&db, &row.id, &sources).await.unwrap();
    assert_eq!(contributions::pollable(&db).await.unwrap().len(), 1);
    for _ in 0..2 {
        mark_by_record(&db, &row).await.unwrap();
    }
    assert_eq!(contributions::pollable(&db).await.unwrap().len(), 1);
    assert_eq!(
        store::owed_reference_issues(&db, &row.id).await.unwrap(),
        vec!["source-issue"]
    );
    store::record_reference(&db, &row.id, "source-issue", "merged")
        .await
        .unwrap();
    assert!(contributions::pollable(&db).await.unwrap().is_empty());
    assert_eq!(
        store::live_counts(&db, "p").await.unwrap(),
        vec![("record".into(), 2)]
    );
    for source in &sources {
        let mark = live(&db, &source.fork_commit).await.unwrap();
        assert_eq!(mark.upstream_sha, f.squash);
    }
}

#[tokio::test]
async fn scan_after_sync_matches_combined_and_individual_patches_and_persists_cursor() {
    let f = Fixture::new();
    let db = f.db().await;
    let row = f.contribution(&db, "closed", None).await;
    store::record_sources(&db, &row.id, &f.sources())
        .await
        .unwrap();
    scan_fixture(&f, &db).await.unwrap();
    for landing in [&f.l1, &f.l2] {
        let mark = live(&db, landing).await.unwrap();
        assert_eq!(
            (mark.method.as_str(), mark.upstream_sha.as_str()),
            ("combined_patch_id", f.squash.as_str())
        );
    }
    let mark = live(&db, &f.l3).await.unwrap();
    assert_eq!(
        (mark.method.as_str(), mark.upstream_sha.as_str()),
        ("patch_id", f.cherry_pick.as_str())
    );
    assert!(live(&db, &f.edited).await.is_none());
    assert!(unmark_manual(
        &db,
        "p",
        &f.l3,
        "try clearing system evidence",
        "agent",
        false
    )
    .await
    .unwrap_err()
    .contains("patch_id"));
    let cursor = store::cursor(&db, "p").await.unwrap().unwrap();
    assert_eq!(
        cursor.scanned_through,
        git(&f.repo, &["rev-parse", "upstream"])
    );
    assert_eq!(
        db.execute(
            "UPDATE upstream_ledger_cursors SET scanned_at_ms=1 WHERE project_id='p'",
            ()
        )
        .await
        .unwrap(),
        1
    );
    let marked = mark_rows(&db).await;
    let coverage = store::coverage(&db, "p").await.unwrap();
    assert!(
        coverage.contains(&format!("v2:{}", f.edited)),
        "{coverage:?}"
    );
    assert!(coverage.contains(&format!("v2:{}..{}", f.base, f.l2)));

    let db = f.reopen(db).await;
    scan_fixture(&f, &db).await.unwrap();
    assert_eq!(
        store::cursor(&db, "p")
            .await
            .unwrap()
            .unwrap()
            .scanned_at_ms,
        1
    );
    assert_eq!(store::coverage(&db, "p").await.unwrap(), coverage);
    git(&f.repo, &["checkout", "upstream"]);
    let advanced = commit(&f.repo, "after-restart", "after restart\n");
    git(&f.repo, &["checkout", "main"]);
    let db = f.reopen(db).await;
    scan_tips(&f, &db).await.unwrap();
    assert_eq!(scanned_through(&db).await, advanced);
    assert_eq!(mark_rows(&db).await, marked, "nothing is marked twice");

    let h = f.tips();
    h.validate_manual("main", &f.edited, &h.upstream).unwrap();
    assert!(h.validate_manual("main", &h.upstream, &h.upstream).is_err());
    assert!(h.validate_manual("main", &f.edited, &f.l1).is_err());
    assert!(h
        .validate_manual("main", &f.edited, &"f".repeat(40))
        .is_err());

    git(&f.repo, &["branch", "-f", "upstream", &f.squash]);
    scan_fixture(&f, &db).await.unwrap();
    assert_eq!(
        store::cursor(&db, "p")
            .await
            .unwrap()
            .unwrap()
            .scanned_through,
        f.squash
    );
}

#[tokio::test]
async fn landings_and_contributions_new_since_the_cursor_get_the_full_range() {
    let f = Fixture::new();
    let db = f.db().await;
    scan_tips(&f, &db).await.unwrap();
    let first = scanned_through(&db).await;
    assert!(live(&db, &f.l1).await.is_none());

    let row = f.contribution(&db, "closed", None).await;
    store::record_sources(&db, &row.id, &f.sources())
        .await
        .unwrap();
    scan_tips(&f, &db).await.unwrap();
    for landing in [&f.l1, &f.l2] {
        assert_eq!(
            evidence(&db, landing).await,
            ("combined_patch_id".into(), f.squash.clone())
        );
    }
    assert_eq!(scanned_through(&db).await, first);

    git(&f.repo, &["checkout", "upstream"]);
    let early = commit(&f.repo, "early", "early\n");
    let late = commit(&f.repo, "late", "late\n");
    git(&f.repo, &["checkout", "main"]);
    scan_tips(&f, &db).await.unwrap();
    assert_eq!(scanned_through(&db).await, late);

    git(&f.repo, &["cherry-pick", &late]);
    let repeats_late = git(&f.repo, &["rev-parse", "HEAD"]);
    let db = f.reopen(db).await;
    scan_tips(&f, &db).await.unwrap();
    assert_eq!(
        evidence(&db, &repeats_late).await,
        ("patch_id".into(), late.clone())
    );

    git(&f.repo, &["cherry-pick", &early]);
    let repeats_early = git(&f.repo, &["rev-parse", "HEAD"]);
    git(&f.repo, &["checkout", "upstream"]);
    let advanced = commit(&f.repo, "advanced", "advanced\n");
    git(&f.repo, &["checkout", "main"]);
    let db = f.reopen(db).await;
    scan_tips(&f, &db).await.unwrap();
    assert_eq!(
        evidence(&db, &repeats_early).await,
        ("patch_id".into(), early)
    );
    assert_eq!(scanned_through(&db).await, advanced);
    let coverage = store::coverage(&db, "p").await.unwrap();
    assert!(coverage.contains(&format!("v2:{}", f.edited)));
    assert!(
        !coverage.contains(&format!("v2:{repeats_late}")),
        "marked landings leave coverage"
    );
}

#[tokio::test]
async fn no_combined_inference_without_sources_and_manual_mark_is_reversible() {
    let f = Fixture::new();
    let db = f.db().await;
    f.contribution(&db, "closed", None).await;
    scan_fixture(&f, &db).await.unwrap();
    assert!(live(&db, &f.l1).await.is_none());
    assert!(live(&db, &f.l2).await.is_none());

    let evidence = "maintainer edited the squash";
    let edited_upstream = f.history().upstream;
    let manual = || NewMark {
        project_id: "p",
        fork_commit: &f.edited,
        issue_id: None,
        contribution_id: None,
        upstream_full_name: "owner/repo",
        upstream_sha: &edited_upstream,
        method: Method::Manual,
        evidence,
        marked_by: "agent",
        marked_at_ms: 1,
    };
    assert!(store::mark_upstreamed(&db, manual()).await.unwrap());
    assert!(!store::mark_upstreamed(&db, manual()).await.unwrap());
    let source = cairn_core::models::ForkSource {
        commit: f.edited.clone(),
        issue_id: "issue".into(),
        issue_ref: "p/1".into(),
        title: "Edited".into(),
    };
    let refuse = || {
        cairn_core::upstream_contributions::cut::refuse_upstreamed(
            &db,
            "p",
            "p",
            std::slice::from_ref(&source),
        )
    };
    let error = refuse().await.unwrap_err();
    assert!(error.contains(evidence) && error.contains("unmarkUpstreamed"));
    assert!(unmark_manual(&db, "p", &f.edited, " ", "agent", false)
        .await
        .is_err());
    unmark_manual(&db, "p", &f.edited, "wrong mark", "agent", true)
        .await
        .unwrap();
    assert!(refuse().await.is_err());
    unmark_manual(&db, "p", &f.edited, "wrong mark", "agent", false)
        .await
        .unwrap();
    refuse().await.unwrap();
    let cleared = store::recent_manual(&db, "p").await.unwrap().pop().unwrap();
    assert!(cleared.cleared_at_ms.is_some());
    assert_eq!(cleared.cleared_reason.as_deref(), Some("wrong mark"));
    assert!(store::mark_upstreamed(&db, manual()).await.unwrap());
}

#[tokio::test]
async fn a_git_diff_failure_leaves_the_previous_cursor() {
    let f = Fixture::new();
    let db = f.db().await;
    scan_fixture(&f, &db).await.unwrap();
    let original = store::cursor(&db, "p")
        .await
        .unwrap()
        .unwrap()
        .scanned_through;
    git(&f.repo, &["checkout", "upstream"]);
    let new_tip = commit(&f.repo, "later", "later content\n");
    let oid = git(&f.repo, &["rev-parse", "HEAD:later"]);
    let missing_blob = f.repo.join(".git/objects").join(&oid[..2]).join(&oid[2..]);
    let h = History::read(
        StoreGit::of(&f.store).unwrap(),
        &git(&f.repo, &["rev-parse", "main"]),
        new_tip,
    )
    .unwrap();
    assert!(h.commits.contains(&f.edited));
    fs::remove_file(missing_blob).unwrap();
    assert!(scan_history(&db, "p", "owner/repo", "main".into(), h)
        .await
        .is_err());
    assert_eq!(
        store::cursor(&db, "p")
            .await
            .unwrap()
            .unwrap()
            .scanned_through,
        original
    );
}

fn pause_after_first_chunk() -> (
    std::sync::Arc<dyn Fn() + Send + Sync>,
    tokio::sync::oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (paused, has_paused) = tokio::sync::oneshot::channel();
    let (resume, resumed) = std::sync::mpsc::channel();
    let once = std::sync::Mutex::new(Some((paused, resumed)));
    let hook = move || {
        if let Some((paused, resumed)) = once.lock().unwrap().take() {
            paused.send(()).unwrap();
            resumed.recv().unwrap();
        }
    };
    (std::sync::Arc::new(hook), has_paused, resume)
}

#[tokio::test]
async fn a_contribution_poll_finishes_while_a_multi_chunk_scan_is_paused() {
    use cairn_core::upstream_contributions::poll::{every, poll_row};
    use std::sync::Arc;
    use std::time::Duration;

    let f = Fixture::new();
    let db = Arc::new(f.db().await);
    let mut h = f.history();
    assert!(h.commits.len() > CHUNK_SIZE, "the scan crosses a chunk");
    let (hook, has_paused, resume) = pause_after_first_chunk();
    h.after_chunk = Some(hook);

    let (scanned, has_scanned) = tokio::sync::oneshot::channel();
    let mut scan = Some((h, scanned));
    let scan_db = db.clone();
    let scanner = every(Duration::from_secs(3600), move || {
        let next = scan.take();
        let db = scan_db.clone();
        async move {
            if let Some((h, scanned)) = next {
                let result = scan_history(&db, "p", "owner/repo", "main".into(), h).await;
                scanned.send(result).unwrap();
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(30), has_paused)
        .await
        .expect("timed out waiting for the scan to pause")
        .unwrap();

    let row = f.contribution(&db, "merged", Some(&f.squash)).await;
    store::record_sources(&db, &row.id, &f.sources())
        .await
        .unwrap();
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    let (polled, has_polled) = tokio::sync::oneshot::channel();
    let mut poll = Some((orch, row, polled));
    let poll_db = db.clone();
    let poller = every(Duration::from_secs(3600), move || {
        let next = poll.take();
        let db = poll_db.clone();
        async move {
            if let Some((orch, row, polled)) = next {
                poll_row(&orch, &db, row, &Default::default()).await;
                polled.send(()).unwrap();
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(30), has_polled)
        .await
        .expect("timed out waiting for the poll")
        .unwrap();
    for landing in [&f.l1, &f.l2] {
        assert_eq!(live(&db, landing).await.unwrap().method, "record");
    }
    assert!(
        store::cursor(&db, "p").await.unwrap().is_none(),
        "the cursor waits for every chunk"
    );

    resume.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(30), has_scanned)
        .await
        .expect("timed out waiting for the scan")
        .unwrap()
        .unwrap();
    assert_eq!(
        live(&db, &f.l3).await.unwrap().method,
        "patch_id",
        "the resumed scan finishes its comparison"
    );
    assert_eq!(
        store::cursor(&db, "p")
            .await
            .unwrap()
            .unwrap()
            .scanned_through,
        git(&f.repo, &["rev-parse", "upstream"])
    );
    scanner.abort();
    poller.abort();
}
