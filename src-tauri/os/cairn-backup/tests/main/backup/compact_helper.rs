use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use cairn_backup::backup::db_job::{DbJob, COMPACT_MEMORY_HEADROOM};
use cairn_backup::backup::scheduler::run_pass;
use cairn_backup::backup::STAGING_DIR;
use cairn_core_base::backup::compact_helper::{
    Compaction, Helper, Request, HELPER_FLAG, PARENT_GONE_EXIT,
};
use cairn_core_base::storage::{db_set_paths, DrainBudget, LocalDb, RowExt};
use cairn_db::storage::backups::{BackupOutcome, BackupTrigger};
use cairn_storage::testing::MockS3;
use tokio::io::AsyncWriteExt;
use tokio::sync::watch;

use super::tests::{context, db_subject, orchestrator, seed};

const MIB: u64 = 1024 * 1024;
const LONG_COPY_ROWS: u64 = 160;

struct Source {
    _root: tempfile::TempDir,
    clone: PathBuf,
    out: PathBuf,
}

async fn source(rows: u64) -> Source {
    let root = tempfile::tempdir().unwrap();
    let clone = root.path().join("clone").join("cairn.db");
    let out = root.path().join("out").join("cairn.db");
    for path in [&clone, &out] {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    }
    let db = LocalDb::open_migrated_for_test(&clone).await.unwrap();
    seed(&db, rows, MIB as usize).await;
    // WHY: opening a source replays its unfolded log into memory, which would pass a small
    // cap before the copy under test begins.
    let fold = db
        .checkpoint(
            3,
            Duration::from_millis(100),
            DrainBudget::fixed(Duration::from_millis(250)),
        )
        .await
        .unwrap();
    assert!(fold.error.is_none(), "{:?}", fold.error);
    drop(db);
    Source {
        _root: root,
        clone,
        out,
    }
}

fn request(source: &Source, headroom: u64) -> Request {
    Request::new(&source.clone, &source.out, headroom)
}

async fn until_copying(out: &Path) {
    tokio::time::timeout(Duration::from_secs(60), async {
        while !out.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the helper never started its copy");
}

fn footprint() -> u64 {
    cairn_common::memory::own_resident_bytes().unwrap()
}

fn out_is_absent(out: &Path) -> bool {
    db_set_paths(out).iter().all(|member| !member.exists())
}

#[cfg(unix)]
fn exists(pid: u32) -> bool {
    let pid = nix::unistd::Pid::from_raw(pid as i32);
    nix::sys::signal::kill(pid, None).is_ok()
}

#[tokio::test]
async fn a_helper_process_compacts_and_verifies() {
    let source = source(4).await;
    let (_cancel, cancelled) = watch::channel(false);
    let helper = Helper::spawn(&request(&source, COMPACT_MEMORY_HEADROOM))
        .await
        .unwrap();
    assert_ne!(helper.id(), Some(std::process::id()));
    let compacted = match helper.finish(cancelled).await {
        Compaction::Done(compacted) => compacted,
        other => panic!("{other:?}"),
    };
    assert!(compacted.source_set_bytes > 4 * MIB);
    assert!(compacted.migration_head.is_some());
    assert!(compacted.verify.rows > 4);
    let copy = LocalDb::open_unsynced_for_test(&source.out).await.unwrap();
    let rows = copy
        .query_one("SELECT count(*) FROM backup_fill", (), |row| row.i64(0))
        .await
        .unwrap();
    assert_eq!(rows, 4);
}

#[tokio::test]
async fn a_compaction_past_its_own_cap_stops_and_removes_its_copy() {
    // WHY: measured on Linux, opening the stores takes over 24 MiB before the first row and
    // the whole copy peaks between 160 and 192 MiB, so the cap has to sit between them.
    const HEADROOM: u64 = 96 * MIB;
    let source = source(64).await;
    let (_cancel, cancelled) = watch::channel(false);
    let helper = Helper::spawn(&request(&source, HEADROOM)).await.unwrap();
    let error = match helper.finish(cancelled).await {
        Compaction::Failed(error) => error,
        other => panic!("{other:?}"),
    };
    assert!(
        error.starts_with("compact: resident memory reached") && error.contains("byte cap"),
        "{error}"
    );
    assert!(!error.contains("after copying 0 rows"), "{error}");
    assert!(out_is_absent(&source.out));
}

// WHY: a second worker sees the helper exit while this one is blocked filling the ballast,
// so `is_finished` is current when it is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_the_parent_takes_does_not_count_against_the_cap() {
    const HEADROOM: u64 = 512 * MIB;
    let source = source(LONG_COPY_ROWS).await;
    let (_cancel, cancelled) = watch::channel(false);
    let helper = Helper::spawn(&request(&source, HEADROOM)).await.unwrap();
    let live = cairn_core_base::storage::migrated_test_db("split-live").await;
    let mut deferral = Some(live.defer_folds());
    let mut compaction = cairn_common::task::spawn(async move {
        helper.finish_releasing(cancelled, &mut deferral).await
    });
    tokio::select! {
        ended = &mut compaction => panic!("the helper ended before its copy was seen: {ended:?}"),
        () = async {
            until_copying(&source.out).await;
            live.fold_deferrals_settled().await;
        } => {}
    }
    assert_eq!(
        live.maintenance_read_open(),
        None,
        "folds resume at the split, not at the end of the copy"
    );
    let ballast = vec![0xa5_u8; (HEADROOM + 128 * MIB) as usize];
    std::hint::black_box(&ballast);
    // WHY: under `cargo test` other tests free memory in this same process, so growth
    // since an earlier reading would be theirs as well as the ballast's.
    let resident = footprint();
    assert!(resident > ballast.len() as u64, "{resident}");
    assert!(
        !compaction.is_finished(),
        "the copy ended before the parent grew, so this proved nothing"
    );
    let outcome = compaction.await.unwrap();
    assert!(matches!(outcome, Compaction::Done(_)), "{outcome:?}");
    std::hint::black_box(&ballast);
}

#[cfg(unix)]
#[tokio::test]
async fn a_cancelled_compaction_leaves_no_process() {
    let source = source(LONG_COPY_ROWS).await;
    let (cancel, cancelled) = watch::channel(false);
    let helper = Helper::spawn(&request(&source, COMPACT_MEMORY_HEADROOM))
        .await
        .unwrap();
    let pid = helper.id().unwrap();
    let compaction = cairn_common::task::spawn(helper.finish(cancelled));
    until_copying(&source.out).await;
    assert!(exists(pid));
    cancel.send(true).unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(10), compaction)
        .await
        .expect("cancellation did not reach the helper")
        .unwrap();
    assert!(matches!(outcome, Compaction::Cancelled), "{outcome:?}");
    assert!(!exists(pid));
}

#[tokio::test]
async fn a_dropped_cancel_sender_is_not_a_cancellation() {
    let source = source(1).await;
    let (cancel, cancelled) = watch::channel(false);
    drop(cancel);
    let helper = Helper::spawn(&request(&source, COMPACT_MEMORY_HEADROOM))
        .await
        .unwrap();
    let outcome = helper.finish(cancelled).await;
    assert!(matches!(outcome, Compaction::Done(_)), "{outcome:?}");
}

#[tokio::test]
async fn a_pass_cancelled_while_compacting_is_interrupted_and_leaves_no_staging() {
    let (orch, root) = orchestrator(None).await;
    if cairn_common::skip_ledger::skip_without_clones(&root) {
        return;
    }
    seed(&orch.db.local, LONG_COPY_ROWS, MIB as usize).await;
    let s3 = MockS3::start().await;
    let (ctx, cancel) = context(&orch, &s3).await;
    let pass = cairn_common::task::spawn(async move {
        run_pass(
            &ctx,
            Arc::new(DbJob),
            db_subject(),
            BackupTrigger::Manual,
            None,
        )
        .await
    });
    let staging = root.join(STAGING_DIR);
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let copying = std::fs::read_dir(&staging)
                .into_iter()
                .flatten()
                .flatten()
                .any(|pass| pass.path().join("out").join("cairn.db").exists());
            if copying {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the pass never started its copy");
    cancel.send(true).unwrap();
    let finish = tokio::time::timeout(Duration::from_secs(10), pass)
        .await
        .expect("cancellation did not reach the compaction")
        .unwrap();
    assert_eq!(
        finish.outcome,
        BackupOutcome::Interrupted,
        "{:?}",
        finish.detail
    );
    assert!(finish.lock_held_ms.is_some());
    assert_eq!(orch.db.local.maintenance_read_open(), None);
    assert!(!staging.exists());
    assert!(s3.written_keys().is_empty());
}

async fn raw_helper(request: &Request) -> (tokio::process::Child, tokio::process::ChildStdin) {
    let mut child = cairn_common::spawn::tokio_command(std::env::current_exe().unwrap())
        .arg(HELPER_FLAG)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut line = serde_json::to_vec(request).unwrap();
    line.push(b'\n');
    stdin.write_all(&line).await.unwrap();
    (child, stdin)
}

#[tokio::test]
async fn a_helper_exits_when_its_parent_is_gone() {
    let source = source(LONG_COPY_ROWS).await;
    let (mut child, stdin) = raw_helper(&request(&source, COMPACT_MEMORY_HEADROOM)).await;
    until_copying(&source.out).await;
    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("the helper outlived its parent")
        .unwrap();
    assert_eq!(status.code(), Some(PARENT_GONE_EXIT));
}

#[tokio::test]
async fn a_helper_of_another_build_opens_nothing() {
    let root = tempfile::tempdir().unwrap();
    let clone = root.path().join("cairn.db");
    let request = Request {
        build: "another build".into(),
        ..Request::new(&clone, &root.path().join("out.db"), COMPACT_MEMORY_HEADROOM)
    };
    let (_cancel, cancelled) = watch::channel(false);
    let live = cairn_core_base::storage::migrated_test_db("unsplit-live").await;
    let mut deferral = Some(live.defer_folds());
    let helper = Helper::spawn(&request).await.unwrap();
    let error = match helper.finish_releasing(cancelled, &mut deferral).await {
        Compaction::Failed(error) => error,
        other => panic!("{other:?}"),
    };
    assert!(
        deferral.is_some(),
        "a clone that was never split keeps folds deferred until its caller deletes it"
    );
    assert!(error.contains("restart Cairn"), "{error}");
    assert!(error.contains("running another build"), "{error}");
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn a_helper_that_dies_is_not_reported_as_a_cap_breach() {
    let source = source(LONG_COPY_ROWS).await;
    let (_cancel, cancelled) = watch::channel(false);
    let helper = Helper::spawn(&request(&source, COMPACT_MEMORY_HEADROOM))
        .await
        .unwrap();
    let pid = nix::unistd::Pid::from_raw(helper.id().unwrap() as i32);
    until_copying(&source.out).await;
    nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGKILL).unwrap();
    let error = match helper.finish(cancelled).await {
        Compaction::Failed(error) => error,
        other => panic!("{other:?}"),
    };
    assert!(
        error.starts_with("the compaction process ended without a result (signal: 9"),
        "{error}"
    );
}
