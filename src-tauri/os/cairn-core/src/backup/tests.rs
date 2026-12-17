//! The backup jobs end to end against an in-memory S3 server, through the real
//! `S3Backend` with the multipart threshold at its minimum.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use cairn_config::storage::StorageSettings;
use cairn_db::storage::backups::{BackupOutcome, BackupTrigger};
use cairn_storage::backup::id::SnapshotId;
use cairn_storage::backup::manifest::{self, DbManifest, JjManifest};
use cairn_storage::backup::retention::{self, Candidate};
use cairn_storage::backup::sha256_hex;
use cairn_storage::testing::{Faults, MockS3, Op};
use tokio::sync::watch;

use super::db_job::DbJob;
use super::jj_job::JjJob;
use super::scheduler::run_pass;
use super::*;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};

async fn orchestrator(jj: Option<&str>) -> (Orchestrator, PathBuf) {
    let root = tempfile::tempdir().unwrap().keep();
    let local = LocalDb::open_migrated_for_test(root.join("cairn.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db = Arc::new(DbState::new(Arc::new(local), search));
    let mut builder = Orchestrator::builder(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        root.clone(),
        crate::surface_testing::surface_ports(),
    );
    if let Some(jj) = jj {
        builder = builder.jj_binary_path(jj);
    }
    (builder.build(), root)
}

/// Backups run over the backend this process booted with: a backend saved
/// since applies at the next start, while the saved backup section applies at
/// once.
#[tokio::test]
async fn backups_use_the_booted_backend_and_the_saved_backup_section() {
    use cairn_config::storage::{BackupSettings, StorageBackendSettings};
    let root = tempfile::tempdir().unwrap().keep();
    let local = LocalDb::open_migrated_for_test(root.join("cairn.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db = Arc::new(
        DbState::new(Arc::new(local), search).with_booted_storage(Ok(StorageSettings::default())),
    );
    let orch = Orchestrator::builder(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        root.clone(),
        crate::surface_testing::surface_ports(),
    )
    .build();
    let mut saved = settings();
    saved.backup = Some(BackupSettings {
        min_free_bytes: 0,
        ..BackupSettings::default()
    });
    cairn_config::storage::set_storage_settings(&root, Some(&saved)).unwrap();
    let settings = in_force(&orch).unwrap();
    assert_eq!(settings.backend, StorageBackendSettings::Local);
    assert_eq!(settings.backup, saved.backup);
    let (_cancel, cancelled) = watch::channel(false);
    let cause = StorageCause::orchestrator("device-1");
    assert!(
        JobContext::configured(&orch, cancelled, StorageUsePurpose::BackupPass, cause)
            .await
            .unwrap()
            .is_none(),
        "the booted local backend runs no backups"
    );
    let summary = summary(&orch).await.unwrap();
    assert!(summary.reason.is_some());
}

fn settings() -> StorageSettings {
    serde_json::from_value(serde_json::json!({"backend": {
        "kind": "s3", "endpoint": "http://127.0.0.1:9", "region": "region",
        "bucket": "bucket", "prefix": "team", "credentials": {"slot": "s3.cairn"}
    }}))
    .unwrap()
}

async fn context(orch: &Orchestrator, s3: &MockS3) -> (Arc<JobContext>, watch::Sender<bool>) {
    let (cancel, cancelled) = watch::channel(false);
    let backend = Arc::new(s3.backend(MockS3::small_part_options()));
    let ctx = JobContext::with_backend(orch, backend, &settings(), cancelled)
        .await
        .unwrap();
    (Arc::new(ctx), cancel)
}

fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

/// Rows across tables, and enough incompressible bytes that the upload is
/// multipart.
async fn seed(db: &LocalDb) {
    db.execute_script(cairn_core_base::storage::TEST_PROJECT_SQL)
        .await
        .unwrap();
    db.execute_batch("CREATE TABLE backup_fill(id INTEGER PRIMARY KEY, payload BLOB NOT NULL)")
        .await
        .unwrap();
    for n in 0..12u64 {
        db.execute(
            "INSERT INTO backup_fill(id, payload) VALUES (?1, ?2)",
            (n as i64, noise(1024 * 1024, n + 1)),
        )
        .await
        .unwrap();
    }
}

fn db_subject() -> Subject {
    Subject {
        id: DB_SUBJECT.into(),
        label: DB_SUBJECT.into(),
    }
}

async fn settle(orch: &Orchestrator, id: &str) -> RestoreStatus {
    for _ in 0..1200 {
        let status = orch.backup_restore(id).unwrap();
        if status.state != RestoreState::Running {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("restore {id} did not settle");
}

fn cow_supported(dir: &Path) -> bool {
    let supported = cairn_common::cow::probe(dir).is_supported();
    if !supported {
        eprintln!("skipping: {} cannot clone by copy-on-write", dir.display());
    }
    supported
}

async fn table_rows(db: &LocalDb) -> Vec<(i64, String)> {
    db.query_all(
        "SELECT id, hex(payload) FROM backup_fill ORDER BY id",
        (),
        |row| Ok((row.i64(0)?, row.text(1)?)),
    )
    .await
    .unwrap()
}

/// A cairn.db pass uploads multipart, commits its manifest last, and a
/// restore of it verifies both hashes and opens with every row; a corrupted
/// object fails the restore and leaves nothing behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_database_snapshot_restores_exactly_and_a_corrupt_one_fails_closed() {
    let (orch, root) = orchestrator(None).await;
    if !cow_supported(&root) {
        return;
    }
    seed(&orch.db.local).await;
    let s3 = MockS3::start().await;
    let (ctx, _cancel) = context(&orch, &s3).await;

    let finish = run_pass(
        &ctx,
        Arc::new(DbJob),
        db_subject(),
        BackupTrigger::Manual,
        None,
    )
    .await;
    assert_eq!(finish.outcome, BackupOutcome::Ok, "{:?}", finish.detail);
    assert!(finish.lock_held_ms.is_some());
    let prefix = format!("team/backups/db/{}/", ctx.instance_id);
    assert!(s3.count(Op::UploadPart, &prefix) >= 2, "multipart was used");
    let written = s3.written_keys();
    let manifest_key = written.last().unwrap().clone();
    assert!(manifest_key.ends_with("/manifest.json"), "{written:?}");
    let manifest: DbManifest = manifest::parse(&s3.object(&manifest_key).unwrap()).unwrap();
    let object = s3.object(&manifest.object_key).unwrap();
    assert_eq!(sha256_hex(&object), manifest.sha256_compressed);
    assert_eq!(manifest.compressed_bytes, object.len() as u64);
    assert!(manifest.compacted);
    assert!(manifest.files.contains(&"cairn.db".to_string()));
    assert!(!root.join(STAGING_DIR).exists(), "staging is wiped");

    let rows_at_first = table_rows(&orch.db.local).await;

    // Nothing but the backup's own bookkeeping has written since: the next
    // pass has nothing to do. A real write gives it something.
    let unchanged = run_pass(
        &ctx,
        Arc::new(DbJob),
        db_subject(),
        BackupTrigger::Manual,
        None,
    )
    .await;
    assert_eq!(
        unchanged.outcome,
        BackupOutcome::Skipped,
        "{:?}",
        unchanged.detail
    );
    orch.db
        .local
        .execute(
            "INSERT INTO backup_fill(id, payload) VALUES (99, x'00')",
            (),
        )
        .await
        .unwrap();
    let second = run_pass(
        &ctx,
        Arc::new(DbJob),
        db_subject(),
        BackupTrigger::Manual,
        None,
    )
    .await;
    assert_eq!(second.outcome, BackupOutcome::Ok, "{:?}", second.detail);
    let corrupt_snapshot = second.snapshot_id.clone().unwrap();
    let corrupt_manifest: DbManifest = manifest::parse(
        &s3.object(&format!("{prefix}{corrupt_snapshot}/manifest.json"))
            .unwrap(),
    )
    .unwrap();
    s3.corrupt(&corrupt_manifest.object_key);

    // Two restores race for one target; the corrupt one fails. Whichever
    // order they finish in, the good restore's output is what stands there,
    // and the failed one leaves nothing of its own.
    let parent = tempfile::tempdir().unwrap().keep();
    let into = parent.join("restore");
    let request = |snapshot: &str| RestoreRequest {
        stream: BackupStream::Db,
        project: None,
        snapshot: snapshot.to_string(),
        into: into.clone(),
        options: RestoreOptions::default(),
        instance: None,
    };
    let good = orch
        .start_restore_with(ctx.clone(), request(manifest.snapshot_id.as_str()))
        .await
        .unwrap();
    let bad = orch
        .start_restore_with(ctx.clone(), request(&corrupt_snapshot))
        .await
        .unwrap();
    let (good, bad) = (settle(&orch, &good).await, settle(&orch, &bad).await);
    assert_eq!(good.state, RestoreState::Ok, "{:?}", good.error);
    assert!(good.report.unwrap().contains("Stop Cairn"));
    assert_eq!(bad.state, RestoreState::Failed);
    let restored = LocalDb::open_unsynced_for_test(into.join("cairn.db"))
        .await
        .unwrap();
    assert_eq!(table_rows(&restored).await, rows_at_first);
    drop(restored);
    let leftovers: Vec<_> = std::fs::read_dir(&parent)
        .unwrap()
        .flatten()
        .map(|entry| entry.file_name())
        .filter(|name| name != "restore")
        .collect();
    assert!(
        leftovers.is_empty(),
        "no restore left its work behind: {leftovers:?}"
    );

    // A target that is not empty is refused before anything runs.
    let refused = orch
        .start_restore_with(ctx.clone(), request(manifest.snapshot_id.as_str()))
        .await
        .unwrap_err();
    assert!(refused.contains("not empty"), "{refused}");

    // A runner that lost this database: fresh, on the same bucket, it finds
    // the instance from the bucket alone and restores its snapshot.
    let (fresh, _fresh_root) = orchestrator(None).await;
    let (fresh_ctx, _fresh_cancel) = context(&fresh, &s3).await;
    assert_ne!(fresh_ctx.instance_id, ctx.instance_id);
    let found = super::discover(&fresh_ctx).await.unwrap();
    let old = found
        .iter()
        .find(|instance| instance.instance_id == ctx.instance_id)
        .expect("the lost instance is discoverable");
    assert_eq!(old.db_snapshots, 2);
    assert!(!old.this_runner);
    let reading = Arc::new(
        JobContext::with_backend(
            &fresh,
            fresh_ctx.backend.clone(),
            &settings(),
            watch::channel(false).1,
        )
        .await
        .unwrap()
        .reading_from(Some(ctx.instance_id.clone()))
        .unwrap(),
    );
    let listed = super::list_with(&reading, Some(BackupStream::Db), None)
        .await
        .unwrap();
    assert_eq!(listed.len(), 2);
    let recovered = parent.join("recovered");
    let id = fresh
        .start_restore_with(
            reading,
            RestoreRequest {
                into: recovered.clone(),
                instance: Some(ctx.instance_id.clone()),
                ..request(manifest.snapshot_id.as_str())
            },
        )
        .await
        .unwrap();
    let status = settle(&fresh, &id).await;
    assert_eq!(status.state, RestoreState::Ok, "{:?}", status.error);
    let restored = LocalDb::open_unsynced_for_test(recovered.join("cairn.db"))
        .await
        .unwrap();
    assert_eq!(table_rows(&restored).await, rows_at_first);
}

/// A failed part, a failed completion and a cancelled upload each leave no
/// manifest and prune nothing; a pass that commits prunes to the policy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_passes_commit_and_prune_nothing_and_a_committed_pass_prunes_to_the_policy() {
    let (orch, root) = orchestrator(None).await;
    if !cow_supported(&root) {
        return;
    }
    seed(&orch.db.local).await;
    let s3 = MockS3::start().await;
    let (ctx, cancel) = context(&orch, &s3).await;
    let prefix = format!("team/backups/db/{}/", ctx.instance_id);

    // Forty committed snapshots over ten weeks, and one whose manifest key
    // exists but does not parse: not a commit, so it neither counts toward
    // the floor nor survives once past the orphan grace.
    let now = chrono::Utc::now();
    let mut seeded = Vec::new();
    for n in 0..40i64 {
        let at = now - chrono::Duration::hours(n * 42);
        let id = SnapshotId::mint(at);
        let body = format!("{{\"format_version\":1,\"snapshot_id\":\"{id}\"}}");
        s3.insert(
            &format!("{prefix}{id}/manifest.json"),
            body.into_bytes(),
            at,
        );
        s3.insert(&format!("{prefix}{id}/cairn-db.tar.zst"), b"x".to_vec(), at);
        seeded.push(id);
    }
    let malformed_at = now - chrono::Duration::hours(30);
    let malformed = SnapshotId::mint(malformed_at);
    s3.insert(
        &format!("{prefix}{malformed}/manifest.json"),
        b"{\"truncated".to_vec(),
        malformed_at,
    );

    for faults in [
        Faults {
            fail_upload_part: Some(2),
            ..Faults::default()
        },
        Faults {
            fail_complete: true,
            ..Faults::default()
        },
    ] {
        s3.set_faults(faults);
        s3.clear_requests();
        let finish = run_pass(
            &ctx,
            Arc::new(DbJob),
            db_subject(),
            BackupTrigger::Manual,
            None,
        )
        .await;
        assert_eq!(finish.outcome, BackupOutcome::Failed, "{:?}", finish.detail);
        assert_eq!(
            s3.count(Op::Delete, &prefix),
            0,
            "a failed pass prunes nothing"
        );
        assert!(!s3
            .written_keys()
            .iter()
            .any(|key| key.ends_with("manifest.json")));
        assert_eq!(s3.open_uploads(), 0);
    }
    s3.set_faults(Faults::default());
    cancel.send(true).unwrap();
    s3.clear_requests();
    let finish = run_pass(
        &ctx,
        Arc::new(DbJob),
        db_subject(),
        BackupTrigger::Manual,
        None,
    )
    .await;
    assert_eq!(
        finish.outcome,
        BackupOutcome::Interrupted,
        "{:?}",
        finish.detail
    );
    assert_eq!(s3.count(Op::Delete, &prefix), 0);
    for id in &seeded {
        assert!(s3.object(&format!("{prefix}{id}/manifest.json")).is_some());
    }
    cancel.send(false).unwrap();

    let finish = run_pass(
        &ctx,
        Arc::new(DbJob),
        db_subject(),
        BackupTrigger::Manual,
        None,
    )
    .await;
    assert_eq!(finish.outcome, BackupOutcome::Ok, "{:?}", finish.detail);
    let committed = SnapshotId::parse(finish.snapshot_id.as_deref().unwrap()).unwrap();
    let candidates: Vec<Candidate> = seeded
        .iter()
        .chain([&committed])
        .map(|id| Candidate {
            id: id.to_string(),
            created_at: id.created_at(),
            committed: true,
        })
        .collect();
    let mut expected = retention::plan(&candidates, ctx.retention(), chrono::Utc::now()).keep;
    expected.sort();
    let mut surviving: Vec<String> = list_snapshots(ctx.backend.as_ref(), &prefix)
        .await
        .unwrap()
        .into_iter()
        .filter(|snapshot| snapshot.committed)
        .map(|snapshot| snapshot.id.to_string())
        .collect();
    surviving.sort();
    assert_eq!(surviving, expected);
    assert!(
        s3.object(&format!("{prefix}{malformed}/manifest.json"))
            .is_none(),
        "a malformed manifest is an orphan, swept past the grace"
    );

    // With only a floor, exactly the floor survives.
    let mut floor_settings = settings();
    let mut backup = floor_settings.backup();
    backup.retention = cairn_config::storage::BackupRetention {
        hourly: 0,
        daily: 0,
        weekly: 0,
        minimum: 2,
    };
    floor_settings.backup = Some(backup);
    let floor = JobContext::with_backend(
        &orch,
        ctx.backend.clone(),
        &floor_settings,
        watch::channel(false).1,
    )
    .await
    .unwrap();
    super::db_job::prune(&floor, chrono::Utc::now())
        .await
        .unwrap();
    let left = list_snapshots(ctx.backend.as_ref(), &prefix).await.unwrap();
    assert_eq!(left.len(), 2, "{left:?}");
    assert!(left.iter().any(|snapshot| snapshot.id == committed));
}

fn git(repo: &Path, args: &[&str]) {
    cairn_vcs::jj::testing::git(repo, args);
}

/// A jj-store pass, then a second after one more commit: the second uploads
/// only the new objects. The restore of the second matches its refs, passes
/// fsck, and jj loads it; nothing of the git config, hooks or logs reached
/// the bucket.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_jj_store_backs_up_incrementally_and_restores_loadable() {
    let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let (orch, root) = orchestrator(Some(&bin)).await;
    let repo = root.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    cairn_vcs::jj::testing::init_project(&repo);
    std::fs::create_dir_all(repo.join(".git/hooks")).unwrap();
    std::fs::write(repo.join(".git/hooks/pre-commit"), "#!/bin/sh\n").unwrap();
    git(&repo, &["tag", "v1"]);
    git(&repo, &["branch", "feature"]);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p1', 'default', 'Project', 'proj', ?1, 1, 1)",
            (repo.to_string_lossy().to_string(),),
        )
        .await
        .unwrap();
    let s3 = MockS3::start().await;
    let (ctx, _cancel) = context(&orch, &s3).await;
    let subjects = JjJob.subjects(&ctx).await.unwrap();
    assert_eq!(subjects.len(), 1);
    let subject = subjects[0].clone();

    let first = run_pass(
        &ctx,
        Arc::new(JjJob),
        subject.clone(),
        BackupTrigger::Manual,
        None,
    )
    .await;
    assert_eq!(first.outcome, BackupOutcome::Ok, "{:?}", first.detail);
    let unchanged = run_pass(
        &ctx,
        Arc::new(JjJob),
        subject.clone(),
        BackupTrigger::Manual,
        None,
    )
    .await;
    assert_eq!(
        unchanged.outcome,
        BackupOutcome::Skipped,
        "{:?}",
        unchanged.detail
    );

    // The same unchanged store, pointed at an empty destination, is backed
    // up there rather than skipped on the strength of the old one.
    let elsewhere = MockS3::start().await;
    let (moved, _moved_cancel) = context(&orch, &elsewhere).await;
    let fresh_destination = run_pass(
        &moved,
        Arc::new(JjJob),
        subject.clone(),
        BackupTrigger::Manual,
        None,
    )
    .await;
    assert_eq!(
        fresh_destination.outcome,
        BackupOutcome::Ok,
        "{:?}",
        fresh_destination.detail
    );

    std::fs::write(repo.join("new.rs"), "fn new() {}\n").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-q", "-m", "second"]);
    cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
    let head = cairn_vcs::jj::testing::git_stdout(&repo, &["rev-parse", "HEAD"]);
    s3.clear_requests();
    let second = run_pass(
        &ctx,
        Arc::new(JjJob),
        subject.clone(),
        BackupTrigger::Manual,
        None,
    )
    .await;
    assert_eq!(second.outcome, BackupOutcome::Ok, "{:?}", second.detail);
    let tree_prefix = format!("team/backups/jj/{}/p1/", ctx.instance_id);
    let content_puts = s3.count(Op::Put, &format!("{tree_prefix}blobs/"))
        + s3.count(Op::Put, &format!("{tree_prefix}segments/"));
    assert!(
        content_puts <= 1,
        "only the new objects are uploaded: {:?}",
        s3.requests()
    );
    for key in s3.keys() {
        for banned in ["/git/config", "/git/hooks", "/git/logs"] {
            assert!(!key.contains(banned), "{key}");
        }
    }
    let manifest_key = format!(
        "{tree_prefix}snapshots/{}/manifest.json",
        second.snapshot_id.as_deref().unwrap()
    );
    let manifest: JjManifest = manifest::parse(&s3.object(&manifest_key).unwrap()).unwrap();
    assert!(manifest.git.ref_count >= 3, "{:?}", manifest.git);

    let into = tempfile::tempdir().unwrap().keep().join("restore");
    let id = orch
        .start_restore_with(
            ctx.clone(),
            RestoreRequest {
                stream: BackupStream::Jj,
                project: Some("proj".into()),
                snapshot: manifest.snapshot_id.to_string(),
                into: into.clone(),
                options: RestoreOptions::default(),
                instance: None,
            },
        )
        .await
        .unwrap();
    let status = settle(&orch, &id).await;
    assert_eq!(status.state, RestoreState::Ok, "{:?}", status.error);
    let restored_git = into.join("git");
    assert!(!restored_git.join("hooks").exists());
    assert_eq!(
        cairn_vcs::jj::testing::git_stdout(
            &restored_git,
            &[
                "--git-dir",
                &restored_git.to_string_lossy(),
                "rev-parse",
                "main"
            ]
        ),
        head
    );
    assert_eq!(
        super::jj_job::ref_lines(&restored_git),
        super::jj_job::ref_lines(&repo.join(".git"))
    );
    assert!(into.join("jj-store/.jj/repo/op_heads/heads").is_dir());

    // A fresh runner with no row for the project restores it by id from the
    // lost instance.
    let (fresh, _fresh_root) = orchestrator(Some(&bin)).await;
    let (fresh_ctx, _fresh_cancel) = context(&fresh, &s3).await;
    let reading = Arc::new(
        JobContext::with_backend(
            &fresh,
            fresh_ctx.backend.clone(),
            &settings(),
            watch::channel(false).1,
        )
        .await
        .unwrap()
        .reading_from(Some(ctx.instance_id.clone()))
        .unwrap(),
    );
    let listed = super::list_with(&reading, Some(BackupStream::Jj), None)
        .await
        .unwrap();
    assert!(listed
        .iter()
        .any(|snapshot| snapshot.snapshot_id == manifest.snapshot_id.as_str()));
    let recovered = tempfile::tempdir().unwrap().keep().join("recovered");
    let id = fresh
        .start_restore_with(
            reading,
            RestoreRequest {
                stream: BackupStream::Jj,
                project: Some("p1".into()),
                snapshot: manifest.snapshot_id.to_string(),
                into: recovered.clone(),
                options: RestoreOptions::default(),
                instance: Some(ctx.instance_id.clone()),
            },
        )
        .await
        .unwrap();
    let status = settle(&fresh, &id).await;
    assert_eq!(status.state, RestoreState::Ok, "{:?}", status.error);
    assert_eq!(
        super::jj_job::ref_lines(&recovered.join("git")),
        super::jj_job::ref_lines(&repo.join(".git"))
    );
}

/// The kill switch refuses a manual pass with a sentence naming it, and the
/// summary reports what ran.
#[tokio::test]
async fn the_kill_switch_refuses_manual_passes_and_the_summary_reports_runs() {
    let (orch, _root) = orchestrator(None).await;
    let _ = orch.backups.allowed.set(false);
    let refused = trigger_manual(
        &orch,
        ManualRequest::default(),
        crate::object_storage::StorageCause::orchestrator("test-device"),
    )
    .await
    .unwrap_err();
    assert!(refused.contains(KILL_SWITCH_ENV), "{refused}");

    let db = &orch.db.local;
    let id = cairn_db::storage::backups::start_run(
        db,
        BackupStream::Db,
        DB_SUBJECT,
        BackupTrigger::Schedule,
        now_ms(),
    )
    .await
    .unwrap();
    let mut finish = cairn_db::storage::backups::RunFinish::new(BackupOutcome::Failed);
    finish.detail = Some("insufficient-space: test".into());
    cairn_db::storage::backups::finish_run(db, id, &finish, now_ms())
        .await
        .unwrap();
    let summary = summary(&orch).await.unwrap();
    assert!(!summary.allowed);
    assert!(summary.reason.unwrap().contains(KILL_SWITCH_ENV));
    assert_eq!(summary.subjects.len(), 1);
    assert_eq!(summary.subjects[0].last.as_ref().unwrap().outcome, "failed");
    assert!(
        summary.subjects[0].next_due_at.is_some(),
        "backs off after a failure"
    );
}
