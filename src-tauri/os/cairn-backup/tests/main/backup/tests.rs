use cairn_common::authorization::StorageUsePurpose;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::security::broker::slot::storage_use::StorageCause;
use cairn_db::storage::backups::BackupStream;
use cairn_storage::backend::BlobBackend;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use cairn_config::storage::StorageSettings;
use cairn_db::storage::backups::{BackupOutcome, BackupTrigger};
use cairn_storage::backup::id::SnapshotId;
use cairn_storage::backup::manifest::{self, DbManifest, JjManifest};
use cairn_storage::backup::retention;
use cairn_storage::backup::sha256_hex;
use cairn_storage::testing::{Faults, MockS3, Op};
use tokio::sync::watch;

use cairn_backup::backup::db_job::DbJob;
use cairn_backup::backup::jj_job::JjJob;
use cairn_backup::backup::scheduler::run_pass;
use cairn_backup::backup::*;
use cairn_core::backup_coordination::restores::{RestoreState, RestoreStatus};
use cairn_core::backup_coordination::KILL_SWITCH_ENV;
use cairn_core_base::backup::{destination, in_force, now_ms, DB_SUBJECT};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};

pub(super) async fn orchestrator(jj: Option<&str>) -> (Orchestrator, PathBuf) {
    let root = tempfile::tempdir().unwrap().keep();
    let local = LocalDb::open_migrated_for_test(root.join("cairn.db"))
        .await
        .unwrap();
    (orchestrator_on(local, &root, jj), root)
}

#[cfg(test)]
pub(super) fn holds_a_value(
    store: &cairn_secret_store::SealedFileStore,
    slot: &cairn_secret_store::SecretRef,
) -> bool {
    use cairn_secret_store::{BrokerKey, SecretBackend as _};

    store
        .unseal_slot(&BrokerKey::new(), slot)
        .unwrap()
        .is_some()
}

pub(super) fn orchestrator_on(
    local: LocalDb,
    root: &std::path::Path,
    jj: Option<&str>,
) -> Orchestrator {
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db = Arc::new(DbState::new(Arc::new(local), search));
    let mut builder = Orchestrator::builder(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        root.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    );
    if let Some(jj) = jj {
        builder = builder.jj_binary_path(jj);
    }
    let orch = builder.build();
    crate::common::unit_test_defaults(&orch);
    orch
}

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
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    let mut saved = settings();
    saved.backups = cairn_config::storage::BackupDestinations::Legacy(Some(BackupSettings {
        min_free_bytes: 0,
        ..BackupSettings::default()
    }));
    cairn_config::storage::set_storage_settings(&root, Some(&saved)).unwrap();
    let settings = in_force(&orch.db, &orch.config_dir).unwrap();
    assert_eq!(
        orch.db.booted_storage().as_ref().unwrap().backend,
        StorageBackendSettings::Local
    );
    assert!(
        settings.destinations.is_empty(),
        "a legacy file over the booted local backend has no destination"
    );
    assert!(settings.resolve(None).is_err());
    let summary = summary(&orch).await.unwrap();
    assert!(summary.reason.is_some());
    assert!(!summary.active);
}

pub(super) fn settings() -> StorageSettings {
    serde_json::from_value(serde_json::json!({"backend": {
        "kind": "s3", "endpoint": "http://127.0.0.1:9", "region": "region",
        "bucket": "bucket", "prefix": "team", "credentials": {"slot": "s3.cairn"}
    }}))
    .unwrap()
}

pub(super) fn destination() -> cairn_config::storage::BackupDestination {
    let settings = settings();
    settings.destinations(&settings.backend).remove(0)
}

pub(super) async fn context(
    orch: &Orchestrator,
    s3: &MockS3,
) -> (Arc<JobContext>, watch::Sender<bool>) {
    let (cancel, cancelled) = watch::channel(false);
    let backend = Arc::new(s3.backend(MockS3::small_part_options()));
    let ctx = JobContext::with_backend(orch, backend, &destination(), cancelled)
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

// WHY: must exceed MockS3::small_part_options' 5 MiB part size after compression, or
// no upload is multipart and the multipart faults never fire.
async fn seed_multipart(db: &LocalDb) {
    seed(db, 6, 1024 * 1024).await;
}

async fn seed_small(db: &LocalDb) {
    seed(db, 4, 16 * 1024).await;
}

pub(super) async fn seed(db: &LocalDb, rows: u64, row_bytes: usize) {
    db.execute_script(cairn_core_base::storage::TEST_PROJECT_SQL)
        .await
        .unwrap();
    db.execute_batch("CREATE TABLE backup_fill(id INTEGER PRIMARY KEY, payload BLOB NOT NULL)")
        .await
        .unwrap();
    db.write(|conn| {
        Box::pin(async move {
            for n in 0..rows {
                conn.execute(
                    "INSERT INTO backup_fill(id, payload) VALUES (?1, ?2)",
                    (n as i64, noise(row_bytes, 2 * n + 1)),
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();
}

pub(super) fn db_subject() -> Subject {
    Subject {
        id: DB_SUBJECT.into(),
        label: DB_SUBJECT.into(),
    }
}

async fn settle(orch: &Orchestrator, id: &str) -> RestoreStatus {
    for _ in 0..1200 {
        let status = orch.backups.restores.get(id).unwrap();
        if status.state != RestoreState::Running {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("restore {id} did not settle");
}

async fn row_digests(db: &LocalDb) -> Vec<(i64, String)> {
    db.query_all(
        "SELECT id, payload FROM backup_fill ORDER BY id",
        (),
        |row| Ok((row.i64(0)?, sha256_hex(&row.blob(1)?))),
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_database_snapshot_restores_exactly_and_a_corrupt_one_fails_closed() {
    let (orch, root) = orchestrator(None).await;
    if cairn_common::skip_ledger::skip_without_clones(&root) {
        return;
    }
    seed_multipart(&orch.db.local).await;
    orch.db.local.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('backup-fixture-workspace','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,next_issue_number,created_at,updated_at)
            VALUES('backup-fixture-project','backup-fixture-workspace','P','backup-fixture-project','/tmp/buckets',2,1,1);
         INSERT INTO threads(id,project_id,name,created_at,updated_at)
            VALUES('backup-fixture-thread','backup-fixture-project','devops',1,1);
         INSERT INTO buckets(id,project_id,thread_id,name,max_bytes,retention_policy_json,sensitivity,
                             created_by_principal_json,created_by_appearance_json,approved_request_id,created_at)
            VALUES('backup-fixture-bucket','backup-fixture-project','backup-fixture-thread','data',1000,'{}','internal','{}','{}','request',1);
         INSERT INTO bucket_objects(id,bucket_id,path,kind,sha256,size_bytes,creator_principal_json,
                                    creator_appearance_json,created_at)
            VALUES('backup-fixture-object','backup-fixture-bucket','promoted','binding','shared',4,'{}','{}',1);
         INSERT INTO bucket_blobs(sha256,size_bytes,verified_at,state)
            VALUES('shared',4,1,'present'),('scratch-only',4,1,'present'),('pin-only',4,1,'present'),('manifest-only',4,1,'present');
         INSERT INTO node_scratches(id,project_id,owner_uri,head_commit,manifest_digest,manifest_blob_sha256,created_at)
            VALUES('backup-fixture-scratch','backup-fixture-project','cairn://p/backup-fixture-project/1/1/builder','legacy-head','manifest-head','manifest-only',1);
         INSERT INTO node_scratch_manifests VALUES('backup-fixture-scratch','[]');
         INSERT INTO node_scratch_blob_refs VALUES('backup-fixture-scratch','scratch-only'),('backup-fixture-scratch','shared');
         INSERT INTO node_scratch_blob_pins VALUES('backup-fixture-scratch','pin','pin-only',1000);
         INSERT INTO bucket_projection_pins VALUES('projection','request','shared',1000);
         INSERT INTO node_scratch_replicas(scratch_id,executor_id,synced_commit,updated_at)
            VALUES('backup-fixture-scratch','executor','legacy-head',1);",
    )
    .await
    .unwrap();
    cairn_core_base::threads::testing::seed_record(&orch.db.local, "backup-thread")
        .await
        .execute_script(
            "INSERT INTO journal(kind, note) VALUES ('decision', 'kept');
             CREATE TABLE board(id INTEGER PRIMARY KEY, body TEXT);
             INSERT INTO board(body) VALUES ('mine');",
        )
        .await
        .unwrap();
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
    assert_eq!(orch.db.local.maintenance_read_open(), None);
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

    let rows_at_first = row_digests(&orch.db.local).await;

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

    let parent = tempfile::tempdir().unwrap().keep();
    let into = parent.join("restore");
    let request = |snapshot: &str| RestoreRequest {
        destination: None,
        stream: BackupStream::Db,
        project: None,
        snapshot: snapshot.to_string(),
        into: into.clone(),
        options: RestoreOptions::default(),
        instance: None,
    };
    let good = start_restore_with(&orch, ctx.clone(), request(manifest.snapshot_id.as_str()))
        .await
        .unwrap();
    let bad = start_restore_with(&orch, ctx.clone(), request(&corrupt_snapshot))
        .await
        .unwrap();
    let (good, bad) = (settle(&orch, &good).await, settle(&orch, &bad).await);
    assert_eq!(good.state, RestoreState::Ok, "{:?}", good.error);
    assert!(good.report.unwrap().contains("Stop Cairn"));
    assert_eq!(bad.state, RestoreState::Failed);
    let restored = LocalDb::open_unsynced_for_test(into.join("cairn.db"))
        .await
        .unwrap();
    assert_eq!(row_digests(&restored).await, rows_at_first);
    for table in [
        "node_scratches",
        "node_scratch_manifests",
        "node_scratch_blob_refs",
        "node_scratch_blob_pins",
        "bucket_projection_pins",
        "node_scratch_replicas",
    ] {
        let sql = format!("SELECT count(*) FROM {table}");
        assert_ne!(
            orch.db.local.query_opt_i64(&sql, ()).await.unwrap(),
            Some(0)
        );
        assert_eq!(
            restored.query_opt_i64(&sql, ()).await.unwrap(),
            Some(0),
            "{table}"
        );
    }
    assert_eq!(
        restored
            .query_all(
                "SELECT sha256 FROM bucket_blobs ORDER BY sha256",
                (),
                |row| row.text(0)
            )
            .await
            .unwrap(),
        ["shared"],
    );
    assert_eq!(
        restored
            .query_opt_text(
                "SELECT sha256 FROM bucket_objects WHERE path = 'promoted'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
        Some("shared"),
    );
    let restored = Arc::new(restored);
    let record = cairn_core_base::threads::db_store::ThreadStore::open(&restored, "backup-thread")
        .await
        .unwrap();
    assert_eq!(
        record
            .query_opt_text("SELECT j.note || b.body FROM journal j, board b", ())
            .await
            .unwrap()
            .as_deref(),
        Some("keptmine")
    );
    drop((record, restored));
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

    let refused = start_restore_with(&orch, ctx.clone(), request(manifest.snapshot_id.as_str()))
        .await
        .unwrap_err();
    assert!(refused.contains("not empty"), "{refused}");

    let (fresh, _fresh_root) = orchestrator(None).await;
    let (fresh_ctx, _fresh_cancel) = context(&fresh, &s3).await;
    assert_ne!(fresh_ctx.instance_id, ctx.instance_id);
    let found = cairn_backup::backup::discover(&fresh_ctx).await.unwrap();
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
            &destination(),
            watch::channel(false).1,
        )
        .await
        .unwrap()
        .reading_from(Some(ctx.instance_id.clone()))
        .unwrap(),
    );
    let index =
        cairn_common::secret_store_backup_index::index_key(&reading.source_instance).unwrap();
    s3.insert(
        &format!("{}{index}", reading.prefix),
        b"{".to_vec(),
        chrono::DateTime::UNIX_EPOCH,
    );
    let listed = list_with(&reading, None, None).await.unwrap();
    assert_eq!(listed.snapshots.len(), 2);
    assert!(listed
        .snapshots
        .iter()
        .all(|row| row.stream == BackupStream::Db.as_str()));
    assert_eq!(listed.warnings.len(), 1);
    assert!(listed.warnings[0].contains("parse sealed backup index"));
    assert!(list_with(&reading, Some(BackupStream::Secrets), None)
        .await
        .unwrap_err()
        .contains("parse sealed backup index"));
    let recovered = parent.join("recovered");
    let id = start_restore_with(
        &fresh,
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
    assert_eq!(row_digests(&restored).await, rows_at_first);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_uses_manifest_subseconds_and_falls_back_to_snapshot_ids() {
    let (orch, _) = orchestrator(None).await;
    let s3 = MockS3::start().await;
    let (ctx, _cancel) = context(&orch, &s3).await;
    let prefix = format!("team/backups/db/{}/", ctx.instance_id);
    let mut ids = Vec::new();
    for (suffix, created_at) in [
        ("000001", Some("2026-12-09T12:30:00.9Z")),
        ("ffffff", Some("2026-12-09T12:30:00.1Z")),
        ("fffffe", Some("invalid")),
        ("fffffd", None),
    ] {
        let id = SnapshotId::parse(&format!("20261209T123000Z-{suffix}")).unwrap();
        let mut manifest = serde_json::json!({"format_version": 1, "snapshot_id": id.as_str()});
        if let Some(at) = created_at {
            manifest["created_at"] = at.into();
        }
        s3.insert(
            &format!("{prefix}{id}/manifest.json"),
            serde_json::to_vec(&manifest).unwrap(),
            id.created_at(),
        );
        ids.push(id);
    }
    let snapshots = list_snapshots(ctx.backend.as_ref(), &prefix).await.unwrap();
    let policy = retention::RetentionPolicy {
        hourly: 1,
        daily: 1,
        weekly: 1,
        minimum: 2,
    };
    let result = cairn_backup::backup::apply_retention_for_test(
        ctx.backend.as_ref(),
        &snapshots,
        policy,
        ids[0].created_at(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(result.kept, ids[..2]);
    assert_eq!(result.snapshots, ids[2..]);
    assert!(result.orphans.is_empty());
}

#[tokio::test]
async fn failed_passes_commit_and_prune_nothing_and_a_committed_pass_prunes_to_the_policy() {
    let (orch, root) = orchestrator(None).await;
    if cairn_common::skip_ledger::skip_without_clones(&root) {
        return;
    }
    seed_multipart(&orch.db.local).await;
    let s3 = MockS3::start().await;
    let (cancel, cancelled) = watch::channel(false);
    let mut floor_destination = destination();
    floor_destination.schedule.retention = cairn_config::storage::BackupRetention {
        hourly: 0,
        daily: 0,
        weekly: 0,
        minimum: 2,
    };
    let ctx = JobContext::with_backend(
        &orch,
        Arc::new(s3.backend(MockS3::small_part_options())),
        &floor_destination,
        cancelled,
    )
    .await
    .unwrap();
    let ctx = Arc::new(ctx);
    let prefix = format!("team/backups/db/{}/", ctx.instance_id);

    let now = chrono::Utc::now();
    let mut seeded = Vec::new();
    for n in -2..38i64 {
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
        assert!(!root.join(STAGING_DIR).exists());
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
    let mut expected = vec![committed.to_string(), seeded[0].to_string()];
    expected.sort();
    let mut surviving: Vec<String> = list_snapshots(ctx.backend.as_ref(), &prefix)
        .await
        .unwrap()
        .into_iter()
        .filter(|snapshot| snapshot.committed)
        .map(|snapshot| snapshot.id.to_string())
        .collect();
    surviving.sort();
    assert!(surviving.iter().any(|id| id == committed.as_str()));
    assert_eq!(surviving, expected);
    assert!(
        s3.object(&format!("{prefix}{malformed}/manifest.json"))
            .is_none(),
        "a malformed manifest is an orphan, swept past the grace"
    );

    cairn_backup::backup::db_job::prune_for_test(&ctx, chrono::Utc::now(), None)
        .await
        .unwrap();
    let left = list_snapshots(ctx.backend.as_ref(), &prefix).await.unwrap();
    assert_eq!(left.len(), 2, "{left:?}");
    assert!(left.iter().any(|snapshot| snapshot.id == committed));
}

fn git(repo: &Path, args: &[&str]) {
    cairn_vcs::jj::testing::git(repo, args);
}

fn seed_backed_store(root: &Path, repo: &Path) -> PathBuf {
    let store = cairn_core_base::jj::project_store_dir(root, repo).join(".jj/repo/store");
    std::fs::create_dir_all(&store).unwrap();
    std::fs::write(store.join("git_target"), ".git").unwrap();
    git(&store, &["init", "-q", "-b", "main"]);
    store.join(".git")
}

struct JjFixture {
    orch: Orchestrator,
    root: PathBuf,
    repo: PathBuf,
    store: PathBuf,
    destination: cairn_config::storage::BackupDestination,
    ctx: Arc<JobContext>,
}

async fn jj_fixture() -> JjFixture {
    let bin = cairn_vcs::jj::testing::jj_bin().expect("jj fixture binary");
    let (orch, root) = orchestrator(Some(&bin)).await;
    let repo = root.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    cairn_vcs::jj::testing::init_project(&repo);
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
    let archive = root.join("archive");
    std::fs::create_dir_all(&archive).unwrap();
    let mut destination = destination();
    destination.target = cairn_config::storage::DestinationTarget::Directory {
        path: archive.to_string_lossy().into_owned(),
    };
    let ctx = Arc::new(
        JobContext::with_backend(
            &orch,
            Arc::new(cairn_storage::file::FileBackend::new(archive)),
            &destination,
            watch::channel(false).1,
        )
        .await
        .unwrap(),
    );
    JjFixture {
        orch,
        root,
        repo,
        store,
        destination,
        ctx,
    }
}

#[tokio::test]
async fn a_jj_backup_accepts_freshened_git_files_and_refuses_altered_ones() {
    use cairn_backup::backup::jj_job::{CaptureHook, StoreLayout, CAPTURE_HOOK};
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::time::{Duration, SystemTime};

    let JjFixture {
        root,
        repo,
        store,
        ctx,
        ..
    } = jj_fixture().await;
    std::fs::write(repo.join("packed"), "an object Git packs").unwrap();
    git(&repo, &["add", "packed"]);
    git(&repo, &["commit", "-q", "-m", "packed"]);
    git(&repo, &["repack", "-a", "-d", "-q"]);
    std::fs::write(repo.join("loose"), "an object Git leaves loose").unwrap();
    git(&repo, &["hash-object", "-w", "loose"]);
    let objects = StoreLayout::resolve(&store).unwrap().git.join("objects");
    let oid = std::process::Command::new("git")
        .current_dir(&repo)
        .args(["hash-object", "loose"])
        .output()
        .unwrap();
    let oid = String::from_utf8(oid.stdout).unwrap();
    let loose = PathBuf::from(&oid[..2]).join(oid[2..].trim());
    let packs: Vec<PathBuf> = std::fs::read_dir(objects.join("pack"))
        .unwrap()
        .map(|entry| Path::new("pack").join(entry.unwrap().file_name()))
        .filter(|path| path.extension().is_some_and(|ext| ext == "pack"))
        .collect();
    assert_eq!(packs.len(), 1, "{packs:?}");
    let pack = packs[0].clone();
    let originals =
        [&loose, &pack].map(|path| (path.clone(), std::fs::read(objects.join(path)).unwrap()));
    let listed_at = SystemTime::now() - Duration::from_secs(3600);
    let modified = |path: &Path| {
        std::fs::metadata(objects.join(path))
            .unwrap()
            .modified()
            .unwrap()
    };
    let backdate = || {
        for path in [&loose, &pack] {
            std::fs::File::open(objects.join(path))
                .unwrap()
                .set_times(std::fs::FileTimes::new().set_modified(listed_at))
                .unwrap();
        }
    };
    let snapshot_prefix = format!("backups/jj/{}/p1/snapshots/", ctx.instance_id);
    let manifests = || async {
        cairn_storage::backup::list_all(ctx.backend.as_ref(), &snapshot_prefix)
            .await
            .unwrap()
            .into_iter()
            .filter(|entry| entry.key.ends_with("/manifest.json"))
            .count()
    };
    let subject = JjJob.subjects(&ctx).await.unwrap().remove(0);

    for (pass, phase) in ["scan", "uploaded", "uploaded"].into_iter().enumerate() {
        backdate();
        let before = [modified(&loose), modified(&pack)];
        let attempts = Arc::new(AtomicUsize::new(0));
        let (attempts_for_hook, repo_for_hook) = (attempts.clone(), repo.clone());
        let freshen: CaptureHook = Arc::new(move |at, _| {
            if at == "scan" {
                attempts_for_hook.fetch_add(1, Relaxed);
            }
            if at == phase {
                git(&repo_for_hook, &["hash-object", "-w", "loose", "packed"]);
            }
        });
        let result = CAPTURE_HOOK
            .scope(freshen, JjJob.run(&ctx, &subject, None))
            .await;
        assert_eq!(
            result.outcome,
            BackupOutcome::Ok,
            "{phase}: {:?}",
            result.detail
        );
        assert_eq!(attempts.load(Relaxed), 1, "{phase}");
        assert!(
            modified(&loose) > before[0],
            "Git freshens the loose object"
        );
        assert!(modified(&pack) > before[1], "Git freshens the pack");
        let snapshot = SnapshotId::parse(result.snapshot_id.as_deref().unwrap()).unwrap();
        let into = root.join(format!("freshened-{pass}"));
        JjJob
            .restore(
                &ctx,
                &subject.id,
                &snapshot,
                &into,
                &into,
                &RestoreOptions::default(),
            )
            .await
            .unwrap();
        for (path, bytes) in &originals {
            assert_eq!(
                &std::fs::read(into.join("git/objects").join(path)).unwrap(),
                bytes,
                "{phase}: {}",
                path.display()
            );
        }
    }

    fn put(path: &Path, bytes: &[u8]) {
        let _ = std::fs::remove_file(path);
        std::fs::write(path, bytes).unwrap();
    }
    let committed = manifests().await;
    let small_pack = |content: &str| {
        use std::io::Write as _;
        std::fs::write(repo.join("small"), content).unwrap();
        let run = |args: &[&str], input: &[u8]| {
            let mut child = std::process::Command::new("git")
                .current_dir(&repo)
                .args(args)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            child.stdin.take().unwrap().write_all(input).unwrap();
            let output = child.wait_with_output().unwrap();
            assert!(output.status.success(), "git {args:?}");
            output.stdout
        };
        let oid = run(&["hash-object", "-w", "small"], b"");
        let prefix = objects.join("pack/pack");
        let name = run(
            &["pack-objects", "-q", prefix.to_str().unwrap()],
            oid.as_slice(),
        );
        let name = String::from_utf8(name).unwrap();
        let path = PathBuf::from(format!("pack/pack-{}.pack", name.trim()));
        let bytes = std::fs::read(objects.join(&path)).unwrap();
        (path, bytes)
    };
    let replaced = small_pack("aaa");
    let (_, replacement) = small_pack("bbb");
    assert_eq!(replaced.1.len(), replacement.len());
    assert_ne!(replaced.1, replacement);
    let mut cases = vec![
        (&originals[1], "alter", "scan"),
        (&replaced, "replace", "scan"),
        (&replaced, "replace", "uploaded"),
    ];
    for original in &originals {
        for mutation in ["alter", "truncate", "delete"] {
            cases.push((original, mutation, "uploaded"));
        }
    }
    for ((path, bytes), mutation, phase) in cases {
        backdate();
        let target = objects.join(path);
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_for_hook = attempts.clone();
        let (target_for_hook, bytes_for_hook) = (target.clone(), bytes.clone());
        let replacement = replacement.clone();
        let mutate: CaptureHook = Arc::new(move |at, _| {
            if at == "scan" && attempts_for_hook.fetch_add(1, Relaxed) > 0 && phase != "scan" {
                put(&target_for_hook, &bytes_for_hook);
            }
            if at != phase {
                return;
            }
            match mutation {
                "alter" => {
                    let mut altered = std::fs::read(&target_for_hook).unwrap();
                    let middle = altered.len() / 2;
                    altered[middle] = altered[middle].wrapping_add(1);
                    put(&target_for_hook, &altered);
                }
                "truncate" => put(
                    &target_for_hook,
                    &bytes_for_hook[..bytes_for_hook.len() / 2],
                ),
                "replace" => put(&target_for_hook, &replacement),
                "delete" => std::fs::remove_file(&target_for_hook).unwrap(),
                _ => unreachable!(),
            }
        });
        let refused = CAPTURE_HOOK
            .scope(mutate, JjJob.run(&ctx, &subject, None))
            .await;
        put(&target, bytes);
        let case = format!("{mutation} {} at {phase}", path.display());
        assert_eq!(
            refused.outcome,
            BackupOutcome::Failed,
            "{case}: {:?}",
            refused.detail
        );
        assert_eq!(attempts.load(Relaxed), 2, "{case}");
        let detail = refused.detail.unwrap();
        assert!(detail.starts_with("source-changed:"), "{case}: {detail}");
        let name = path.file_name().unwrap().to_str().unwrap();
        assert!(detail.contains(name), "{case}: {detail}");
    }
    assert_eq!(manifests().await, committed);
}

#[tokio::test]
async fn jj_backup_releases_the_writer_before_scan_and_drains_a_late_cut() {
    use cairn_backup::backup::jj_job::{CaptureHook, StoreLayout, CAPTURE_HOOK};
    use cairn_core::internal::orchestrator::StoreLockClass;
    use std::time::Duration;

    let JjFixture {
        orch,
        root,
        repo,
        store,
        mut destination,
        ctx,
    } = jj_fixture().await;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let op_head = || {
        jj.run(
            &store,
            &[
                "op",
                "log",
                "-n1",
                "--no-graph",
                "-T",
                "id",
                "--ignore-working-copy",
            ],
            "read the live operation",
        )
        .unwrap()
    };
    git(&repo, &["repack", "-a", "-d", "-q"]);
    let cut_head = op_head();
    let snapshot_prefix = format!("backups/jj/{}/p1/snapshots/", ctx.instance_id);
    let manifests = || async {
        cairn_storage::backup::list_all(ctx.backend.as_ref(), &snapshot_prefix)
            .await
            .unwrap()
            .into_iter()
            .filter(|entry| entry.key.ends_with("/manifest.json"))
            .count()
    };
    let subject = JjJob.subjects(&ctx).await.unwrap().remove(0);

    for stall in [true, false] {
        let (cut_tx, mut cut_rx) = tokio::sync::mpsc::unbounded_channel();
        let (scan_tx, mut scan_rx) = tokio::sync::mpsc::unbounded_channel();
        let (release_cut, cut_released) = std::sync::mpsc::channel();
        let (release_scan, scan_released) = std::sync::mpsc::channel();
        let cut_released = std::sync::Mutex::new(cut_released);
        let scan_released = std::sync::Mutex::new(scan_released);
        let hook: CaptureHook = Arc::new(move |phase, path| match phase {
            "cut" => {
                cut_tx.send(()).unwrap();
                cut_released
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(15))
                    .expect("release cut barrier");
                if stall {
                    std::fs::write(path.join("late-output"), "must never publish").unwrap();
                }
            }
            "mutable-directory" => {
                for pruned in [
                    "jj/repo/index",
                    "jj/repo/store/extra",
                    "git/objects/pack",
                    "jj/repo/op_store/operations",
                    "jj/repo/op_store/views",
                ] {
                    assert!(!path.starts_with(pruned), "entered {}", path.display());
                }
                if let Ok(fanout) = path.strip_prefix("git/objects") {
                    assert!(!fanout.components().next().is_some_and(|name| {
                        let name = name.as_os_str().to_string_lossy();
                        name.len() == 2 && name.bytes().all(|byte| byte.is_ascii_hexdigit())
                    }));
                }
            }
            "immutable-walk" => {
                scan_tx.send(()).unwrap();
                scan_released
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(15))
                    .expect("release scan barrier");
            }
            _ => {}
        });
        let (ctx_for, subject_for) = (ctx.clone(), subject.clone());
        let backup = cairn_common::task::spawn(CAPTURE_HOOK.scope(hook, async move {
            JjJob.run(&ctx_for, &subject_for, None).await
        }));
        let bound = Duration::from_secs(4);
        tokio::time::timeout(bound, cut_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let acquire = orch.acquire_jj_store_lock_with_timeout(
            &store,
            StoreLockClass::Foreground,
            "backup test writer",
            Some(bound),
        );
        tokio::pin!(acquire);
        assert!(matches!(
            futures_util::poll!(&mut acquire),
            std::task::Poll::Pending
        ));
        if stall {
            let guard = tokio::time::timeout(bound, acquire).await.unwrap().unwrap();
            assert!(!backup.is_finished(), "the stalled worker has not drained");
            drop(guard);
            release_cut.send(()).unwrap();
            let result = backup.await.unwrap();
            assert_eq!(result.outcome, BackupOutcome::Failed, "{:?}", result.detail);
            assert!(result
                .lock_held_ms
                .is_some_and(|ms| (1900..3500).contains(&ms)));
            assert_eq!(manifests().await, 0);
        } else {
            release_cut.send(()).unwrap();
            tokio::time::timeout(bound, scan_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let guard = tokio::time::timeout(bound, acquire).await.unwrap().unwrap();
            std::fs::write(repo.join("later"), "not in the captured commit").unwrap();
            git(&repo, &["add", "later"]);
            git(&repo, &["commit", "-q", "-m", "after cut"]);
            git(&repo, &["branch", "after-cut"]);
            cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
            assert_ne!(op_head(), cut_head);
            drop(guard);
            release_scan.send(()).unwrap();
            let result = tokio::time::timeout(Duration::from_secs(90), backup)
                .await
                .expect("finish backup after the scan barrier")
                .unwrap();
            assert_eq!(result.outcome, BackupOutcome::Ok, "{:?}", result.detail);
            let snapshot = SnapshotId::parse(result.snapshot_id.as_deref().unwrap()).unwrap();
            let into = root.join("cut-restored");
            JjJob
                .restore(
                    &ctx,
                    &subject.id,
                    &snapshot,
                    &into,
                    &into,
                    &RestoreOptions::default(),
                )
                .await
                .unwrap();
            assert!(!into.join("git/refs/heads/after-cut").exists());
            let restored_operation = jj
                .run(
                    &into.join("jj-store"),
                    &[
                        "op",
                        "log",
                        "-n1",
                        "--no-graph",
                        "-T",
                        "id",
                        "--ignore-working-copy",
                    ],
                    "read the restored operation",
                )
                .unwrap();
            assert_eq!(restored_operation, cut_head);
            assert!(!into.join("late-output").exists());

            let scans = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let scans_for_hook = scans.clone();
            let repo_for_hook = repo.clone();
            let repack: CaptureHook = Arc::new(move |phase, _| {
                use std::sync::atomic::Ordering::Relaxed;
                if phase == "scan" && scans_for_hook.fetch_add(1, Relaxed) == 0 {
                    git(&repo_for_hook, &["repack", "-a", "-d", "-q"]);
                }
            });
            let incremental = CAPTURE_HOOK
                .scope(repack, JjJob.run(&ctx, &subject, None))
                .await;
            assert_eq!(
                incremental.outcome,
                BackupOutcome::Ok,
                "{:?}",
                incremental.detail
            );
            assert_eq!(scans.load(std::sync::atomic::Ordering::Relaxed), 2);
            assert_ne!(incremental.generation, result.generation);
            let latest = SnapshotId::parse(incremental.snapshot_id.as_deref().unwrap()).unwrap();
            JjJob
                .verify(&ctx, &subject.id, latest.as_str())
                .await
                .unwrap();

            let op_file = store
                .join(".jj/repo/op_store/operations")
                .join(op_head().trim());
            let saved = root.join("held-operation");
            let (op_for_hook, saved_for_hook) = (op_file.clone(), saved.clone());
            let delete_reused: CaptureHook = Arc::new(move |phase, _| match phase {
                "scan" if saved_for_hook.exists() => {
                    std::fs::rename(&saved_for_hook, &op_for_hook).unwrap();
                }
                "uploaded" => {
                    std::fs::rename(&op_for_hook, &saved_for_hook).unwrap();
                }
                _ => {}
            });
            let refused = CAPTURE_HOOK
                .scope(delete_reused, JjJob.run(&ctx, &subject, None))
                .await;
            std::fs::rename(&saved, &op_file).unwrap();
            assert_eq!(
                refused.outcome,
                BackupOutcome::Failed,
                "{:?}",
                refused.detail
            );
            assert!(refused.detail.unwrap().contains("vanished"));
            assert_eq!(manifests().await, 2);

            std::fs::write(repo.join("later"), "a new object for the appended pack").unwrap();
            git(&repo, &["add", "later"]);
            git(&repo, &["commit", "-q", "-m", "another commit"]);
            cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
            let pack_dir = StoreLayout::resolve(&store)
                .unwrap()
                .git
                .join("objects/pack");
            let pack_names = || {
                std::fs::read_dir(&pack_dir)
                    .unwrap()
                    .map(|entry| entry.unwrap().file_name())
                    .collect::<std::collections::BTreeSet<_>>()
            };
            let before = pack_names();
            let object = std::process::Command::new("git")
                .current_dir(&repo)
                .args(["hash-object", "later"])
                .output()
                .unwrap();
            assert!(object.status.success());
            let oid = std::str::from_utf8(&object.stdout).unwrap().trim();
            let loose = pack_dir.parent().unwrap().join(&oid[..2]).join(&oid[2..]);
            assert!(loose.is_file());
            let repo_for_hook = repo.clone();
            let in_flight = pack_dir.join("pack-in-flight.pack");
            let in_flight_for_hook = in_flight.clone();
            let append_pack: CaptureHook = Arc::new(move |phase, _| {
                if phase == "scan" {
                    git(&repo_for_hook, &["repack", "-d", "-q"]);
                    std::fs::write(&in_flight_for_hook, b"PACK").unwrap();
                }
            });
            destination.schedule.retention = cairn_config::storage::BackupRetention {
                hourly: 0,
                daily: 0,
                weekly: 0,
                minimum: 2,
            };
            let final_ctx = JobContext::with_backend(
                &orch,
                ctx.backend.clone(),
                &destination,
                watch::channel(false).1,
            )
            .await
            .unwrap();
            let appended = CAPTURE_HOOK
                .scope(append_pack, JjJob.run(&final_ctx, &subject, None))
                .await;
            assert_eq!(appended.outcome, BackupOutcome::Ok, "{:?}", appended.detail);
            let snapshot = SnapshotId::parse(appended.snapshot_id.as_deref().unwrap()).unwrap();
            assert!(
                !loose.exists(),
                "repack must prune the reachable loose object"
            );
            let mut after = pack_names();
            assert!(before.is_subset(&after));
            assert!(after.remove(in_flight.file_name().unwrap()));
            let added: Vec<_> = after.difference(&before).map(Path::new).collect();
            assert!(added.iter().any(|path| path.extension().unwrap() == "pack"));
            assert!(added.iter().any(|path| path.extension().unwrap() == "idx"));

            let restored = root.join("additive-pack-restored");
            JjJob
                .restore(
                    &ctx,
                    &subject.id,
                    &snapshot,
                    &restored,
                    &restored,
                    &RestoreOptions::default(),
                )
                .await
                .unwrap();
            let restored_packs = restored.join("git/objects/pack");
            assert!(before
                .iter()
                .any(|name| restored_packs.join(name).is_file()));
            for name in added {
                if matches!(
                    name.extension().and_then(|ext| ext.to_str()),
                    Some("pack" | "idx")
                ) {
                    assert!(
                        restored_packs.join(name).is_file(),
                        "missing {}",
                        name.display()
                    );
                }
            }
            assert!(!restored_packs.join(in_flight.file_name().unwrap()).exists());
            std::fs::remove_file(in_flight).unwrap();
            assert_eq!(manifests().await, 2);

            for mutation in ["delete", "size"] {
                let probes = [
                    pack_dir.join("pack-probe-a.pack"),
                    pack_dir.join("pack-probe-b.pack"),
                ];
                for probe in &probes {
                    std::fs::write(probe, b"PACK").unwrap();
                }
                let probes_for_hook = probes.clone();
                let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let attempts_for_hook = attempts.clone();
                let mutate: CaptureHook = Arc::new(move |phase, _| {
                    if phase != "scan" {
                        return;
                    }
                    let attempt =
                        attempts_for_hook.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let path = &probes_for_hook[attempt];
                    match mutation {
                        "delete" => std::fs::remove_file(path).unwrap(),
                        "size" => std::fs::write(path, b"truncated pack fixture").unwrap(),
                        _ => unreachable!(),
                    }
                });
                let refused = CAPTURE_HOOK
                    .scope(mutate, JjJob.run(&ctx, &subject, None))
                    .await;
                assert_eq!(attempts.load(std::sync::atomic::Ordering::Relaxed), 2);
                assert_eq!(
                    refused.outcome,
                    BackupOutcome::Failed,
                    "{mutation}: {:?}",
                    refused.detail
                );
                let detail = refused.detail.unwrap();
                assert!(
                    detail.starts_with("source-changed:"),
                    "{mutation}: {detail}"
                );
                assert!(detail.contains("pack-probe-b.pack"), "{mutation}: {detail}");
                for probe in probes.into_iter().filter(|probe| probe.exists()) {
                    std::fs::remove_file(probe).unwrap();
                }
            }
            assert_eq!(manifests().await, 2);
        }
    }
}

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
    let id = start_restore_with(
        &orch,
        ctx.clone(),
        RestoreRequest {
            destination: None,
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
        cairn_backup::backup::jj_job::ref_lines(&restored_git),
        cairn_backup::backup::jj_job::ref_lines(&repo.join(".git"))
    );
    assert!(into.join("jj-store/.jj/repo/op_heads/heads").is_dir());

    let (fresh, _fresh_root) = orchestrator(Some(&bin)).await;
    let (fresh_ctx, _fresh_cancel) = context(&fresh, &s3).await;
    let reading = Arc::new(
        JobContext::with_backend(
            &fresh,
            fresh_ctx.backend.clone(),
            &destination(),
            watch::channel(false).1,
        )
        .await
        .unwrap()
        .reading_from(Some(ctx.instance_id.clone()))
        .unwrap(),
    );
    let index =
        cairn_common::secret_store_backup_index::index_key(&reading.source_instance).unwrap();
    s3.insert(
        &format!("{}{index}", reading.prefix),
        b"{".to_vec(),
        chrono::DateTime::UNIX_EPOCH,
    );
    let listed = list_with(&reading, None, None).await.unwrap();
    assert!(listed
        .snapshots
        .iter()
        .any(|snapshot| snapshot.snapshot_id == manifest.snapshot_id.as_str()));
    assert_eq!(listed.warnings.len(), 1);
    let project = list_with(&reading, None, Some("p1".into())).await.unwrap();
    assert!(project
        .snapshots
        .iter()
        .any(|snapshot| snapshot.snapshot_id == manifest.snapshot_id.as_str()));
    assert!(project.warnings.is_empty());
    let recovered = tempfile::tempdir().unwrap().keep().join("recovered");
    let id = start_restore_with(
        &fresh,
        reading,
        RestoreRequest {
            destination: None,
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
        cairn_backup::backup::jj_job::ref_lines(&recovered.join("git")),
        cairn_backup::backup::jj_job::ref_lines(&repo.join(".git"))
    );

    let layout = cairn_backup::backup::jj_job::StoreLayout::resolve(&store).unwrap();
    let refs = layout.git.join("refs/jj/backup-fixture");
    std::fs::create_dir_all(&refs).unwrap();
    let commit = cairn_vcs::jj::testing::git_stdout(&repo, &["rev-parse", "HEAD"]);
    let ref_bytes = format!("{}\n", commit.trim());
    for i in 0..20_001 {
        std::fs::write(refs.join(format!("ref-{i}")), &ref_bytes).unwrap();
    }
    let extra = store.join(".jj/repo/store/extra");
    std::fs::create_dir_all(&extra).unwrap();
    for i in 0..512 {
        std::fs::write(extra.join(format!("backup-fixture-{i}")), b"extra").unwrap();
    }
    let caches = ["objects/pack/multi-pack-index", "objects/info/commit-graph"];
    for cache in caches {
        let path = layout.git.join(cache);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::File::create(path)
            .unwrap()
            .set_len(8 * 1024 * 1024)
            .unwrap();
    }
    let result = JjJob.run(&ctx, &subject, None).await;
    assert_eq!(result.outcome, BackupOutcome::Ok, "{:?}", result.detail);
    let snapshot = SnapshotId::parse(result.snapshot_id.as_deref().unwrap()).unwrap();
    let lock_ms = result.lock_held_ms.unwrap();
    eprintln!("20,001-ref mutable cut: {lock_ms} ms");
    assert!(lock_ms < 2_000);
    let into = root.join("large-restored");
    JjJob
        .restore(
            &ctx,
            &subject.id,
            &snapshot,
            &into,
            &into,
            &RestoreOptions::default(),
        )
        .await
        .unwrap();
    for cache in caches {
        assert!(!into.join("git").join(cache).exists(), "{cache}");
    }
    assert_eq!(
        std::fs::read_dir(into.join("git/refs/jj/backup-fixture"))
            .unwrap()
            .count(),
        20_001
    );
    assert!(into
        .join("jj-store/.jj/repo/store/extra/backup-fixture-511")
        .is_file());

    std::fs::File::create(store.join(".jj/repo/store/oversize-fixture"))
        .unwrap()
        .set_len(65 * 1024 * 1024)
        .unwrap();
    let oversize = JjJob.run(&ctx, &subject, None).await;
    assert_eq!(
        oversize.outcome,
        BackupOutcome::Failed,
        "{:?}",
        oversize.detail
    );
    assert!(oversize
        .detail
        .unwrap()
        .contains("mutable cut exceeds its byte limit"));
    assert!(oversize.snapshot_id.is_none());
}

#[tokio::test]
async fn the_kill_switch_refuses_manual_passes_and_the_summary_reports_runs() {
    let (orch, _root) = orchestrator(None).await;
    let _ = orch.backups.allowed.set(false);
    let refused = trigger_manual(
        &orch,
        ManualRequest::default(),
        cairn_core::object_storage::StorageCause::orchestrator("test-device"),
    )
    .await
    .unwrap_err();
    assert!(refused.contains(KILL_SWITCH_ENV), "{refused}");

    let db = &orch.db.local;
    let id = cairn_db::storage::backups::start_run(
        db,
        "default",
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

async fn booted_orchestrator() -> (Orchestrator, PathBuf) {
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
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    (orch, root)
}

fn folder_destination(id: &str, path: &Path) -> cairn_config::storage::BackupDestination {
    let path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    cairn_config::storage::destination_from_json(serde_json::json!({
        "id": id,
        "label": format!("Folder {id}"),
        "target": {"kind": "directory", "path": path},
        "minFreeBytes": 0,
    }))
    .unwrap()
}

fn save_destinations(root: &Path, list: Vec<cairn_config::storage::BackupDestination>) {
    let settings = StorageSettings {
        backend: cairn_config::storage::StorageBackendSettings::Local,
        backups: cairn_config::storage::BackupDestinations::Listed(list),
    };
    cairn_config::storage::set_storage_settings(root, Some(&settings)).unwrap();
}

fn folder_path(destination: &cairn_config::storage::BackupDestination) -> PathBuf {
    match &destination.target {
        cairn_config::storage::DestinationTarget::Directory { path } => PathBuf::from(path),
        cairn_config::storage::DestinationTarget::S3(_) => panic!("a folder destination"),
    }
}

async fn db_runs(orch: &Orchestrator, destination: &str) -> Vec<(String, Option<String>)> {
    orch.db
        .local
        .query_all(
            "SELECT outcome, detail FROM backup_runs WHERE destination = ?1 AND stream = 'db' \
             ORDER BY id",
            (destination.to_string(),),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
}

fn test_cause() -> StorageCause {
    StorageCause::orchestrator("device-1")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_folder_destination_backs_up_on_its_own_and_a_missing_one_fails_alone() {
    let (orch, root) = booted_orchestrator().await;
    if cairn_common::skip_ledger::skip_without_clones(&root) {
        return;
    }
    seed_small(&orch.db.local).await;
    let a = folder_destination("a", &tempfile::tempdir().unwrap().keep());
    let b = folder_destination("b", &tempfile::tempdir().unwrap().keep());
    for destination in [&a, &b] {
        destination::write_marker(&folder_path(destination), &destination.id).unwrap();
    }
    save_destinations(&root, vec![a.clone(), b.clone()]);
    let (_stop, shutdown) = watch::channel(false);

    let held = orch
        .backups
        .destination_permit("a")
        .try_acquire_owned()
        .unwrap();
    for started in scheduler::tick(&orch, &shutdown, false).await {
        started.await.unwrap();
    }
    assert_eq!(db_runs(&orch, "b").await, [("ok".to_string(), None)]);
    assert!(
        db_runs(&orch, "a").await.is_empty(),
        "a stalled destination is skipped and delays nothing else"
    );
    drop(held);
    for started in scheduler::tick(&orch, &shutdown, false).await {
        started.await.unwrap();
    }
    assert_eq!(
        db_runs(&orch, "a").await,
        [("ok".to_string(), None)],
        "b's commit does not make a's database look unchanged"
    );

    let listed_a = list(
        &orch,
        Some("a"),
        Some(BackupStream::Db),
        None,
        None,
        test_cause(),
    )
    .await
    .unwrap();
    let listed_b = list(
        &orch,
        Some("b"),
        Some(BackupStream::Db),
        None,
        None,
        test_cause(),
    )
    .await
    .unwrap();
    let listed_a = listed_a.snapshots;
    let listed_b = listed_b.snapshots;
    assert_eq!((listed_a.len(), listed_b.len()), (1, 1));
    assert_ne!(listed_a[0].snapshot_id, listed_b[0].snapshot_id);
    let unnamed = list(&orch, None, None, None, None, test_cause())
        .await
        .unwrap_err();
    assert!(unnamed.contains("Name a destination: a, b"), "{unnamed}");

    let mut a_off = a.clone();
    a_off.schedule.enabled = false;
    save_destinations(&root, vec![a_off, b.clone()]);
    let restore = |destination: &str, snapshot: &str, into: PathBuf| RestoreRequest {
        destination: Some(destination.to_string()),
        stream: BackupStream::Db,
        project: None,
        snapshot: snapshot.to_string(),
        into,
        options: RestoreOptions::default(),
        instance: None,
    };
    let into = tempfile::tempdir().unwrap().keep().join("restored");
    let id = start_restore(
        &orch,
        restore("a", &listed_a[0].snapshot_id, into.clone()),
        test_cause(),
    )
    .await
    .unwrap();
    let status = settle(&orch, &id).await;
    assert_eq!(status.state, RestoreState::Ok, "{:?}", status.error);
    assert!(into.join("cairn.db").exists());
    let verify = start_verify(
        &orch,
        Some("b".into()),
        BackupStream::Db,
        None,
        listed_b[0].snapshot_id.clone(),
        None,
        test_cause(),
    )
    .await
    .unwrap();
    assert_eq!(settle(&orch, &verify).await.state, RestoreState::Ok);
    let refused = start_restore(
        &orch,
        restore("a", &listed_a[0].snapshot_id, folder_path(&b).join("x")),
        test_cause(),
    )
    .await
    .unwrap_err();
    assert!(refused.contains("overlaps"), "{refused}");

    let b_root = folder_path(&b);
    std::fs::rename(&b_root, b_root.with_extension("unplugged")).unwrap();
    let ids = trigger_manual(&orch, ManualRequest::default(), test_cause())
        .await
        .unwrap();
    assert!(!ids.is_empty());
    let runs = db_runs(&orch, "b").await;
    let (outcome, detail) = runs.last().unwrap();
    assert_eq!(outcome, "failed");
    let detail = detail.clone().unwrap();
    assert!(
        detail.starts_with("Folder not connected: Folder b: ")
            && detail.contains("is not reachable (is the drive mounted?)"),
        "{detail}"
    );
    let summary = summary(&orch).await.unwrap();
    let row = summary
        .destinations
        .iter()
        .find(|destination| destination.id == "b")
        .unwrap();
    assert_eq!(row.problem.as_deref(), Some(detail.as_str()));
    assert_eq!(row.kind, "directory");
    let a_row = summary
        .destinations
        .iter()
        .find(|destination| destination.id == "a")
        .unwrap();
    assert!(!a_row.enabled);
    assert_eq!(a_row.problem, None);
}

#[tokio::test]
async fn a_committed_database_pass_marks_only_its_own_destination() {
    let (orch, _root) = orchestrator(None).await;
    let db = &orch.db.local;
    orch.backups.mark_db_committed("a", db);
    assert!(orch.backups.db_unchanged("a", db));
    assert!(!orch.backups.db_unchanged("b", db));
}

#[tokio::test]
async fn a_folder_destination_opens_only_where_it_was_chosen() {
    use destination::{destination_root, write_marker, Access, MARKER};
    let (orch, root) = booted_orchestrator().await;
    let dir = tempfile::tempdir().unwrap().keep().canonicalize().unwrap();
    let real = dir.join("real");
    std::fs::create_dir_all(real.join("sub")).unwrap();
    let nas = folder_destination("nas", &real);
    let refused = |result: Result<PathBuf, String>| result.unwrap_err();

    assert!(
        refused(destination_root(&orch.db, &orch.config_dir, &nas, &[], Access::Write).await)
            .contains(MARKER)
    );
    assert!(
        destination_root(&orch.db, &orch.config_dir, &nas, &[], Access::Read)
            .await
            .is_ok(),
        "reads need no marker"
    );
    write_marker(&real, "other").unwrap();
    assert!(
        refused(destination_root(&orch.db, &orch.config_dir, &nas, &[], Access::Write).await)
            .contains("marked for the destination other")
    );
    assert!(
        write_marker(&real, "nas").is_err(),
        "a marker is never overwritten"
    );

    let missing = folder_destination("gone", &dir.join("missing"));
    assert!(refused(
        destination_root(&orch.db, &orch.config_dir, &missing, &[], Access::Read).await
    )
    .contains("is not reachable (is the drive mounted?)"));

    let home = folder_destination("home", &root.join("search"));
    assert!(
        refused(destination_root(&orch.db, &orch.config_dir, &home, &[], Access::Write).await)
            .contains("overlaps")
    );

    let nested = folder_destination("nested", &real.join("sub"));
    assert!(refused(
        destination_root(
            &orch.db,
            &orch.config_dir,
            &nested,
            std::slice::from_ref(&nas),
            Access::Read
        )
        .await
    )
    .contains("the backup destination nas"));

    #[cfg(unix)]
    {
        let link = dir.join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let mut linked = nas.clone();
        linked.target = cairn_config::storage::DestinationTarget::Directory {
            path: link.to_string_lossy().into_owned(),
        };
        assert!(refused(
            destination_root(&orch.db, &orch.config_dir, &linked, &[], Access::Read).await
        )
        .contains("now resolves to"));
    }
}

#[tokio::test]
async fn broken_project_configuration_blocks_folder_writes_but_not_reads() {
    let (orch, _) = booted_orchestrator().await;
    let folder = tempfile::tempdir().unwrap();
    let dest = folder_destination("existing", folder.path());
    orch.db
        .local
        .execute(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, repository_id,
                context, docs_enabled, default_branch, next_issue_number, created_at,
                updated_at, is_workspace, config_source)
             VALUES ('broken', 'default', 'broken', 'broken', ' ', 'broken', '', 1,
                     'main', 1, 0, 0, 0, 'in_tree')",
            (),
        )
        .await
        .unwrap();

    let root = destination::destination_root(
        &orch.db,
        &orch.config_dir,
        &dest,
        &[],
        destination::Access::Read,
    )
    .await
    .unwrap();
    assert_eq!(root, folder_path(&dest));
    let save_error = destination::checked_new_folder(
        &orch.db,
        &orch.config_dir,
        "new",
        root.to_str().unwrap(),
        &[],
    )
    .await
    .unwrap_err();
    assert!(save_error.contains("reference roots for project broken"));
    assert!(save_error.contains("no checkout registered"));
    let write_error = destination::destination_root(
        &orch.db,
        &orch.config_dir,
        &dest,
        &[],
        destination::Access::Write,
    )
    .await
    .unwrap_err();
    assert_eq!(write_error, save_error);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_folder_that_stalls_while_opening_holds_up_no_other_destination() {
    let (orch, root) = booted_orchestrator().await;
    let a = folder_destination("a", &tempfile::tempdir().unwrap().keep());
    let b = folder_destination("b", &tempfile::tempdir().unwrap().keep());
    for destination in [&a, &b] {
        destination::write_marker(&folder_path(destination), &destination.id).unwrap();
    }
    save_destinations(&root, vec![a.clone(), b.clone()]);
    destination::STALL.lock().unwrap().push((
        folder_path(&a),
        destination::PROBE_TIMEOUT + Duration::from_secs(2),
    ));
    let started = std::time::Instant::now();
    let request = ManualRequest {
        stream: Some(BackupStream::Db),
        ..ManualRequest::default()
    };
    let ids = trigger_manual(&orch, request, test_cause()).await.unwrap();
    assert!(
        started.elapsed() < destination::PROBE_TIMEOUT + Duration::from_secs(1),
        "a stalled folder gives up at the probe timeout: {:?}",
        started.elapsed()
    );
    assert_eq!(ids.len(), 2, "one database pass each");
    assert_eq!(db_runs(&orch, "b").await.len(), 1, "b was queued");
    let stalled = db_runs(&orch, "a").await;
    let [(outcome, Some(detail))] = stalled.as_slice() else {
        panic!("{stalled:?}")
    };
    assert_eq!(outcome, "failed");
    assert!(
        detail.starts_with("Folder not connected: Folder a: ") && detail.contains("did not answer"),
        "{detail}"
    );
    let jj = orch
        .db
        .local
        .query_opt_i64("SELECT COUNT(*) FROM backup_runs WHERE stream = 'jj'", ())
        .await
        .unwrap();
    assert_eq!(jj, Some(0), "a database-only request records no jj failure");
}

#[tokio::test]
async fn an_unreachable_named_destination_records_only_the_requested_subjects() {
    let (orch, root) = booted_orchestrator().await;
    let mut gone = folder_destination(
        "gone",
        &tempfile::tempdir().unwrap().keep().join("never-mounted"),
    );
    gone.schedule.enabled = false;
    save_destinations(&root, vec![gone]);

    let repo = root.join("repo");
    seed_backed_store(&root, &repo);
    orch.db
        .local
        .execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p1', 'default', 'Project', 'proj', ?1, 1, 1)",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();

    let (_stop, shutdown) = watch::channel(false);
    for running in scheduler::tick(&orch, &shutdown, false).await {
        running.await.unwrap();
    }
    assert!(cairn_db::storage::backups::subjects(&orch.db.local)
        .await
        .unwrap()
        .is_empty());
    let refused = trigger_manual(&orch, ManualRequest::default(), test_cause())
        .await
        .unwrap_err();
    assert!(
        refused.contains("No matching backup stream is enabled"),
        "{refused}"
    );
    let ids = trigger_manual(
        &orch,
        ManualRequest {
            destination: Some("gone".into()),
            stream: Some(BackupStream::Db),
            project: None,
        },
        test_cause(),
    )
    .await
    .unwrap();
    assert_eq!(ids.len(), 1);
    let runs = db_runs(&orch, "gone").await;
    assert_eq!(runs.len(), 1);
    assert!(runs[0]
        .1
        .as_deref()
        .unwrap()
        .starts_with("Folder not connected: Folder gone: "));
    let refused = trigger_manual(
        &orch,
        ManualRequest {
            destination: Some("gone".into()),
            stream: Some(BackupStream::Jj),
            project: Some("no-such-project".into()),
        },
        test_cause(),
    )
    .await
    .unwrap_err();
    assert!(refused.contains("Folder not connected"), "{refused}");
    assert_eq!(
        db_runs(&orch, "gone").await.len(),
        1,
        "nothing else recorded"
    );

    for (stream, expected) in [
        (Some(BackupStream::Jj), vec![BackupStream::Jj]),
        (None, vec![BackupStream::Db, BackupStream::Jj]),
    ] {
        let ids = trigger_manual(
            &orch,
            ManualRequest {
                destination: Some("gone".into()),
                stream,
                project: None,
            },
            test_cause(),
        )
        .await
        .unwrap();
        let mut actual = Vec::new();
        for id in ids {
            let run = cairn_db::storage::backups::get_run(&orch.db.local, id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(run.destination, "gone");
            assert_eq!(run.outcome, BackupOutcome::Failed);
            actual.push(run.stream);
        }
        assert_eq!(actual, expected);
    }
}

#[tokio::test]
async fn a_retargeted_destination_never_skips_onto_a_target_without_its_snapshot() {
    let (orch, _root) = booted_orchestrator().await;
    let folder = tempfile::tempdir().unwrap().keep().canonicalize().unwrap();
    let destination = folder_destination("nas", &folder);
    let backend = Arc::new(cairn_storage::file::FileBackend::new(folder.clone()));
    let ctx = JobContext::with_backend(
        &orch,
        backend.clone(),
        &destination,
        watch::channel(false).1,
    )
    .await
    .unwrap();
    let snapshot = SnapshotId::mint(chrono::Utc::now());
    let last_ok = cairn_db::storage::backups::BackupRun {
        id: 1,
        destination: "nas".into(),
        stream: BackupStream::Db,
        subject: DB_SUBJECT.into(),
        trigger: "schedule".into(),
        started_at: 1,
        finished_at: Some(2),
        outcome: BackupOutcome::Ok,
        detail: None,
        snapshot_id: Some(snapshot.to_string()),
        generation: None,
        uncompressed_bytes: None,
        compressed_bytes: None,
        uploaded_bytes: None,
        lock_held_ms: None,
        pruned: None,
    };
    orch.backups.mark_db_committed("nas", &orch.db.local);
    assert!(
        !cairn_backup::backup::db_job::unchanged_here(&ctx, Some(&last_ok)).await,
        "the new target holds no snapshot, so the pass runs"
    );
    let manifest = format!(
        "backups/db/{}/{snapshot}/{}",
        ctx.instance_id,
        manifest::MANIFEST_NAME
    );
    backend
        .put_bytes(&manifest, bytes::Bytes::from_static(b"{}"))
        .await
        .unwrap();
    assert!(cairn_backup::backup::db_job::last_snapshot_present(&ctx, Some(&last_ok)).await);
    assert!(
        !cairn_backup::backup::db_job::last_snapshot_present(&ctx, None).await,
        "no committed pass, no skip"
    );
}

#[tokio::test]
async fn a_database_backup_is_current_only_where_its_destination_points_now() {
    use cairn_core::backup_coordination::freshness::database_backup;
    use serde_json::json;

    let (orch, _root) = booted_orchestrator().await;
    let folder = || tempfile::tempdir().unwrap().keep().canonicalize().unwrap();
    let (nas, disk, moved) = (folder(), folder(), folder());
    let ready = |id: &str, path: &Path| {
        let destination = folder_destination(id, path);
        destination::write_marker(path, id).unwrap();
        destination
    };
    let nas_destination = ready("nas", &nas);
    let disk_destination = ready("disk", &disk);
    let instance = cairn_db::storage::backups::instance_id(&orch.db.local, 1)
        .await
        .unwrap();
    let commit = |path: PathBuf, snapshot: String| {
        let key = format!(
            "backups/db/{instance}/{snapshot}/{}",
            manifest::MANIFEST_NAME
        );
        async move {
            cairn_storage::file::FileBackend::new(path)
                .put_bytes(&key, bytes::Bytes::from_static(b"{}"))
                .await
                .unwrap();
        }
    };
    let record = |destination: &str, at: i64, outcome: &str, snapshot: Option<String>| {
        let (destination, outcome) = (destination.to_string(), outcome.to_string());
        let orch = orch.clone();
        async move {
            orch.db
                .local
                .execute(
                    "INSERT INTO backup_runs(destination,stream,subject,trigger,started_at,outcome,snapshot_id) VALUES(?1,'db','cairn.db','schedule',?2,?3,?4)",
                    (destination, at, outcome, snapshot),
                )
                .await
                .unwrap();
        }
    };
    let both = [nas_destination.clone(), disk_destination.clone()];
    assert_eq!(
        database_backup(&orch, &[]).await,
        json!({"configured": false})
    );
    let none = json!({"configured": true, "currentAsOf": null});
    assert_eq!(database_backup(&orch, &both).await, none);

    let on_nas = SnapshotId::mint(chrono::Utc::now()).to_string();
    let on_disk = SnapshotId::mint(chrono::Utc::now()).to_string();
    commit(nas.clone(), on_nas.clone()).await;
    commit(disk.clone(), on_disk.clone()).await;
    record("disk", 1_000_000, "ok", Some(on_disk)).await;
    record("nas", 2_000_000, "ok", Some(on_nas)).await;
    record("nas", 3_000_000, "skipped", None).await;
    record("disk", 4_000_000, "failed", None).await;
    let expected =
        |at: i64, label: &str| json!({"configured": true, "currentAsOf": at, "destination": label});
    assert_eq!(
        database_backup(&orch, &both).await,
        expected(3_000, "Folder nas")
    );

    let retargeted = ready("nas", &moved);
    assert_eq!(
        database_backup(&orch, std::slice::from_ref(&retargeted)).await,
        none,
        "history from the old target says nothing about the new one"
    );
    assert_eq!(
        database_backup(&orch, &[retargeted, disk_destination]).await,
        expected(1_000, "Folder disk")
    );

    std::fs::remove_dir_all(&nas).unwrap();
    assert!(database_backup(&orch, &[nas_destination]).await["unknown"].is_string());
}

#[tokio::test]
async fn retired_jj_failures_stay_in_history_but_not_active_health() {
    use cairn_db::storage::backups as runs;

    let (orch, root) = booted_orchestrator().await;
    let folder = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let default = folder_destination("default", folder.path());
    let retired_only = folder_destination("retired-only", other.path());
    destination::write_marker(&folder_path(&default), &default.id).unwrap();
    let destinations = vec![default.clone(), retired_only];
    save_destinations(&root, destinations.clone());
    let db = &orch.db.local;
    let mut lost_backings = Vec::new();
    for (id, key, hidden, repo_exists, keeps_backing) in [
        ("p1", "retired", 1_i64, true, false),
        ("p2", "active", 0, true, false),
        ("p3", "hidden-healthy", 1, true, true),
        ("p4", "hidden-missing", 1, false, true),
        ("p5", "visible-missing", 0, false, true),
    ] {
        let repo = root.join(key);
        if repo_exists {
            std::fs::create_dir(&repo).unwrap();
        }
        let backing = seed_backed_store(&root, &repo);
        if !keeps_backing {
            lost_backings.push(backing);
        }
        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, hidden, created_at, updated_at)
             VALUES (?1, 'default', ?2, ?2, ?3, ?4, 1, 1)",
            (id, key, repo.to_string_lossy().into_owned(), hidden),
        )
        .await
        .unwrap();
    }
    let open = || {
        JobContext::for_destination(
            &orch,
            &default,
            &destinations,
            orch.backups.cancel(),
            StorageUsePurpose::BackupPass,
            test_cause(),
        )
    };
    let ctx = Arc::new(open().await.unwrap());
    for backing in lost_backings {
        std::fs::remove_dir_all(backing).unwrap();
    }
    let refused = open().await.err().unwrap();
    assert!(
        refused.starts_with("Could not read protected reference roots for project ")
            && refused.contains("finish project setup"),
        "{refused}"
    );

    let subjects = jj_job::project_subjects(db, &root).await.unwrap();
    let ids: Vec<_> = subjects.iter().map(|subject| subject.id.as_str()).collect();
    assert_eq!(ids, ["p2", "p3", "p5"]);

    let missing = JjJob.run(&ctx, &subjects[2], None).await;
    assert_eq!(missing.outcome, BackupOutcome::Failed);
    assert!(missing
        .detail
        .unwrap()
        .starts_with("project: repository directory is missing:"));

    let db_run = runs::start_run(
        db,
        "default",
        BackupStream::Db,
        DB_SUBJECT,
        BackupTrigger::Schedule,
        1,
    )
    .await
    .unwrap();
    runs::finish_run(db, db_run, &runs::RunFinish::new(BackupOutcome::Ok), 2)
        .await
        .unwrap();
    let active = run_pass(
        &ctx,
        Arc::new(JjJob),
        subjects[0].clone(),
        BackupTrigger::Schedule,
        None,
    )
    .await;
    assert_eq!(active.outcome, BackupOutcome::Failed);
    assert!(active
        .detail
        .as_deref()
        .unwrap()
        .starts_with("store: resolve the store's git directory:"));

    let mut retired = runs::RunFinish::new(BackupOutcome::Failed);
    retired.detail = Some("retired failure".into());
    let newer = now_ms() + 1_000;
    let mut retired_ids = Vec::new();
    for destination in ["default", "retired-only"] {
        let id = runs::start_run(
            db,
            destination,
            BackupStream::Jj,
            "p1",
            BackupTrigger::Schedule,
            newer,
        )
        .await
        .unwrap();
        runs::finish_run(db, id, &retired, newer).await.unwrap();
        retired_ids.push(id);
    }

    let health = summary(&orch).await.unwrap();
    assert_eq!(health.subjects.len(), 2);
    let visible = health
        .subjects
        .iter()
        .find(|subject| subject.subject == "p2")
        .unwrap();
    assert_eq!(visible.label.as_deref(), Some("active"));
    assert_eq!(visible.last.as_ref().unwrap().detail, active.detail);
    let database = health
        .subjects
        .iter()
        .find(|subject| subject.subject == DB_SUBJECT)
        .unwrap();
    assert_eq!(database.label, None);

    let destination = health
        .destinations
        .iter()
        .find(|row| row.id == "default")
        .unwrap();
    assert_eq!(destination.subjects, health.subjects);
    assert_eq!(destination.problem, active.detail);
    let destination = health
        .destinations
        .iter()
        .find(|row| row.id == "retired-only")
        .unwrap();
    assert!(destination.subjects.is_empty());
    assert_eq!(destination.problem, None);
    assert!(health.recent.iter().any(|run| run.id == retired_ids[0]));
    for id in retired_ids {
        let run = runs::get_run(db, id).await.unwrap().unwrap();
        assert_eq!(run.subject, "p1");
        assert_eq!(run.detail, retired.detail);
    }

    save_destinations(&root, vec![]);
    let compatibility = summary(&orch).await.unwrap();
    assert!(compatibility.destinations.is_empty());
    assert_eq!(compatibility.subjects, health.subjects);
}

#[tokio::test]
async fn the_compatibility_fields_describe_one_destination() {
    let (orch, root) = booted_orchestrator().await;
    let mut default = folder_destination("default", &tempfile::tempdir().unwrap().keep());
    default.schedule.enabled = false;
    let other = folder_destination("other", &tempfile::tempdir().unwrap().keep());
    save_destinations(&root, vec![default, other]);
    for (destination, count) in [("default", 1), ("other", 25)] {
        for _ in 0..count {
            cairn_db::storage::backups::start_run(
                &orch.db.local,
                destination,
                BackupStream::Db,
                DB_SUBJECT,
                BackupTrigger::Schedule,
                now_ms(),
            )
            .await
            .unwrap();
        }
    }
    let summary = summary(&orch).await.unwrap();
    assert!(!summary.active, "the default destination is off");
    assert!(summary.reason.unwrap().contains("turned off"));
    assert_eq!(summary.subjects.len(), 1);
    assert_eq!(
        summary.subjects[0].last.as_ref().unwrap().destination,
        "default"
    );
    assert_eq!(
        summary.recent.len(),
        1,
        "another destination's runs never crowd it out"
    );
    assert!(summary
        .recent
        .iter()
        .all(|run| run.destination == "default"));
    assert_eq!(summary.destinations.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_healthy_destination_queues_while_another_is_still_probing() {
    let (orch, root) = booted_orchestrator().await;
    let stalled = folder_destination("stalled", &tempfile::tempdir().unwrap().keep());
    let healthy = folder_destination("healthy", &tempfile::tempdir().unwrap().keep());
    for destination in [&stalled, &healthy] {
        destination::write_marker(&folder_path(destination), &destination.id).unwrap();
    }
    save_destinations(&root, vec![stalled.clone(), healthy.clone()]);
    destination::STALL.lock().unwrap().push((
        folder_path(&stalled),
        destination::PROBE_TIMEOUT + Duration::from_secs(2),
    ));
    let started = std::time::Instant::now();
    let running = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            trigger_manual(
                &orch,
                ManualRequest {
                    stream: Some(BackupStream::Db),
                    ..ManualRequest::default()
                },
                test_cause(),
            )
            .await
        })
    };
    while db_runs(&orch, "healthy").await.is_empty() {
        assert!(
            started.elapsed() < destination::PROBE_TIMEOUT,
            "the healthy destination waited for the stalled one's probe"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        !running.is_finished(),
        "the stalled probe is still pending when the healthy pass is queued"
    );
    assert!(
        destination::destination_root(
            &orch.db,
            &orch.config_dir,
            &healthy,
            &[stalled.clone(), healthy.clone()],
            destination::Access::Write
        )
        .await
        .is_ok(),
        "opening one folder never probes another's"
    );
    assert!(started.elapsed() < destination::PROBE_TIMEOUT);
    let ids = running.await.unwrap().unwrap();
    assert_eq!(ids.len(), 2);
}

async fn approve_secrets_fixture(
    orch: &Orchestrator,
    destination: &cairn_config::storage::BackupDestination,
) {
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
        PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus,
        VerificationStrength, DEVICE_OWNER_AUTHENTICATION_ISSUER,
    };
    use cairn_db::storage::secret_store_events::{record, EscrowAct};

    let principal = PrincipalRef::Machine {
        device_id: "test-device".into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DeviceOwnerAuthentication,
        VerificationStatus::Verified,
        Some(DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
        None,
        None,
        Some(CredentialRef::new("desktop-operator").unwrap()),
        VerificationStrength::new("local_shared_secret").unwrap(),
        5,
        vec![],
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: "test-device".into(),
        },
        verification,
        5,
        None,
    )
    .unwrap();
    let appearance = AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
    record(
        &orch.db.local,
        EscrowAct::BackupConfigured,
        &principal,
        &appearance,
        &serde_json::json!({
            "destinationId": destination.id,
            "target": cairn_config::storage::target_descriptor(&destination.target),
            "enabled": true,
        }),
        5,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn secrets_only_destination_uses_shared_schedule_and_manual_refuses_a_retarget() {
    use cairn_core::security::secret_store_backup::SUBJECT_ID;
    use cairn_db::storage::backups as history;
    let (orch, root) = booted_orchestrator().await;
    let folder = tempfile::tempdir().unwrap();
    let replacement = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let mut sealed = folder_destination("sealed", folder.path());
    let mut unapproved = folder_destination("unapproved", other.path());
    sealed.schedule.enabled = false;
    unapproved.schedule.enabled = false;
    save_destinations(&root, vec![sealed.clone(), unapproved.clone()]);
    let _ = orch.backups.allowed.set(true);
    let (_stop, shutdown) = watch::channel(false);
    let on_tick = || async {
        for running in scheduler::tick(&orch, &shutdown, false).await {
            running.await.unwrap();
        }
    };
    let manual = || async {
        trigger_manual(
            &orch,
            ManualRequest {
                destination: Some(sealed.id.clone()),
                stream: Some(BackupStream::Secrets),
                ..ManualRequest::default()
            },
            test_cause(),
        )
        .await
    };
    on_tick().await;
    assert!(manual().await.is_err());
    assert!(history::subjects(&orch.db.local).await.unwrap().is_empty());

    approve_secrets_fixture(&orch, &sealed).await;
    let busy = orch
        .backups
        .destination_permit(&unapproved.id)
        .try_acquire_owned()
        .unwrap();
    let nudged = scheduler::tick(&orch, &shutdown, true).await;
    assert_eq!(
        nudged.len(),
        1,
        "only the approved destination is scheduled"
    );
    for running in nudged {
        tokio::time::timeout(Duration::from_secs(5), running)
            .await
            .unwrap()
            .unwrap();
    }
    drop(busy);

    let busy = orch
        .backups
        .destination_permit(&sealed.id)
        .try_acquire_owned()
        .unwrap();
    let (stop_nudge, nudge_shutdown) = watch::channel(false);
    let nudged = scheduler::tick(&orch, &nudge_shutdown, true).await;
    assert_eq!(nudged.len(), 1);
    for mut running in nudged {
        tokio::select! {
            biased;
            _ = &mut running => panic!("the approved destination must wait for its permit"),
            _ = tokio::task::yield_now() => {}
        }
        stop_nudge.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(5), running)
            .await
            .unwrap()
            .unwrap();
    }
    drop(busy);

    let runs = &orch.db.local;
    let scheduled = history::latest_run(
        runs,
        &sealed.id,
        BackupStream::Secrets,
        SUBJECT_ID,
        &[BackupOutcome::Failed],
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(scheduled.trigger, "schedule");
    assert!(scheduled.detail.unwrap().contains(destination::MARKER));
    assert_eq!(
        history::subjects(runs).await.unwrap(),
        [(sealed.id.clone(), BackupStream::Secrets, SUBJECT_ID.into())]
    );

    let unnamed = trigger_manual(&orch, ManualRequest::default(), test_cause())
        .await
        .unwrap();
    assert_eq!(unnamed.len(), 1);
    let second = history::get_run(runs, unnamed[0]).await.unwrap().unwrap();
    assert_eq!(second.stream, BackupStream::Secrets);
    assert_eq!(second.subject, SUBJECT_ID);
    assert_eq!(second.outcome, BackupOutcome::Failed);

    let holds = || {
        orch.hold_sources()
            .holds_for("workspace")
            .into_iter()
            .filter(|(source, _)| *source == "secret_store_backup")
            .collect::<Vec<_>>()
    };
    scheduler::spawn(&orch, shutdown.clone());
    assert!(holds().is_empty());
    manual().await.unwrap();
    assert_eq!(holds().len(), 1);

    save_destinations(&root, vec![unapproved.clone()]);
    on_tick().await;
    assert!(
        holds().is_empty(),
        "an ordinary tick clears a removed destination's hold"
    );
    save_destinations(&root, vec![sealed.clone(), unapproved.clone()]);
    manual().await.unwrap();
    assert_eq!(holds().len(), 1);

    let recovered = history::start_run(
        runs,
        &sealed.id,
        BackupStream::Secrets,
        SUBJECT_ID,
        BackupTrigger::Manual,
        now_ms(),
    )
    .await
    .unwrap();
    history::finish_run(
        runs,
        recovered,
        &history::RunFinish::new(BackupOutcome::Ok),
        now_ms(),
    )
    .await
    .unwrap();
    manual().await.unwrap();
    assert!(
        holds().is_empty(),
        "a later success clears the destination's failure streak"
    );

    let mut retargeted = folder_destination(&sealed.id, replacement.path());
    retargeted.schedule.enabled = false;
    destination::write_marker(replacement.path(), &sealed.id).unwrap();
    destination::write_marker(other.path(), &unapproved.id).unwrap();
    save_destinations(&root, vec![retargeted, unapproved]);
    let ids = manual().await.unwrap();
    assert_eq!(ids.len(), 1);
    let refused = history::get_run(runs, ids[0]).await.unwrap().unwrap();
    assert_eq!(refused.destination, sealed.id);
    assert_eq!(refused.outcome, BackupOutcome::Failed);
    assert!(refused.detail.unwrap().contains("changed"));
    assert!(!replacement.path().join("backups").exists());
    assert!(!other.path().join("backups").exists());
}

#[tokio::test]
async fn sealed_backup_catalog_and_verify_use_the_source_instance_object_id() {
    use cairn_common::secret_store_backup_index::{
        index_key, object_key, BackupIndex, BackupIndexEntry,
    };

    let (orch, root) = booted_orchestrator().await;
    let folder = tempfile::tempdir().unwrap();
    let target = folder_destination("sealed", folder.path());
    save_destinations(&root, vec![target]);
    let instance = "235ee729-b70a-404d-ac3d-5c305c77b7ad";
    let key_id = "k_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let key = object_key(instance, key_id, 7, "20261226T090000Z").unwrap();
    let snapshot = format!("{key_id}/7-20261226T090000Z.sealed");
    let bytes = b"sealed snapshot fixture";
    let index = BackupIndex {
        entries: vec![BackupIndexEntry {
            key: key.clone(),
            key_id: key_id.into(),
            epoch: 7,
            written_at: 1798275600,
            sha256: sha256_hex(bytes),
            size: bytes.len() as u64,
            recovery_code_id: "R-AAAA".into(),
        }],
    };
    index.validate(Some(instance)).unwrap();
    let path = folder.path().join(key);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, bytes).unwrap();
    std::fs::write(
        folder.path().join(index_key(instance).unwrap()),
        serde_json::to_vec(&index).unwrap(),
    )
    .unwrap();

    let listed = list(
        &orch,
        Some("sealed"),
        Some(BackupStream::Secrets),
        None,
        Some(instance.into()),
        test_cause(),
    )
    .await
    .unwrap();
    assert_eq!(listed.snapshots.len(), 1);
    assert_eq!(listed.snapshots[0].snapshot_id, snapshot);
    assert!(listed.warnings.is_empty());
    let scoped = list(
        &orch,
        Some("sealed"),
        None,
        Some("p1".into()),
        Some(instance.into()),
        test_cause(),
    )
    .await
    .unwrap();
    assert!(scoped.snapshots.is_empty());
    assert!(scoped.warnings.is_empty());
    let discovered = instances(&orch, Some("sealed"), test_cause())
        .await
        .unwrap();
    assert!(discovered.iter().any(|item| item.instance_id == instance));

    let verify = || {
        start_verify(
            &orch,
            Some("sealed".into()),
            BackupStream::Secrets,
            None,
            snapshot.clone(),
            Some(instance.into()),
            test_cause(),
        )
    };
    let id = verify().await.unwrap();
    assert_eq!(settle(&orch, &id).await.state, RestoreState::Ok);
    std::fs::write(&path, vec![0; bytes.len()]).unwrap();
    let id = verify().await.unwrap();
    assert_eq!(settle(&orch, &id).await.state, RestoreState::Failed);
    assert!(start_restore(
        &orch,
        RestoreRequest {
            destination: Some("sealed".into()),
            stream: BackupStream::Secrets,
            snapshot: snapshot.clone(),
            into: root.join("must-not-restore"),
            instance: Some(instance.into()),
            project: None,
            options: RestoreOptions::default(),
        },
        test_cause()
    )
    .await
    .is_err());
    assert!(!root.join("must-not-restore").exists());
}
