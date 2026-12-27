use super::*;
use crate::attachments::*;
use cairn_storage::testing::{Faults, MemoryBackend, MockS3};
use cairn_uri::{AttachmentRef, AttachmentScopeRef};
use std::path::Path;
use std::sync::atomic::Ordering;

const PNG: &[u8] = b"\x89PNG\r\n\x1a\nfixture";
const DAY: i64 = 86_400;
const FAST: DrainBudget = DrainBudget {
    pass_time: Duration::from_secs(60),
    pause: Duration::ZERO,
    bytes_per_sec: 0,
};

struct Home {
    dir: tempfile::TempDir,
}

struct Booted {
    db: LocalDb,
    store: Option<Arc<RemoteAttachments>>,
}

impl Home {
    async fn new() -> Self {
        let home = Self {
            dir: tempfile::tempdir().unwrap(),
        };
        let db = home.open().await;
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p','w','P','cairn','/tmp/p',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
        home
    }

    async fn open(&self) -> LocalDb {
        LocalDb::open_migrated_for_test(self.dir.path().join("cairn.db"))
            .await
            .unwrap()
    }

    fn cache(&self) -> std::path::PathBuf {
        self.dir
            .path()
            .canonicalize()
            .unwrap()
            .join("attachment-cache")
    }

    async fn boot(&self, backend: Arc<dyn BlobBackend>, bucket: &str) -> Booted {
        let db = self.open().await;
        let store = Arc::new(
            RemoteAttachments::open(backend, self.cache(), 1 << 20, "pre/", bucket, None)
                .await
                .unwrap(),
        );
        assert!(db.set_attachment_store(store.clone()).is_ok());
        Booted {
            db,
            store: Some(store),
        }
    }

    async fn boot_local(&self) -> Booted {
        Booted {
            db: self.open().await,
            store: None,
        }
    }
}

impl Booted {
    async fn upload(&self, issue: i32, bytes: &[u8]) -> StoredAttachment {
        store_attachment_bytes(
            &self.db,
            &AttachmentScope::new("p", "cairn").in_issue(Some(issue)),
            bytes.to_vec(),
            "a.png",
            None,
            &AttachmentProvenance::default(),
        )
        .await
        .unwrap()
    }

    async fn fetch(&self, issue: i32) -> Result<Vec<u8>, AttachmentError> {
        let reference = AttachmentRef::Scoped {
            scope: AttachmentScopeRef::Issue(issue),
            ordinal: 1,
        };
        fetch_image(&self.db, "p", "cairn", &reference)
            .await
            .map(|fetched| fetched.bytes)
    }

    async fn fetch_hash(&self, hash: &str) -> Result<Vec<u8>, AttachmentError> {
        fetch_attachment(&self.db, "p", "cairn", &AttachmentRef::Hash(hash.into()))
            .await
            .map(|fetched| fetched.bytes)
    }

    async fn remove(
        &self,
        issue: i32,
        include_shared: bool,
    ) -> Result<RemovalOutcome, AttachmentError> {
        remove_attachment(
            &self.db,
            "p",
            "cairn",
            &AttachmentScopeRef::Issue(issue),
            1,
            &RemovalRequest {
                removed_by: "the operator".into(),
                reason: "private".into(),
                decision_id: None,
                include_shared,
            },
        )
        .await
    }

    async fn maintain(&self, now: i64) -> MaintenanceReport {
        run_maintenance(
            &self.db,
            self.store.as_deref().unwrap(),
            &mut MaintenanceCursor::default(),
            FAST,
            true,
            now,
        )
        .await
    }

    async fn count(&self, sql: &str) -> i64 {
        self.db.query_opt_i64(sql, ()).await.unwrap().unwrap()
    }

    async fn inline(&self) -> i64 {
        self.count("SELECT COUNT(*) FROM cas_cache").await
    }

    async fn in_state(&self, state: &str) -> i64 {
        self.count(&format!(
            "SELECT COUNT(*) FROM attachment_objects WHERE state = '{state}'"
        ))
        .await
    }
}

fn key(hash: &str) -> String {
    format!("pre/attachments/blobs/sha256/{}/{hash}", &hash[..2])
}

fn cached(root: &Path, hash: &str) -> bool {
    root.join("objects").join(&hash[..2]).join(hash).exists()
}

fn wall() -> i64 {
    chrono::Utc::now().timestamp()
}

#[tokio::test]
async fn drained_attachments_read_the_same_across_restart_and_leave_every_tier_on_removal() {
    let home = Home::new().await;
    let s3 = MockS3::start().await;
    let hash = content_hash(PNG);
    let legacy = content_hash(b"legacy");
    {
        let app = home
            .boot(Arc::new(s3.backend(Default::default())), "b")
            .await;
        app.upload(1, PNG).await;
        app.upload(2, PNG).await;
        app.db
            .execute(
                "INSERT INTO cas_cache(hash, content, fetched_at) VALUES (?1, ?2, 1)",
                (
                    legacy.clone(),
                    cairn_db::turso::Value::Blob(b"legacy".to_vec()),
                ),
            )
            .await
            .unwrap();
        assert_eq!(app.inline().await, 2);
        assert!(s3.keys().is_empty(), "an upload never waits on the bucket");
        assert_eq!(app.fetch(1).await.unwrap(), PNG, "inline until drained");

        let report = app.maintain(wall()).await;
        assert_eq!(report.moved, 2, "{report}");
        assert!(!report.needs_attention(), "{report}");
        assert_eq!(app.inline().await, 0);
        let mut keys = vec![key(&hash), key(&legacy)];
        keys.sort();
        assert_eq!(s3.keys(), keys);
        assert_eq!(app.fetch(1).await.unwrap(), PNG);
        assert!(cached(&home.cache(), &hash));

        app.upload(3, PNG).await;
        assert_eq!(
            app.inline().await,
            0,
            "offloaded bytes are not stored again"
        );
    }

    let app = home
        .boot(Arc::new(s3.backend(Default::default())), "b")
        .await;
    assert_eq!(app.fetch(3).await.unwrap(), PNG);
    assert_eq!(app.fetch_hash(&hash).await.unwrap(), PNG);
    assert_eq!(app.fetch_hash(&legacy).await.unwrap(), b"legacy");

    assert!(matches!(
        app.remove(1, false).await,
        Err(AttachmentError::SharedContent { .. })
    ));
    assert!(s3.object(&key(&hash)).is_some());
    let outcome = app.remove(1, true).await.unwrap();
    assert!(outcome.bytes_deleted, "{}", outcome.summary());
    assert_eq!(outcome.remote[0].state, RemoteRemovalState::Deleted);
    assert_eq!(s3.keys(), vec![key(&legacy)]);
    assert!(!cached(&home.cache(), &hash));
    assert_eq!(app.in_state("deleting").await, 0);
    for issue in [1, 2, 3] {
        assert!(matches!(
            app.fetch(issue).await,
            Err(AttachmentError::Removed { .. })
        ));
    }
    assert!(matches!(
        app.fetch_hash(&hash).await,
        Err(AttachmentError::Removed { .. })
    ));
}

#[tokio::test]
async fn a_cached_copy_never_stands_in_for_the_backend() {
    let home = Home::new().await;
    let backend = MemoryBackend::new();
    let app = home.boot(backend.clone(), "b").await;
    let hash = content_hash(PNG);
    app.upload(1, PNG).await;
    let store = app.store.as_ref().unwrap();
    store.tiered.put(&hash, PNG).await.unwrap();
    assert!(cached(&home.cache(), &hash));
    backend.delete(&key(&hash)).await.unwrap();
    backend.drop_puts.store(true, Ordering::SeqCst);

    let missing = app.maintain(wall()).await;
    assert_eq!((missing.moved, missing.failed.len()), (0, 1), "{missing}");
    assert_eq!(store.get(&hash).await.unwrap().unwrap(), PNG);
    assert_eq!(app.inline().await, 1);

    backend.insert(&key(&hash), b"other bytes".as_slice());
    let corrupt = app.maintain(wall()).await;
    assert_eq!((corrupt.moved, corrupt.failed.len()), (0, 1), "{corrupt}");
    assert_eq!(app.inline().await, 1);
    assert_eq!(app.fetch(1).await.unwrap(), PNG);

    backend.drop_puts.store(false, Ordering::SeqCst);
    assert_eq!(app.maintain(wall()).await.moved, 1);
    assert_eq!(app.inline().await, 0);
    assert_eq!(backend.object(&key(&hash)).unwrap().as_ref(), PNG);
}

#[tokio::test]
async fn an_outage_halts_the_drain_and_is_never_reported_as_a_missing_attachment() {
    let home = Home::new().await;
    let backend = MemoryBackend::new();
    let app = home.boot(backend.clone(), "b").await;
    app.upload(1, PNG).await;
    backend.offline.store(true, Ordering::SeqCst);
    let report = app.maintain(wall()).await;
    assert!(report.halted.is_some(), "{report}");
    assert_eq!(app.inline().await, 1);
    backend.offline.store(false, Ordering::SeqCst);
    assert_eq!(app.maintain(wall()).await.moved, 1);

    backend.offline.store(true, Ordering::SeqCst);
    assert!(matches!(
        app.fetch(1).await,
        Err(AttachmentError::Unavailable { .. })
    ));
    backend.offline.store(false, Ordering::SeqCst);
    assert_eq!(app.fetch(1).await.unwrap(), PNG);
    backend.offline.store(true, Ordering::SeqCst);
    assert_eq!(app.fetch(1).await.unwrap(), PNG, "served from the cache");
}

#[tokio::test]
async fn an_interrupted_removal_is_reported_and_finishes_after_a_restart() {
    let home = Home::new().await;
    let backend = MemoryBackend::new();
    let hash = content_hash(PNG);
    let start = wall();
    {
        let app = home.boot(backend.clone(), "b").await;
        app.upload(1, PNG).await;
        assert_eq!(app.maintain(start).await.moved, 1);
        backend.offline.store(true, Ordering::SeqCst);
        let outcome = app.remove(1, false).await.unwrap();
        assert!(!outcome.bytes_deleted);
        assert!(matches!(
            outcome.remote[0].state,
            RemoteRemovalState::Pending(_)
        ));
        assert!(
            outcome.summary().contains("not confirmed deleted"),
            "{}",
            outcome.summary()
        );
        assert!(matches!(
            app.fetch(1).await,
            Err(AttachmentError::Removed { .. })
        ));
        let again = app.remove(1, false).await.unwrap();
        assert!(again.already_removed);
        assert!(
            !again.remote.is_empty(),
            "a repeat still names what is owed"
        );
    }
    backend.offline.store(false, Ordering::SeqCst);
    let app = home.boot(backend.clone(), "b").await;
    assert!(backend.object(&key(&hash)).is_some());
    app.maintain(start + 5 * 60).await;
    assert!(backend.object(&key(&hash)).is_none());
    assert_eq!(
        app.in_state("deleting").await,
        1,
        "kept while the unanswered request could still land"
    );
    let report = app.maintain(start + DAY).await;
    assert_eq!(report.deleted, 1, "{report}");
    assert_eq!(
        app.count("SELECT COUNT(*) FROM attachment_objects").await,
        0
    );
}

#[tokio::test]
async fn an_unanswered_upload_landing_after_a_removal_is_deleted_again() {
    let home = Home::new().await;
    let backend = MemoryBackend::new();
    let app = home.boot(backend.clone(), "b").await;
    let hash = content_hash(PNG);
    let start = wall();
    app.upload(1, PNG).await;
    backend.ambiguous_put.store(true, Ordering::SeqCst);
    assert!(app.maintain(start).await.halted.is_some());
    backend.ambiguous_put.store(false, Ordering::SeqCst);
    assert_eq!(app.maintain(start + 60).await.moved, 1);

    let outcome = app.remove(1, false).await.unwrap();
    assert!(!outcome.bytes_deleted, "{}", outcome.summary());
    assert!(matches!(
        outcome.remote[0].state,
        RemoteRemovalState::Pending(_)
    ));
    assert!(backend.object(&key(&hash)).is_none());

    backend.insert(&key(&hash), PNG);
    assert_eq!(app.maintain(start + DAY).await.deleted, 1);
    assert!(backend.object(&key(&hash)).is_none());
    assert_eq!(
        app.count("SELECT COUNT(*) FROM attachment_objects").await,
        0
    );
}

#[tokio::test]
async fn bytes_uploaded_again_during_a_deletion_survive_it() {
    let home = Home::new().await;
    let s3 = MockS3::start().await;
    let app = home
        .boot(Arc::new(s3.backend(Default::default())), "b")
        .await;
    let hash = content_hash(PNG);
    app.upload(1, PNG).await;
    app.maintain(wall()).await;
    s3.set_faults(Faults {
        refuse_delete: true,
        ..Default::default()
    });
    let outcome = app.remove(1, false).await.unwrap();
    assert!(!outcome.bytes_deleted, "{}", outcome.summary());

    app.upload(2, PNG).await;
    assert_eq!(app.inline().await, 1);
    let blocked = app.maintain(wall()).await;
    assert_eq!(blocked.moved, 0, "{blocked}");
    s3.set_faults(Faults::default());
    app.maintain(wall() + DAY).await;
    assert_eq!(app.fetch(2).await.unwrap(), PNG);
    app.maintain(wall() + 2 * DAY).await;
    assert_eq!(app.in_state("deleting").await, 0);
    assert_eq!((app.inline().await, app.in_state("present").await), (0, 1));
    assert!(s3.object(&key(&hash)).is_some());
    assert_eq!(app.fetch(2).await.unwrap(), PNG);
}

#[tokio::test]
async fn a_versioned_bucket_is_not_claimed_as_deleted() {
    let home = Home::new().await;
    let s3 = MockS3::start().await;
    s3.set_faults(Faults {
        versioned: true,
        ..Default::default()
    });
    let app = home
        .boot(Arc::new(s3.backend(Default::default())), "b")
        .await;
    app.upload(1, PNG).await;
    app.maintain(wall()).await;
    let outcome = app.remove(1, false).await.unwrap();
    assert_eq!(outcome.remote[0].state, RemoteRemovalState::VersionRetained);
    assert!(!outcome.bytes_deleted);
    assert!(
        outcome.summary().contains("versioned"),
        "{}",
        outcome.summary()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_and_an_upload_race_the_drain_without_losing_or_leaving_bytes() {
    for upload_again in [false, true] {
        let home = Home::new().await;
        let backend = MemoryBackend::new();
        let app = Arc::new(home.boot(backend.clone(), "b").await);
        let hash = content_hash(PNG);
        app.upload(1, PNG).await;
        *backend.put_delay.lock().unwrap() = Duration::from_millis(300);
        let drain = tokio::spawn({
            let app = app.clone();
            async move { app.maintain(wall()).await }
        });
        while backend.puts.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let removal = tokio::spawn({
            let app = app.clone();
            async move { app.remove(1, false).await.unwrap() }
        });
        while app
            .count("SELECT COUNT(*) FROM attachments WHERE removed_at IS NOT NULL")
            .await
            == 0
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        if upload_again {
            app.upload(2, PNG).await;
        }
        let report = drain.await.unwrap();
        assert_eq!(report.moved, 0, "{report}");
        let outcome = removal.await.unwrap();
        assert!(outcome.bytes_deleted, "{}", outcome.summary());
        assert!(backend.object(&key(&hash)).is_none());
        assert!(matches!(
            app.fetch(1).await,
            Err(AttachmentError::Removed { .. })
        ));
        assert_eq!(app.inline().await, i64::from(upload_again));
        if upload_again {
            assert_eq!(app.fetch(2).await.unwrap(), PNG);
            assert_eq!(app.maintain(wall()).await.moved, 1);
            assert_eq!(app.fetch(2).await.unwrap(), PNG);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_racing_a_removal_never_refills_the_cache() {
    let home = Home::new().await;
    let backend = MemoryBackend::new();
    let app = Arc::new(home.boot(backend.clone(), "b").await);
    for round in 1..=12 {
        let bytes = [PNG, &[round as u8]].concat();
        let hash = content_hash(&bytes);
        app.upload(round, &bytes).await;
        assert_eq!(app.maintain(wall()).await.moved, 1);
        let reads: Vec<_> = (0..4)
            .map(|_| {
                let app = app.clone();
                tokio::spawn(async move { app.fetch(round).await })
            })
            .collect();
        assert!(app.remove(round, false).await.unwrap().bytes_deleted);
        for read in reads {
            match read.await.unwrap() {
                Ok(read) => assert_eq!(read, bytes),
                Err(error) => assert!(matches!(error, AttachmentError::Removed { .. }), "{error}"),
            }
        }
        assert!(!cached(&home.cache(), &hash), "round {round}");
        assert!(backend.object(&key(&hash)).is_none());
    }
}

#[tokio::test]
async fn a_crash_between_the_upload_and_its_commit_is_finished_or_undone() {
    let home = Home::new().await;
    let backend = MemoryBackend::new();
    let app = home.boot(backend.clone(), "b").await;
    let kept = content_hash(PNG);
    let evicted = content_hash(b"evicted");
    app.upload(1, PNG).await;
    for (hash, bytes) in [(&kept, PNG), (&evicted, b"evicted".as_slice())] {
        backend.insert(&key(hash), bytes.to_vec());
        app.db
            .execute(
                "INSERT INTO attachment_objects(hash, location, state, managed, in_doubt_at)
                 VALUES (?1, ?2, 'uploading', 1, 1)",
                (
                    hash.clone(),
                    app.store.as_ref().unwrap().location().to_owned(),
                ),
            )
            .await
            .unwrap();
    }
    assert_eq!(app.fetch(1).await.unwrap(), PNG);
    let report = app.maintain(wall()).await;
    assert_eq!((report.moved, report.deleted), (1, 1), "{report}");
    assert_eq!(backend.keys(), vec![key(&kept)]);
    assert_eq!(app.fetch(1).await.unwrap(), PNG);
}

#[tokio::test]
async fn unreferenced_objects_wait_out_the_grace_and_legacy_ones_stay() {
    let home = Home::new().await;
    let backend = MemoryBackend::new();
    let app = home.boot(backend.clone(), "b").await;
    let start = wall();
    let legacy = content_hash(b"legacy");
    app.upload(1, PNG).await;
    app.db
        .execute(
            "INSERT INTO cas_cache(hash, content, fetched_at) VALUES (?1, ?2, 1)",
            (
                legacy.clone(),
                cairn_db::turso::Value::Blob(b"legacy".to_vec()),
            ),
        )
        .await
        .unwrap();
    assert_eq!(app.maintain(start).await.moved, 2);
    let forget = "DELETE FROM attachments";
    app.db.execute(forget, ()).await.unwrap();
    let first_seen = start + 100 * DAY;
    assert_eq!(app.maintain(first_seen).await.orphans, 1);
    app.maintain(first_seen + 29 * DAY).await;
    assert_eq!(
        backend.keys().len(),
        2,
        "the grace runs from the first sighting"
    );

    // WHY: no pass runs while the new reference is live, so only publishing it can
    // restart the grace.
    app.upload(2, PNG).await;
    app.db.execute(forget, ()).await.unwrap();
    let again = first_seen + 40 * DAY;
    app.maintain(again).await;
    app.maintain(again + 29 * DAY).await;
    assert_eq!(
        backend.keys().len(),
        2,
        "a new reference restarts the grace"
    );
    app.maintain(again + 31 * DAY).await;
    assert_eq!(backend.keys(), vec![key(&legacy)]);
    app.maintain(again + 400 * DAY).await;
    assert_eq!(app.fetch_hash(&legacy).await.unwrap(), b"legacy");
}

#[tokio::test]
async fn another_backend_is_named_and_never_sent_the_first_ones_deletion() {
    let home = Home::new().await;
    let (first, second) = (MemoryBackend::new(), MemoryBackend::new());
    let hash = content_hash(PNG);
    {
        let app = home.boot(first.clone(), "first").await;
        app.upload(1, PNG).await;
        app.maintain(wall()).await;
    }
    {
        let app = home.boot_local().await;
        assert_eq!(
            app.fetch(1).await,
            Err(AttachmentError::HeldElsewhere {
                hash: hash.clone(),
                location: "first/pre/attachments/".into(),
            })
        );
        assert_eq!(
            held_elsewhere(&app.db, None).await.unwrap(),
            vec![("first/pre/attachments/".to_string(), 1)]
        );
    }
    {
        let app = home.boot(second.clone(), "second").await;
        app.upload(2, PNG).await;
        assert_eq!(
            app.fetch(1).await.unwrap(),
            PNG,
            "a new upload brings it back"
        );
        assert_eq!(app.maintain(wall()).await.moved, 1);
        assert!(
            held_elsewhere(&app.db, Some("second/pre/attachments/"))
                .await
                .unwrap()
                .is_empty(),
            "bytes the current backend also holds are not stranded"
        );
        let outcome = app.remove(1, true).await.unwrap();
        assert!(!outcome.bytes_deleted);
        assert_eq!(
            outcome.remote,
            vec![
                RemoteRemoval {
                    location: "first/pre/attachments/".into(),
                    state: RemoteRemovalState::NotConfigured,
                },
                RemoteRemoval {
                    location: "second/pre/attachments/".into(),
                    state: RemoteRemovalState::Deleted,
                },
            ]
        );
        assert!(second.object(&key(&hash)).is_none());
        assert!(first.object(&key(&hash)).is_some());
    }
    let app = home.boot(first.clone(), "first").await;
    assert_eq!(app.maintain(wall()).await.deleted, 1);
    assert!(first.object(&key(&hash)).is_none());
}

#[tokio::test]
async fn the_walks_are_index_searches() {
    let home = Home::new().await;
    let app = home.boot_local().await;
    let plan = app
        .db
        .query_all(
            format!("EXPLAIN QUERY PLAN {DRAIN_PAGE}"),
            ("", "at", 10),
            |row| row.text(3),
        )
        .await
        .unwrap()
        .join("\n");
    assert!(plan.contains("sqlite_autoindex_cas_cache_1"), "{plan}");
    assert!(!plan.contains("SCAN") && !plan.contains("SORTER"), "{plan}");
}
