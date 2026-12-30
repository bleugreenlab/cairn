use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;
use std::sync::Arc;

use cairn_common::authorization::AuthorityMutation::{Create, Update};
use cairn_common::protocol::{CallbackRequest, DispatchOrigin};
use cairn_storage::backend::{
    BlobBackend, BlobMeta, ByteRange, ByteStream, ContinuationToken, ListPage, Payload,
    StorageError,
};
use cairn_storage::testing::{MemoryBackend, MockS3};
use futures_util::StreamExt;

use cairn_buckets::gc::{self, GcState, STRAY_AGE_MS};
use cairn_buckets::testing::{p, sha, stream};
use cairn_buckets::*;
use cairn_core::bucket_testing::{
    actor, begin, callback, fixture, fixture_with, insert_bucket, sql, upload,
};
use cairn_core_base::storage::LocalDb;

const DAY_MS: i64 = 86_400_000;

async fn pin_projection(
    db: &LocalDb,
    projection_id: &str,
    hashes: &std::collections::BTreeMap<String, u64>,
    expires_at: i64,
) -> Result<bool, BucketError> {
    let projection_id = projection_id.to_owned();
    let hashes = hashes.clone();
    Ok(db
        .exclusive(move |conn| {
            let projection_id = projection_id.clone();
            let hashes = hashes.clone();
            Box::pin(async move {
                gc::pin_projection_conn(conn, &projection_id, "test", &hashes, expires_at).await
            })
        })
        .await?)
}

fn desktop() -> CallbackRequest {
    CallbackRequest {
        origin: Some(DispatchOrigin::DesktopOperator),
        ..Default::default()
    }
}

async fn count(orch: &Orchestrator, query: &str) -> i64 {
    orch.db
        .local
        .query_opt_i64(query, ())
        .await
        .unwrap()
        .unwrap()
}

async fn lease_state(orch: &Orchestrator, id: &str) -> String {
    orch.db
        .local
        .query_opt_text(
            "SELECT state FROM bucket_uploads WHERE id = ?1",
            vec![text(id)],
        )
        .await
        .unwrap()
        .unwrap()
}

async fn events_for(orch: &Orchestrator, grant: &str) -> Vec<(String, Option<String>)> {
    orch.db
        .local
        .query_all(
            "SELECT kind, reason FROM object_grant_events WHERE grant_id = ?1 ORDER BY id",
            vec![text(grant)],
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
}

async fn read_all(mut stream: ByteStream) -> Result<Vec<u8>, cairn_storage::backend::StorageError> {
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        out.extend_from_slice(&chunk?);
    }
    Ok(out)
}

#[tokio::test]
async fn create_on_a_live_path_is_refused_by_service_and_index() {
    let (orch, _) = fixture().await;
    upload(&orch, "thread-run", "b1", "a.txt", Create, b"one")
        .await
        .unwrap();
    let refused = begin(&orch, "thread-run", "b1", "a.txt", Create, b"two").await;
    assert!(
        matches!(refused, Err(BucketError::Conflict(_))),
        "{refused:?}"
    );
    let raw = orch
        .db
        .local
        .execute(
            "INSERT INTO bucket_objects(id,bucket_id,path,kind,sha256,size_bytes,creator_principal_json,creator_appearance_json,created_at)
             VALUES('raw','b1','a.txt','binding','x',1,'{}','{}',1)",
            (),
        )
        .await;
    assert!(raw.is_err(), "the head index refuses a second head");
}

#[tokio::test]
async fn chains_keep_every_act_with_its_provenance() {
    let (orch, _) = fixture().await;
    let first = upload(&orch, "thread-run", "b1", "a.txt", Create, b"v1")
        .await
        .unwrap();
    let second = upload(&orch, "task-run", "b1", "a.txt", Update, b"v2")
        .await
        .unwrap();
    assert_eq!(second.superseded.as_deref(), Some(first.object_id.as_str()));
    let service = orch.buckets().unwrap();
    let deleter = actor(&orch, "thread-run").await;
    let tombstone = service
        .delete_path(&deleter, "b1", &p("a.txt"))
        .await
        .unwrap();
    let refused = begin(&orch, "thread-run", "b1", "a.txt", Update, b"v3").await;
    assert!(
        matches!(refused, Err(BucketError::Conflict(_))),
        "an update needs a live head"
    );
    let third = upload(&orch, "thread-run", "b1", "a.txt", Create, b"v3")
        .await
        .unwrap();
    assert_eq!(third.superseded.as_deref(), Some(tombstone.as_str()));

    let history = service.history(&deleter, "b1", &p("a.txt")).await.unwrap();
    let kinds: Vec<_> = history
        .iter()
        .map(|row| (row.tombstone, row.sha256.clone()))
        .collect();
    assert_eq!(
        kinds,
        [
            (false, Some(sha(b"v1"))),
            (false, Some(sha(b"v2"))),
            (true, None),
            (false, Some(sha(b"v3"))),
        ]
    );
    for pair in history.windows(2) {
        assert_eq!(
            pair[0].superseded_by.as_deref(),
            Some(pair[1].object_id.as_str())
        );
        assert!(pair[0].superseded_at.is_some());
    }
    assert!(history[3].superseded_by.is_none());
    let thread_actor = actor(&orch, "thread-run").await;
    let task_actor = actor(&orch, "task-run").await;
    assert_eq!(
        history[0].creator_principal_json,
        thread_actor.principal_json()
    );
    assert_eq!(history[0].run_id.as_deref(), Some("thread-run"));
    assert_eq!(history[0].job_id.as_deref(), Some("thread-job"));
    let appearance: serde_json::Value =
        serde_json::from_str(&history[0].creator_appearance_json).unwrap();
    assert_eq!(
        appearance["principal"],
        serde_json::to_value(thread_actor.principal()).unwrap()
    );
    assert_eq!(appearance["verification"]["session"], "thread-run");
    assert_eq!(
        history[1].creator_principal_json,
        task_actor.principal_json()
    );
    assert_eq!(history[1].job_id.as_deref(), Some("thread-task"));
    assert_eq!(history[2].creator_principal_json, deleter.principal_json());
    assert_eq!(history[2].run_id.as_deref(), Some("thread-run"));
    assert_eq!(history[2].size_bytes, 0);

    let listing = service.list(&deleter, "b1", &[], None, 10).await.unwrap();
    assert_eq!(listing.entries.len(), 1);
    assert_eq!(listing.entries[0].sha256, sha(b"v3"));
}

#[tokio::test]
async fn quota_counts_live_logical_bytes() {
    let (orch, backend) = fixture().await;
    let same = [7u8; 300];
    upload(&orch, "thread-run", "b1", "a", Create, &same)
        .await
        .unwrap();
    upload(&orch, "thread-run", "b1", "b", Create, &same)
        .await
        .unwrap();
    assert_eq!(count(&orch, "SELECT count(*) FROM bucket_blobs").await, 1);
    let blobs: Vec<_> = backend
        .keys()
        .into_iter()
        .filter(|key| key.starts_with("buckets/blobs/"))
        .collect();
    assert_eq!(
        blobs,
        [format!(
            "buckets/blobs/sha256/{}/{}",
            &sha(&same)[..2],
            sha(&same)
        )]
    );
    let over = upload(&orch, "thread-run", "b1", "c", Create, &[1u8; 500]).await;
    assert!(matches!(over, Err(BucketError::OverQuota(_))), "{over:?}");
    upload(&orch, "thread-run", "b1", "a", Update, &[2u8; 100])
        .await
        .unwrap();
    upload(&orch, "thread-run", "b1", "c", Create, &[3u8; 600])
        .await
        .unwrap();
    assert_eq!(
        count(&orch, "SELECT SUM(size_bytes) FROM bucket_objects WHERE bucket_id='b1' AND kind='binding' AND superseded_by IS NULL").await,
        1000
    );

    let huge = orch
        .buckets()
        .unwrap()
        .begin_upload(
            &actor(&orch, "thread-run").await,
            "b1",
            &p("d"),
            Create,
            &sha(b"huge"),
            i64::MAX as u64,
            None,
        )
        .await;
    assert!(matches!(huge, Err(BucketError::OverQuota(_))), "{huge:?}");
}

struct Interposed {
    inner: Arc<MemoryBackend>,
    replace: std::sync::Mutex<Option<(String, Vec<u8>)>>,
    pause_promotion: std::sync::atomic::AtomicBool,
    promoting: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

async fn interposed_fixture() -> (Orchestrator, Arc<MemoryBackend>, Arc<Interposed>) {
    let memory = MemoryBackend::new();
    let backend = Arc::new(Interposed {
        inner: memory.clone(),
        replace: Default::default(),
        pause_promotion: Default::default(),
        promoting: Default::default(),
        release: Default::default(),
    });
    let orch = fixture_with(BucketBlobStore::over(backend.clone(), "buckets/")).await;
    (orch, memory, backend)
}

impl Interposed {
    fn read(&self, key: &str) {
        let mut armed = self.replace.lock().unwrap();
        if armed.as_ref().is_some_and(|(target, _)| target == key) {
            let (target, bytes) = armed.take().unwrap();
            self.inner.insert(&target, bytes);
        }
    }
}

#[async_trait::async_trait]
impl BlobBackend for Interposed {
    async fn head(&self, key: &str) -> Result<Option<BlobMeta>, StorageError> {
        self.inner.head(key).await
    }
    async fn get_bytes(&self, key: &str) -> Result<Option<Payload>, StorageError> {
        let read = self.inner.get_bytes(key).await;
        self.read(key);
        read
    }
    async fn get_stream(&self, key: &str) -> Result<Option<ByteStream>, StorageError> {
        let read = self.inner.get_stream(key).await;
        self.read(key);
        read
    }
    async fn get_range(
        &self,
        key: &str,
        range: ByteRange,
    ) -> Result<Option<Payload>, StorageError> {
        let read = self.inner.get_range(key, range).await;
        self.read(key);
        read
    }
    async fn put_bytes(&self, key: &str, bytes: Payload) -> Result<(), StorageError> {
        self.inner.put_bytes(key, bytes).await
    }
    async fn put_stream(
        &self,
        key: &str,
        stream: ByteStream,
        length: Option<u64>,
    ) -> Result<(), StorageError> {
        self.inner.put_stream(key, stream, length).await
    }
    async fn delete(&self, key: &str) -> Result<cairn_storage::backend::Deletion, StorageError> {
        self.inner.delete(key).await
    }
    async fn copy(&self, src_key: &str, dst_key: &str) -> Result<(), StorageError> {
        if src_key.ends_with(".verified")
            && self
                .pause_promotion
                .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            self.promoting.notify_one();
            self.release.notified().await;
        }
        let copied = self.inner.copy(src_key, dst_key).await;
        self.read(src_key);
        copied
    }
    async fn list_prefix(
        &self,
        prefix: &str,
        token: Option<&ContinuationToken>,
        max_keys: u32,
    ) -> Result<ListPage, StorageError> {
        self.inner.list_prefix(prefix, token, max_keys).await
    }
}

#[tokio::test]
async fn staging_replaced_mid_commit_never_becomes_the_blob() {
    let (orch, memory, backend) = interposed_fixture().await;
    let store = orch.buckets().unwrap().store().clone();
    let good = b"twelve bytes";
    let grant = begin(&orch, "thread-run", "b1", "race", Create, good)
        .await
        .unwrap();
    let staging = store.staging_key(&grant.upload_id);
    memory.insert(&staging, good.to_vec());
    *backend.replace.lock().unwrap() = Some((staging.clone(), b"twelve bytez".to_vec()));
    let who = actor(&orch, "thread-run").await;
    orch.buckets()
        .unwrap()
        .commit(&who, &grant.upload_id)
        .await
        .unwrap();
    assert!(
        backend.replace.lock().unwrap().is_none(),
        "staging was replaced during the commit"
    );
    let blob = memory.object(&store.blob_key(&sha(good)).unwrap()).unwrap();
    assert_eq!(blob.as_ref(), good);
    let leftovers: Vec<_> = memory
        .keys()
        .into_iter()
        .filter(|key| key.starts_with("buckets/staging/"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}

#[tokio::test]
async fn overlapping_commits_of_one_lease_promote_only_verified_bytes() {
    let (orch, memory, backend) = interposed_fixture().await;
    let store = orch.buckets().unwrap().store().clone();
    let service = orch.buckets().unwrap();
    let good = b"twelve bytes";
    let grant = begin(&orch, "thread-run", "b1", "race", Create, good)
        .await
        .unwrap();
    let staging = store.staging_key(&grant.upload_id);
    memory.insert(&staging, good.to_vec());
    backend
        .pause_promotion
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let who = actor(&orch, "thread-run").await;
    let first = service.commit(&who, &grant.upload_id);
    let second = async {
        backend.promoting.notified().await;
        memory.insert(&staging, b"twelve bytez".to_vec());
        let second = service.commit(&who, &grant.upload_id).await;
        backend.release.notify_one();
        second
    };
    let (first, second) = tokio::join!(first, second);
    first.unwrap();
    assert!(matches!(second, Err(BucketError::Retry(_))), "{second:?}");
    let blob = memory.object(&store.blob_key(&sha(good)).unwrap()).unwrap();
    assert_eq!(blob.as_ref(), good);
    assert_eq!(lease_state(&orch, &grant.upload_id).await, "committed");
}

#[tokio::test]
async fn commits_verify_their_bytes() {
    let (orch, backend) = fixture().await;
    let store = orch.buckets().unwrap().store().clone();
    let service = orch.buckets().unwrap();
    let who = actor(&orch, "thread-run").await;
    let cases: [(&str, Option<&[u8]>); 3] = [
        ("missing", None),
        ("short", Some(b"twelve byte")),
        ("wrong", Some(b"twelve bytez")),
    ];
    for (path, planted) in cases {
        let grant = begin(&orch, "thread-run", "b1", path, Create, b"twelve bytes")
            .await
            .unwrap();
        if let Some(planted) = planted {
            backend.insert(&store.staging_key(&grant.upload_id), planted.to_vec());
        }
        let refused = service.commit(&who, &grant.upload_id).await;
        assert!(
            matches!(refused, Err(BucketError::Unverified(_))),
            "{path}: {refused:?}"
        );
        assert_eq!(lease_state(&orch, &grant.upload_id).await, "refused");
        for key in store.lease_keys(&grant.upload_id) {
            assert!(backend.object(&key).is_none(), "{path}: {key}");
        }
        assert_eq!(
            events_for(&orch, &grant.upload_id).await,
            [
                ("issued".into(), None),
                ("refused".into(), Some("unverified".into()))
            ]
        );
    }
    assert_eq!(count(&orch, "SELECT count(*) FROM bucket_objects").await, 0);

    upload(&orch, "thread-run", "b1", "kept", Create, b"kept")
        .await
        .unwrap();
    let grant = begin(&orch, "thread-run", "b1", "again", Create, b"kept")
        .await
        .unwrap();
    assert_eq!(grant.transfer.kind(), "already_present");
    sql(&orch, "UPDATE bucket_blobs SET size_bytes = 99").await;
    let refused = service.commit(&who, &grant.upload_id).await;
    assert!(
        matches!(refused, Err(BucketError::Unverified(_))),
        "{refused:?}"
    );
}

#[tokio::test]
async fn dedup_never_reveals_or_lends_another_buckets_blob() {
    let (orch, _) = fixture().await;
    let secret = b"their bytes";
    upload(&orch, "other-run", "ob", "s", Create, secret)
        .await
        .unwrap();
    let theirs = begin(&orch, "thread-run", "b1", "x", Create, secret)
        .await
        .unwrap();
    let absent = begin(&orch, "thread-run", "b1", "y", Create, b"never seen!")
        .await
        .unwrap();
    assert_eq!(theirs.transfer.kind(), absent.transfer.kind());
    assert_eq!(theirs.transfer.kind(), "local");
    assert_eq!(
        theirs.expires_at.to_string().len(),
        absent.expires_at.to_string().len()
    );
    let modes = orch
        .db
        .local
        .query_all(
            "SELECT upload_mode FROM bucket_uploads WHERE id IN (?1, ?2)",
            vec![text(&theirs.upload_id), text(&absent.upload_id)],
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(modes, ["staged", "staged"]);
    let refused = orch
        .buckets()
        .unwrap()
        .commit(&actor(&orch, "thread-run").await, &theirs.upload_id)
        .await;
    assert!(
        matches!(refused, Err(BucketError::Unverified(_))),
        "{refused:?}"
    );
    assert_eq!(
        count(
            &orch,
            "SELECT count(*) FROM bucket_objects WHERE bucket_id='b1'"
        )
        .await,
        0
    );

    upload(&orch, "thread-run", "b1", "x", Create, secret)
        .await
        .unwrap();
    let mine = begin(&orch, "thread-run", "b1", "z", Create, secret)
        .await
        .unwrap();
    assert_eq!(mine.transfer.kind(), "already_present");
    orch.buckets()
        .unwrap()
        .commit(&actor(&orch, "thread-run").await, &mine.upload_id)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_lease_commits_only_for_its_own_run_and_job() {
    let (orch, _) = fixture().await;
    let grant = begin(&orch, "thread-run", "b1", "a", Create, b"bytes")
        .await
        .unwrap();
    let service = orch.buckets().unwrap();
    let holder = actor(&orch, "thread-run").await;
    service
        .local_put(&holder, &grant.upload_id, stream(b"bytes"))
        .await
        .unwrap();
    for run in ["thread-run-2", "task-run"] {
        let refused = service
            .commit(&actor(&orch, run).await, &grant.upload_id)
            .await;
        assert!(
            matches!(refused, Err(BucketError::Refused(_))),
            "{run}: {refused:?}"
        );
    }
    sql(&orch, "UPDATE bucket_uploads SET job_id = 'thread-task'").await;
    let refused = service.commit(&holder, &grant.upload_id).await;
    assert!(
        matches!(refused, Err(BucketError::Refused(_))),
        "{refused:?}"
    );
    assert_eq!(lease_state(&orch, &grant.upload_id).await, "open");
    sql(&orch, "UPDATE bucket_uploads SET job_id = 'thread-job'").await;
    service.commit(&holder, &grant.upload_id).await.unwrap();
}

#[tokio::test]
async fn only_the_owner_and_the_verified_operator_are_admitted() {
    let (orch, _) = fixture().await;
    for request in [CallbackRequest::default(), callback("")] {
        assert!(matches!(
            BucketActor::from_request(&orch, &request).await,
            Err(BucketError::Refused(_))
        ));
        assert!(matches!(
            BucketActor::from_operator(&orch, &request),
            Err(BucketError::Refused(_))
        ));
    }
    assert!(matches!(
        BucketActor::from_operator(&orch, &callback("thread-run")),
        Err(BucketError::Refused(_))
    ));

    upload(&orch, "task-run", "b1", "by-task", Create, b"task")
        .await
        .unwrap();
    for run in ["other-run", "issue-run"] {
        let asked = begin(&orch, run, "b1", "intruder", Create, b"x").await;
        assert!(
            matches!(&asked, Err(BucketError::ApprovalRequired(reason)) if reason.contains("bucket_access")),
            "{run}: {asked:?}"
        );
    }
    assert_eq!(
        count(
            &orch,
            "SELECT count(*) FROM object_grant_events WHERE kind='refused'"
        )
        .await,
        0
    );
    assert!(
        count(
            &orch,
            "SELECT count(*) FROM authorization_events WHERE reason='bucket_access' AND outcome='approval_required'"
        )
        .await
            >= 2
    );

    let service = orch.buckets().unwrap();
    let operator = BucketActor::from_request(&orch, &desktop()).await.unwrap();
    let refused = service
        .begin_upload(&operator, "b1", &p("op"), Create, &sha(b"x"), 1, None)
        .await;
    assert!(
        matches!(refused, Err(BucketError::Refused(_))),
        "{refused:?}"
    );
    assert!(matches!(
        service.delete_path(&operator, "b1", &p("by-task")).await,
        Err(BucketError::Refused(_))
    ));
    let listing = service.list(&operator, "b1", &[], None, 10).await.unwrap();
    assert_eq!(listing.entries.len(), 1, "the operator reads listings");
    let other = actor(&orch, "other-run").await;
    assert!(matches!(
        service.delete_bucket(&other, "b1").await,
        Err(BucketError::ApprovalRequired(_))
    ));
    service.delete_bucket(&operator, "b1").await.unwrap();
    let deleted = begin(&orch, "thread-run", "b1", "later", Create, b"x").await;
    assert!(
        matches!(deleted, Err(BucketError::NotFound(_))),
        "{deleted:?}"
    );
    let history = service
        .history(&actor(&orch, "thread-run").await, "b1", &p("by-task"))
        .await
        .unwrap();
    assert!(
        count(
            &orch,
            "SELECT count(*) FROM authorization_events WHERE outcome='direct' AND actor_principal_json IS NOT NULL AND appearance_snapshot_json IS NOT NULL"
        )
        .await
            >= 2
    );
    assert_eq!(history.len(), 1, "a deleted bucket keeps its bindings");
}

#[tokio::test]
async fn grant_events_carry_the_bucket_scope() {
    let (orch, _) = fixture().await;
    let grant = begin(&orch, "thread-run", "b1", "dir/a.bin", Create, b"abc")
        .await
        .unwrap();
    let (kind, observed, principal, scope, expires): (String, String, String, String, Option<i64>) = orch
        .db
        .local
        .query_opt(
            "SELECT kind, observed, principal_json, scope_json, expires_at FROM object_grant_events WHERE grant_id = ?1",
            vec![text(&grant.upload_id)],
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?, row.opt_i64(4)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!((kind.as_str(), observed.as_str()), ("issued", "first_hand"));
    assert_eq!(principal, actor(&orch, "thread-run").await.principal_json());
    assert_eq!(expires, Some(grant.expires_at / 1000));
    let scope: serde_json::Value = serde_json::from_str(&scope).unwrap();
    assert_eq!(
        scope,
        serde_json::json!({
            "bucketId": "b1",
            "bucketUri": "cairn://p/project/t/devops/buckets/data",
            "path": "dir/a.bin",
            "method": "PUT",
            "sha256": sha(b"abc"),
            "size": 3,
        })
    );
    let operator = BucketActor::from_request(&orch, &desktop()).await.unwrap();
    let refused = orch
        .buckets()
        .unwrap()
        .begin_upload(
            &operator,
            "b1",
            &p("dir/a.bin"),
            Create,
            &sha(b"abc"),
            3,
            None,
        )
        .await;
    assert!(
        matches!(refused, Err(BucketError::Refused(_))),
        "{refused:?}"
    );
    let scopes = orch
        .db
        .local
        .query_all(
            "SELECT scope_json FROM object_grant_events WHERE kind = 'refused'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(scopes.len(), 1);
    let refused: serde_json::Value = serde_json::from_str(&scopes[0]).unwrap();
    assert_eq!(refused["path"], "dir/a.bin");
    assert_eq!(refused["bucketId"], "b1");
}

#[tokio::test]
async fn a_short_download_grant_and_a_use_are_journaled_with_their_scope() {
    let (orch, _) = fixture().await;
    upload(
        &orch,
        "thread-run",
        "b1",
        "gate/adapter_config.json",
        Create,
        b"{}",
    )
    .await
    .unwrap();
    let service = orch.buckets().unwrap();
    let owner = actor(&orch, "thread-run").await;
    let before = now_ms() / 1000;
    let grant = service
        .begin_download_within(
            &owner,
            "b1",
            &p("gate/adapter_config.json"),
            std::time::Duration::from_secs(120),
        )
        .await
        .unwrap();
    let expires = orch
        .db
        .local
        .query_opt_i64(
            "SELECT expires_at FROM object_grant_events WHERE grant_id = ?1 AND kind = 'issued'",
            vec![text(&grant.download_id)],
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        (before + 120..=now_ms() / 1000 + 120).contains(&expires),
        "{expires}"
    );

    let listing = service
        .list(&owner, "b1", &["gate".to_string()], None, 10)
        .await
        .unwrap();
    assert_eq!(
        listing.sensitivity,
        cairn_common::buckets::Sensitivity::Internal
    );
    let digest = "d".repeat(64);
    let use_id = service
        .record_use(
            &owner,
            "b1",
            &["gate".to_string()],
            &digest,
            2,
            "bucket-dddddddddddddddd",
            None,
        )
        .await
        .unwrap();
    let (kind, principal, scope): (String, String, String) = orch
        .db
        .local
        .query_opt(
            "SELECT kind, principal_json, scope_json FROM object_grant_events WHERE grant_id = ?1",
            vec![text(&use_id)],
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(kind, "used");
    assert_eq!(principal, owner.principal_json());
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&scope).unwrap(),
        serde_json::json!({
            "bucketId": "b1",
            "bucketUri": "cairn://p/project/t/devops/buckets/data/gate",
            "path": "gate",
            "method": "USE",
            "sha256": digest,
            "size": 2,
            "contentKey": "bucket-dddddddddddddddd",
        })
    );
}

#[tokio::test]
async fn queued_projection_keeps_superseded_bytes_until_release() {
    let (orch, backend) = fixture().await;
    let store = orch.buckets().unwrap().store().clone();
    let db = &orch.db.local;
    let bytes = b"snapshot bytes";
    let digest = sha(bytes);
    upload(&orch, "thread-run", "b2", "a", Create, bytes)
        .await
        .unwrap();
    let then = now_ms() + 3 * DAY_MS;
    let hashes = [(digest.clone(), bytes.len() as u64)].into();
    let mismatched = [(digest.clone(), bytes.len() as u64 + 1)].into();
    assert!(!pin_projection(db, "invalid", &mismatched, then + 1)
        .await
        .unwrap());
    assert!(pin_projection(db, "batch", &hashes, then + 1)
        .await
        .unwrap());
    upload(&orch, "thread-run", "b2", "a", Update, b"replacement")
        .await
        .unwrap();

    let key = store.blob_key(&digest).unwrap();
    let mut state = GcState::default();
    let report = gc::pass(db, &store, &mut state, then).await;
    assert!(report.errors.is_empty(), "{report:?}");
    assert!(backend.object(&key).is_some());
    gc::release_projection(db, "batch").await.unwrap();
    let report = gc::pass(db, &store, &mut state, then).await;
    assert!(report.errors.is_empty(), "{report:?}");
    assert!(backend.object(&key).is_none());
    assert!(!pin_projection(db, "missing", &hashes, then + 1)
        .await
        .unwrap());
}

#[tokio::test]
async fn gc_reaps_only_what_nothing_references() {
    let (orch, backend) = fixture().await;
    let store = orch.buckets().unwrap().store().clone();
    let shared = b"shared bytes";
    upload(&orch, "thread-run", "b1", "a", Create, shared)
        .await
        .unwrap();
    upload(&orch, "thread-run", "b2", "a", Create, shared)
        .await
        .unwrap();
    let operator = BucketActor::from_request(&orch, &desktop()).await.unwrap();
    orch.buckets()
        .unwrap()
        .delete_bucket(&operator, "b1")
        .await
        .unwrap();
    let key = store.blob_key(&sha(shared)).unwrap();
    let mut state = GcState::default();
    let later = now_ms() + 3 * DAY_MS;
    gc::pass(&orch.db.local, &store, &mut state, later).await;
    assert!(backend.object(&key).is_some(), "b2 still binds it");

    upload(&orch, "thread-run", "b2", "a", Update, b"new bytes")
        .await
        .unwrap();
    let report = gc::pass(&orch.db.local, &store, &mut state, now_ms() + DAY_MS / 2).await;
    assert_eq!(report.blobs_collected, 0, "within retention: {report:?}");
    assert!(backend.object(&key).is_some());
    let report = gc::pass(&orch.db.local, &store, &mut state, now_ms() + 3 * DAY_MS).await;
    assert_eq!(report.blobs_collected, 1, "{report:?}");
    assert!(backend.object(&key).is_none());
    assert!(backend
        .object(&store.blob_key(&sha(b"new bytes")).unwrap())
        .is_some());
    assert_eq!(
        count(
            &orch,
            &format!(
                "SELECT count(*) FROM bucket_objects WHERE sha256 = '{}'",
                sha(shared)
            )
        )
        .await,
        2,
        "superseded rows outlive their blob"
    );
    assert_eq!(count(&orch, "SELECT count(*) FROM bucket_uploads").await, 0);

    let source =
        cairn_core::internal::node_scratch::owner::owner_for_job(&orch.db.local, "thread-job")
            .await
            .unwrap()
            .unwrap();
    let scratch =
        cairn_core::internal::node_scratch::owner::open_addressed(&orch, &orch.db.local, &source)
            .await
            .unwrap();
    let retained = b"scratch promoted";
    let disposable = b"scratch only";
    cairn_core::internal::node_scratch::put::put(
        &orch,
        &scratch.id,
        vec![
            cairn_core::internal::node_scratch::put::PutFile {
                path: "keep".into(),
                bytes: retained.to_vec(),
            },
            cairn_core::internal::node_scratch::put::PutFile {
                path: "drop".into(),
                bytes: disposable.to_vec(),
            },
        ],
        "writer",
    )
    .await
    .unwrap();
    let retained_key = store.blob_key(&sha(retained)).unwrap();
    let disposable_key = store.blob_key(&sha(disposable)).unwrap();
    let pin = cairn_core::internal::node_scratch::snapshot::pin_file(
        &orch,
        &orch.db.local,
        &source,
        b"keep",
        true,
    )
    .await
    .unwrap();
    let who = actor(&orch, "thread-run").await;
    orch.buckets()
        .unwrap()
        .promote_scratch(&who, "b2", &p("promoted"), Create, pin, None)
        .await
        .unwrap();
    let report = gc::pass(&orch.db.local, &store, &mut state, now_ms()).await;
    assert!(report.errors.is_empty(), "{report:?}");
    assert!(
        backend.object(&disposable_key).is_some(),
        "still in open scratch"
    );
    let db = &orch.db.local;
    db.execute(
        "INSERT INTO node_scratch_blob_pins(scratch_id,pin_id,sha256,expires_at)
         VALUES(?1,'stream:active',?2,?3)",
        (scratch.id.clone(), sha(disposable), now_ms() + DAY_MS),
    )
    .await
    .unwrap();
    cairn_core::internal::node_scratch::lifecycle::close_scratch(&orch, &scratch).await;
    let report = gc::pass(db, &store, &mut state, now_ms()).await;
    assert!(report.errors.is_empty(), "{report:?}");
    assert!(backend.object(&disposable_key).is_some());
    assert!(
        cairn_core::internal::node_scratch::owner::load(db, &scratch.id)
            .await
            .unwrap()
            .is_some_and(|row| row.closed_at.is_some())
    );

    db.execute(
        "DELETE FROM node_scratch_blob_pins WHERE scratch_id=?1 AND pin_id='stream:active'",
        (scratch.id.clone(),),
    )
    .await
    .unwrap();
    cairn_core::internal::node_scratch::lifecycle::retry_closed(&orch).await;
    assert!(
        cairn_core::internal::node_scratch::owner::load(db, &scratch.id)
            .await
            .unwrap()
            .is_none()
    );
    let report = gc::pass(db, &store, &mut state, now_ms()).await;
    assert!(report.errors.is_empty(), "{report:?}");
    assert!(
        backend.object(&disposable_key).is_none(),
        "unpromoted bytes reclaimed"
    );
    assert!(
        backend.object(&retained_key).is_some(),
        "promoted bytes retained"
    );
}

#[tokio::test]
async fn leases_shield_and_collection_hands_off_cleanly() {
    let (orch, backend) = fixture().await;
    insert_bucket(&orch, "b0", "thread", "scratch", 1000, 0).await;
    let store = orch.buckets().unwrap().store().clone();
    let service = orch.buckets().unwrap();
    let who = actor(&orch, "thread-run").await;
    let bytes = b"short-lived";
    let key = store.blob_key(&sha(bytes)).unwrap();
    upload(&orch, "thread-run", "b0", "a", Create, bytes)
        .await
        .unwrap();
    service.delete_path(&who, "b0", &p("a")).await.unwrap();
    let held = begin(&orch, "thread-run", "b0", "b", Create, bytes)
        .await
        .unwrap();
    let mut state = GcState::default();
    let expires = now_ms() + 20 * 60_000;
    for at in [now_ms() + 60_000, expires + 30 * 60_000] {
        gc::pass(&orch.db.local, &store, &mut state, at).await;
        assert!(backend.object(&key).is_some(), "shielded at {at}");
    }
    assert_eq!(lease_state(&orch, &held.upload_id).await, "expired");
    let report = gc::pass(
        &orch.db.local,
        &store,
        &mut state,
        expires + 3 * 60 * 60_000,
    )
    .await;
    assert_eq!(report.blobs_collected, 1, "{report:?}");
    assert!(backend.object(&key).is_none());
    assert!(backend
        .object(&store.staging_key(&held.upload_id))
        .is_none());

    upload(&orch, "thread-run", "b1", "c", Create, b"busy")
        .await
        .unwrap();
    let grant = begin(&orch, "thread-run", "b1", "d", Create, b"busy")
        .await
        .unwrap();
    sql(&orch, "UPDATE bucket_blobs SET state = 'collecting'").await;
    let refused = begin(&orch, "thread-run", "b1", "e", Create, b"busy").await;
    assert!(
        matches!(&refused, Err(error) if error.is_retryable()),
        "{refused:?}"
    );
    let refused = service.commit(&who, &grant.upload_id).await;
    assert!(
        matches!(&refused, Err(BucketError::Retry(_))),
        "{refused:?}"
    );
    assert_eq!(lease_state(&orch, &grant.upload_id).await, "open");
    gc::pass(&orch.db.local, &store, &mut state, now_ms()).await;
    service.commit(&who, &grant.upload_id).await.unwrap();

    let orphan = b"orphaned";
    let orphan_key = store.blob_key(&sha(orphan)).unwrap();
    backend.insert(&orphan_key, orphan.to_vec());
    orch.db
        .local
        .execute(
            "INSERT INTO bucket_blobs(sha256,size_bytes,verified_at,state,collecting_since) VALUES(?1,8,1,'collecting',1)",
            vec![text(&sha(orphan))],
        )
        .await
        .unwrap();
    let report = gc::pass(&orch.db.local, &store, &mut state, now_ms()).await;
    assert_eq!(report.blobs_collected, 1, "{report:?}");
    assert!(backend.object(&orphan_key).is_none());

    let abandoned = begin(&orch, "thread-run", "b1", "f", Create, b"abandoned")
        .await
        .unwrap();
    service
        .local_put(&who, &abandoned.upload_id, stream(b"abandoned"))
        .await
        .unwrap();
    let promoted = store.blob_key(&sha(b"abandoned")).unwrap();
    backend.insert(&promoted, b"abandoned".to_vec());
    let report = gc::pass(
        &orch.db.local,
        &store,
        &mut state,
        now_ms() + 3 * 60 * 60_000,
    )
    .await;
    assert!(report.leases_removed >= 1, "{report:?}");
    assert!(backend
        .object(&store.staging_key(&abandoned.upload_id))
        .is_none());
    assert!(backend.object(&promoted).is_none());
    assert_eq!(
        count(
            &orch,
            "SELECT count(*) FROM bucket_blobs WHERE state = 'collecting'"
        )
        .await,
        0
    );
}

#[cfg(unix)]
#[tokio::test]
async fn gc_retries_a_partly_deleted_local_batch_after_reopen() {
    use cairn_common::home_retention::BUCKET_BLOBS_DIR;
    use cairn_storage::file::FileBackend;

    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("buckets.db");
    let db = Arc::new(
        LocalDb::open_migrated_for_test(db_path.clone())
            .await
            .unwrap(),
    );
    let store = BucketBlobStore::local(home.path());
    let root = home.path().join(BUCKET_BLOBS_DIR);
    let loose = FileBackend::new(root.clone());
    let mut objects = [b"a".as_slice(), b"b", b"c"].map(|bytes| (sha(bytes), bytes));
    objects.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let [(legacy, legacy_bytes), (packed, packed_bytes), (blocked, blocked_bytes)] = objects;
    let legacy_key = store.blob_key(&legacy).unwrap();
    let packed_key = store.blob_key(&packed).unwrap();
    let blocked_key = store.blob_key(&blocked).unwrap();

    loose
        .put_bytes(&legacy_key, Payload::from_static(legacy_bytes))
        .await
        .unwrap();
    for (key, bytes) in [(&packed_key, packed_bytes), (&blocked_key, blocked_bytes)] {
        store
            .backend()
            .put_bytes_batch(vec![(key.clone(), Payload::from_static(bytes))])
            .await
            .unwrap();
        assert!(
            !root.join(key).exists(),
            "a packed key must have no loose file"
        );
    }
    for digest in [&legacy, &packed, &blocked] {
        db.execute(
            "INSERT INTO bucket_blobs(sha256,size_bytes,verified_at,state) VALUES (?1,1,1,'present')",
            vec![text(digest)],
        )
        .await
        .unwrap();
    }
    let obstruction = root.join(&blocked_key);
    std::fs::create_dir_all(obstruction.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&obstruction, &obstruction).unwrap();

    let report = gc::pass(&db, &store, &mut GcState::default(), now_ms()).await;
    assert_eq!(report.blobs_collected, 0, "{report:?}");
    assert_eq!(report.errors.len(), 1, "{report:?}");
    assert_eq!(
        db.query_opt_i64(
            "SELECT count(*) FROM bucket_blobs WHERE state = 'collecting'",
            ()
        )
        .await
        .unwrap(),
        Some(3),
    );
    assert!(loose.head(&legacy_key).await.unwrap().is_none());
    assert!(store.backend().head(&packed_key).await.unwrap().is_some());

    db.execute(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1)
         INSERT INTO bucket_blobs(sha256,size_bytes,verified_at,state,collecting_since)
         SELECT printf('f%063x', i),1,1,'collecting',1 FROM n",
        vec![int(gc::PAGE)],
    )
    .await
    .unwrap();
    drop(store);
    drop(db);
    let db = Arc::new(LocalDb::open_migrated_for_test(db_path).await.unwrap());
    let store = BucketBlobStore::local(home.path());
    let mut state = GcState::default();
    let report = gc::pass(&db, &store, &mut state, now_ms()).await;
    assert_eq!(report.blobs_collected, gc::PAGE as u64 - 1, "{report:?}");
    assert_eq!(report.errors.len(), 1, "{report:?}");
    assert!(report.errors[0].contains(&blocked), "{report:?}");
    assert!(store.backend().head(&packed_key).await.unwrap().is_none());

    let report = gc::pass(&db, &store, &mut state, now_ms()).await;
    assert_eq!(report.blobs_collected, 3, "{report:?}");
    assert!(report.errors.is_empty(), "{report:?}");
    let report = gc::pass(&db, &store, &mut state, now_ms()).await;
    assert_eq!(report.blobs_collected, 0, "{report:?}");
    assert_eq!(report.errors.len(), 1, "{report:?}");
    assert!(report.errors[0].contains(&blocked), "{report:?}");

    std::fs::remove_file(obstruction).unwrap();
    assert!(store.backend().head(&blocked_key).await.unwrap().is_some());
    let stray = b"untracked packed object";
    let stray_key = store.blob_key(&sha(stray)).unwrap();
    store
        .backend()
        .put_bytes_batch(vec![(stray_key.clone(), Payload::from_static(stray))])
        .await
        .unwrap();
    let report = gc::pass(
        &db,
        &store,
        &mut GcState::default(),
        now_ms() + 2 * STRAY_AGE_MS,
    )
    .await;
    assert!(report.errors.is_empty(), "{report:?}");
    assert_eq!(report.blobs_collected, 1, "{report:?}");
    assert_eq!(report.strays_deleted, 1, "{report:?}");
    assert_eq!(
        db.query_opt_i64("SELECT count(*) FROM bucket_blobs", ())
            .await
            .unwrap(),
        Some(0),
    );
    for key in [legacy_key, packed_key, blocked_key, stray_key] {
        assert!(store.backend().head(&key).await.unwrap().is_none(), "{key}");
    }
}

#[tokio::test]
async fn signed_bucket_commit_and_gc_flush_directional_usage_on_shutdown() {
    use cairn_common::authorization::{
        AuthorityPrincipal, PresignRecipient, SlotUseEnded, SlotUsePhase, SlotUseRecord,
        StorageUsePurpose,
    };
    use cairn_storage::testing::Op;

    const SECRET: &str = "signed-bucket-journal-mock-secret";
    let mock = MockS3::start_with_secret(SECRET).await;
    let (orch, _) = fixture().await;
    let db = &orch.db.local;
    let store = Arc::new(cairn_core::bucket_testing::s3_store(db, mock.endpoint()).await);
    let caller = callback("thread-run");
    cairn_core::bucket_testing::supply_s3_slot(
        &orch,
        &caller,
        mock.endpoint(),
        "AKIDBUCKETJOURNAL",
        SECRET,
    )
    .await;
    let service = BucketService::new(&orch, store.clone());
    let who = actor(&orch, "thread-run").await;
    let bytes = b"signed bucket bytes";
    let digest = sha(bytes);
    let path = p("signed");
    let blob = store.blob_key(&digest).unwrap();
    let grant = service
        .begin_upload(&who, "b1", &path, Create, &digest, bytes.len() as u64, None)
        .await
        .unwrap();
    let Transfer::Presigned { method: "PUT", url } = grant.transfer else {
        panic!("expected a presigned staging PUT");
    };
    let staging = store.staging_key(&grant.upload_id);
    let url = url.expose().unwrap();
    assert_eq!(
        url.path(),
        format!("/{}/{staging}", cairn_storage::testing::BUCKET)
    );
    cairn_tls::client()
        .put(url.clone())
        .body(bytes.as_slice())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(mock.object(&staging).unwrap().as_ref(), bytes);

    mock.clear_requests();
    service.commit(&who, &grant.upload_id).await.unwrap();
    assert_eq!(mock.object(&blob).unwrap().as_ref(), bytes);
    let commit_ops = mock.operations();
    assert!(commit_ops.contains(&(Op::Head, staging)));
    assert!(commit_ops.contains(&(Op::Get, store.snapshot_key(&grant.upload_id))));
    assert!(commit_ops.contains(&(Op::Copy, blob.clone())));

    service.delete_path(&who, "b1", &path).await.unwrap();
    let report = gc::pass(db, &store, &mut GcState::default(), now_ms() + 3 * DAY_MS).await;
    assert!(report.errors.is_empty(), "{report:?}");
    assert_eq!(report.blobs_collected, 1, "{report:?}");
    assert!(mock.operations()[commit_ops.len()..].contains(&(Op::Delete, blob.clone())));
    assert!(mock.object(&blob).is_none());

    store.finish_journal().await;
    let rows: Vec<(AuthorityPrincipal, SlotUseRecord)> = db
        .query_all(
            "SELECT principal_json, slot_use_json FROM authorization_events
             WHERE slot_use_json IS NOT NULL",
            (),
            |row| {
                Ok((
                    serde_json::from_str(&row.text(0)?).unwrap(),
                    serde_json::from_str(&row.text(1)?).unwrap(),
                ))
            },
        )
        .await
        .unwrap();
    assert!(
        rows.iter().all(|(_, record)| matches!(
            record.purpose,
            StorageUsePurpose::BucketRead
                | StorageUsePurpose::BucketWrite
                | StorageUsePurpose::Presign
        )),
        "{rows:?}"
    );

    let presigns: Vec<_> = rows
        .iter()
        .filter(|(_, record)| record.purpose == StorageUsePurpose::Presign)
        .collect();
    let [(principal, presign)] = presigns.as_slice() else {
        panic!("expected only the staging presign: {presigns:?}");
    };
    assert_eq!(principal.actor.as_ref(), Some(who.principal()));
    assert_eq!(presign.phase, SlotUsePhase::Act);
    assert_eq!(presign.appearance.as_ref(), Some(who.appearance()));
    assert_eq!(
        presign.recipient,
        Some(PresignRecipient::Principal(who.principal().clone()))
    );
    assert!(presign.window.is_none());

    let requests = mock.requests();
    let reads = requests
        .iter()
        .filter(|(method, _)| matches!(method.as_str(), "GET" | "HEAD"))
        .count();
    let writes = requests.len() - reads;
    assert_ne!(
        reads, writes,
        "the counts must distinguish the two directions"
    );
    for (purpose, count) in [
        (StorageUsePurpose::BucketRead, reads),
        (StorageUsePurpose::BucketWrite, writes),
    ] {
        let windows: Vec<_> = rows
            .iter()
            .filter(|(_, record)| record.purpose == purpose)
            .filter_map(|(_, record)| record.window.as_ref())
            .collect();
        let [window] = windows.as_slice() else {
            panic!("expected one shutdown window for {purpose:?}: {windows:?}");
        };
        assert!(window.is_final);
        assert_eq!(window.ended, Some(SlotUseEnded::Shutdown));
        assert_eq!(window.use_count, count as u64, "{purpose:?}");
    }
}

#[tokio::test]
async fn staging_is_the_only_writable_key_and_strays_are_reaped() {
    let mock = MockS3::start().await;
    let s3: Arc<dyn BlobBackend> = Arc::new(mock.backend(MockS3::small_part_options()));
    let orch = fixture_with(BucketBlobStore::over(s3, "tenant/buckets/")).await;
    let store = orch.buckets().unwrap().store().clone();
    let service = orch.buckets().unwrap();
    let who = actor(&orch, "thread-run").await;
    let bytes = b"committed bytes";
    let first = begin(&orch, "thread-run", "b1", "a", Create, bytes)
        .await
        .unwrap();
    let second = begin(&orch, "thread-run", "b1", "b", Create, bytes)
        .await
        .unwrap();
    for grant in [&first, &second] {
        service
            .local_put(&who, &grant.upload_id, stream(bytes))
            .await
            .unwrap();
    }
    let (a, b) = tokio::join!(
        service.commit(&who, &first.upload_id),
        service.commit(&who, &second.upload_id)
    );
    a.unwrap();
    b.unwrap();
    let blob = store.blob_key(&sha(bytes)).unwrap();
    assert_eq!(mock.object(&blob).unwrap().as_ref(), bytes);

    let staging = store.staging_key(&first.upload_id);
    mock.insert(
        &staging,
        b"corrupt replay!".to_vec(),
        cairn_storage::testing::now(),
    );
    let (_, served) = service.local_get(&who, "b1", &p("a")).await.unwrap();
    assert_eq!(read_all(served).await.unwrap(), bytes);

    let foreign = b"seeded binding";
    orch.db
        .local
        .execute(
            "INSERT INTO bucket_objects(id,bucket_id,path,kind,sha256,size_bytes,creator_principal_json,creator_appearance_json,created_at)
             VALUES('seeded','b2','s','binding',?1,14,'{}','{}',1)",
            vec![text(&sha(foreign))],
        )
        .await
        .unwrap();
    let foreign_key = store.blob_key(&sha(foreign)).unwrap();
    mock.insert(
        &foreign_key,
        foreign.to_vec(),
        cairn_storage::testing::now(),
    );
    let stray = store.blob_key(&sha(b"nobody")).unwrap();
    mock.insert(&stray, b"nobody".to_vec(), cairn_storage::testing::now());
    mock.age_all(cairn_storage::testing::now() - chrono::Duration::milliseconds(2 * STRAY_AGE_MS));

    let mut state = GcState::default();
    let report = gc::pass(&orch.db.local, &store, &mut state, now_ms()).await;
    assert_eq!(report.strays_deleted, 2, "{report:?}");
    assert!(
        mock.object(&staging).is_none(),
        "the replayed staging object"
    );
    assert!(mock.object(&stray).is_none());
    assert!(mock.object(&foreign_key).is_some(), "a binding names it");
    assert_eq!(mock.object(&blob).unwrap().as_ref(), bytes);
    assert_eq!(count(&orch, "SELECT count(*) FROM bucket_blobs").await, 1);
}

#[tokio::test]
async fn blob_cache_eviction_never_touches_bucket_bytes() {
    use cairn_core_base::storage::content_store::ContentStore;
    let home = tempfile::tempdir().unwrap();
    let home = home.path().canonicalize().unwrap();
    let orch = fixture_with(BucketBlobStore::local(&home)).await;
    let bytes = b"durable bucket bytes";
    upload(&orch, "thread-run", "b1", "a", Create, bytes)
        .await
        .unwrap();
    let digest = sha(bytes);
    let on_disk = home
        .join(cairn_common::home_retention::BUCKET_BLOBS_DIR)
        .join("blobs/sha256")
        .join(&digest[..2])
        .join(&digest);
    assert!(on_disk.is_file());

    let cache = cairn_storage::tiered::TieredContentStore::open(
        MemoryBackend::new(),
        home.join(cairn_common::home_retention::BLOB_CACHE_DIR),
        64,
    )
    .await
    .unwrap();
    for i in 0..16u8 {
        let filler = vec![i; 48];
        cache.put(&sha(&filler), &filler).await.unwrap();
    }
    let who = actor(&orch, "thread-run").await;
    let (entry, served) = orch
        .buckets()
        .unwrap()
        .local_get(&who, "b1", &p("a"))
        .await
        .unwrap();
    assert_eq!(entry.sha256, digest);
    assert_eq!(read_all(served).await.unwrap(), bytes);
    assert!(on_disk.is_file());
    assert_eq!(
        count(
            &orch,
            "SELECT count(*) FROM object_grant_events WHERE kind = 'served'"
        )
        .await,
        1
    );
}

fn owner_agent() -> cairn_core_base::run_context::AuthenticatedAgent {
    cairn_core_base::run_context::AuthenticatedAgent {
        home: "cairn://p/project/t/devops".into(),
        run_id: "thread-run".into(),
        job_id: "thread-job".into(),
    }
}

async fn attach(
    orch: &Orchestrator,
    bucket: &str,
    path: &[&str],
    mode: cairn_common::bucket_place::BucketMode,
) {
    let place = cairn_common::bucket_place::BucketPlace::new(
        "project",
        "thread",
        bucket,
        path.iter().map(|s| s.to_string()).collect(),
    )
    .unwrap();
    cairn_core::authorization::buckets::delegate(
        &orch.db.local,
        &orch.db.local,
        &owner_agent(),
        &place,
        "issue",
        mode,
    )
    .await
    .unwrap();
}

fn needs_approval<T: std::fmt::Debug>(result: Result<T, BucketError>) {
    assert!(
        matches!(&result, Err(BucketError::ApprovalRequired(_))),
        "{result:?}"
    );
}

#[tokio::test]
async fn projection_snapshot_requires_read_on_the_requested_prefix() {
    use cairn_buckets::RunBucketProjection;
    use cairn_common::bucket_place::BucketMode;

    let (orch, _) = fixture().await;
    upload(
        &orch,
        "thread-run",
        "b1",
        "train/rows.jsonl",
        Create,
        b"rows",
    )
    .await
    .unwrap();
    upload(
        &orch,
        "thread-run",
        "b1",
        "training/private",
        Create,
        b"secret",
    )
    .await
    .unwrap();
    let child = actor(&orch, "issue-run").await;
    let service = orch.buckets().unwrap();
    let expires = now_ms() + DAY_MS;
    let request = |suffix: &str| RunBucketProjection {
        uri: format!("cairn://p/project/t/devops/buckets/data{suffix}"),
        r#as: None,
    };
    attach(&orch, "b1", &["train"], BucketMode::ReadOnly).await;

    for outside in ["", "/training"] {
        assert!(matches!(
            service
                .snapshot_projection(&child, "batch", &[request(outside)], expires)
                .await,
            Err(BucketError::ApprovalRequired(_))
        ));
    }
    assert_eq!(
        count(&orch, "SELECT COUNT(*) FROM bucket_projection_pins").await,
        0
    );
    assert!(matches!(
        service
            .snapshot_projection(&child, "batch", &[request("/train/rows.jsonl")], expires)
            .await,
        Err(BucketError::Invalid(_))
    ));
    let snapshot = service
        .snapshot_projection(&child, "batch", &[request("/train")], expires)
        .await
        .unwrap();
    assert_eq!(snapshot.aliases, ["train"]);
    assert_eq!(snapshot.files.len(), 1);
    let file = &snapshot.files[0];
    assert_eq!(file.alias, "train");
    assert_eq!(file.path, "rows.jsonl");
    assert_eq!(file.sha256, sha(b"rows"));
    assert_eq!(file.size, 4);
    let mut stream = Box::pin(
        service
            .stream_projection_blob("batch", &snapshot.id, &file.sha256)
            .await
            .unwrap()
            .1,
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        bytes.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(bytes, b"rows");
    for (batch, digest) in [("sibling", file.sha256.clone()), ("batch", sha(b"secret"))] {
        assert!(matches!(
            service
                .stream_projection_blob(batch, &snapshot.id, &digest)
                .await,
            Err(BucketError::Refused(_))
        ));
    }
    service.release_projection(&snapshot.id).await.unwrap();
    assert!(matches!(
        service
            .stream_projection_blob("batch", &snapshot.id, &file.sha256)
            .await,
        Err(BucketError::Refused(_))
    ));
}

#[tokio::test]
async fn an_attached_mode_opens_exactly_what_it_says() {
    use cairn_common::bucket_place::BucketMode;
    let (orch, _) = fixture().await;
    upload(&orch, "thread-run", "b1", "train.jsonl", Create, b"rows")
        .await
        .unwrap();
    let child = actor(&orch, "issue-run").await;
    let service = orch.buckets().unwrap();
    needs_approval(service.list(&child, "b1", &[], None, 10).await);

    attach(&orch, "b1", &[], BucketMode::ReadOnly).await;
    assert_eq!(
        service
            .list(&child, "b1", &[], None, 10)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    let (_, bytes) = service
        .read_bytes(&child, "b1", &p("train.jsonl"), 1024)
        .await
        .unwrap();
    assert_eq!(bytes, b"rows");
    needs_approval(begin(&orch, "issue-run", "b1", "new", Create, b"x").await);

    attach(&orch, "b2", &["results", "run-7"], BucketMode::Append).await;
    upload(
        &orch,
        "issue-run",
        "b2",
        "results/run-7/a.json",
        Create,
        b"1",
    )
    .await
    .unwrap();
    needs_approval(
        begin(
            &orch,
            "issue-run",
            "b2",
            "results/run-7/a.json",
            Update,
            b"2",
        )
        .await,
    );
    needs_approval(
        service
            .delete_path(&child, "b2", &p("results/run-7/a.json"))
            .await,
    );
    needs_approval(
        begin(
            &orch,
            "issue-run",
            "b2",
            "results/run-70/a.json",
            Create,
            b"1",
        )
        .await,
    );
    needs_approval(service.list(&child, "b2", &[], None, 10).await);

    attach(&orch, "b2", &["data"], BucketMode::ReadWrite).await;
    upload(&orch, "issue-run", "b2", "data/x", Create, b"1")
        .await
        .unwrap();
    upload(&orch, "issue-run", "b2", "data/x", Update, b"2")
        .await
        .unwrap();
    service
        .delete_path(&child, "b2", &p("data/x"))
        .await
        .unwrap();
    let issue: String = orch
        .db
        .local
        .query_opt_text(
            "SELECT issue_uri FROM bucket_objects WHERE path = 'results/run-7/a.json'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(issue.ends_with("/1"), "{issue}");
}

#[tokio::test]
async fn a_lease_whose_issue_resolved_commits_nothing() {
    use cairn_common::bucket_place::BucketMode;
    let (orch, backend) = fixture().await;
    attach(&orch, "b1", &[], BucketMode::Append).await;
    let grant = begin(&orch, "issue-run", "b1", "late", Create, b"bytes")
        .await
        .unwrap();
    let child = actor(&orch, "issue-run").await;
    let service = orch.buckets().unwrap();
    service
        .local_put(&child, &grant.upload_id, stream(b"bytes"))
        .await
        .unwrap();
    sql(
        &orch,
        "UPDATE issues SET status = 'closed' WHERE id = 'issue'",
    )
    .await;
    let refused = service.commit(&child, &grant.upload_id).await;
    assert!(
        matches!(refused, Err(BucketError::Refused(_))),
        "{refused:?}"
    );
    assert_eq!(lease_state(&orch, &grant.upload_id).await, "refused");
    assert_eq!(count(&orch, "SELECT count(*) FROM bucket_objects").await, 0);
    let store = service.store().clone();
    for key in store.lease_keys(&grant.upload_id) {
        assert!(backend.object(&key).is_none(), "{key}");
    }
}

#[tokio::test]
async fn a_percent_in_a_path_is_stored_decoded() {
    let (orch, _) = fixture().await;
    let owner = actor(&orch, "thread-run").await;
    orch.buckets()
        .unwrap()
        .put_bytes(&owner, "b1", &p("a%25b"), Create, b"pct".to_vec(), None)
        .await
        .unwrap();
    let stored: String = orch
        .db
        .local
        .query_opt_text("SELECT path FROM bucket_objects", ())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored, "a%b");
    let again = orch
        .buckets()
        .unwrap()
        .put_bytes(&owner, "b1", &p("a%25b"), Create, b"pct".to_vec(), None)
        .await;
    assert!(matches!(again, Err(BucketError::Conflict(_))), "{again:?}");
}

#[tokio::test]
async fn a_one_time_approval_carries_its_upload_through_commit() {
    use cairn_common::authorization::{
        AuthorityAudience, AuthorityConstraintSet, AuthorityLifetimeKind, AuthorityProvenance,
    };
    use cairn_common::bucket_place::BucketAct;
    let (orch, _) = fixture().await;
    let service = orch.buckets().unwrap();
    let stranger = actor(&orch, "other-run").await;
    let request = service
        .authority_request(&stranger, "b1", &["once.bin".into()], BucketAct::Create)
        .await
        .unwrap()
        .unwrap();
    let act = request.bind_act();
    let constraints =
        AuthorityConstraintSet::for_approval(&request, act.as_ref(), AuthorityLifetimeKind::Once)
            .unwrap();
    cairn_core::authorization::issue_grant(
        &orch.db.local,
        cairn_core::authorization::GrantIssue {
            request,
            principal: cairn_core::authorization::resolve_actor(&orch, &callback("other-run"))
                .await
                .unwrap()
                .principal,
            audience: AuthorityAudience::workspace(cairn_core::authorization::WORKSPACE_ID),
            lifetime: AuthorityLifetimeKind::Once,
            request_id: Some("perm-once".into()),
            turn_id: None,
            session_id: None,
            expires_at: None,
            provenance: AuthorityProvenance {
                issuer: "operator_prompt".into(),
                ..Default::default()
            },
            constraints,
        },
    )
    .await
    .unwrap();
    let grant = begin(&orch, "other-run", "b1", "once.bin", Create, b"once")
        .await
        .unwrap();
    service
        .local_put(&stranger, &grant.upload_id, stream(b"once"))
        .await
        .unwrap();
    service.commit(&stranger, &grant.upload_id).await.unwrap();
    needs_approval(begin(&orch, "other-run", "b1", "twice.bin", Create, b"x").await);
}

#[tokio::test]
async fn a_commit_is_bound_to_its_lease_address() {
    let (orch, _) = fixture().await;
    let service = orch.buckets().unwrap();
    let owner = actor(&orch, "thread-run").await;
    let grant = begin(&orch, "thread-run", "b1", "right", Create, b"r")
        .await
        .unwrap();
    service
        .local_put(&owner, &grant.upload_id, stream(b"r"))
        .await
        .unwrap();
    for (bucket, path) in [("b1", "wrong"), ("b2", "right")] {
        let refused = service
            .commit_at(&owner, &grant.upload_id, bucket, &p(path))
            .await;
        assert!(
            matches!(&refused, Err(BucketError::Invalid(reason)) if reason.contains("/buckets/data/right")),
            "{bucket}/{path}: {refused:?}"
        );
    }
    assert_eq!(count(&orch, "SELECT count(*) FROM bucket_objects").await, 0);
    assert_eq!(lease_state(&orch, &grant.upload_id).await, "open");
    service
        .commit_at(&owner, &grant.upload_id, "b1", &p("right"))
        .await
        .unwrap();
}

async fn file_with(
    orch: &Orchestrator,
    title: &str,
    items: Vec<(&str, cairn_common::bucket_place::BucketMode)>,
) -> Result<cairn_core::issues::mutations::CreatedIssueOutcome, String> {
    let granter = owner_agent();
    let (author, appearance) = granter.appearance(now_ms()).unwrap();
    cairn_core::issues::mutations::create_issue_in_project_with(
        orch,
        "project",
        title.into(),
        None,
        None,
        None,
        None,
        Some("thread-run".into()),
        cairn_core_base::issues::authorship::IssueAuthorship::new(author, appearance).unwrap(),
        Some(cairn_core::issues::mutations::BucketAttachments {
            granter,
            items: items
                .into_iter()
                .map(|(uri, mode)| (uri.to_string(), mode))
                .collect(),
        }),
    )
    .await
}

#[tokio::test]
async fn a_filing_attaches_every_bucket_or_files_nothing() {
    use cairn_common::bucket_place::BucketMode;
    let (orch, _) = fixture().await;
    let issues = || count(&orch, "SELECT count(*) FROM issues");
    let grants = || count(&orch, "SELECT count(*) FROM authority_grants");
    let (issues_before, grants_before) = (issues().await, grants().await);
    for (bad, why) in [
        ("cairn://p/project/t/devops/buckets/nope", "no live bucket"),
        (
            "cairn://p/project/t/other/buckets/theirs",
            "can hand on no more",
        ),
        ("cairn://p/elsewhere/t/devops/buckets/data", "cairn/9186"),
    ] {
        let refused = file_with(
            &orch,
            "refused",
            vec![
                (
                    "cairn://p/project/t/devops/buckets/data",
                    BucketMode::ReadOnly,
                ),
                (bad, BucketMode::ReadOnly),
            ],
        )
        .await;
        let error = refused.err().unwrap_or_else(|| panic!("{bad} was filed"));
        assert!(error.contains(why), "{bad}: {error}");
    }
    assert_eq!(issues().await, issues_before, "no issue was filed");
    assert_eq!(grants().await, grants_before, "nothing was granted");

    let filed = file_with(
        &orch,
        "child",
        vec![
            (
                "cairn://p/project/t/devops/buckets/data",
                BucketMode::ReadOnly,
            ),
            (
                "cairn://p/project/t/devops/buckets/mirror/runs",
                BucketMode::Append,
            ),
        ],
    )
    .await
    .unwrap();
    assert_eq!(filed.attached.len(), 2);
    assert!(
        filed
            .summary
            .contains("Attached cairn://p/project/t/devops/buckets/mirror/runs (append)"),
        "{}",
        filed.summary
    );
    assert_eq!(grants().await, grants_before + 2);
    let attached = cairn_core::authorization::buckets::attached_buckets(
        &orch.db.local,
        &orch.db.local,
        "project",
        &filed.issue_id,
    )
    .await
    .unwrap();
    let rows: Vec<(String, String)> = attached
        .into_iter()
        .map(|attachment| (attachment.address, attachment.mode))
        .collect();
    assert_eq!(
        rows,
        [
            (
                "cairn://p/project/t/devops/buckets/data".to_string(),
                "ro".to_string()
            ),
            (
                "cairn://p/project/t/devops/buckets/mirror/runs".to_string(),
                "append".to_string()
            ),
        ]
    );
}

#[tokio::test]
async fn a_local_ticket_moves_bytes_once_for_its_own_grant_and_method() {
    let (orch, _) = fixture().await;
    let service = orch.buckets().unwrap();
    let owner = actor(&orch, "thread-run").await;
    let address = "cairn://p/project/t/devops/buckets/data/t.bin";
    let grant = begin(&orch, "thread-run", "b1", "t.bin", Create, b"ticket")
        .await
        .unwrap();
    assert!(
        matches!(grant.transfer, Transfer::Local),
        "{:?}",
        grant.transfer
    );
    let upload = || TicketTarget::Upload {
        upload_id: grant.upload_id.clone(),
    };

    let minted = service
        .transfer_ticket(&owner, &grant.upload_id, upload(), Transfer::Local, address)
        .await
        .unwrap();
    let url = minted.url.as_deref().unwrap_or_default();
    assert!(
        url.ends_with(&format!("/api/buckets/transfers/{}", grant.upload_id)),
        "{url}"
    );
    assert!(service
        .redeem_ticket(&minted.token, &grant.upload_id, "GET")
        .is_none());
    assert!(
        service
            .redeem_ticket(&minted.token, &grant.upload_id, "PUT")
            .is_none(),
        "a token shown with the wrong method is spent"
    );
    let minted = service
        .transfer_ticket(&owner, &grant.upload_id, upload(), Transfer::Local, address)
        .await
        .unwrap();
    assert!(service
        .redeem_ticket(&minted.token, "another", "PUT")
        .is_none());
    assert!(
        service
            .redeem_ticket(&minted.token, &grant.upload_id, "PUT")
            .is_none(),
        "a token shown for another grant is spent"
    );

    let minted = service
        .transfer_ticket(&owner, &grant.upload_id, upload(), Transfer::Local, address)
        .await
        .unwrap();
    let ticket = service
        .redeem_ticket(&minted.token, &grant.upload_id, "PUT")
        .unwrap();
    assert!(service
        .redeem_ticket(&minted.token, &grant.upload_id, "PUT")
        .is_none());
    assert_eq!(ticket.actor.principal(), owner.principal());
    let body = || {
        futures_util::stream::iter([
            Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"tic")),
            Ok(bytes::Bytes::from_static(b"ket")),
        ])
    };
    service.serve_ticket_put(&ticket, body()).await.unwrap();
    service.commit(&owner, &grant.upload_id).await.unwrap();
    assert!(events_for(&orch, &grant.upload_id)
        .await
        .contains(&("issued".to_string(), Some("local_ticket".to_string()))));

    let download = service
        .begin_download(&owner, "b1", &p("t.bin"))
        .await
        .unwrap();
    let minted = service
        .transfer_ticket(
            &owner,
            &download.download_id,
            TicketTarget::Download {
                bucket_id: "b1".into(),
                path: p("t.bin"),
            },
            Transfer::Local,
            address,
        )
        .await
        .unwrap();
    let ticket = service
        .redeem_ticket(&minted.token, &download.download_id, "GET")
        .unwrap();
    assert!(matches!(
        service.serve_ticket_put(&ticket, body()).await,
        Err(BucketError::Invalid(_))
    ));
    let (size, stream) = service.serve_ticket_get(&ticket).await.unwrap();
    assert_eq!(size, 6);
    let mut bytes = Vec::new();
    let mut stream = std::pin::pin!(stream);
    while let Some(chunk) = stream.next().await {
        bytes.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(bytes, b"ticket");
}

async fn presigned_ticket(service: &BucketService<'_>, minter: &BucketActor) -> MintedTicket {
    service
        .transfer_ticket(
            minter,
            "u-1",
            TicketTarget::Upload {
                upload_id: "u-1".into(),
            },
            testing::presigned("PUT", "staging/u-1"),
            "cairn://p/project/t/devops/buckets/data/t.bin",
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn a_presigned_ticket_redeems_once_for_its_own_run_grant_and_method() {
    let (orch, _) = fixture().await;
    let service = orch.buckets().unwrap();
    let owner = actor(&orch, "thread-run").await;
    let sibling = actor(&orch, "thread-run-2").await;
    let operator = BucketActor::from_request(&orch, &desktop()).await.unwrap();

    let minted = presigned_ticket(&service, &owner).await;
    assert!(minted.url.is_none(), "a presigned ticket names no URL");
    let url = service
        .redeem_presigned_ticket(&minted.token, "u-1", "PUT", &owner)
        .unwrap();
    assert!(url.query_pairs().any(|(key, _)| key == "X-Amz-Signature"));
    let replay = service
        .redeem_presigned_ticket(&minted.token, "u-1", "PUT", &owner)
        .expect_err("a replay is refused");
    assert!(matches!(replay, BucketError::Refused(_)));

    for (grant, method, caller, case) in [
        ("other", "PUT", &owner, "another grant"),
        ("u-1", "GET", &owner, "another method"),
        ("u-1", "PUT", &sibling, "another run of the same thread"),
        ("u-1", "PUT", &operator, "the operator"),
    ] {
        let minted = presigned_ticket(&service, &owner).await;
        let refused = service
            .redeem_presigned_ticket(&minted.token, grant, method, caller)
            .expect_err(case);
        assert_eq!(refused, replay, "{case}: one generic refusal");
        assert!(
            service
                .redeem_presigned_ticket(&minted.token, "u-1", "PUT", &owner)
                .is_err(),
            "{case}: the token is spent"
        );
    }

    let minted = presigned_ticket(&service, &operator).await;
    assert!(service
        .redeem_presigned_ticket(&minted.token, "u-1", "PUT", &owner)
        .is_err());
    let minted = presigned_ticket(&service, &operator).await;
    assert!(service
        .redeem_presigned_ticket(&minted.token, "u-1", "PUT", &operator)
        .is_ok());
    assert!(BucketActor::from_request(
        &orch,
        &CallbackRequest {
            origin: Some(DispatchOrigin::UnverifiedLocal),
            ..Default::default()
        }
    )
    .await
    .is_err());

    assert!(events_for(&orch, "u-1")
        .await
        .contains(&("issued".to_string(), Some("presigned_ticket".to_string()))));
}

#[tokio::test]
async fn a_ticket_presented_at_the_other_kinds_door_is_spent_and_refused() {
    let (orch, _) = fixture().await;
    let service = orch.buckets().unwrap();
    let owner = actor(&orch, "thread-run").await;

    let minted = presigned_ticket(&service, &owner).await;
    assert!(service.redeem_ticket(&minted.token, "u-1", "PUT").is_none());
    assert!(service
        .redeem_presigned_ticket(&minted.token, "u-1", "PUT", &owner)
        .is_err());

    let local = service
        .transfer_ticket(
            &owner,
            "u-1",
            TicketTarget::Upload {
                upload_id: "u-1".into(),
            },
            Transfer::Local,
            "cairn://p/project/t/devops/buckets/data/t.bin",
        )
        .await
        .unwrap();
    assert!(service
        .redeem_presigned_ticket(&local.token, "u-1", "PUT", &owner)
        .is_err());
    assert!(service.redeem_ticket(&local.token, "u-1", "PUT").is_none());

    let mismatched = service
        .transfer_ticket(
            &owner,
            "d-1",
            TicketTarget::Download {
                bucket_id: "b1".into(),
                path: p("t.bin"),
            },
            testing::presigned("PUT", "staging/u-1"),
            "cairn://p/project/t/devops/buckets/data/t.bin",
        )
        .await;
    assert!(matches!(mismatched, Err(BucketError::Invalid(_))));
}

#[tokio::test]
async fn a_caller_with_no_run_or_job_is_never_the_same_caller() {
    let (orch, _) = fixture().await;
    let owner = actor(&orch, "thread-run").await;
    let operator = BucketActor::from_request(&orch, &desktop()).await.unwrap();
    assert!(owner.is_same_caller(&owner));
    assert!(operator.is_same_caller(&operator));
    assert!(!owner.is_same_caller(&operator));
    assert!(!operator.is_same_caller(&owner));
    for (run, job) in [("", ""), ("", "thread-job"), ("thread-run", "")] {
        let blank = owner.clone().with_run_ids(run, job);
        assert!(
            !blank.is_same_caller(&blank.clone()),
            "run {run:?} job {job:?}"
        );
    }
}

#[tokio::test]
async fn executor_ticket_refuses_wrong_binding_without_spending() {
    let (orch, _) = fixture().await;
    let binding = ExecutorRelayBinding {
        executor_id: "executor-a".into(),
        generation: 7,
        runner_context_id: "context-a".into(),
        run_id: "thread-run".into(),
    };
    let owner = scope_executor_relay(binding.clone(), actor(&orch, "thread-run")).await;
    let service = orch.buckets().unwrap();
    let token = service
        .mint_executor_ticket(
            &owner,
            "grant-a",
            TicketTarget::Upload {
                upload_id: "grant-a".into(),
            },
            None,
        )
        .unwrap();
    let mut other = binding.clone();
    other.executor_id = "executor-b".into();
    assert!(service
        .redeem_executor_ticket(&token, "grant-a", "PUT", &other, false)
        .is_none());
    assert!(service
        .redeem_executor_ticket(&token, "wrong-grant", "PUT", &binding, false)
        .is_none());
    other = binding.clone();
    other.runner_context_id = "context-b".into();
    assert!(service
        .redeem_executor_ticket(&token, "grant-a", "PUT", &other, false)
        .is_none());
    assert!(service
        .redeem_executor_ticket(&token, "grant-a", "PUT", &binding, false)
        .is_some());
    assert!(service
        .redeem_executor_ticket(&token, "grant-a", "PUT", &binding, false)
        .is_none());
}

#[tokio::test]
async fn file_backend_executor_tickets_stream_verified_upload_and_download() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(cairn_storage::file::FileBackend::new(
        dir.path().to_path_buf(),
    ));
    let orch = fixture_with(BucketBlobStore::over(backend, "buckets/")).await;
    let binding = ExecutorRelayBinding {
        executor_id: "executor-a".into(),
        generation: 7,
        runner_context_id: "context-a".into(),
        run_id: "thread-run".into(),
    };
    let owner = scope_executor_relay(binding.clone(), actor(&orch, "thread-run")).await;
    let service = orch.buckets().unwrap();
    let bytes = b"file-backed transfer";
    let grant = service
        .begin_executor_upload(
            &owner,
            "b1",
            &p("test.bin"),
            Create,
            &sha(bytes),
            bytes.len() as u64,
            None,
        )
        .await
        .unwrap();
    let target = TicketTarget::Upload {
        upload_id: grant.upload_id.clone(),
    };
    let token = service
        .mint_executor_ticket(&owner, &grant.upload_id, target.clone(), None)
        .unwrap();
    let ticket = service
        .redeem_executor_ticket(&token, &grant.upload_id, "PUT", &binding, false)
        .unwrap();
    assert!(service
        .serve_ticket_put(&ticket, stream(b"wrong bytes"))
        .await
        .is_err());
    let token = service
        .mint_executor_ticket(&owner, &grant.upload_id, target, None)
        .unwrap();
    let ticket = service
        .redeem_executor_ticket(&token, &grant.upload_id, "PUT", &binding, false)
        .unwrap();
    service
        .serve_ticket_put(&ticket, stream(bytes))
        .await
        .unwrap();
    service.commit(&owner, &grant.upload_id).await.unwrap();
    let download = service
        .begin_download(&owner, "b1", &p("test.bin"))
        .await
        .unwrap();
    let target = TicketTarget::Download {
        bucket_id: "b1".into(),
        path: p("test.bin"),
    };
    let token = service
        .mint_executor_ticket(
            &owner,
            &download.download_id,
            target,
            Some((sha(bytes), bytes.len() as u64)),
        )
        .unwrap();
    let ticket = service
        .redeem_executor_ticket(&token, &download.download_id, "GET", &binding, false)
        .unwrap();
    let (digest, size, stream_token, direct) =
        service.redeem_executor_download(ticket).await.unwrap();
    assert_eq!(digest, sha(bytes));
    assert_eq!(size, bytes.len() as u64);
    assert!(direct.is_none());
    assert!(service
        .redeem_executor_ticket(&token, &download.download_id, "GET", &binding, false)
        .is_none());
    let ticket = service
        .redeem_executor_ticket(&stream_token, &download.download_id, "GET", &binding, true)
        .unwrap();
    let (_, mut body) = service.serve_ticket_get(&ticket).await.unwrap();
    let mut actual = Vec::new();
    while let Some(chunk) = body.next().await {
        actual.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(actual, bytes);
    assert!(service
        .redeem_executor_ticket(&stream_token, &download.download_id, "GET", &binding, true)
        .is_none());
}
