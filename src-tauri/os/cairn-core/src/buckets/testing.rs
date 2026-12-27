use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
    PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
    DEVICE_OWNER_AUTHENTICATION_ISSUER,
};
use cairn_common::protocol::CallbackRequest;
use cairn_common::secret_slot::{SecretSlotBinding, SlotConsumerSpec, SlotScope, SlotSource};
use cairn_config::storage::{
    CredentialSlotRef, S3Location, StorageBackendSettings, StorageSettings,
};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_storage::backend::{ByteStream, Payload};
use cairn_storage::signing::{presign_url_with, PresignS3Request, SigningCredentials};
use cairn_storage::testing::MemoryBackend;
pub use cairn_storage::testing::MockS3;
use sha2::{Digest, Sha256};

use super::{
    int, text, BucketActor, BucketBlobStore, BucketError, Committed, Transfer, UploadGrant,
    PRESIGN_TTL_SECS,
};
use crate::operator_requests::{self, secret_slot};
use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_common::requests::AcceptOutcome;

pub const S3_SLOT: &str = "s3.bucket-transfers";

pub fn file_store(root: std::path::PathBuf) -> BucketBlobStore {
    BucketBlobStore::over(
        Arc::new(cairn_storage::file::FileBackend::new(root)),
        "buckets/",
    )
}

pub fn s3_settings(endpoint: &url::Url) -> StorageSettings {
    crate::config::secrets::mock_keychain::install();
    crate::security::secret_store::open_for_test();
    StorageSettings {
        backend: StorageBackendSettings::S3 {
            location: S3Location {
                endpoint: endpoint.as_str().trim_end_matches('/').to_string(),
                region: cairn_storage::testing::REGION.into(),
                bucket: cairn_storage::testing::BUCKET.into(),
                path_style: true,
                prefix: None,
                credentials: CredentialSlotRef {
                    slot: S3_SLOT.into(),
                    project: None,
                },
            },
            local_cache_max_bytes: 0,
        },
        ..Default::default()
    }
}

pub async fn s3_store(db: &Arc<LocalDb>, endpoint: &url::Url) -> BucketBlobStore {
    let settings = s3_settings(endpoint);
    let mut store = super::install_store(db, std::path::Path::new(""), &Ok(settings))
        .await
        .expect("an S3 bucket store over the mock");
    store.lower_test_thresholds();
    store
}

fn device_owner() -> (PrincipalRef, AppearanceSnapshot) {
    let at = chrono::Utc::now().timestamp_millis();
    let principal = PrincipalRef::Machine {
        device_id: "bucket-test-device".into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DeviceOwnerAuthentication,
        VerificationStatus::Verified,
        Some(DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
        None,
        None,
        Some(CredentialRef::new("desktop_operator_credential").unwrap()),
        VerificationStrength::new("device_owner_authentication").unwrap(),
        at,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: "bucket-test-device".into(),
        },
        verification,
        at,
        None,
    )
    .unwrap();
    let appearance = AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
    (principal, appearance)
}

pub async fn supply_s3_slot(
    orch: &Orchestrator,
    filer: &CallbackRequest,
    endpoint: &url::Url,
    access_key: &str,
    secret_key: &str,
) {
    let _ = orch
        .operator_requests
        .register(Arc::new(secret_slot::SecretSlotConsumer));
    let audience = endpoint.origin().ascii_serialization();
    let fields = [("accessKeyId", access_key), ("secretAccessKey", secret_key)];
    let filing = serde_json::json!({
        "kind": "secret_slot",
        "rationale": "Bucket transfers need the mock S3 keys",
        "wait": false,
        "slot": {
            "name": S3_SLOT, "label": "mock S3",
            "fields": fields.iter().map(|(name, _)| serde_json::json!({"name": name, "label": name})).collect::<Vec<_>>(),
            "consumer": {"kind": "storage_backend"},
            "audience": audience,
        },
        "rotate": false
    });
    let filed = operator_requests::file(
        orch,
        filer,
        operator_requests::wait::split_filing(&filing)
            .unwrap()
            .input,
    )
    .await
    .unwrap();
    let request = operator_requests::get(orch, &filed.request.id)
        .await
        .unwrap()
        .unwrap();
    let (principal, appearance) = device_owner();
    let outcome = secret_slot::supply(
        orch,
        secret_slot::Supply {
            id: request.id.clone(),
            revision: request.revision,
            facts_version: request.facts.as_ref().unwrap().version,
            binding: SecretSlotBinding {
                scope: SlotScope::Workspace,
                consumer: SlotConsumerSpec::StorageBackend,
                audience: Some(audience.clone()),
            },
            source: SlotSource::Typed,
            source_path: None,
            security_key: None,
            values: fields
                .iter()
                .map(|(name, value)| (name.to_string(), zeroize::Zeroizing::new(value.to_string())))
                .collect(),
        },
        &principal,
        &appearance,
    )
    .await
    .unwrap();
    assert!(
        matches!(outcome, AcceptOutcome::Accepted { .. }),
        "the slot supply was not accepted"
    );
}

pub const ACCESS_KEY_ID: &str = "AKIDBUCKETTICKETTEST";
const SECRET_ACCESS_KEY: &str = "bucket-ticket-test-secret-access-key";

pub fn presigned(method: &'static str, key: &str) -> Transfer {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let url = presign_url_with(
        &SigningCredentials::new(ACCESS_KEY_ID, SECRET_ACCESS_KEY, None).unwrap(),
        &PresignS3Request {
            upload_part: None,
            method: reqwest::Method::from_bytes(method.as_bytes()).unwrap(),
            url: url::Url::parse(&format!("https://s3.bucket-tickets.test/cairn/{key}")).unwrap(),
            region: "us-east-1".into(),
            signing_time: UNIX_EPOCH + Duration::from_secs(now),
            ttl: Duration::from_secs(PRESIGN_TTL_SECS),
        },
    )
    .unwrap();
    Transfer::Presigned { method, url }
}

pub async fn sql(orch: &Orchestrator, statement: &str) {
    orch.db.local.execute(statement, ()).await.unwrap();
}

pub async fn fixture_with(store: BucketBlobStore) -> Orchestrator {
    let root = tempfile::tempdir().unwrap().keep();
    let local = LocalDb::open_migrated_for_test(root.join("buckets.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        root,
        crate::surface_testing::surface_ports(),
    )
    .bucket_store(Some(Arc::new(store)))
    .build();
    orch.turn_end_tails.set_inline(true);
    orch.fleet.enter_test_admission();
    for statement in [
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('workspace','W',1,1)",
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,next_issue_number,created_at,updated_at) VALUES('project','workspace','P','project','/tmp/buckets',2,1,1)",
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('thread','project','devops',1,1),('other','project','other',1,1)",
        "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at) VALUES('issue','project',1,'Issue','active','thread',1,1)",
        "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('execution','recipe','issue','project','running',1,1)",
        "INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('issue-job','execution','issue','project','Builder','running',1,1,'builder')",
        "INSERT INTO jobs(id,project_id,thread_id,node_name,status,created_at,updated_at,uri_segment) VALUES('thread-job','project','thread','Thread','running',1,1,'thread'),('other-job','project','other','Other','running',1,1,'thread')",
        "INSERT INTO jobs(id,project_id,thread_id,parent_job_id,node_name,status,created_at,updated_at,uri_segment) VALUES('thread-task','project','thread','thread-job','Task','running',1,1,'task')",
        "INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at,start_mode) VALUES('issue-run','project','issue','issue-job','live',1,1,'resume')",
        "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('thread-run','project','thread-job','live',1,1,'resume'),('thread-run-2','project','thread-job','live',1,1,'resume'),('task-run','project','thread-task','live',1,1,'resume'),('other-run','project','other-job','live',1,1,'resume')",
    ] {
        sql(&orch, statement).await;
    }
    for (id, thread, name, max, days) in [
        ("b1", "thread", "data", 1000, 1),
        ("b2", "thread", "mirror", 1000, 1),
        ("ob", "other", "theirs", 1000, 1),
    ] {
        insert_bucket(&orch, id, thread, name, max, days).await;
    }
    orch
}

pub async fn insert_bucket(
    orch: &Orchestrator,
    id: &str,
    thread: &str,
    name: &str,
    max: i64,
    days: u32,
) {
    orch.db
        .local
        .execute(
            "INSERT INTO buckets(id,project_id,thread_id,name,max_bytes,retention_policy_json,sensitivity,
               created_by_principal_json,created_by_appearance_json,approved_request_id,created_at)
             VALUES(?1,'project',?2,?3,?4,?5,'internal','{}','{}','request',1)",
            vec![
                text(id),
                text(thread),
                text(name),
                int(max),
                text(&format!("{{\"supersededBlobRetentionDays\":{days}}}")),
            ],
        )
        .await
        .unwrap();
}

pub async fn fixture() -> (Orchestrator, Arc<MemoryBackend>) {
    let backend = MemoryBackend::new();
    let orch = fixture_with(BucketBlobStore::over(backend.clone(), "buckets/")).await;
    (orch, backend)
}

pub fn callback(run: &str) -> CallbackRequest {
    CallbackRequest {
        run_id: Some(run.into()),
        ..Default::default()
    }
}

pub async fn actor(orch: &Orchestrator, run: &str) -> BucketActor {
    BucketActor::from_request(orch, &callback(run))
        .await
        .unwrap()
}

pub fn p(path: &str) -> cairn_common::buckets::BucketPath {
    cairn_common::buckets::BucketPath::parse(path).unwrap()
}

pub fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn stream(bytes: &[u8]) -> ByteStream {
    let bytes = Payload::copy_from_slice(bytes);
    Box::pin(futures_util::stream::once(async move { Ok(bytes) }))
}

pub async fn begin(
    orch: &Orchestrator,
    run: &str,
    bucket: &str,
    path: &str,
    mutation: cairn_common::authorization::AuthorityMutation,
    bytes: &[u8],
) -> Result<UploadGrant, BucketError> {
    orch.buckets()
        .unwrap()
        .begin_upload(
            &actor(orch, run).await,
            bucket,
            &p(path),
            mutation,
            &sha(bytes),
            bytes.len() as u64,
            Some("application/octet-stream"),
        )
        .await
}

pub async fn upload(
    orch: &Orchestrator,
    run: &str,
    bucket: &str,
    path: &str,
    mutation: cairn_common::authorization::AuthorityMutation,
    bytes: &[u8],
) -> Result<Committed, BucketError> {
    let grant = begin(orch, run, bucket, path, mutation, bytes).await?;
    let service = orch.buckets().unwrap();
    let who = actor(orch, run).await;
    if let Transfer::Local = grant.transfer {
        service
            .local_put(&who, &grant.upload_id, stream(bytes))
            .await?;
    }
    service.commit(&who, &grant.upload_id).await
}
