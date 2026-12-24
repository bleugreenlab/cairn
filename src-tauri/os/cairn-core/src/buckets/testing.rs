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
use cairn_core_base::storage::LocalDb;
use cairn_storage::signing::{presign_url_with, PresignS3Request, SigningCredentials};
pub use cairn_storage::testing::MockS3;

use super::{BucketBlobStore, Transfer, PRESIGN_TTL_SECS};
use crate::operator_requests::{self, secret_slot};
use crate::orchestrator::Orchestrator;
use cairn_common::requests::AcceptOutcome;

pub const S3_SLOT: &str = "s3.bucket-transfers";

pub fn file_store(root: std::path::PathBuf) -> BucketBlobStore {
    BucketBlobStore::over(
        Arc::new(cairn_storage::file::FileBackend::new(root)),
        "buckets/",
    )
}

pub async fn s3_store(db: &Arc<LocalDb>, endpoint: &url::Url) -> BucketBlobStore {
    crate::config::secrets::mock_keychain::install();
    crate::security::secret_store::open_for_test();
    let settings = StorageSettings {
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
    };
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
