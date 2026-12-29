use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use cairn_buckets::{
    BucketBlobStore, BucketError, BucketHost, BucketPresigner, BucketService, PinnedBlob,
    RunAuthority,
};
use cairn_common::authorization::{
    AuthorityContext, AuthorityDecision, AuthorityGrant, AuthorityReason, AuthorityRequest,
    PresignRecipient, StorageUsePurpose,
};
use cairn_common::bucket_place::BucketPlace;
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_common::protocol::CallbackRequest;
use cairn_common::standing_grant::HolderFacts;
use cairn_config::storage::{StorageBackendSettings, StorageSettings};
use cairn_core_base::db::DbState;
use cairn_core_base::issues::authorship::IssueAuthorship;
use cairn_core_base::storage::LocalDb;
use cairn_storage::signing::{PresignS3Request, PresignedUrl, SignerError};

use crate::authorization::{self, AuthorityActor};
use crate::node_scratch::snapshot::PinnedFile;
use crate::orchestrator::Orchestrator;
use crate::security::broker::slot::storage_use::{CoalescedS3Signer, StorageCause};

impl Orchestrator {
    pub fn buckets(&self) -> Result<BucketService<'_>, BucketError> {
        let store = self.bucket_store.clone().ok_or_else(|| {
            BucketError::Unavailable(
                "this install has no bucket storage: its storage settings could not be used (see the orchestrator log)"
                    .into(),
            )
        })?;
        Ok(BucketService::new(self, store))
    }
}

#[async_trait]
impl BucketHost for Orchestrator {
    fn dbs(&self) -> &DbState {
        &self.db
    }

    fn grant_issuer(&self) -> PrincipalRef {
        self.object_grant_issuer()
    }

    fn installation_authorship(&self) -> Result<IssueAuthorship, String> {
        crate::routes::installation_machine_origin(self)
    }

    fn is_service_run(&self, run_id: &str) -> bool {
        self.project_services.runs.get(run_id).is_some()
    }

    async fn run_commit(&self, run_id: &str) -> Result<String, String> {
        crate::runs::branch::resolve_current_for_run(self, run_id)
            .await
            .map(|coordinate| coordinate.commit_id)
    }

    async fn run_authority(&self, request: &CallbackRequest) -> Option<Arc<dyn RunAuthority>> {
        let actor = authorization::resolve_actor(self, request).await?;
        Some(Arc::new(actor))
    }

    async fn holder_facts(&self, run_id: &str) -> Result<HolderFacts, String> {
        authorization::holder::holder_facts_for_run(self, run_id).await
    }

    async fn grant(&self, grant_id: &str) -> Result<Option<AuthorityGrant>, String> {
        authorization::get_grant(&self.db.local, grant_id).await
    }

    async fn reads_inside(&self, facts: &HolderFacts, root: &BucketPlace) -> Result<bool, String> {
        authorization::buckets::reads_inside(&self.db.local, facts, root).await
    }

    async fn journal_operator_act(
        &self,
        request: &AuthorityRequest,
        appearance: AppearanceSnapshot,
    ) -> Result<(), String> {
        authorization::journal_operator_act(&self.db.local, request, appearance)
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn refusal_message(&self, request: &AuthorityRequest, reason: AuthorityReason) -> String {
        authorization::refusal_message(request, reason)
    }
}

#[async_trait]
impl RunAuthority for AuthorityActor {
    fn context(&self) -> &AuthorityContext {
        &self.context
    }

    async fn authorize_recorded(
        &self,
        request: &AuthorityRequest,
    ) -> Result<AuthorityDecision, String> {
        authorization::authorize(self, request).await
    }

    async fn gate(&self, request: &AuthorityRequest) -> Result<AuthorityDecision, String> {
        authorization::gate(self, request).await
    }
}

#[async_trait]
impl BucketPresigner for CoalescedS3Signer {
    async fn presign_for(
        &self,
        principal: &PrincipalRef,
        appearance: &AppearanceSnapshot,
        request: &PresignS3Request,
    ) -> Result<PresignedUrl, SignerError> {
        let session = self.binding().session(
            StorageUsePurpose::Presign,
            StorageCause::invoked_as(principal.clone(), appearance.clone()),
        );
        let signed = session
            .presign(request, PresignRecipient::Principal(principal.clone()))
            .await;
        session.finish().await;
        signed
    }

    async fn finish_journal(&self) {
        self.finish().await;
    }
}

impl PinnedBlob for PinnedFile {
    fn digest(&self) -> &str {
        &self.entry.digest
    }

    fn size(&self) -> u64 {
        self.entry.size
    }
}

pub(crate) async fn install(
    local: &Arc<LocalDb>,
    config_dir: &Path,
    storage: &Result<StorageSettings, String>,
) -> Option<BucketBlobStore> {
    let settings = match storage {
        Ok(settings) => settings,
        Err(error) => {
            log::error!("buckets: storage settings unusable ({error}); bucket storage is off");
            return None;
        }
    };
    match open(local, config_dir, settings).await {
        Ok(store) => Some(store),
        Err(error) => {
            log::error!("buckets: {error}; bucket storage is off");
            None
        }
    }
}

async fn open(
    local: &Arc<LocalDb>,
    config_dir: &Path,
    settings: &StorageSettings,
) -> Result<BucketBlobStore, String> {
    if matches!(settings.backend, StorageBackendSettings::Local) {
        let store = BucketBlobStore::local(config_dir);
        log::info!(
            "buckets: local store at {}",
            config_dir
                .join(cairn_common::home_retention::BUCKET_BLOBS_DIR)
                .display()
        );
        return Ok(store);
    }
    let (_, storage_prefix) = cairn_core_base::object_storage::s3_bucket_prefix(settings)?
        .ok_or_else(|| "storage.backend is not S3".to_string())?;
    let device_id = cairn_core_base::account::device::installation_device_id(local)
        .await
        .map_err(|error| format!("this installation's machine id: {error}"))?;
    let cause = StorageCause::orchestrator(&device_id);
    let (backend, signer) = crate::object_storage::bucket_backend(local.clone(), settings, cause)
        .await?
        .ok_or_else(|| "storage.backend is not S3".to_string())?;
    let prefix = format!("{storage_prefix}buckets/");
    log::info!("buckets: S3 store under prefix {prefix:?}");
    Ok(BucketBlobStore::s3(backend, &prefix, signer))
}
