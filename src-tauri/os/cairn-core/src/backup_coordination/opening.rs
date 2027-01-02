use std::sync::Arc;

use cairn_common::authorization::{OperationRef, StorageUsePurpose};
use cairn_config::storage::{BackupDestination, DestinationTarget};
use cairn_core_base::backup::destination::{self, Access};
use cairn_storage::backend::BlobBackend;

use crate::orchestrator::Orchestrator;
use crate::security::broker::slot::storage_use::{StorageCause, StorageUse};
use crate::security::broker::slot::SlotS3Binding;

#[derive(Clone)]
pub struct SignedContext {
    pub s3: cairn_storage::s3::S3Backend,
    pub binding: Arc<SlotS3Binding>,
    pub session: Arc<StorageUse>,
    pub cause: StorageCause,
}

impl SignedContext {
    pub fn for_operation(&self, purpose: StorageUsePurpose, cause: StorageCause) -> Self {
        let session = self.binding.session(purpose, cause.clone());
        Self {
            s3: self.s3.with_signer(session.clone()),
            binding: self.binding.clone(),
            session,
            cause,
        }
    }

    pub fn for_pass(&self, id: i64) -> Self {
        let cause = self
            .cause
            .clone()
            .with_operation(OperationRef::new("backup_run", id.to_string()));
        self.for_operation(StorageUsePurpose::BackupPass, cause)
    }

    pub async fn finish(&self) {
        self.session.finish().await;
    }
}

pub struct OpenedDestination {
    pub backend: Arc<dyn BlobBackend>,
    pub signed: Option<SignedContext>,
}

impl OpenedDestination {
    pub async fn open(
        orch: &Orchestrator,
        destination: &BackupDestination,
        others: &[BackupDestination],
        purpose: StorageUsePurpose,
        cause: StorageCause,
    ) -> Result<Self, String> {
        match &destination.target {
            DestinationTarget::S3(location) => {
                let signed = crate::object_storage::location_backend(
                    orch.db.local.clone(),
                    location,
                    purpose,
                    cause.clone(),
                )
                .await?;
                Ok(Self {
                    backend: Arc::new(signed.backend.clone()),
                    signed: Some(SignedContext {
                        s3: signed.backend,
                        binding: signed.binding,
                        session: signed.session,
                        cause,
                    }),
                })
            }
            DestinationTarget::Directory { .. } => {
                let access = if purpose == StorageUsePurpose::BackupPass {
                    Access::Write
                } else {
                    Access::Read
                };
                let root = destination::destination_root(
                    &orch.db,
                    &orch.config_dir,
                    destination,
                    others,
                    access,
                )
                .await?;
                Ok(Self {
                    backend: Arc::new(cairn_storage::file::FileBackend::confined(root)),
                    signed: None,
                })
            }
        }
    }

    pub async fn finish(&self) {
        if let Some(signed) = &self.signed {
            signed.finish().await;
        }
    }
}
