use std::path::Path;
use std::time::Duration;

use async_trait::async_trait;
use cairn_common::secret_store_backup_index::BackupIndexEntry;
use cairn_config::storage::BackupSettings;
use cairn_db::storage::backups::{BackupOutcome, BackupRun, BackupStream, RunFinish};
use cairn_storage::backup::id::SnapshotId;
use chrono::{DateTime, Utc};

use super::secrets_payload::{snapshot_id, PublishOutcome, SecretsPayload};
use super::{
    destination, in_force, BackupJob, JobContext, RestoreOptions, SnapshotSummary, Subject,
};
use cairn_core::security::secret_store_backup::has_consent;
use cairn_core::security::secret_store_handoff;

pub(super) use cairn_core::security::secret_store_backup::SUBJECT_ID;

pub(super) const FILE_RESTORE_ONLY: &str =
    "Restore a sealed backup file from Settings → Secret store.";
pub(super) const CONSENT_REQUIRED: &str =
    "Approve this backup destination in Settings → Secret store before backing up the sealed store.";

pub(super) struct SecretsJob;

pub(super) fn subject() -> Subject {
    Subject {
        id: SUBJECT_ID.into(),
        label: "Secret store".into(),
    }
}

async fn check_consent(ctx: &JobContext) -> Result<(), String> {
    if ctx.cancelled() {
        return Err("The backup was interrupted.".into());
    }
    if !has_consent(&ctx.orch, &ctx.destination).await? {
        return Err(CONSENT_REQUIRED.into());
    }
    Ok(())
}

async fn check_destination(ctx: &JobContext, write_bytes: u64) -> anyhow::Result<()> {
    let config = in_force(&ctx.orch.db, &ctx.orch.config_dir).map_err(anyhow::Error::msg)?;
    let current = config
        .resolve(Some(&ctx.destination.id))
        .map_err(anyhow::Error::msg)?;
    if destination::folder(&ctx.destination).is_some() {
        destination::destination_root(
            &ctx.orch.db,
            &ctx.orch.config_dir,
            &ctx.destination,
            &config.destinations,
            destination::Access::Write,
        )
        .await
        .map_err(anyhow::Error::msg)?;
    }
    anyhow::ensure!(
        current.schedule.secrets.keep == ctx.settings.secrets.keep,
        "Sealed backup retention changed during the run; retry with the current settings."
    );
    if write_bytes > 0 {
        super::room_for(ctx, write_bytes)
            .await
            .map_err(anyhow::Error::msg)?;
    }
    Ok(())
}

pub(super) async fn authorize_mutation(ctx: &JobContext, write_bytes: u64) -> anyhow::Result<()> {
    check_consent(ctx).await.map_err(anyhow::Error::msg)?;
    let checked = check_destination(ctx, write_bytes).await;
    check_consent(ctx).await.map_err(anyhow::Error::msg)?;
    checked
}

fn payload(ctx: &JobContext, instance: &str) -> Result<SecretsPayload, String> {
    SecretsPayload::new(ctx.backend.clone(), &ctx.prefix, instance)
        .map_err(|error| error.to_string())
}

async fn pass(ctx: &JobContext) -> Result<RunFinish, String> {
    check_consent(ctx).await?;
    let (snapshot, status) = tokio::task::spawn_blocking(secret_store_handoff::sealed_backup_copy)
        .await
        .map_err(|error| error.to_string())??;
    if status.recovery_code.is_none() {
        return Err("Set up a recovery code in Settings → Secret store. Without one, a new backup cannot be opened on another Mac.".into());
    }
    let published = payload(ctx, &ctx.instance_id)?
        .publish(
            snapshot,
            status,
            ctx.settings.secrets.keep as usize,
            |write_bytes| authorize_mutation(ctx, write_bytes),
        )
        .await
        .map_err(|error| format!("{error:#}"))?;
    Ok(finish_publication(published))
}

fn finish_publication(published: PublishOutcome) -> RunFinish {
    let outcome = if published.published {
        BackupOutcome::Ok
    } else {
        BackupOutcome::Skipped
    };
    let mut finish = RunFinish::new(outcome);
    finish.snapshot_id = Some(snapshot_id(&published.entry).into());
    finish.compressed_bytes = i64::try_from(published.entry.size).ok();
    finish.uploaded_bytes = Some(published.uploaded_bytes);
    finish.pruned = Some(published.pruned);
    finish.detail = Some(if let Some(warning) = published.retention_warning {
        log::warn!("Sealed backup: {warning}");
        warning
    } else if outcome == BackupOutcome::Skipped {
        "The sealed snapshot is already committed and verified.".into()
    } else {
        "Published and verified the sealed snapshot.".into()
    });
    finish
}

fn summary(entry: BackupIndexEntry) -> SnapshotSummary {
    SnapshotSummary {
        stream: BackupStream::Secrets.as_str(),
        subject: SUBJECT_ID.into(),
        snapshot_id: snapshot_id(&entry).into(),
        created_at: DateTime::<Utc>::from_timestamp(entry.written_at, 0)
            .map(|at| at.to_rfc3339())
            .unwrap_or_default(),
        compressed_bytes: entry.size,
        uncompressed_bytes: entry.size,
        detail: format!("Sealed secret store, epoch {}", entry.epoch),
    }
}

#[async_trait]
impl BackupJob for SecretsJob {
    fn stream(&self) -> BackupStream {
        BackupStream::Secrets
    }

    fn interval(&self, settings: &BackupSettings) -> Duration {
        Duration::from_secs(settings.secrets.interval.as_secs())
    }

    async fn subjects(&self, _ctx: &JobContext) -> Result<Vec<Subject>, String> {
        Ok(vec![subject()])
    }

    async fn run(
        &self,
        ctx: &JobContext,
        _subject: &Subject,
        _last_ok: Option<&BackupRun>,
    ) -> RunFinish {
        pass(ctx).await.unwrap_or_else(|error| {
            let mut finish = RunFinish::new(BackupOutcome::Failed);
            finish.detail = Some(error);
            finish
        })
    }

    async fn list(&self, ctx: &JobContext, _subject: &str) -> Result<Vec<SnapshotSummary>, String> {
        let mut entries = payload(ctx, &ctx.source_instance)?
            .list()
            .await
            .map_err(|error| format!("{error:#}"))?;
        entries.sort_by_key(|entry| std::cmp::Reverse((entry.written_at, entry.epoch)));
        Ok(entries.into_iter().map(summary).collect())
    }

    fn validate_snapshot(&self, ctx: &JobContext, snapshot: &str) -> Result<(), String> {
        payload(ctx, &ctx.source_instance)?
            .validate_snapshot_id(snapshot)
            .map_err(|error| error.to_string())
    }

    async fn verify(
        &self,
        ctx: &JobContext,
        _subject: &str,
        snapshot: &str,
    ) -> Result<String, String> {
        let entry = payload(ctx, &ctx.source_instance)?
            .verify(snapshot)
            .await
            .map_err(|error| format!("{error:#}"))?;
        Ok(format!(
            "Sealed backup {}: {} bytes; size and SHA-256 match the backup index.",
            snapshot_id(&entry),
            entry.size
        ))
    }

    async fn restore(
        &self,
        _ctx: &JobContext,
        _subject: &str,
        _snapshot: &SnapshotId,
        _work: &Path,
        _publish_as: &Path,
        _options: &RestoreOptions,
    ) -> Result<String, String> {
        Err(FILE_RESTORE_ONLY.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::security::secret_store_backup::{record_configuration_for_test, Configuration};
    use cairn_db::storage::secret_store_events;
    use std::sync::Arc;

    #[tokio::test]
    async fn revoke_while_destination_is_busy_refuses_next_mutation() {
        use cairn_common::identity::{
            Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
            PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus,
            VerificationStrength, DEVICE_OWNER_AUTHENTICATION_ISSUER,
        };
        use cairn_config::storage::{BackupDestinations, StorageSettings};
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::{LocalDb, SearchIndex};
        use cairn_db::storage::secret_store_events::EscrowAct;

        let root = tempfile::tempdir().unwrap();
        let folder = tempfile::tempdir().unwrap();
        let destination = cairn_config::storage::destination_from_json(serde_json::json!({
            "id": "folder",
            "label": "Archive folder",
            "target": { "kind": "directory", "path": folder.path().canonicalize().unwrap() },
        }))
        .unwrap();
        let settings = StorageSettings {
            backups: BackupDestinations::Listed(vec![destination.clone()]),
            ..StorageSettings::default()
        };
        cairn_config::storage::set_storage_settings(root.path(), Some(&settings)).unwrap();
        let local = LocalDb::open_migrated_for_test(root.path().join("store.db"))
            .await
            .unwrap();
        let search = SearchIndex::open_or_create(root.path().join("search")).unwrap();
        let db = Arc::new(
            DbState::new(Arc::new(local), Arc::new(search))
                .with_booted_storage(Ok(StorageSettings::default())),
        );
        let orch = cairn_core::internal::orchestrator::Orchestrator::builder(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        let principal = PrincipalRef::Machine {
            device_id: "test-device".into(),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::DeviceOwnerAuthentication,
            VerificationStatus::Verified,
            Some(DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
            None,
            None,
            Some(CredentialRef::new("desktop_operator_credential").unwrap()),
            VerificationStrength::new("local_shared_secret").unwrap(),
            1_000,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedDesktop,
            Address::Desktop {
                device_id: "test-device".into(),
            },
            verification,
            1_000,
            None,
        )
        .unwrap();
        let appearance =
            AppearanceSnapshot::new(principal.clone(), evidence, Vec::new(), None).unwrap();
        let enabled = Configuration {
            destination_id: destination.id.clone(),
            target: cairn_config::storage::target_descriptor(&destination.target),
            previous_event_id: None,
            enabled: true,
        };
        let approval = secret_store_events::record(
            &orch.db.local,
            EscrowAct::BackupConfigured,
            &principal,
            &appearance,
            &serde_json::to_value(&enabled).unwrap(),
            1,
        )
        .await
        .unwrap();
        let disabled = Configuration {
            previous_event_id: Some(approval.id),
            enabled: false,
            ..enabled
        };

        let (_shutdown, cancelled) = tokio::sync::watch::channel(false);
        let ctx = JobContext::with_backend(
            &orch,
            Arc::new(cairn_storage::file::FileBackend::confined(
                folder.path().to_path_buf(),
            )),
            &destination,
            cancelled,
        )
        .await
        .unwrap();
        let permit = orch.backups.destination_permit(&destination.id);
        let _running = permit.try_acquire().unwrap();
        assert!(has_consent(&orch, &destination).await.unwrap());
        tokio::time::timeout(
            Duration::from_secs(2),
            record_configuration_for_test(&orch, &disabled, &principal, &appearance),
        )
        .await
        .expect("revocation must not wait for destination I/O")
        .unwrap();
        assert!(authorize_mutation(&ctx, 0)
            .await
            .unwrap_err()
            .to_string()
            .contains("Approve this backup destination"));
    }
}
