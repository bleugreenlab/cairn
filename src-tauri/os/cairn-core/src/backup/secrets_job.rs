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
use crate::security::secret_store;
use crate::security::secret_store_backup::has_consent;

pub(super) use crate::security::secret_store_backup::SUBJECT_ID;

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
    let config = in_force(&ctx.orch).map_err(anyhow::Error::msg)?;
    let current = config
        .resolve(Some(&ctx.destination.id))
        .map_err(anyhow::Error::msg)?;
    if destination::folder(&ctx.destination).is_some() {
        destination::destination_root(
            &ctx.orch,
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
        destination::room_for(ctx, write_bytes)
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
    let store = secret_store::sealed()?;
    let (snapshot, status) = tokio::task::spawn_blocking(move || store.snapshot_for_backup())
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.reason().to_string())?;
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
