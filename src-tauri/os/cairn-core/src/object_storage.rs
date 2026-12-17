//! The configured object-storage backend, built from workspace settings.
//!
//! Settings name where objects go and which secret slot signs for them; they
//! never hold a key. [`s3_backend`] builds an `S3Backend` whose only signer is
//! a broker session (`security::broker::slot::storage_use::StorageUse`) for
//! one purpose and cause, so every request it sends was signed through the
//! slot's standing grant and journaled under that operation. Named apart from
//! `crate::storage`, which is the local database.
use std::sync::Arc;

use cairn_common::authorization::StorageUsePurpose;
use cairn_config::storage::{StorageBackendSettings, StorageSettings};
use cairn_storage::backend::BlobBackend;
use cairn_storage::s3::{S3Backend, S3Options};

pub use crate::security::broker::slot::storage_use::StorageCause;
use crate::security::broker::slot::storage_use::{ArchiveSigner, StorageUse};
use crate::security::broker::slot::{s3_binding, s3_origin, S3Target, SlotS3Binding};
use crate::storage::LocalDb;

/// Where `settings` send S3 requests, or `None` for local storage.
fn s3_target(settings: &StorageSettings) -> Result<Option<S3Target>, String> {
    let StorageBackendSettings::S3 {
        endpoint,
        region,
        bucket,
        path_style,
        ..
    } = &settings.backend
    else {
        return Ok(None);
    };
    Ok(Some(S3Target {
        endpoint: url::Url::parse(endpoint)
            .map_err(|_| "invalid storage.backend.endpoint".to_string())?,
        bucket: bucket.clone(),
        region: region.clone(),
        path_style: *path_style,
    }))
}

/// The origin the configured backend's requests actually go to, which is the
/// audience its slot must be granted for: the endpoint's for path-style
/// buckets, the bucket's own host for virtual-hosted ones.
pub fn request_origin(settings: &StorageSettings) -> Result<Option<String>, String> {
    s3_target(settings)?
        .map(|target| s3_origin(&target).map(|origin| origin.to_string()))
        .transpose()
}

/// The S3 backend `settings` configure, or `None` for local storage. Nothing
/// is looked up, granted or unsealed until a request is signed.
/// The configured S3 backend's bucket and normalized key prefix (`""` or
/// `"a/b/"`), or `None` for local storage.
pub fn s3_bucket_prefix(settings: &StorageSettings) -> Result<Option<(String, String)>, String> {
    let StorageBackendSettings::S3 { bucket, prefix, .. } = &settings.backend else {
        return Ok(None);
    };
    let prefix = cairn_storage::keys::normalize_prefix(prefix.as_deref().unwrap_or(""))
        .map_err(|_| "invalid storage.backend.prefix".to_string())?;
    Ok(Some((bucket.clone(), prefix)))
}

/// The slot binding `settings` configure, with where it sends, or `None` for
/// local storage.
pub async fn s3_binding_for(
    db: Arc<LocalDb>,
    settings: &StorageSettings,
) -> Result<Option<(Arc<SlotS3Binding>, S3Target)>, String> {
    let (Some(target), StorageBackendSettings::S3 { credentials, .. }) =
        (s3_target(settings)?, &settings.backend)
    else {
        return Ok(None);
    };
    Ok(Some((s3_binding(db, credentials, &target).await?, target)))
}

fn backend_over(
    target: S3Target,
    signer: Arc<dyn cairn_storage::signing::S3RequestSigner>,
) -> Result<S3Backend, String> {
    S3Backend::new(
        target.endpoint,
        target.bucket,
        target.region,
        target.path_style,
        signer,
        S3Options::default(),
    )
    .map_err(|error| error.to_string())
}

/// An S3 backend signing through one operation's session.
pub struct SessionBackend {
    pub backend: S3Backend,
    pub binding: Arc<SlotS3Binding>,
    pub session: Arc<StorageUse>,
}

/// The S3 backend `settings` configure, signing through a session opened for
/// `purpose` on behalf of `cause`, or `None` for local storage. The caller
/// finishes the session when the operation ends.
pub async fn s3_backend(
    db: Arc<LocalDb>,
    settings: &StorageSettings,
    purpose: StorageUsePurpose,
    cause: StorageCause,
) -> Result<Option<SessionBackend>, String> {
    let Some((binding, target)) = s3_binding_for(db, settings).await? else {
        return Ok(None);
    };
    let session = binding.session(purpose, cause);
    Ok(Some(SessionBackend {
        backend: backend_over(target, session.clone())?,
        binding,
        session,
    }))
}

/// The process-lifetime archive backend `settings` configure, signing
/// through an [`ArchiveSigner`] caused by this installation's orchestrator,
/// or `None` for local storage.
pub async fn archive_backend(
    db: Arc<LocalDb>,
    settings: &StorageSettings,
    cause: StorageCause,
) -> Result<Option<(S3Backend, Arc<ArchiveSigner>)>, String> {
    let Some((binding, target)) = s3_binding_for(db, settings).await? else {
        return Ok(None);
    };
    let signer = ArchiveSigner::new(binding, cause);
    Ok(Some((backend_over(target, signer.clone())?, signer)))
}

/// What [`check`] found: where the backend points and whether one listing
/// page came back. Carries no key, header or object name.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackendCheck {
    pub backend: &'static str,
    pub origin: Option<String>,
    pub bucket: Option<String>,
    pub listed: usize,
    pub truncated: bool,
    /// The file archive's drain into the bucket, once it has run.
    pub migration: Option<crate::archival::remote_migration::MigrationStatus>,
}

/// [`check`] against the workspace settings in `config_dir`, read fresh. It
/// deliberately tests the saved backend, not the one this process booted
/// with, so the operator can test a backend change before restarting into it.
pub async fn check_configured(
    db: Arc<LocalDb>,
    config_dir: &std::path::Path,
    cause: StorageCause,
) -> Result<BackendCheck, String> {
    check(
        db,
        &cairn_config::storage::load_storage_settings(config_dir)?,
        cause,
    )
    .await
}

/// List one key under the configured prefix through the configured backend:
/// the smallest request that proves the slot, its grant and the remote all
/// answer, journaled as one `check` act caused by `cause`. `Err` is the
/// broker's refusal, the store's reason, or the remote's error, never a
/// credential.
pub async fn check(
    db: Arc<LocalDb>,
    settings: &StorageSettings,
    cause: StorageCause,
) -> Result<BackendCheck, String> {
    let migration = crate::archival::remote_migration::status(&db).await?;
    let Some(SessionBackend {
        backend, session, ..
    }) = s3_backend(db, settings, StorageUsePurpose::Check, cause).await?
    else {
        return Ok(BackendCheck {
            backend: "local",
            origin: None,
            bucket: None,
            listed: 0,
            truncated: false,
            migration,
        });
    };
    let StorageBackendSettings::S3 { bucket, prefix, .. } = &settings.backend else {
        unreachable!("s3_backend built an S3 backend from S3 settings");
    };
    let prefix = cairn_storage::keys::normalize_prefix(prefix.as_deref().unwrap_or(""))
        .map_err(|_| "invalid storage.backend.prefix".to_string())?;
    let page = backend.list_prefix(&prefix, None, 1).await;
    session.finish().await;
    let page = page.map_err(|error| error.to_string())?;
    Ok(BackendCheck {
        backend: "s3",
        origin: request_origin(settings)?,
        bucket: Some(bucket.clone()),
        listed: page.entries.len(),
        truncated: page.next_token.is_some(),
        migration,
    })
}

/// A secret slot the storage backend may sign through: the label it was
/// supplied with, the name `storage.backend.credentials.slot` refers to it
/// by, and the project it is scoped to. Nothing else about the slot.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EligibleSlot {
    pub label: String,
    pub credential_ref: String,
    pub project: Option<String>,
}

/// The slots a backend could use, or why the secret store cannot say.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EligibleSlots {
    Ready(Vec<EligibleSlot>),
    Unavailable(String),
}

/// Every supplied slot whose standing grant binds the storage backend, and,
/// with `origin`, that origin as its audience: the slots a backend there
/// could sign through. Reads metadata only and never unseals a value.
pub async fn eligible_backend_slots(
    db: &Arc<LocalDb>,
    origin: Option<&str>,
) -> Result<EligibleSlots, String> {
    let store = crate::security::broker::slot::store_unavailable();
    eligible_backend_slots_in(db, origin, store).await
}

/// [`eligible_backend_slots`] given whether the sealed store can answer
/// (`Some(reason)` when it cannot), asked before any row is read so an empty
/// list never stands for a store that could not say.
pub(crate) async fn eligible_backend_slots_in(
    db: &Arc<LocalDb>,
    origin: Option<&str>,
    store_unavailable: Option<String>,
) -> Result<EligibleSlots, String> {
    use cairn_common::authorization::SlotConsumer;
    use cairn_common::secret_slot::{HttpOrigin, SlotScope};
    let origin = origin
        .map(HttpOrigin::parse)
        .transpose()
        .map_err(|_| "the origin is not an origin like https://host:443".to_string())?;
    if let Some(reason) = store_unavailable {
        return Ok(EligibleSlots::Unavailable(reason));
    }
    let rows = cairn_db::storage::secret_slots::list_slots(db, crate::authorization::WORKSPACE_ID)
        .await
        .map_err(|error| format!("the secret slots could not be read: {error}"))?;
    let mut slots = Vec::new();
    for row in rows {
        let admitted = match crate::security::broker::slot::filled(db, &row.scope, &row.name).await
        {
            Ok(Some(admitted)) => admitted,
            Ok(None) => continue,
            Err(reason) => return Ok(EligibleSlots::Unavailable(reason)),
        };
        if admitted.consumer != SlotConsumer::StorageBackend
            || origin
                .as_ref()
                .is_some_and(|origin| admitted.audience.as_ref() != Some(origin))
        {
            continue;
        }
        slots.push(EligibleSlot {
            label: admitted.meta.label,
            credential_ref: row.name,
            project: match row.scope {
                SlotScope::Workspace => None,
                SlotScope::Project { project_id } => Some(project_id),
            },
        });
    }
    Ok(EligibleSlots::Ready(slots))
}

/// The archive drain as the storage settings page shows it: `None` when this
/// process spawned no drain.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DrainView {
    /// Spawned and not yet completed.
    pub active: bool,
    pub objects_migrated: Option<i64>,
    pub remaining_objects: Option<i64>,
    pub remaining_bytes: Option<i64>,
    pub bytes_freed: Option<i64>,
    pub last_halt: Option<String>,
    pub completed_at: Option<i64>,
    pub last_pass_at: Option<i64>,
}

/// The drain this process spawned, from its stored totals; active with no
/// counts before its first pass.
pub async fn archive_drain(db: &crate::db::DbState) -> Result<Option<DrainView>, String> {
    if !db.archive_drain_spawned() {
        return Ok(None);
    }
    let status = crate::archival::remote_migration::status(&db.local).await?;
    Ok(Some(match status {
        None => DrainView {
            active: true,
            objects_migrated: None,
            remaining_objects: None,
            remaining_bytes: None,
            bytes_freed: None,
            last_halt: None,
            completed_at: None,
            last_pass_at: None,
        },
        Some(status) => DrainView {
            active: status.completed_at.is_none(),
            objects_migrated: Some(status.objects_migrated),
            remaining_objects: status.remaining_objects,
            remaining_bytes: status.remaining_bytes,
            bytes_freed: Some(status.bytes_freed),
            last_halt: status.last_halt,
            completed_at: status.completed_at,
            last_pass_at: status.last_pass_at,
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(path_style: bool) -> StorageSettings {
        serde_json::from_value(serde_json::json!({"backend": {
            "kind": "s3", "endpoint": "http://s3.bglab.lan:9000", "region": "bglab",
            "bucket": "cairn", "pathStyle": path_style,
            "credentials": {"slot": "s3.cairn"}
        }}))
        .unwrap()
    }

    /// A store that cannot answer is reported as such even when no slot rows
    /// exist, so an empty list always means an empty answer.
    #[tokio::test]
    async fn an_unavailable_store_is_never_an_empty_list() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(dir.path().join("slots.db"))
                .await
                .unwrap(),
        );
        assert_eq!(
            eligible_backend_slots_in(&db, None, Some("locked".into()))
                .await
                .unwrap(),
            EligibleSlots::Unavailable("locked".into())
        );
        assert_eq!(
            eligible_backend_slots_in(&db, None, None).await.unwrap(),
            EligibleSlots::Ready(Vec::new())
        );
    }

    /// The check reports the origin requests are sent to, which for a
    /// virtual-hosted bucket is the bucket's own host, not the endpoint.
    #[test]
    fn the_reported_origin_is_where_requests_go() {
        assert_eq!(
            request_origin(&settings(true)).unwrap().as_deref(),
            Some("http://s3.bglab.lan:9000")
        );
        assert_eq!(
            request_origin(&settings(false)).unwrap().as_deref(),
            Some("http://cairn.s3.bglab.lan:9000")
        );
        assert_eq!(request_origin(&StorageSettings::default()).unwrap(), None);
    }
}
