use std::sync::Arc;

use cairn_common::authorization::StorageUsePurpose;
use cairn_config::storage::{S3Location, StorageSettings};
use cairn_storage::backend::BlobBackend;
use cairn_storage::s3::S3Backend;

pub use crate::security::broker::slot::storage_use::StorageCause;
use crate::security::broker::slot::storage_use::{
    CoalescedS3Purpose, CoalescedS3Signer, StorageUse,
};
use crate::security::broker::slot::{s3_binding, SlotS3Binding};
use cairn_core_base::object_storage::{
    location_bucket_prefix, location_target, s3_origin, signed_s3_backend, BackendCheck, S3Target,
};
use cairn_core_base::storage::LocalDb;

pub async fn s3_binding_for(
    db: Arc<LocalDb>,
    settings: &StorageSettings,
) -> Result<Option<(Arc<SlotS3Binding>, S3Target)>, String> {
    match settings.backend.location() {
        Some(location) => location_binding(db, location).await.map(Some),
        None => Ok(None),
    }
}

// WHY: the backend and every S3 backup destination bind their slot here, so
// the broker's origin-matched grant check runs before any client exists and
// there is one signing path.
pub async fn location_binding(
    db: Arc<LocalDb>,
    location: &S3Location,
) -> Result<(Arc<SlotS3Binding>, S3Target), String> {
    let target = location_target(location)?;
    Ok((
        s3_binding(db, &location.credentials, &target).await?,
        target,
    ))
}

pub struct SessionBackend {
    pub backend: S3Backend,
    pub binding: Arc<SlotS3Binding>,
    pub session: Arc<StorageUse>,
}

pub async fn s3_backend(
    db: Arc<LocalDb>,
    settings: &StorageSettings,
    purpose: StorageUsePurpose,
    cause: StorageCause,
) -> Result<Option<SessionBackend>, String> {
    match settings.backend.location() {
        Some(location) => location_backend(db, location, purpose, cause)
            .await
            .map(Some),
        None => Ok(None),
    }
}

pub async fn location_backend(
    db: Arc<LocalDb>,
    location: &S3Location,
    purpose: StorageUsePurpose,
    cause: StorageCause,
) -> Result<SessionBackend, String> {
    let (binding, target) = location_binding(db, location).await?;
    let session = binding.session(purpose, cause);
    Ok(SessionBackend {
        backend: signed_s3_backend(target, session.clone())?,
        binding,
        session,
    })
}

pub async fn archive_backend(
    db: Arc<LocalDb>,
    settings: &StorageSettings,
    cause: StorageCause,
) -> Result<Option<(S3Backend, Arc<CoalescedS3Signer>)>, String> {
    coalesced_backend(db, settings, cause, CoalescedS3Purpose::Archive).await
}

pub(crate) async fn bucket_backend(
    db: Arc<LocalDb>,
    settings: &StorageSettings,
    cause: StorageCause,
) -> Result<Option<(S3Backend, Arc<CoalescedS3Signer>)>, String> {
    coalesced_backend(db, settings, cause, CoalescedS3Purpose::Bucket).await
}

#[doc(hidden)]
pub async fn attachment_backend(
    db: Arc<LocalDb>,
    settings: &StorageSettings,
    cause: StorageCause,
) -> Result<Option<(S3Backend, Arc<CoalescedS3Signer>)>, String> {
    coalesced_backend(db, settings, cause, CoalescedS3Purpose::Attachment).await
}

async fn coalesced_backend(
    db: Arc<LocalDb>,
    settings: &StorageSettings,
    cause: StorageCause,
    purpose: CoalescedS3Purpose,
) -> Result<Option<(S3Backend, Arc<CoalescedS3Signer>)>, String> {
    let Some((binding, target)) = s3_binding_for(db, settings).await? else {
        return Ok(None);
    };
    let signer = CoalescedS3Signer::new(purpose, binding, cause);
    Ok(Some((signed_s3_backend(target, signer.clone())?, signer)))
}

// WHY: tests the saved settings, not the backend this process booted with, so the operator can test
// a backend change before restarting into it.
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

pub async fn check(
    db: Arc<LocalDb>,
    settings: &StorageSettings,
    cause: StorageCause,
) -> Result<BackendCheck, String> {
    let migration = cairn_core_base::archival::remote_migration::status(&db).await?;
    let Some(location) = settings.backend.location() else {
        return Ok(BackendCheck {
            backend: "local",
            origin: None,
            bucket: None,
            listed: 0,
            truncated: false,
            migration,
        });
    };
    let mut check = check_location(db, location, cause).await?;
    check.migration = migration;
    Ok(check)
}

pub async fn check_location(
    db: Arc<LocalDb>,
    location: &S3Location,
    cause: StorageCause,
) -> Result<BackendCheck, String> {
    let SessionBackend {
        backend, session, ..
    } = location_backend(db, location, StorageUsePurpose::Check, cause).await?;
    let (bucket, prefix) = location_bucket_prefix(location)?;
    let page = backend.list_prefix(&prefix, None, 1).await;
    session.finish().await;
    let page = page.map_err(|error| error.to_string())?;
    Ok(BackendCheck {
        backend: "s3",
        origin: Some(s3_origin(&location_target(location)?)?.to_string()),
        bucket: Some(bucket),
        listed: page.entries.len(),
        truncated: page.next_token.is_some(),
        migration: None,
    })
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EligibleSlot {
    pub label: String,
    pub credential_ref: String,
    pub project: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EligibleSlots {
    Ready(Vec<EligibleSlot>),
    Unavailable(String),
}

pub async fn eligible_backend_slots(
    db: &Arc<LocalDb>,
    origin: Option<&str>,
) -> Result<EligibleSlots, String> {
    let store = crate::security::broker::slot::store_unavailable();
    eligible_backend_slots_in(db, origin, store).await
}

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

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DrainView {
    pub active: bool,
    pub objects_migrated: Option<i64>,
    pub remaining_objects: Option<i64>,
    pub remaining_bytes: Option<i64>,
    pub bytes_freed: Option<i64>,
    pub last_halt: Option<String>,
    pub completed_at: Option<i64>,
    pub last_pass_at: Option<i64>,
}

pub async fn archive_drain(db: &cairn_core_base::db::DbState) -> Result<Option<DrainView>, String> {
    if !db.archive_drain_spawned() {
        return Ok(None);
    }
    let status = cairn_core_base::archival::remote_migration::status(&db.local).await?;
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
    use cairn_core_base::object_storage::request_origin;

    #[test]
    fn the_settings_and_the_signer_derive_one_origin() {
        for path_style in [true, false] {
            let settings = settings(path_style);
            assert_eq!(
                settings.backend.location().unwrap().request_origin().ok(),
                request_origin(&settings).unwrap()
            );
        }
    }

    fn settings(path_style: bool) -> StorageSettings {
        serde_json::from_value(serde_json::json!({"backend": {
            "kind": "s3", "endpoint": "http://s3.bglab.lan:9000", "region": "bglab",
            "bucket": "cairn", "pathStyle": path_style,
            "credentials": {"slot": "s3.cairn"}
        }}))
        .unwrap()
    }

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

    // WHY: a virtual-hosted bucket is addressed at the bucket's own host, not the endpoint.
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
