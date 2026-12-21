//! The storage settings journal: one `storage_settings_events` row per desktop
//! save of `storage.backend` or `storage.backup`.
//!
//! The settings file and the database cannot share a transaction, so a save
//! records its row first, writes the file, then settles the row's outcome. The
//! journal can name an attempt that did not apply, but never misses a change. A
//! save whose edit raised its floor is attributed to the verified operator act,
//! with its type and method; a credential-level save to the desktop operator's
//! own appearance, with no act type.
use cairn_common::identity::{
    AppearanceSnapshot, PrincipalPosition, PrincipalRef, VerificationLevel,
};
use cairn_common::operator_act::OperatorActType;
use cairn_config::storage::{
    self as config, BackupDestination, DestinationEdit, DestinationEditKind, DestinationTarget,
    StorageSection,
};
use cairn_db::turso::params;

use cairn_core_base::storage::LocalDb;

pub fn backup_change_summary(edit: &config::StorageEdit) -> String {
    let action = if edit.raises {
        "Reduce backup recovery depth"
    } else {
        "Change backup settings"
    };
    format!("{action}: {} -> {}", edit.from, edit.to)
}

pub struct BackupProposal {
    pub current: config::SavedStorage,
    pub next: StorageSection,
    pub edit: config::StorageEdit,
    pub destination: Option<DestinationEdit>,
}

impl BackupProposal {
    pub async fn load(
        orch: &crate::internal::orchestrator::Orchestrator,
        value: serde_json::Value,
        from_digest: &str,
    ) -> Result<Self, String> {
        let current = config::load_saved_storage(&orch.config_dir);
        if current.digest() != from_digest {
            return Err(config::STORAGE_CHANGED.into());
        }
        current.settings.as_ref().map_err(Clone::clone)?;
        if let Some(destination) = value.get("destination") {
            if value.as_object().is_none_or(|object| object.len() != 1) {
                return Err("A destination draft accepts only the destination field".into());
            }
            let (destination, next, _) =
                classify_destination(orch, &current, destination.clone()).await?;
            return Ok(Self {
                current,
                next: StorageSection::Destination(next),
                edit: destination.storage_edit(),
                destination: Some(destination),
            });
        }
        if let Some(id) = value.get("destinationRemove") {
            if value.as_object().is_none_or(|object| object.len() != 1) {
                return Err("A removal draft accepts only the destinationRemove field".into());
            }
            let id = id
                .as_str()
                .ok_or("destinationRemove must be a destination ID")?;
            let (destination, _) = classify_destination_removal(orch, &current, id)?;
            return Ok(Self {
                current,
                next: StorageSection::RemoveDestination(id.into()),
                edit: destination.storage_edit(),
                destination: Some(destination),
            });
        }
        let next = StorageSection::from_json("backup", value)?;
        let edit = next.edit_against(&current)?;
        Ok(Self {
            current,
            next,
            edit,
            destination: None,
        })
    }

    pub fn facts(
        &self,
        proposer: PrincipalRef,
        rationale: Option<String>,
        edited_by_operator: bool,
        revision: i64,
    ) -> Result<cairn_common::requests::SettingsChangeFacts, String> {
        let (value, summary) = match (&self.next, &self.destination) {
            (StorageSection::Backup(backup), None) => (
                config::backup_wire_value(backup),
                backup_change_summary(&self.edit),
            ),
            (StorageSection::Destination(next), Some(destination)) => {
                let mut value = serde_json::to_value(next).map_err(|error| error.to_string())?;
                value["minFreeBytes"] = next.schedule.min_free_bytes.to_string().into();
                let summary = destination_summary(destination)
                    .unwrap_or_else(|| format!("Change backup schedule for {}", next.label));
                (serde_json::json!({"destination": value}), summary)
            }
            (StorageSection::RemoveDestination(id), Some(destination)) => (
                serde_json::json!({"destinationRemove": id}),
                destination_summary(destination).ok_or("Missing destination removal summary")?,
            ),
            _ => return Err("A Backups proposal must contain a schedule or destination".into()),
        };
        Ok(cairn_common::requests::SettingsChangeFacts {
            section: cairn_uri::SettingsSection::Storage,
            value,
            diff: vec![],
            from_digest: self.current.digest().to_owned(),
            summary,
            rationale,
            proposer,
            edited_by_operator,
            floor: self.floor(),
            revision,
        })
    }

    pub async fn from_facts(
        orch: &crate::internal::orchestrator::Orchestrator,
        facts: &cairn_common::requests::SettingsChangeFacts,
    ) -> Result<Self, String> {
        let proposal = Self::load(orch, facts.value.clone(), &facts.from_digest).await?;
        let current_facts = proposal.facts(
            facts.proposer.clone(),
            facts.rationale.clone(),
            facts.edited_by_operator,
            facts.revision,
        )?;
        if &current_facts != facts {
            return Err("The reviewed draft does not match the validated Backups change".into());
        }
        Ok(proposal)
    }

    pub fn act_type(&self) -> Option<OperatorActType> {
        match &self.destination {
            Some(destination) => destination_act_type(destination.kind).map(Into::into),
            None => self
                .edit
                .raises
                .then_some(OperatorActType::StorageBackupReduce),
        }
    }

    pub fn floor(&self) -> VerificationLevel {
        if self.edit.raises {
            VerificationLevel::LocalUserVerification
        } else {
            VerificationLevel::OperatorCredential
        }
    }
}

pub fn classify_destination_removal(
    orch: &crate::internal::orchestrator::Orchestrator,
    current: &config::SavedStorage,
    id: &str,
) -> Result<(DestinationEdit, Option<BackupDestination>), String> {
    let booted = &orch.db.booted_storage().as_ref().map_err(|_| {
        "The storage settings this process started with are invalid; restart Cairn before changing backup destinations"
    })?.backend;
    let edit = config::destination_remove_edit(current, booted, id)?;
    let previous = current
        .settings
        .as_ref()
        .map(|settings| settings.destinations(booted))
        .unwrap_or_default()
        .into_iter()
        .find(|known| known.id == id);
    Ok((edit, previous))
}

// WHY: a folder a save adds or moves to is canonicalized here, before the
// floor is decided, so the `to` the operator signs names the exact path the
// settings keep; an existing folder whose path is unchanged is never touched,
// so a dead drive can always be disabled or removed.
pub async fn classify_destination(
    orch: &crate::internal::orchestrator::Orchestrator,
    current: &config::SavedStorage,
    value: serde_json::Value,
) -> Result<
    (
        DestinationEdit,
        BackupDestination,
        Option<BackupDestination>,
    ),
    String,
> {
    let mut next = config::destination_from_json(value)?;
    let booted = &orch.db.booted_storage().as_ref().map_err(|_| {
        "The storage settings this process started with are invalid; restart Cairn before changing backup destinations"
    })?.backend;
    let known = current
        .settings
        .as_ref()
        .map(|saved| saved.destinations(booted))
        .unwrap_or_default();
    let previous = known.iter().find(|known| known.id == next.id).cloned();
    let mut edit = config::destination_edit(current, booted, &next)?;
    let moves_folder = matches!(
        edit.kind,
        DestinationEditKind::Add | DestinationEditKind::Retarget
    ) && folder(&next).is_some();
    if moves_folder {
        let path = folder(&next).expect("a folder destination").to_string();
        let canonical =
            crate::backup::destination::checked_new_folder(orch, &next.id, &path, &known).await?;
        use crate::backup::destination::{off_the_runtime, read_marker, Marker};
        let root = canonical.clone();
        let id = next.id.clone();
        off_the_runtime(&path, None, move || match read_marker(&root) {
            Marker::Names { destination } if destination != id => Err(format!(
                "{} already holds backups for the destination {destination}; choose another folder",
                root.display()
            )),
            Marker::Unreadable => Err(format!(
                "{} has an unreadable backup destination marker; choose another folder",
                root.display()
            )),
            Marker::Absent | Marker::Names { .. } => Ok(()),
        })
        .await?;
        next.target = DestinationTarget::Directory {
            path: canonical
                .into_os_string()
                .into_string()
                .map_err(|_| "The canonical folder path is not valid UTF-8")?,
        };
        next.normalize()?;
        edit = config::destination_edit(current, booted, &next)?;
    }
    if let DestinationTarget::S3(location) = &next.target {
        let (binding, _) =
            crate::object_storage::location_binding(orch.db.local.clone(), location).await?;
        binding.validate_destination_slot().await?;
    }
    Ok((edit, next, previous))
}

// WHY: a destination act's summary. It opens with the act in plain words and
// the label, quoted and escaped as a descriptor value so it can imitate
// nothing around it; the id and the complete target descriptor follow, and
// they are the authoritative part. `None` for a non-destination save.
pub fn destination_summary(edit: &DestinationEdit) -> Option<String> {
    let label = format!("\"{}\"", config::descriptor_value(&edit.label));
    let id = &edit.id;
    let from_target = edit.from_target.as_deref().unwrap_or(&edit.from);
    let to_target = edit.to_target.as_deref().unwrap_or(&edit.to);
    Some(match edit.kind {
        DestinationEditKind::Add => format!(
            "Add backup destination {label} (id {id}): send backups to {to_target}; {}",
            edit.to_schedule
                .as_ref()
                .map(config::backup_descriptor)
                .unwrap_or_default()
        ),
        DestinationEditKind::Retarget => {
            format!("Move backup destination {label} (id {id}) from {from_target} to {to_target}")
        }
        DestinationEditKind::Reduce => {
            let (was, next) = (edit.from_schedule.as_ref()?, edit.to_schedule.as_ref()?);
            format!(
                "Reduce backup recovery depth for {label} (id {id}, {to_target}): {}; {} -> {}",
                config::schedule_reductions(was, next).join("; "),
                config::backup_descriptor(was),
                config::backup_descriptor(next),
            )
        }
        DestinationEditKind::Remove => format!(
            "Remove backup destination {label} (id {id}, {from_target}); snapshots already there \
             are kept"
        ),
        DestinationEditKind::Plain => return None,
    })
}

pub fn destination_act_type(
    kind: DestinationEditKind,
) -> Option<cairn_common::operator_act::StorageBackupDestinationAct> {
    use cairn_common::operator_act::StorageBackupDestinationAct as Act;
    match kind {
        DestinationEditKind::Add => Some(Act::Add),
        DestinationEditKind::Retarget => Some(Act::Retarget),
        DestinationEditKind::Reduce => Some(Act::Reduce),
        DestinationEditKind::Remove => Some(Act::Remove),
        DestinationEditKind::Plain => None,
    }
}

fn folder(destination: &BackupDestination) -> Option<&str> {
    match &destination.target {
        DestinationTarget::Directory { path } => Some(path),
        DestinationTarget::S3(_) => None,
    }
}

async fn write_settings(
    config_dir: &std::path::Path,
    current: &config::SavedStorage,
    next: StorageSection,
    edit: Option<&DestinationEdit>,
    verified: bool,
    write_marker: impl FnOnce(&std::path::Path, &str) -> Result<(), String> + Send + 'static,
) -> Result<(), String> {
    use crate::backup::destination::{canonical, off_the_runtime, PROBE_TIMEOUT};

    let new_folder = match (edit, &next) {
        (Some(edit), StorageSection::Destination(destination))
            if matches!(
                edit.kind,
                DestinationEditKind::Add | DestinationEditKind::Retarget
            ) =>
        {
            folder(destination).map(|path| (path, destination))
        }
        _ => None,
    };
    if let Some((path, destination)) = new_folder {
        if !verified {
            return Err("a new backup folder is marked only by a verified save".into());
        }
        config::check_storage_update(config_dir, current, &next)?;
        let signed_path = path.to_owned();
        let id = destination.id.clone();
        let deadline = std::time::Instant::now() + PROBE_TIMEOUT;
        off_the_runtime(path, Some(&destination.label), move || {
            let root = canonical(&signed_path)?;
            if root != std::path::Path::new(&signed_path) {
                return Err(format!(
                    "{signed_path} no longer resolves to the verified folder"
                ));
            }
            if std::time::Instant::now() >= deadline {
                return Err(format!(
                    "{signed_path} did not resolve before the marker deadline"
                ));
            }
            write_marker(&root, &id)
        })
        .await?;
    }
    config::update_storage_settings(config_dir, current, next)
}

pub async fn apply(
    orch: &crate::internal::orchestrator::Orchestrator,
    current: &config::SavedStorage,
    next: StorageSection,
    destination: Option<&DestinationEdit>,
    appearance: AppearanceSnapshot,
    act_type: Option<OperatorActType>,
    draft: Option<&cairn_common::requests::SettingsChangeFacts>,
) -> Result<(), String> {
    let verified = act_type.is_some();
    let edit = match destination {
        Some(destination) => destination.storage_edit(),
        None => next.edit_against(current)?,
    };
    let id = record(
        &orch.db.local,
        StorageSettingsEvent {
            section: match &next {
                StorageSection::Backend(_) => Section::Backend,
                StorageSection::Backup(_) => Section::Backup,
                _ => Section::Destination,
            },
            destination_id: destination.map(|edit| edit.id.clone()),
            act_type,
            raised: edit.raises,
            from: edit.from,
            to: edit.to,
            actor: appearance.principal().clone(),
            proposer: draft.map(|facts| facts.proposer.clone()),
            edited_by_operator: draft.is_some_and(|facts| facts.edited_by_operator),
            appearance,
            installation_id: orch.anon_device_manager.device_id(),
        },
    )
    .await?;
    let written = write_settings(
        &orch.config_dir,
        current,
        next,
        destination,
        verified,
        crate::backup::destination::write_marker,
    )
    .await;
    let outcome = if written.is_ok() {
        Outcome::Applied
    } else {
        Outcome::Aborted
    };
    if let Err(error) = settle(&orch.db.local, id, outcome).await {
        log::error!("storage settings: journal row {id} stays unsettled: {error}");
    }
    written?;
    notify_saved(orch).await;
    Ok(())
}

pub async fn notify_saved(orch: &crate::internal::orchestrator::Orchestrator) {
    let storage = config::load_saved_storage(&orch.config_dir);
    if let Err(error) = cairn_db::storage::requests::stale_settings_drafts(
        &orch.db.local,
        crate::authorization::WORKSPACE_ID,
        "cairn://settings/storage",
        storage.digest(),
        chrono::Utc::now().timestamp(),
    )
    .await
    {
        tracing::error!(%error, "Could not close stale Backups drafts");
    }
    crate::operator_requests::delivery::kick();
    if let Err(error) = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "storage_settings_events", "action": "insert"}),
    ) {
        tracing::warn!(%error, "Could not notify clients of the storage settings save");
    }
}

/// Which half of `storage:` a save wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Section {
    Backend,
    Backup,
    Destination,
}

impl Section {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Backend => "backend",
            Self::Backup => "backup",
            Self::Destination => "destination",
        }
    }
}

/// How an attempted save ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Applied,
    Aborted,
}

impl Outcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::Aborted => "aborted",
        }
    }
}

/// One attempted save, before its outcome is known.
#[derive(Debug, Clone)]
pub struct StorageSettingsEvent {
    pub section: Section,
    pub destination_id: Option<String>,
    /// The operator act that verified a raising edit; `None` for one that
    /// needed only the operator credential.
    pub act_type: Option<OperatorActType>,
    pub raised: bool,
    pub from: String,
    pub to: String,
    pub actor: PrincipalRef,
    pub proposer: Option<PrincipalRef>,
    pub edited_by_operator: bool,
    pub appearance: AppearanceSnapshot,
    pub installation_id: String,
}

/// Record `event` and return its id, to [`settle`] once the write ends. The
/// appearance must name the actor, and a raising edit must carry its act and
/// local user verification.
pub async fn record(db: &LocalDb, event: StorageSettingsEvent) -> Result<i64, String> {
    event
        .actor
        .validate_at(PrincipalPosition::DecisionActor)
        .map_err(|error| format!("the operator cannot be attributed: {error}"))?;
    event
        .appearance
        .validate()
        .map_err(|error| format!("the operator's appearance is invalid: {error}"))?;
    if event.appearance.principal() != &event.actor {
        return Err("the operator's appearance names someone else".to_string());
    }
    let method = event.appearance.evidence().verification.method();
    let level = method
        .level()
        .ok_or("the operator's appearance carries no operator verification")?;
    if event.raised != event.act_type.is_some()
        || (event.raised && !level.satisfies(VerificationLevel::LocalUserVerification))
    {
        return Err("a storage edit that raises needs its verified operator act".to_string());
    }
    if (event.section == Section::Destination) != event.destination_id.is_some() {
        return Err("a destination save names its destination, and only it does".to_string());
    }
    let destination_id = event.destination_id;
    let (level, method) = (serde_name(&level)?, serde_name(&method)?);
    let method = event.raised.then_some(method);
    let actor = serde_json::to_string(&event.actor).map_err(|error| error.to_string())?;
    let appearance = serde_json::to_string(&event.appearance).map_err(|error| error.to_string())?;
    let act_type = event.act_type.map(OperatorActType::as_str);
    let section = event.section.as_str();
    let raised = i64::from(event.raised);
    let now = chrono::Utc::now().timestamp_millis();
    let proposer = event
        .proposer
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| error.to_string())?;
    let edited_by_operator = i64::from(event.edited_by_operator);
    let (from, to, installation) = (event.from, event.to, event.installation_id);
    db.write(move |conn| {
        let (from, to, installation, level, method, actor, appearance, destination_id) = (
            from.clone(),
            to.clone(),
            installation.clone(),
            level.clone(),
            method.clone(),
            actor.clone(),
            appearance.clone(),
            destination_id.clone(),
        );
        let proposer = proposer.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "INSERT INTO storage_settings_events (
                        section, act_type, raised, from_descriptor, to_descriptor,
                        verification_level, verification_method, actor_principal_json,
                        appearance_snapshot_json, installation_id, created_at, destination_id,
                        proposer_principal_json, edited_by_operator
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
                     RETURNING id",
                    params![
                        section,
                        act_type,
                        raised,
                        from.as_str(),
                        to.as_str(),
                        level.as_str(),
                        method.as_deref(),
                        actor.as_str(),
                        appearance.as_str(),
                        installation.as_str(),
                        now,
                        destination_id.as_deref(),
                        proposer.as_deref(),
                        edited_by_operator,
                    ],
                )
                .await?;
            cairn_core_base::storage::next_i64(&mut rows, 0)
                .await?
                .ok_or_else(|| {
                    cairn_core_base::storage::DbError::Row("no journal row was returned".into())
                })
        })
    })
    .await
    .map_err(|error| format!("the storage settings change was not recorded: {error}"))
}

/// Settle a recorded attempt's outcome, once.
pub async fn settle(db: &LocalDb, id: i64, outcome: Outcome) -> Result<(), String> {
    let changed = db
        .execute(
            "UPDATE storage_settings_events SET outcome = ?2 WHERE id = ?1 AND outcome IS NULL",
            params![id, outcome.as_str()],
        )
        .await
        .map_err(|error| format!("the storage settings journal was not settled: {error}"))?;
    if changed != 1 {
        return Err("the storage settings journal has no open attempt with that id".into());
    }
    Ok(())
}

/// A unit variant's serde name, as the journal stores it.
fn serde_name<T: serde::Serialize>(value: &T) -> Result<String, String> {
    match serde_json::to_value(value).map_err(|error| error.to_string())? {
        serde_json::Value::String(text) => Ok(text),
        _ => Err("expected a named variant".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceTransport, CredentialRef, VerificationMethod,
        VerificationRecord, VerificationStatus, VerificationStrength,
    };

    #[tokio::test]
    async fn stalled_verified_marker_does_not_lock_settings_and_cannot_commit_stale_storage() {
        use crate::backup::destination::{read_marker, write_marker, Marker, PROBE_TIMEOUT};

        let dir = tempfile::tempdir().unwrap();
        let folder = tempfile::tempdir().unwrap();
        let root = folder.path().canonicalize().unwrap();
        let current = config::load_saved_storage(dir.path());
        let destination = config::destination_from_json(serde_json::json!({
            "id": "test",
            "label": "Test",
            "target": {"kind": "directory", "path": root.to_str().unwrap()}
        }))
        .unwrap();
        let edit = config::destination_edit(
            &current,
            &config::StorageBackendSettings::Local,
            &destination,
        )
        .unwrap();
        assert_eq!(edit.kind, DestinationEditKind::Add);
        let next = StorageSection::Destination(destination);
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (release, stalled) = std::sync::mpsc::channel();
        let config_dir = dir.path().to_owned();
        let save = write_settings(
            dir.path(),
            &current,
            next.clone(),
            Some(&edit),
            true,
            move |root, id| {
                entered.send(()).unwrap();
                stalled
                    .recv_timeout(PROBE_TIMEOUT)
                    .map_err(|error| error.to_string())?;
                write_marker(root, id)
            },
        );
        let competing = async move {
            let result = tokio::time::timeout(PROBE_TIMEOUT, async {
                waiting.await.unwrap();
                tokio::task::spawn_blocking(move || {
                    cairn_config::settings::mutate_workspace_settings(
                        &config_dir,
                        "test: unrelated settings edit",
                        |settings| {
                            settings.insert("markerStallTest".into(), true.into());
                            Ok(())
                        },
                    )
                    .unwrap();
                    config::set_storage_settings(
                        &config_dir,
                        Some(&config::StorageSettings::default()),
                    )
                    .unwrap();
                    std::fs::read(cairn_config::settings::get_settings_path(&config_dir)).unwrap()
                })
                .await
                .unwrap()
            })
            .await;
            if result.is_ok() {
                let _ = release.send(());
            }
            result
        };
        let (saved, competing_bytes) = tokio::join!(save, competing);
        let competing_bytes =
            competing_bytes.expect("settings writes finished while marker was stalled");
        assert_eq!(saved.unwrap_err(), config::STORAGE_CHANGED);
        assert_eq!(
            read_marker(&root),
            Marker::Names {
                destination: "test".into()
            }
        );
        assert_eq!(
            write_settings(dir.path(), &current, next, Some(&edit), true, |_, _| {
                panic!("a known-stale save must not reach the marker worker")
            })
            .await
            .unwrap_err(),
            config::STORAGE_CHANGED
        );
        assert_eq!(
            std::fs::read(cairn_config::settings::get_settings_path(dir.path())).unwrap(),
            competing_bytes
        );
    }

    #[test]
    fn folder_and_s3_retargets_require_local_user_verification() {
        use serde_json::json;

        let directory = |path: &str| json!({"kind": "directory", "path": path});
        let s3 = |endpoint: &str, bucket: &str| {
            json!({
                "kind": "s3", "endpoint": endpoint, "bucket": bucket,
                "region": "us-east-1", "pathStyle": true, "credentials": {"slot": "s3.test"}
            })
        };
        let endpoint = "https://s3.example.com";
        for (before, after) in [
            (directory("/Volumes/old"), directory("/Volumes/new")),
            (s3(endpoint, "old"), s3(endpoint, "new")),
            (s3(endpoint, "old"), s3("https://other.example.com", "old")),
        ] {
            let destination = |target| {
                config::destination_from_json(
                    json!({"id": "test", "label": "Test", "target": target}),
                )
                .unwrap()
            };
            let dir = tempfile::tempdir().unwrap();
            config::set_storage_settings(
                dir.path(),
                Some(&config::StorageSettings {
                    backups: config::BackupDestinations::Listed(vec![destination(before)]),
                    ..Default::default()
                }),
            )
            .unwrap();
            let current = config::load_saved_storage(dir.path());
            let next = destination(after);
            let edit =
                config::destination_edit(&current, &config::StorageBackendSettings::Local, &next)
                    .unwrap();
            assert_eq!(edit.kind, DestinationEditKind::Retarget);
            let proposal = BackupProposal {
                current,
                next: StorageSection::Destination(next),
                edit: edit.storage_edit(),
                destination: Some(edit),
            };
            assert_eq!(proposal.floor(), VerificationLevel::LocalUserVerification);
        }
    }

    async fn db() -> LocalDb {
        let dir = tempfile::tempdir().unwrap();
        LocalDb::open_migrated_for_test(dir.keep().join("storage-settings.db"))
            .await
            .unwrap()
    }

    fn operator() -> (PrincipalRef, AppearanceSnapshot) {
        let principal = PrincipalRef::Machine {
            device_id: "device-1".into(),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::DesktopCredential,
            VerificationStatus::Verified,
            None,
            None,
            None,
            Some(CredentialRef::new("desktop_operator_credential").unwrap()),
            VerificationStrength::new("local_shared_secret").unwrap(),
            1,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedDesktop,
            Address::Desktop {
                device_id: "device-1".into(),
            },
            verification,
            1,
            None,
        )
        .unwrap();
        let snapshot =
            AppearanceSnapshot::new(principal.clone(), evidence, Vec::new(), None).unwrap();
        (principal, snapshot)
    }

    fn event(raised: bool, act_type: Option<OperatorActType>) -> StorageSettingsEvent {
        let (actor, appearance) = operator();
        StorageSettingsEvent {
            section: Section::Backend,
            destination_id: None,
            act_type,
            raised,
            from: "local".into(),
            to: "local".into(),
            actor,
            proposer: None,
            edited_by_operator: false,
            appearance,
            installation_id: "device-1".into(),
        }
    }

    /// A credential-level save is journaled with no act; a raising one cannot
    /// be journaled under the operator credential alone; another principal's
    /// appearance is refused; and a row settles exactly once and is never
    /// rewritten or deleted.
    #[tokio::test]
    async fn the_journal_settles_once_and_refuses_misattribution() {
        let db = db().await;
        let id = record(&db, event(false, None)).await.unwrap();
        assert!(
            record(&db, event(true, Some(OperatorActType::StorageBackendSet)))
                .await
                .is_err()
        );
        assert!(
            record(&db, event(false, Some(OperatorActType::StorageBackendSet)))
                .await
                .is_err()
        );
        let mut other = event(false, None);
        other.actor = PrincipalRef::Machine {
            device_id: "device-2".into(),
        };
        assert!(record(&db, other).await.is_err());

        let invalid = db
            .execute(
                "INSERT INTO storage_settings_events (
                    section, raised, from_descriptor, to_descriptor, verification_level,
                    actor_principal_json, appearance_snapshot_json, installation_id, created_at,
                    proposer_principal_json, edited_by_operator
                 ) SELECT section, raised, from_descriptor, to_descriptor, verification_level,
                    actor_principal_json, appearance_snapshot_json, installation_id, created_at,
                    NULL, 1 FROM storage_settings_events WHERE id = ?1",
                params![id],
            )
            .await
            .unwrap_err();
        assert!(invalid.to_string().contains("CHECK"), "{invalid}");

        settle(&db, id, Outcome::Applied).await.unwrap();
        assert!(settle(&db, id, Outcome::Aborted).await.is_err());
        for sql in [
            "UPDATE storage_settings_events SET outcome = 'aborted' WHERE id = ?1",
            "UPDATE storage_settings_events SET to_descriptor = 'x' WHERE id = ?1",
            "DELETE FROM storage_settings_events WHERE id = ?1",
        ] {
            assert!(db.execute(sql, params![id]).await.is_err(), "{sql}");
        }
        let open = record(&db, event(false, None)).await.unwrap();
        assert!(open > id, "ids follow journal order");
        // An open row may change only its outcome when it settles.
        for sql in [
            "UPDATE storage_settings_events SET act_type = 'storage.backend.set', \
             outcome = 'applied' WHERE id = ?1",
            "UPDATE storage_settings_events SET verification_method = 'device_owner_authentication', \
             outcome = 'applied' WHERE id = ?1",
            "UPDATE storage_settings_events SET actor_principal_json = '{}', \
             outcome = 'applied' WHERE id = ?1",
            "UPDATE storage_settings_events SET proposer_principal_json = '{}', \
             outcome = 'applied' WHERE id = ?1",
            "UPDATE storage_settings_events SET proposer_principal_json = '{}', \
             edited_by_operator = 1, outcome = 'applied' WHERE id = ?1",
        ] {
            assert!(db.execute(sql, params![open]).await.is_err(), "{sql}");
        }
        assert!(db
            .execute(
                "UPDATE storage_settings_events SET from_descriptor = 'x', outcome = 'applied' \
                 WHERE id = ?1",
                params![open],
            )
            .await
            .is_err());
        let row = db
            .query_one(
                "SELECT outcome, act_type, verification_level, verification_method, raised \
                 FROM storage_settings_events WHERE id = ?1",
                params![id],
                |row| {
                    use cairn_core_base::storage::RowExt;
                    Ok((
                        row.opt_text(0)?,
                        row.opt_text(1)?,
                        row.text(2)?,
                        row.opt_text(3)?,
                        row.i64(4)?,
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(
            row,
            (
                Some("applied".into()),
                None,
                "operator_credential".into(),
                None,
                0
            )
        );
    }

    #[tokio::test]
    async fn a_destination_row_names_its_destination_and_settles_once() {
        let db = db().await;
        let mut unnamed = event(false, None);
        unnamed.section = Section::Destination;
        assert!(record(&db, unnamed).await.is_err());
        let mut named_backend = event(false, None);
        named_backend.destination_id = Some("nas".into());
        assert!(record(&db, named_backend).await.is_err());

        let mut destination = event(false, None);
        destination.section = Section::Destination;
        destination.destination_id = Some("nas".into());
        let id = record(&db, destination.clone()).await.unwrap();
        assert!(
            db.execute(
                "UPDATE storage_settings_events SET destination_id = 'other', \
                 outcome = 'applied' WHERE id = ?1",
                params![id],
            )
            .await
            .is_err(),
            "a settle cannot rename the destination"
        );
        settle(&db, id, Outcome::Applied).await.unwrap();
        for sql in [
            "UPDATE storage_settings_events SET destination_id = 'other' WHERE id = ?1",
            "UPDATE storage_settings_events SET destination_id = NULL WHERE id = ?1",
            "DELETE FROM storage_settings_events WHERE id = ?1",
        ] {
            assert!(db.execute(sql, params![id]).await.is_err(), "{sql}");
        }
        let stored = db
            .query_one(
                "SELECT section, destination_id FROM storage_settings_events WHERE id = ?1",
                params![id],
                |row| {
                    use cairn_core_base::storage::RowExt;
                    Ok((row.text(0)?, row.opt_text(1)?))
                },
            )
            .await
            .unwrap();
        assert_eq!(stored, ("destination".into(), Some("nas".into())));
    }
}
