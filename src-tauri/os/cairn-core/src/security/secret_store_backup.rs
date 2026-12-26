use cairn_config::storage::{BackupDestination, DestinationTarget};
use cairn_db::storage::secret_store_events;
use serde::{Deserialize, Serialize};

use crate::orchestrator::Orchestrator;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Policy {
    pub enabled: bool,
    pub interval_seconds: u64,
    pub keep: u32,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Configuration {
    pub destination_id: String,
    pub target: String,
    pub previous_event_id: Option<String>,
    pub enabled: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PreparedConfiguration {
    pub configuration: Configuration,
    pub reason: String,
}

pub fn describe_target(destination: &BackupDestination) -> String {
    match &destination.target {
        DestinationTarget::Directory { path } => path.clone(),
        DestinationTarget::S3(location) => format!(
            "{} / {}{}",
            location.endpoint,
            location.bucket,
            location
                .prefix
                .as_ref()
                .map(|prefix| format!("/{prefix}"))
                .unwrap_or_default()
        ),
    }
}

fn target(destination: &BackupDestination) -> String {
    cairn_config::storage::target_descriptor(&destination.target)
}

fn target_version(destination: &BackupDestination) -> String {
    cairn_storage::backup::sha256_hex(target(destination).as_bytes())
}

pub async fn configuration(
    orch: &Orchestrator,
    destination_id: &str,
) -> Result<Option<(String, Configuration)>, String> {
    let event = secret_store_events::latest_backup_configuration(&orch.db.local, destination_id)
        .await
        .map_err(|error| error.to_string())?;
    event
        .map(|event| {
            let saved: Configuration =
                serde_json::from_value(event.detail).map_err(|error| error.to_string())?;
            Ok((event.id, saved))
        })
        .transpose()
}

fn matches_destination(saved: &Configuration, destination: &BackupDestination) -> bool {
    saved.destination_id == destination.id && saved.target == target(destination)
}

pub async fn prepare_configuration(
    orch: &Orchestrator,
    destination_id: &str,
    target_seen: &str,
    enabled: bool,
) -> Result<PreparedConfiguration, String> {
    let in_force = crate::backup::in_force(orch)?;
    let destination = in_force.resolve(Some(destination_id))?;
    if target_seen != target_version(destination) {
        return Err(
            "The backup destination changed. Refresh Secret store settings before approving it."
                .into(),
        );
    }
    if enabled {
        validate_destination(destination)?;
        require_recovery_code(orch).await?;
    }
    let previous = configuration(orch, destination_id).await?;
    let reason = format!(
        "{} sealed secret store backups for {} ({})",
        if enabled { "turn on" } else { "turn off" },
        destination.label,
        describe_target(destination)
    );
    Ok(PreparedConfiguration {
        configuration: Configuration {
            destination_id: destination.id.clone(),
            target: target(destination),
            previous_event_id: previous.map(|(id, _)| id),
            enabled,
        },
        reason,
    })
}

fn validate_destination(destination: &BackupDestination) -> Result<(), String> {
    if let DestinationTarget::S3(location) = &destination.target {
        cairn_storage::keys::validate_backup_secrets_prefix(location.prefix.as_deref().unwrap_or_default())
            .map_err(|_| "This S3 prefix cannot hold sealed backups. Choose a prefix without segments that start with a dot in Storage settings.".to_string())?;
    }
    Ok(())
}

async fn require_recovery_code(orch: &Orchestrator) -> Result<(), String> {
    let store = super::secret_store::sealed()?;
    let status = tokio::task::spawn_blocking(move || store.escrow_status())
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())?;
    let code_id = status
        .recovery_code
        .as_ref()
        .map(|code| code.code_id.as_str());
    let confirmation =
        super::secret_store_escrow::recovery_code_confirmation(&orch.db.local, code_id).await?;
    check_recovery_confirmation(confirmation)
}

fn check_recovery_confirmation(
    confirmation: super::secret_store_escrow::RecoveryCodeConfirmation,
) -> Result<(), String> {
    use super::secret_store_escrow::RecoveryCodeConfirmation::*;
    match confirmation {
        Missing => Err("Issue a recovery code before enabling sealed secret store backups.".into()),
        Pending => Err(
            "Issue and save a new recovery code before enabling sealed secret store backups."
                .into(),
        ),
        NotRecorded | Confirmed => Ok(()),
    }
}

pub(super) async fn record_configuration(
    orch: &Orchestrator,
    configuration_to_record: &Configuration,
    principal: &cairn_common::identity::PrincipalRef,
    appearance: &cairn_common::identity::AppearanceSnapshot,
    approval: Option<(
        &cairn_db::storage::security_keys::SecurityKeyScope,
        &cairn_db::storage::security_key_ceremonies::KeyProof,
    )>,
) -> Result<(), String> {
    let destination_id = &configuration_to_record.destination_id;
    let in_force = crate::backup::in_force(orch)?;
    let destination = in_force.resolve(Some(destination_id))?;
    if !matches_destination(configuration_to_record, destination) {
        return Err("The backup destination changed. Review the new target and try again.".into());
    }
    let _recovery_act = if configuration_to_record.enabled {
        let guard = super::secret_store_escrow::lock_recovery_act().await;
        validate_destination(destination)?;
        require_recovery_code(orch).await?;
        Some(guard)
    } else {
        None
    };
    let detail =
        serde_json::to_value(configuration_to_record).map_err(|error| error.to_string())?;
    secret_store_events::record_backup_configuration(
        &orch.db.local,
        destination_id,
        configuration_to_record.previous_event_id.as_deref(),
        principal,
        appearance,
        detail,
        approval,
    )
    .await
    .map_err(|error| format!("Sealed backup settings were not changed: {error}"))?;
    super::secret_store::announce_change();
    orch.backups.nudge_secrets();
    Ok(())
}

pub const SUBJECT_ID: &str = "store";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DestinationSummary {
    pub id: String,
    pub label: String,
    pub target: String,
    pub target_version: String,
    pub policy: Policy,
    pub state: &'static str,
    pub last_success_at: Option<i64>,
    pub last_failure_at: Option<i64>,
}

pub async fn summaries(
    orch: &Orchestrator,
    store_state: &str,
    has_recovery_code: bool,
) -> Result<Vec<DestinationSummary>, String> {
    use cairn_db::storage::backups::{self, BackupOutcome, BackupStream};

    let in_force = crate::backup::in_force(orch)?;
    let mut summaries = Vec::new();
    for destination in &in_force.destinations {
        let saved = configuration(orch, &destination.id).await?;
        let (enabled, matches) = match saved {
            Some((_, saved)) => (saved.enabled, matches_destination(&saved, destination)),
            None => (false, false),
        };
        let policy = Policy {
            enabled,
            interval_seconds: destination.schedule.secrets.interval.as_secs(),
            keep: destination.schedule.secrets.keep,
        };
        let state = if !policy.enabled {
            "off"
        } else if !matches {
            "needsApproval"
        } else if store_state != "ready" || !orch.backups.allowed() {
            "paused"
        } else if !has_recovery_code {
            "needsRecoveryCode"
        } else {
            "ready"
        };
        let last = |outcomes| async move {
            if !matches {
                return Ok(None);
            }
            backups::latest_run(
                &orch.db.local,
                &destination.id,
                BackupStream::Secrets,
                SUBJECT_ID,
                outcomes,
            )
            .await
            .map(|run| {
                run.and_then(|run| run.finished_at)
                    .map(|at| at.div_euclid(1000))
            })
            .map_err(|error| error.to_string())
        };
        summaries.push(DestinationSummary {
            id: destination.id.clone(),
            label: destination.label.clone(),
            target: describe_target(destination),
            target_version: target_version(destination),
            policy,
            state,
            last_success_at: last(&[BackupOutcome::Ok, BackupOutcome::Skipped]).await?,
            last_failure_at: last(&[BackupOutcome::Failed]).await?,
        });
    }
    Ok(summaries)
}

pub async fn has_consent(
    orch: &Orchestrator,
    destination: &BackupDestination,
) -> Result<bool, String> {
    let Some((_, saved)) = configuration(orch, &destination.id).await? else {
        return Ok(false);
    };
    if !saved.enabled {
        return Ok(false);
    }
    let in_force = crate::backup::in_force(orch)?;
    let current = in_force.resolve(Some(&destination.id))?;
    if !matches_destination(&saved, current) || !matches_destination(&saved, destination) {
        return Err(
            "The backup destination changed. Approve its new target in Secret store settings."
                .into(),
        );
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn enabling_requires_a_saved_or_legacy_recovery_code() {
        use super::super::secret_store_escrow::RecoveryCodeConfirmation::*;
        assert!(check_recovery_confirmation(Missing)
            .unwrap_err()
            .contains("Issue a recovery code"));
        assert!(check_recovery_confirmation(Pending)
            .unwrap_err()
            .contains("Issue and save a new recovery code"));
        assert!(check_recovery_confirmation(NotRecorded).is_ok());
        assert!(check_recovery_confirmation(Confirmed).is_ok());
    }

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
        let orch = Orchestrator::builder(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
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
            target: target(&destination),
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
        let ctx = crate::backup::JobContext::with_backend(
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
            record_configuration(&orch, &disabled, &principal, &appearance, None),
        )
        .await
        .expect("revocation must not wait for destination I/O")
        .unwrap();
        assert!(crate::backup::authorize_secrets_mutation_for_test(&ctx)
            .await
            .unwrap_err()
            .to_string()
            .contains("Approve this backup destination"));
    }

    #[test]
    fn an_approval_is_for_one_exact_s3_target_and_destination_id() {
        let original = serde_json::json!({
            "id": "offsite",
            "label": "Offsite",
            "target": {
                "kind": "s3",
                "endpoint": "https://s3.example.test",
                "region": "region",
                "bucket": "backup-bucket",
                "prefix": "sealed",
                "pathStyle": true,
                "credentials": { "slot": "storage.s3" },
            },
        });
        let destination = cairn_config::storage::destination_from_json(original.clone()).unwrap();
        let saved = Configuration {
            destination_id: destination.id.clone(),
            target: target(&destination),
            previous_event_id: None,
            enabled: true,
        };
        assert!(matches_destination(&saved, &destination));
        for (field, replacement) in [
            ("endpoint", "https://elsewhere.example.test"),
            ("bucket", "other-bucket"),
            ("prefix", "other-prefix"),
            ("region", "other-region"),
        ] {
            let mut changed = original.clone();
            changed["target"][field] = replacement.into();
            let changed = cairn_config::storage::destination_from_json(changed).unwrap();
            assert!(!matches_destination(&saved, &changed), "{field}");
        }
        assert!(validate_destination(&destination).is_ok());
        let mut hidden_prefix = original;
        hidden_prefix["target"]["prefix"] = "vault/.hidden".into();
        let hidden_prefix = cairn_config::storage::destination_from_json(hidden_prefix).unwrap();
        assert!(validate_destination(&hidden_prefix)
            .unwrap_err()
            .contains("segments that start with a dot"));
        let mut different_id = destination;
        different_id.id = "different".to_string();
        assert!(!matches_destination(&saved, &different_id));
    }
}
