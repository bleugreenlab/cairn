use std::sync::{Arc, Mutex};

use cairn_common::identity::{
    AppearanceSnapshot, AppearanceTransport, PrincipalRef, SecretActPurpose, SignedCoverage,
    VerificationLevel, VerificationStatus,
};
use cairn_db::storage::secret_store_events::{self, EscrowAct};
use cairn_db::storage::LocalDb;
use cairn_secret_store::restore::{
    open_backup, RestoreKind, RestoreOptions, RestoreRefusal, Unlock,
};
use cairn_secret_store::{EscrowStatus, IssuedBy, SealedFileStore, SecretBackend, StoreState};
use serde::Serialize;
use serde_json::{json, Value};
use zeroize::Zeroizing;

use cairn_db::storage::security_key_ceremonies::{CeremonyContext, CeremonyId, SecretStoreAct};
use cairn_db::storage::security_key_effect_claims::{self as effect_claims, ClaimOutcome};
use cairn_db::storage::security_keys::SecurityKeyScope;

use super::registry::registry;
use super::secret::{SecretCategory, SecretId, SecretMaterial};
use super::secret_store;
use super::secret_store_backup::{self, Configuration};
use super::security_key_acts::{
    self as key_acts, IssuedChallenge, PresentedProof, SecretAct, Signer,
};
use crate::authorization::WORKSPACE_ID;
use crate::orchestrator::Orchestrator;
use cairn_common::security::shown::{recovery_code_forms, ShownHold, SHOWN_FOR};

const SHOWN_ID: &str = "secret-store/recovery-code";

static SHOWN: ShownHold = ShownHold::new();
static RECOVERY_ACT: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static CONFIRMATION: Mutex<Option<(String, RecoveryCodeConfirmation)>> = Mutex::new(None);

pub fn dismiss_recovery_code(issuance: u64) -> bool {
    SHOWN.release(issuance)
}

pub struct IssuedRecoveryCode {
    pub code: Zeroizing<String>,
    pub code_id: String,
    pub issued_at: i64,
    pub issuance: u64,
}

fn verify_custody(
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    purpose: SecretActPurpose,
    claimed: bool,
) -> Result<(), String> {
    crate::operator_requests::validate_operator(principal, appearance)?;
    let evidence = appearance.evidence();
    let verification = &evidence.verification;
    let coverage_matches = match verification.signed().map(|signed| signed.coverage()) {
        None => !claimed,
        Some(SignedCoverage::SecretAct {
            purpose: signed_for,
            ..
        }) => claimed && *signed_for == purpose,
        _ => false,
    };
    if evidence.transport != AppearanceTransport::AuthenticatedDesktop
        || verification.status() != VerificationStatus::Verified
        || !verification
            .method()
            .level()
            .is_some_and(|level| level.satisfies(VerificationLevel::LocalUserVerification))
        || !coverage_matches
    {
        return Err("Secret custody requires local user verification for this act".into());
    }
    Ok(())
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| format!("the secret store task failed: {error}"))
}

async fn journal(
    orch: &Orchestrator,
    act: EscrowAct,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    detail: Value,
) -> Result<(), String> {
    secret_store_events::record(
        &orch.db.local,
        act,
        principal,
        appearance,
        &detail,
        chrono::Utc::now().timestamp(),
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("the act was done but could not be journaled: {error}"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryCodeConfirmation {
    Missing,
    Pending,
    NotRecorded,
    Confirmed,
}

fn ready_status(store: &SealedFileStore) -> Option<EscrowStatus> {
    (store.state() == StoreState::Ready)
        .then(|| store.escrow_status().ok())
        .flatten()
}

fn code_id(status: &EscrowStatus) -> Option<&str> {
    status
        .recovery_code
        .as_ref()
        .map(|code| code.code_id.as_str())
}

pub(super) async fn lock_recovery_act() -> tokio::sync::MutexGuard<'static, ()> {
    RECOVERY_ACT.lock().await
}

pub async fn recovery_code_confirmation(
    db: &LocalDb,
    id: Option<&str>,
) -> Result<RecoveryCodeConfirmation, String> {
    use RecoveryCodeConfirmation::*;
    let Some(id) = id else { return Ok(Missing) };
    let events = secret_store_events::recovery_code_events(db, id)
        .await
        .map_err(|error| error.to_string())?;
    Ok(if events.confirmed.is_some() {
        Confirmed
    } else if events.issued.is_some_and(|event| {
        event
            .detail
            .get("confirmationRequired")
            .and_then(Value::as_bool)
            != Some(true)
    }) {
        NotRecorded
    } else {
        Pending
    })
}

fn cache_confirmation(id: &str, confirmation: RecoveryCodeConfirmation) {
    *CONFIRMATION
        .lock()
        .unwrap_or_else(|error| error.into_inner()) = Some((id.to_owned(), confirmation));
}

pub(super) fn cached_confirmation(status: &EscrowStatus) -> Option<RecoveryCodeConfirmation> {
    let Some(id) = code_id(status) else {
        return Some(RecoveryCodeConfirmation::Missing);
    };
    CONFIRMATION
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .as_ref()
        .filter(|(cached_id, _)| cached_id == id)
        .map(|(_, confirmation)| *confirmation)
}

pub(super) async fn refresh_confirmation(db: &LocalDb, store: &SealedFileStore) {
    let _act = RECOVERY_ACT.lock().await;
    if let Some(status) = ready_status(store) {
        if let Some(id) = code_id(&status) {
            match recovery_code_confirmation(db, Some(id)).await {
                Ok(confirmation) => cache_confirmation(id, confirmation),
                Err(error) => log::warn!("cannot read recovery code confirmation: {error}"),
            }
        }
    }
}

pub async fn confirm_recovery_code(
    orch: &Orchestrator,
    id: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<(), String> {
    confirm_on(
        &orch.db.local,
        &*secret_store::sealed()?,
        id,
        principal,
        appearance,
    )
    .await
}

async fn confirm_on(
    db: &LocalDb,
    store: &SealedFileStore,
    id: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<(), String> {
    crate::operator_requests::validate_operator(principal, appearance)?;
    if appearance.evidence().transport != AppearanceTransport::AuthenticatedDesktop {
        return Err("Recovery code confirmation requires the authenticated desktop".into());
    }
    let _act = RECOVERY_ACT.lock().await;
    record_confirmation(db, store, id, principal, appearance, "dialog").await?;
    secret_store::announce_change();
    Ok(())
}

async fn record_confirmation(
    db: &LocalDb,
    store: &SealedFileStore,
    id: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    source: &'static str,
) -> Result<(), String> {
    if ready_status(store).as_ref().and_then(code_id) != Some(id) {
        return Err("That recovery code is no longer current".into());
    }
    if recovery_code_confirmation(db, Some(id)).await? != RecoveryCodeConfirmation::Confirmed {
        secret_store_events::record(
            db,
            EscrowAct::RecoveryCodeConfirmed,
            principal,
            appearance,
            &json!({ "codeId": id, "source": source }),
            chrono::Utc::now().timestamp(),
        )
        .await
        .map_err(|error| format!("Could not record recovery code confirmation: {error}"))?;
    }
    cache_confirmation(id, RecoveryCodeConfirmation::Confirmed);
    Ok(())
}

pub async fn issue_recovery_code(
    orch: &Orchestrator,
    replacing: Option<String>,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<IssuedRecoveryCode, String> {
    super::local_verification::admit_appearance(orch, appearance, None).await?;
    issue(
        orch,
        secret_store::sealed()?,
        replacing,
        principal,
        appearance,
        None,
    )
    .await
}

async fn issue(
    orch: &Orchestrator,
    store: Arc<SealedFileStore>,
    replacing: Option<String>,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    claim: Option<&CeremonyId>,
) -> Result<IssuedRecoveryCode, String> {
    verify_custody(
        principal,
        appearance,
        SecretActPurpose::Issue,
        claim.is_some(),
    )?;
    let _act = RECOVERY_ACT.lock().await;
    let issued_by = IssuedBy {
        principal: principal.clone(),
        appearance: appearance.clone(),
    };
    let code =
        blocking(move || store.issue_recovery_code(&issued_by, replacing.as_deref())).await?;
    settle_claim(orch, claim, code.is_ok()).await;
    let code = code.map_err(|error| error.to_string())?;
    cache_confirmation(code.code_id(), RecoveryCodeConfirmation::Pending);
    secret_store::announce_change();
    orch.backups.nudge_secrets();
    let shown = Zeroizing::new(code.display().to_string());
    let issuance = SHOWN.hold(
        SHOWN_ID,
        SecretCategory::RecoveryCode,
        "secret store recovery code, on screen",
        recovery_code_forms(&shown),
    )?;
    let issued = IssuedRecoveryCode {
        code: shown,
        code_id: code.code_id().to_string(),
        issued_at: chrono::Utc::now().timestamp(),
        issuance,
    };
    drop(code);
    cairn_common::task::spawn(async move {
        tokio::time::sleep(SHOWN_FOR).await;
        SHOWN.release(issuance);
    });
    journal(
        orch,
        EscrowAct::RecoveryCodeIssued,
        principal,
        appearance,
        json!({ "codeId": issued.code_id, "confirmationRequired": true }),
    )
    .await?;
    Ok(issued)
}

#[derive(Default, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RestoreIndexEvidence {
    sibling: Option<String>,
    canonical: Option<CanonicalIndexEvidence>,
}

impl RestoreIndexEvidence {
    fn check(&self, key_id: &str, epoch: u64, allow_older: bool) -> Result<(), RestoreRefusal> {
        use base64::Engine;
        use cairn_common::secret_store_backup_index::{BackupIndex, IndexError, MAX_INDEX_BYTES};

        let parse = |encoded: &str, instance: Option<&str>| {
            if encoded.len() as u64 > MAX_INDEX_BYTES.div_ceil(3) * 4 {
                return Err(IndexError::TooLarge);
            }
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .map_err(|_| IndexError::Malformed)?;
            let index = BackupIndex::parse(&bytes)?;
            if instance.is_some() {
                index.validate(instance)?;
            }
            Ok(index)
        };
        let sibling = self.sibling.as_deref().map(|encoded| parse(encoded, None));
        let canonical = self
            .canonical
            .as_ref()
            .map(|evidence| parse(&evidence.encoded, Some(&evidence.instance_id)));
        let mut newest = None;
        for index in [sibling, canonical].into_iter().flatten() {
            let index =
                index.map_err(|error| RestoreRefusal::InvalidBackupIndex(error.to_string()))?;
            let newer = index
                .entries
                .into_iter()
                .filter(|entry| entry.key_id == key_id && entry.epoch > epoch)
                .max_by_key(|entry| entry.epoch);
            if let Some(entry) = newer {
                if newest
                    .as_ref()
                    .is_none_or(|(other, _)| entry.epoch > *other)
                {
                    newest = Some((entry.epoch, entry.key));
                }
            }
        }
        if let Some((newer_epoch, newer)) = newest.filter(|_| !allow_older) {
            return Err(RestoreRefusal::Stale {
                this_epoch: epoch,
                newer_epoch,
                newer,
            });
        }
        Ok(())
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CanonicalIndexEvidence {
    instance_id: String,
    encoded: String,
}

#[cfg(test)]
mod restore_index_tests {
    use super::*;
    use base64::Engine;
    use cairn_common::secret_store_backup_index::{
        object_key, BackupIndex, BackupIndexEntry, MAX_INDEX_BYTES,
    };

    const INSTANCE: &str = "235ee729-b70a-404d-ac3d-5c305c77b7ad";
    const OTHER_INSTANCE: &str = "340d6150-0f8e-40db-b186-ddd770a8e692";
    const KEY: &str = "k_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const OTHER_KEY: &str = "k_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    fn entry(key_id: &str, epoch: u64) -> BackupIndexEntry {
        BackupIndexEntry {
            key: object_key(INSTANCE, key_id, epoch, "20261226T010000Z").unwrap(),
            key_id: key_id.into(),
            epoch,
            written_at: 1_798_246_800,
            sha256: "a".repeat(64),
            size: 100,
            recovery_code_id: "R-7KQ2".into(),
        }
    }

    fn encode(entries: Vec<BackupIndexEntry>) -> String {
        base64::engine::general_purpose::STANDARD
            .encode(serde_json::to_vec(&BackupIndex { entries }).unwrap())
    }

    #[test]
    fn restore_index_only_compares_authenticated_key_epochs_across_both_sources() {
        let evidence = RestoreIndexEvidence {
            sibling: Some(encode(vec![entry(KEY, 4), entry(OTHER_KEY, 99)])),
            canonical: Some(CanonicalIndexEvidence {
                instance_id: INSTANCE.into(),
                encoded: encode(vec![entry(KEY, 5)]),
            }),
        };
        assert_eq!(
            evidence.check(KEY, 3, false),
            Err(RestoreRefusal::Stale {
                this_epoch: 3,
                newer_epoch: 5,
                newer: entry(KEY, 5).key,
            })
        );
        assert!(evidence.check(KEY, 5, false).is_ok());
        assert!(evidence.check(KEY, 3, true).is_ok());
        assert!(RestoreIndexEvidence::default().check(KEY, 3, false).is_ok());
    }

    #[test]
    fn restore_index_cannot_be_overridden_when_malformed_oversized_or_in_the_wrong_instance() {
        let mut traversal = entry(KEY, 4);
        traversal.key = "../private.sealed".into();
        let evidence = [
            RestoreIndexEvidence {
                sibling: Some(encode(vec![traversal])),
                canonical: None,
            },
            RestoreIndexEvidence {
                sibling: Some("A".repeat(MAX_INDEX_BYTES.div_ceil(3) as usize * 4 + 4)),
                canonical: None,
            },
            RestoreIndexEvidence {
                sibling: None,
                canonical: Some(CanonicalIndexEvidence {
                    instance_id: OTHER_INSTANCE.into(),
                    encoded: encode(vec![entry(KEY, 4)]),
                }),
            },
        ];
        for evidence in evidence {
            let refused = evidence.check(KEY, 3, true).unwrap_err();
            assert_eq!(refused.reason_code(), "invalid_backup_index");
            assert!(!refused.to_string().contains("../private.sealed"));
        }
    }
}

pub struct RestoreRequest {
    pub backup: Vec<u8>,
    pub code: Zeroizing<String>,
    pub file_name: Option<String>,
    pub index_evidence: RestoreIndexEvidence,
    pub allow_older: bool,
    pub replace_existing: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreReport {
    pub kind: &'static str,
    pub slots: usize,
    pub recovery_code_kept: bool,
    pub replaced_file: Option<String>,
    pub backup_epoch: u64,
    pub backup_written_at: Option<i64>,
    pub epoch: u64,
    pub recorded_in_backup: Value,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreRefused {
    pub reason: &'static str,
    pub message: String,
    pub needs: Option<&'static str>,
}

impl From<RestoreRefusal> for RestoreRefused {
    fn from(refusal: RestoreRefusal) -> Self {
        Self {
            reason: refusal.reason_code(),
            message: refusal.to_string(),
            needs: match refusal {
                RestoreRefusal::Stale { .. } => Some("allowOlder"),
                RestoreRefusal::WouldReplace { .. } => Some("replaceExisting"),
                _ => None,
            },
        }
    }
}

pub async fn restore(
    orch: &Orchestrator,
    request: RestoreRequest,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<RestoreReport, RestoreRefused> {
    super::local_verification::admit_appearance(orch, appearance, None)
        .await
        .map_err(|message| RestoreRefused {
            reason: "unattributed",
            message,
            needs: None,
        })?;
    let store = secret_store::sealed().map_err(unavailable)?;
    restore_claimed(orch, store, request, principal, appearance, None).await
}

fn unavailable(message: String) -> RestoreRefused {
    RestoreRefusal::Unavailable(message).into()
}

async fn restore_claimed(
    orch: &Orchestrator,
    store: Arc<SealedFileStore>,
    request: RestoreRequest,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    claim: Option<&CeremonyId>,
) -> Result<RestoreReport, RestoreRefused> {
    verify_custody(
        principal,
        appearance,
        SecretActPurpose::Restore,
        claim.is_some(),
    )
    .map_err(|message| RestoreRefused {
        reason: "unattributed",
        message,
        needs: None,
    })?;
    let _act = RECOVERY_ACT.lock().await;
    let file_name = request.file_name.clone();
    let allow_older = request.allow_older;
    // WHY: only a typed refusal says the store was left as it was; a restore task that died
    // mid-way leaves the claim open, outcome unknown, and is not journaled as refused.
    let attempt = attempt_restore(orch, store.clone(), request)
        .await
        .map_err(|message| RestoreRefused {
            reason: "outcomeUnknown",
            message: format!("{message}; whether the sealed store changed is unknown"),
            needs: None,
        })?;
    orch.anon_device_manager.invalidate_installation_cache();
    settle_claim(orch, claim, attempt.is_ok()).await;
    match attempt {
        Ok((report, unlocked_id)) => {
            let journaled = journal(
                orch,
                EscrowAct::Restored,
                principal,
                appearance,
                json!({
                    "file": file_name,
                    "kind": report.kind,
                    "slots": report.slots,
                    "backupEpoch": report.backup_epoch,
                    "allowOlder": allow_older,
                    "epoch": report.epoch,
                    "replacedFile": report.replaced_file,
                    "recoveryCodeKept": report.recovery_code_kept,
                    "recordedInBackup": report.recorded_in_backup,
                }),
            )
            .await
            .map_err(|message| RestoreRefused {
                reason: "journal",
                message,
                needs: None,
            });
            let status = ready_status(&store);
            let current_id = status.as_ref().and_then(code_id);
            let confirmed = if report.recovery_code_kept && current_id == Some(unlocked_id.as_str())
            {
                record_confirmation(
                    &orch.db.local,
                    &store,
                    &unlocked_id,
                    principal,
                    appearance,
                    "restore",
                )
                .await
                .map_err(|message| RestoreRefused {
                    reason: "journal",
                    message: format!(
                        "The store was restored, but its code could not be acknowledged: {message}"
                    ),
                    needs: None,
                })
            } else {
                Ok(())
            };
            secret_store::announce_change();
            orch.backups.nudge_secrets();
            journaled?;
            confirmed?;
            Ok(report)
        }
        Err(refusal) => {
            let refused = RestoreRefused::from(refusal);
            if let Err(error) = journal(
                orch,
                EscrowAct::RestoreRefused,
                principal,
                appearance,
                json!({ "file": file_name, "reason": refused.reason, "allowOlder": allow_older }),
            )
            .await
            {
                log::warn!("a refused secret store restore was not journaled: {error}");
            }
            Err(refused)
        }
    }
}

async fn attempt_restore(
    orch: &Orchestrator,
    store: Arc<SealedFileStore>,
    request: RestoreRequest,
) -> Result<Result<(RestoreReport, String), RestoreRefusal>, String> {
    let _typed = registry()
        .register(
            SecretId::new("secret-store/recovery-code-typed"),
            SecretCategory::RecoveryCode,
            "secret store recovery code, typed for a restore",
            SecretMaterial::from_string(request.code.trim().to_string()),
        )
        .ok();
    let unlock = match Unlock::recovery_code(&request.code) {
        Ok(unlock) => unlock,
        Err(refusal) => return Ok(Err(refusal)),
    };
    let grant_generations =
        match cairn_db::storage::authority::slot_grant_generations(&orch.db.local, WORKSPACE_ID)
            .await
        {
            Ok(generations) => generations,
            Err(error) => {
                return Ok(Err(RestoreRefusal::Unavailable(format!(
                    "this install's grants cannot be read: {error}"
                ))))
            }
        };
    let options = RestoreOptions {
        allow_older: request.allow_older,
        replace_existing: request.replace_existing,
        grant_generations,
    };
    let Unlock::RecoveryCode(key) = &unlock;
    let unlocked_id = key.code_id();
    blocking(move || {
        apply(
            &store,
            &request.backup,
            &unlock,
            &request.index_evidence,
            options,
        )
        .map(|report| (report, unlocked_id))
    })
    .await
}

fn apply(
    store: &Arc<SealedFileStore>,
    backup: &[u8],
    unlock: &Unlock,
    evidence: &RestoreIndexEvidence,
    options: RestoreOptions,
) -> Result<RestoreReport, RestoreRefusal> {
    let verified = open_backup(backup, unlock)?;
    evidence.check(verified.key_id(), verified.epoch(), options.allow_older)?;
    let backup_written_at = verified.written_at();
    let outcome = store.restore(verified, options)?;
    Ok(RestoreReport {
        kind: match outcome.kind {
            RestoreKind::KeyInstalled => "keyInstalled",
            RestoreKind::Resealed {
                under_backup_key: true,
            } => "resealedUnderBackupKey",
            RestoreKind::Resealed {
                under_backup_key: false,
            } => "resealedUnderLocalKey",
        },
        slots: outcome.slots,
        recovery_code_kept: outcome.recovery_code_kept,
        replaced_file: outcome
            .replaced
            .as_deref()
            .and_then(|path| path.file_name())
            .map(|name| name.to_string_lossy().into_owned()),
        backup_epoch: outcome.backup_epoch,
        backup_written_at,
        epoch: outcome.epoch,
        recorded_in_backup: serde_json::to_value(&outcome.recorded_in_backup)
            .unwrap_or(Value::Null),
    })
}

pub async fn reset(
    orch: &Orchestrator,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<String, String> {
    super::local_verification::admit_appearance(orch, appearance, None).await?;
    reset_claimed(orch, secret_store::sealed()?, principal, appearance, None).await
}

async fn reset_claimed(
    orch: &Orchestrator,
    store: Arc<SealedFileStore>,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    claim: Option<&CeremonyId>,
) -> Result<String, String> {
    verify_custody(
        principal,
        appearance,
        SecretActPurpose::Reset,
        claim.is_some(),
    )?;
    let _act = RECOVERY_ACT.lock().await;
    let orphan = blocking(move || secret_store::reset_after_key_loss(&store)).await?;
    orch.anon_device_manager.invalidate_installation_cache();
    settle_claim(orch, claim, orphan.is_ok()).await;
    let orphan = orphan?;
    let kept = orphan
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    secret_store::announce_change();
    orch.backups.nudge_secrets();
    journal(
        orch,
        EscrowAct::Reset,
        principal,
        appearance,
        json!({ "keptAs": kept }),
    )
    .await?;
    Ok(kept)
}

pub enum KeyedAct<'a> {
    IssueRecoveryCode { replacing_code_id: Option<&'a str> },
    Reset,
    ConfigureBackup(&'a [u8]),
    Restore(&'a RestoreRequest),
}

impl KeyedAct<'_> {
    fn stored(&self) -> SecretStoreAct {
        match self {
            Self::IssueRecoveryCode { replacing_code_id } => SecretStoreAct::IssueRecoveryCode {
                replacing_code_id: replacing_code_id.map(str::to_string),
            },
            Self::Reset => SecretStoreAct::Reset,
            Self::ConfigureBackup(_) => SecretStoreAct::ConfigureBackup,
            Self::Restore(request) => SecretStoreAct::Restore {
                allow_older: request.allow_older,
                replace_existing: request.replace_existing,
            },
        }
    }

    fn encoded(&self) -> SecretAct<'_> {
        match self {
            Self::IssueRecoveryCode { replacing_code_id } => SecretAct::IssueRecoveryCode {
                replacing_code_id: *replacing_code_id,
            },
            Self::Reset => SecretAct::Reset,
            Self::ConfigureBackup(configuration) => SecretAct::ConfigureBackup(configuration),
            Self::Restore(request) => SecretAct::Restore {
                backup: &request.backup,
                code: &request.code,
                file_name: request.file_name.as_deref(),
                sibling_index: request.index_evidence.sibling.as_deref(),
                canonical_index: request
                    .index_evidence
                    .canonical
                    .as_ref()
                    .map(|evidence| (evidence.instance_id.as_str(), evidence.encoded.as_str())),
                allow_older: request.allow_older,
                replace_existing: request.replace_existing,
            },
        }
    }
}

pub struct KeyApproval<'a> {
    pub scope: &'a SecurityKeyScope,
    pub presented: &'a PresentedProof,
    pub template: &'a AppearanceSnapshot,
}

pub async fn prepare_with_key(
    orch: &Orchestrator,
    scope: &SecurityKeyScope,
    signer: Signer,
    act: KeyedAct<'_>,
) -> Result<IssuedChallenge, String> {
    key_acts::prepare(
        &orch.db.local,
        scope,
        signer,
        CeremonyId::mint(),
        CeremonyContext::SecretStore(act.stored()),
        &act.encoded(),
        None,
    )
    .await
}

// WHY: the sealed store is a file that no database transaction spans, so the act is claimed
// durably, spending the ceremony, before the file is touched; a retry is refused rather than
// repeating the effect.
async fn claim_with_key(
    orch: &Orchestrator,
    key: &KeyApproval<'_>,
    act: &KeyedAct<'_>,
) -> Result<(PrincipalRef, AppearanceSnapshot, CeremonyId), String> {
    let db = &orch.db.local;
    let expected = CeremonyContext::SecretStore(act.stored());
    let verified = key_acts::verify(
        db,
        key.scope,
        key.presented,
        &expected,
        &act.encoded(),
        key.template,
    )
    .await?;
    let id = verified.proof.ceremony_id.clone();
    if let Err(error) = effect_claims::claim(db, key.scope, &verified.proof, &expected).await {
        key_acts::abandon(db, key.scope, &id).await;
        return Err(format!(
            "The security-key approval could not be recorded, so nothing was done: {error}"
        ));
    }
    Ok((verified.principal, verified.appearance, id))
}

async fn settle_claim(orch: &Orchestrator, claim: Option<&CeremonyId>, done: bool) {
    let Some(id) = claim else { return };
    let outcome = if done {
        ClaimOutcome::Done
    } else {
        ClaimOutcome::Refused
    };
    let now = chrono::Utc::now().timestamp_millis();
    if let Err(error) = effect_claims::settle(&orch.db.local, id, outcome, now).await {
        log::warn!("a key-authorized secret store act's outcome was not recorded: {error}");
    }
}

pub async fn issue_recovery_code_with_key(
    orch: &Orchestrator,
    replacing: Option<String>,
    key: KeyApproval<'_>,
) -> Result<IssuedRecoveryCode, String> {
    issue_recovery_code_with_key_on(orch, secret_store::sealed()?, replacing, key).await
}

#[doc(hidden)]
pub async fn issue_recovery_code_with_key_on(
    orch: &Orchestrator,
    store: Arc<SealedFileStore>,
    replacing: Option<String>,
    key: KeyApproval<'_>,
) -> Result<IssuedRecoveryCode, String> {
    let (principal, appearance, claim) = claim_with_key(
        orch,
        &key,
        &KeyedAct::IssueRecoveryCode {
            replacing_code_id: replacing.as_deref(),
        },
    )
    .await?;
    issue(
        orch,
        store,
        replacing,
        &principal,
        &appearance,
        Some(&claim),
    )
    .await
}

pub async fn configure_backup(
    orch: &Orchestrator,
    configuration: &Configuration,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<(), String> {
    super::local_verification::admit_appearance(orch, appearance, None).await?;
    verify_custody(
        principal,
        appearance,
        SecretActPurpose::ConfigureBackup,
        false,
    )?;
    secret_store_backup::record_configuration(orch, configuration, principal, appearance, None)
        .await
}

pub async fn configure_backup_with_key(
    orch: &Orchestrator,
    configuration: &Configuration,
    key: KeyApproval<'_>,
) -> Result<(), String> {
    let encoded = serde_json::to_vec(configuration).map_err(|error| error.to_string())?;
    let act = KeyedAct::ConfigureBackup(&encoded);
    let verified = key_acts::verify(
        &orch.db.local,
        key.scope,
        key.presented,
        &CeremonyContext::SecretStore(act.stored()),
        &act.encoded(),
        key.template,
    )
    .await?;
    verify_custody(
        &verified.principal,
        &verified.appearance,
        SecretActPurpose::ConfigureBackup,
        true,
    )?;
    let result = secret_store_backup::record_configuration(
        orch,
        configuration,
        &verified.principal,
        &verified.appearance,
        Some((key.scope, &verified.proof)),
    )
    .await;
    if result.is_err() {
        key_acts::abandon(&orch.db.local, key.scope, &verified.proof.ceremony_id).await;
    }
    result
}

pub async fn reset_with_key(orch: &Orchestrator, key: KeyApproval<'_>) -> Result<String, String> {
    reset_with_key_on(orch, secret_store::sealed()?, key).await
}

#[doc(hidden)]
pub async fn reset_with_key_on(
    orch: &Orchestrator,
    store: Arc<SealedFileStore>,
    key: KeyApproval<'_>,
) -> Result<String, String> {
    let (principal, appearance, claim) = claim_with_key(orch, &key, &KeyedAct::Reset).await?;
    reset_claimed(orch, store, &principal, &appearance, Some(&claim)).await
}

pub async fn restore_with_key(
    orch: &Orchestrator,
    request: RestoreRequest,
    key: KeyApproval<'_>,
) -> Result<RestoreReport, RestoreRefused> {
    let store = secret_store::sealed().map_err(unavailable)?;
    restore_with_key_on(orch, store, request, key).await
}

#[doc(hidden)]
pub async fn restore_with_key_on(
    orch: &Orchestrator,
    store: Arc<SealedFileStore>,
    request: RestoreRequest,
    key: KeyApproval<'_>,
) -> Result<RestoreReport, RestoreRefused> {
    let (principal, appearance, claim) = claim_with_key(orch, &key, &KeyedAct::Restore(&request))
        .await
        .map_err(|message| RestoreRefused {
            reason: "securityKey",
            message,
            needs: None,
        })?;
    restore_claimed(orch, store, request, &principal, &appearance, Some(&claim)).await
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EscrowSummary {
    pub state: &'static str,
    pub recovery_code: RecoveryCodeSummary,
    pub openbao: OpenbaoSummary,
    pub backup: BackupSummary,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RecoveryCodeSummary {
    pub issued: bool,
    pub issued_at: Option<i64>,
    pub confirmation: RecoveryCodeConfirmation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenbaoSummary {
    pub configured: bool,
    pub last_verified_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupSummary {
    pub configured: bool,
    pub last_success_at: Option<i64>,
    pub last_failure_at: Option<i64>,
    pub destinations: Vec<secret_store_backup::DestinationSummary>,
    pub error: Option<String>,
}

fn state_name(state: &StoreState) -> &'static str {
    match state {
        StoreState::Starting => "starting",
        StoreState::Ready => "ready",
        StoreState::Locked(_) => "locked",
        StoreState::KeyLost => "keyLost",
    }
}

pub async fn summary(orch: &Orchestrator) -> EscrowSummary {
    let store = secret_store::sealed().ok();
    let status = store.as_deref().and_then(ready_status);
    let confirmation = status
        .as_ref()
        .map_or(RecoveryCodeConfirmation::Missing, |status| {
            cached_confirmation(status).unwrap_or(RecoveryCodeConfirmation::Pending)
        });
    summary_from(orch, store.as_deref(), status.as_ref(), confirmation).await
}

async fn summary_from(
    orch: &Orchestrator,
    store: Option<&SealedFileStore>,
    status: Option<&EscrowStatus>,
    confirmation: RecoveryCodeConfirmation,
) -> EscrowSummary {
    let state = store.map_or("starting", |store| state_name(&store.state()));
    let code = status.and_then(|status| status.recovery_code.as_ref());
    let (destinations, error) =
        match secret_store_backup::summaries(orch, state, code.is_some()).await {
            Ok(destinations) => (destinations, None),
            Err(error) => (Vec::new(), Some(error)),
        };
    EscrowSummary {
        state,
        recovery_code: RecoveryCodeSummary {
            issued: code.is_some(),
            issued_at: code.map(|code| code.issued_at),
            confirmation,
        },
        openbao: OpenbaoSummary {
            configured: false,
            last_verified_at: None,
        },
        backup: BackupSummary {
            configured: destinations
                .iter()
                .any(|row| row.policy.enabled && row.state != "needsApproval"),
            last_success_at: destinations
                .iter()
                .filter_map(|row| row.last_success_at)
                .max(),
            last_failure_at: destinations
                .iter()
                .filter_map(|row| row.last_failure_at)
                .max(),
            destinations,
            error,
        },
    }
}

pub async fn detail(orch: &Orchestrator) -> Result<Value, String> {
    let _act = RECOVERY_ACT.lock().await;
    let store = secret_store::sealed().ok();
    let status = store.as_deref().and_then(ready_status);
    let confirmation =
        recovery_code_confirmation(&orch.db.local, status.as_ref().and_then(code_id)).await?;
    let summary = summary_from(orch, store.as_deref(), status.as_ref(), confirmation).await;
    let events = secret_store_events::list(&orch.db.local, 20)
        .await
        .map_err(|error| error.to_string())?;
    Ok(json!({
        "summary": summary,
        "custody": store.as_ref().map(|store| store.custody_description()),
        "codeId": status.as_ref().and_then(|status| status.recovery_code.as_ref().map(|code| code.code_id.clone())),
        "epoch": status.as_ref().map(|status| status.epoch),
        "writtenAt": status.as_ref().and_then(|status| status.written_at),
        "slots": status.as_ref().map(|status| status.slots),
        "events": events.iter().map(|event| json!({
            "act": event.act.as_str(),
            "at": event.at,
            "principal": event.principal,
            "verification": event.appearance.evidence().verification.method(),
            "detail": event.detail,
        })).collect::<Vec<_>>(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::identity::{
        Address, AppearanceEvidence, CredentialRef, VerificationMethod, VerificationRecord,
        VerificationStrength,
    };
    use cairn_secret_store::{custody::MemoryCustody, DEFAULT_DEADLINE};

    fn issuer() -> IssuedBy {
        let device_id = "recovery-test".to_owned();
        let principal = PrincipalRef::Machine {
            device_id: device_id.clone(),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::DesktopCredential,
            VerificationStatus::Verified,
            None,
            None,
            None,
            Some(CredentialRef::new("desktop_operator_credential").unwrap()),
            VerificationStrength::new("desktop_credential").unwrap(),
            1,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedDesktop,
            Address::Desktop { device_id },
            verification,
            1,
            None,
        )
        .unwrap();
        let appearance =
            AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
        IssuedBy {
            principal,
            appearance,
        }
    }

    #[tokio::test]
    async fn current_recovery_acknowledgment_survives_reopen_and_does_not_follow_replacement() {
        use RecoveryCodeConfirmation::*;
        let home = tempfile::tempdir().unwrap();
        let db_path = home.path().join("escrow.db");
        let mut db = LocalDb::open_migrated_for_test(&db_path).await.unwrap();
        let custody = Arc::new(MemoryCustody::new());
        let open = || SealedFileStore::open(home.path(), custody.clone(), DEFAULT_DEADLINE);
        let issued_by = issuer();
        let mut store = open();
        assert_eq!(
            recovery_code_confirmation(&db, code_id(&ready_status(&store).unwrap()))
                .await
                .unwrap(),
            Missing
        );
        let old = store
            .issue_recovery_code(&issued_by, None)
            .unwrap()
            .code_id()
            .to_owned();
        secret_store_events::record(
            &db,
            EscrowAct::RecoveryCodeIssued,
            &issued_by.principal,
            &issued_by.appearance,
            &json!({ "codeId": old }),
            1,
        )
        .await
        .unwrap();
        assert_eq!(
            recovery_code_confirmation(&db, Some(&old)).await.unwrap(),
            NotRecorded
        );

        let current = loop {
            let next = store
                .issue_recovery_code(&issued_by, Some(&old))
                .unwrap()
                .code_id()
                .to_owned();
            if next != old {
                break next;
            }
        };
        drop(store);
        drop(db);
        store = open();
        db = LocalDb::open_migrated_for_test(&db_path).await.unwrap();
        let status = ready_status(&store).unwrap();
        assert_eq!(code_id(&status), Some(current.as_str()));
        assert_eq!(
            recovery_code_confirmation(&db, code_id(&status))
                .await
                .unwrap(),
            Pending
        );
        assert!(confirm_on(
            &db,
            &store,
            &old,
            &issued_by.principal,
            &issued_by.appearance
        )
        .await
        .is_err());
        assert_eq!(
            recovery_code_confirmation(&db, Some(&old)).await.unwrap(),
            NotRecorded
        );
        secret_store_events::record(
            &db,
            EscrowAct::RecoveryCodeIssued,
            &issued_by.principal,
            &issued_by.appearance,
            &json!({ "codeId": current, "confirmationRequired": true }),
            2,
        )
        .await
        .unwrap();
        assert_eq!(
            recovery_code_confirmation(&db, Some(&current))
                .await
                .unwrap(),
            Pending
        );

        for _ in 0..2 {
            confirm_on(
                &db,
                &store,
                &current,
                &issued_by.principal,
                &issued_by.appearance,
            )
            .await
            .unwrap();
        }
        drop(store);
        drop(db);
        let store = open();
        let db = LocalDb::open_migrated_for_test(&db_path).await.unwrap();
        let status = ready_status(&store).unwrap();
        assert_eq!(
            recovery_code_confirmation(&db, code_id(&status))
                .await
                .unwrap(),
            Confirmed
        );
        let events = secret_store_events::list(&db, 20).await.unwrap();
        let confirmations: Vec<_> = events
            .iter()
            .filter(|event| event.act == EscrowAct::RecoveryCodeConfirmed)
            .collect();
        assert_eq!(confirmations.len(), 1);
        assert_eq!(
            confirmations[0].detail,
            json!({ "codeId": current, "source": "dialog" })
        );
    }
}
