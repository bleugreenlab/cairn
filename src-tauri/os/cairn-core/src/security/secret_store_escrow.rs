//! The operator's escrow and restore acts on the secret store, each journaled.
//!
//! Every act here is reached only from the runner's desktop-operator invoke
//! (`sync_commands/secret_store.rs` in `cairn-transport`, behind
//! `require_desktop_operator`), which the desktop calls after Touch ID or an
//! enrolled security key's tap on macOS. Each one is attributed to the
//! principal and appearance that invoke proved, and written to
//! `secret_store_escrow_events` with non-secret detail.
//!
//! # A key tap claims the act first
//!
//! The sealed store is a file, so no transaction spans it and the database. A
//! key-authorized act (`*_with_key`) resolves the store first, so a store not
//! yet open spends no tap, and is then durably claimed, consuming its
//! single-use ceremony, before the file is touched; the claim then records
//! whether the store did it or refused. A retry of the same tap is refused
//! and never repeats the effect; a claim left open means its outcome is
//! unknown, not that nothing happened.
//!
//! # The recovery code on screen
//!
//! A code is returned once and kept nowhere. While it is on the operator's
//! screen this process holds it in the scrubbing registry, in the form shown
//! and without its hyphens, so a code that reached output by accident would be
//! redacted. The hold ends when the desktop reports the dialog closed
//! ([`dismiss_recovery_code`]) or after [`SHOWN_FOR`], whichever is first.
//!
//! # A restore moves values, never authority
//!
//! The restored generations are lifted above every generation a grant on this
//! install binds ([`cairn_db::storage::authority::slot_grant_generations`]),
//! so no grant made before the restore matches a restored value. See
//! `cairn_secret_store::restore`.

use std::sync::Arc;

use cairn_common::identity::{
    AppearanceSnapshot, AppearanceTransport, PrincipalRef, SecretActPurpose, SignedCoverage,
    VerificationLevel, VerificationStatus,
};
use cairn_db::storage::secret_store_events::{self, EscrowAct};
use cairn_secret_store::restore::{
    open_backup, RestoreKind, RestoreOptions, RestoreRefusal, Unlock,
};
use cairn_secret_store::{IssuedBy, SealedFileStore, SecretBackend, StoreState};
use serde::Serialize;
use serde_json::{json, Value};
use zeroize::Zeroizing;

use cairn_db::storage::security_key_ceremonies::{CeremonyContext, CeremonyId, SecretStoreAct};
use cairn_db::storage::security_key_effect_claims::{self as effect_claims, ClaimOutcome};
use cairn_db::storage::security_keys::SecurityKeyScope;

use super::registry::registry;
use super::secret::{SecretCategory, SecretId, SecretMaterial};
use super::secret_store;
use super::security_key_acts::{
    self as key_acts, IssuedChallenge, PresentedProof, SecretAct, Signer,
};
use crate::authorization::WORKSPACE_ID;
use crate::orchestrator::Orchestrator;
use cairn_common::security::shown::{recovery_code_forms, ShownHold, SHOWN_FOR};

const SHOWN_ID: &str = "secret-store/recovery-code";

/// This process's hold on the code on screen. The desktop holds its own.
static SHOWN: ShownHold = ShownHold::new();

/// The desktop closed the dialog showing `issuance`: stop holding it, if it is
/// still the code held. A late dismissal of an earlier code changes nothing.
pub fn dismiss_recovery_code(issuance: u64) -> bool {
    SHOWN.release(issuance)
}

/// A recovery code issued for the operator's screen.
pub struct IssuedRecoveryCode {
    pub code: Zeroizing<String>,
    pub code_id: String,
    pub issued_at: i64,
    /// What its dismissal names. Non-secret.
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

/// Issue a new recovery code, replacing `replacing`: the code id the operator
/// saw as current, `None` for none. Refused, with nothing written or held, if
/// the store's code has changed since; that is what keeps a late request from
/// replacing a newer code that is on screen.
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
    let issued_by = IssuedBy {
        principal: principal.clone(),
        appearance: appearance.clone(),
    };
    let code =
        blocking(move || store.issue_recovery_code(&issued_by, replacing.as_deref())).await?;
    settle_claim(orch, claim, code.is_ok()).await;
    let code = code.map_err(|error| error.to_string())?;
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
    secret_store::announce_change();
    journal(
        orch,
        EscrowAct::RecoveryCodeIssued,
        principal,
        appearance,
        json!({ "codeId": issued.code_id }),
    )
    .await?;
    Ok(issued)
}

/// The operator's restore: a backup's bytes and the code they typed.
pub struct RestoreRequest {
    pub backup: Vec<u8>,
    pub code: Zeroizing<String>,
    /// The name of the file the operator chose, for the journal.
    pub file_name: Option<String>,
    pub allow_older: bool,
    pub replace_existing: bool,
}

/// What a restore did, for the operator. Non-secret.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreReport {
    /// `keyInstalled`, `resealedUnderBackupKey` or `resealedUnderLocalKey`.
    pub kind: &'static str,
    pub slots: usize,
    pub recovery_code_kept: bool,
    pub replaced_file: Option<String>,
    pub backup_epoch: u64,
    pub backup_written_at: Option<i64>,
    pub epoch: u64,
    /// Who the backup says set up its recovery code: carried by whoever held
    /// the data key, not witnessed here.
    pub recorded_in_backup: Value,
}

/// A refused restore, for the operator: the typed reason's code and its
/// message.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreRefused {
    pub reason: &'static str,
    pub message: String,
    /// Set when only the operator's explicit say-so can proceed.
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

/// Restore the store from a backup and its recovery code. A refusal is
/// journaled with its reason and changes nothing.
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
    let file_name = request.file_name.clone();
    // Only a typed refusal says the store was left as it was. A restore task
    // that died mid-way leaves the claim open, outcome unknown, and is not
    // journaled as refused.
    let attempt = attempt_restore(orch, store, request)
        .await
        .map_err(|message| RestoreRefused {
            reason: "outcomeUnknown",
            message: format!("{message}; whether the sealed store changed is unknown"),
            needs: None,
        })?;
    orch.anon_device_manager.invalidate_installation_cache();
    settle_claim(orch, claim, attempt.is_ok()).await;
    match attempt {
        Ok(report) => {
            journal(
                orch,
                EscrowAct::Restored,
                principal,
                appearance,
                json!({
                    "file": file_name,
                    "kind": report.kind,
                    "slots": report.slots,
                    "backupEpoch": report.backup_epoch,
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
            })?;
            secret_store::announce_change();
            Ok(report)
        }
        Err(refusal) => {
            let refused = RestoreRefused::from(refusal);
            if let Err(error) = journal(
                orch,
                EscrowAct::RestoreRefused,
                principal,
                appearance,
                json!({ "file": file_name, "reason": refused.reason }),
            )
            .await
            {
                log::warn!("a refused secret store restore was not journaled: {error}");
            }
            Err(refused)
        }
    }
}

/// The restore's typed outcome, or `Err` when the blocking task failed and
/// whether the store changed is unknown.
async fn attempt_restore(
    orch: &Orchestrator,
    store: Arc<SealedFileStore>,
    request: RestoreRequest,
) -> Result<Result<RestoreReport, RestoreRefusal>, String> {
    // Typed by the operator, so held like the shown code while it is in hand.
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
    let backup = request.backup;
    blocking(move || apply(&store, &backup, &unlock, options)).await
}

fn apply(
    store: &Arc<SealedFileStore>,
    backup: &[u8],
    unlock: &Unlock,
    options: RestoreOptions,
) -> Result<RestoreReport, RestoreRefusal> {
    let verified = open_backup(backup, unlock)?;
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

/// Reset the store after its key was lost: the old file is moved aside and
/// kept, a new key is minted, and the store starts empty.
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
    let orphan = blocking(move || secret_store::reset_after_key_loss(&store)).await?;
    orch.anon_device_manager.invalidate_installation_cache();
    settle_claim(orch, claim, orphan.is_ok()).await;
    let orphan = orphan?;
    let kept = orphan
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    secret_store::announce_change();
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

/// A store act a security-key tap may authorize, with the arguments the
/// native side froze for it.
pub enum KeyedAct<'a> {
    IssueRecoveryCode { replacing_code_id: Option<&'a str> },
    Reset,
    Restore(&'a RestoreRequest),
}

impl KeyedAct<'_> {
    fn stored(&self) -> SecretStoreAct {
        match self {
            Self::IssueRecoveryCode { replacing_code_id } => SecretStoreAct::IssueRecoveryCode {
                replacing_code_id: replacing_code_id.map(str::to_string),
            },
            Self::Reset => SecretStoreAct::Reset,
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
            Self::Restore(request) => SecretAct::Restore {
                backup: &request.backup,
                code: &request.code,
                file_name: request.file_name.as_deref(),
                allow_older: request.allow_older,
                replace_existing: request.replace_existing,
            },
        }
    }
}

/// One key tap for one store act: the operator credential's key scope, the
/// assertion the native side presented, and the desktop operator's
/// credential-proven appearance the key raises.
pub struct KeyApproval<'a> {
    pub scope: &'a SecurityKeyScope,
    pub presented: &'a PresentedProof,
    pub template: &'a AppearanceSnapshot,
}

/// Issue the challenge for `act`. Nothing is touched until it is answered.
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
    )
    .await
}

/// Verify the key's assertion for `act` and durably claim the act, consuming
/// the ceremony, before any file is touched. From here the ceremony is spent:
/// a retry is refused and the effect never runs twice.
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

/// Record how a claimed act's effect ended. A claim that cannot be settled
/// stays `claimed`, which reads as outcome unknown, never as nothing done.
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

/// [`issue_recovery_code`], authorized by a security-key tap.
pub async fn issue_recovery_code_with_key(
    orch: &Orchestrator,
    replacing: Option<String>,
    key: KeyApproval<'_>,
) -> Result<IssuedRecoveryCode, String> {
    issue_recovery_code_with_key_on(orch, secret_store::sealed()?, replacing, key).await
}

/// [`issue_recovery_code_with_key`] on `store`.
pub(crate) async fn issue_recovery_code_with_key_on(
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

/// [`reset`], authorized by a security-key tap.
pub async fn reset_with_key(orch: &Orchestrator, key: KeyApproval<'_>) -> Result<String, String> {
    reset_with_key_on(orch, secret_store::sealed()?, key).await
}

/// [`reset_with_key`] on `store`.
pub(crate) async fn reset_with_key_on(
    orch: &Orchestrator,
    store: Arc<SealedFileStore>,
    key: KeyApproval<'_>,
) -> Result<String, String> {
    let (principal, appearance, claim) = claim_with_key(orch, &key, &KeyedAct::Reset).await?;
    reset_claimed(orch, store, &principal, &appearance, Some(&claim)).await
}

/// [`restore`], authorized by a security-key tap over exactly these backup
/// bytes, code and flags.
pub async fn restore_with_key(
    orch: &Orchestrator,
    request: RestoreRequest,
    key: KeyApproval<'_>,
) -> Result<RestoreReport, RestoreRefused> {
    let store = secret_store::sealed().map_err(unavailable)?;
    restore_with_key_on(orch, store, request, key).await
}

/// [`restore_with_key`] on `store`.
pub(crate) async fn restore_with_key_on(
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

/// What agents may know of the store's escrow: whether each kind is set up
/// and when, nothing more. Read by `cairn://settings`.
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
}

fn state_name(state: &StoreState) -> &'static str {
    match state {
        StoreState::Starting => "starting",
        StoreState::Ready => "ready",
        StoreState::Locked(_) => "locked",
        StoreState::KeyLost => "keyLost",
    }
}

/// The agent-visible summary. OpenBao escrow and scheduled backup are not
/// built yet (cairn/8347's later parts), so both read as not configured.
pub fn summary() -> EscrowSummary {
    let store = secret_store::sealed().ok();
    let state = store
        .as_ref()
        .map_or("starting", |store| state_name(&store.state()));
    let code = store
        .filter(|store| store.state() == StoreState::Ready)
        .and_then(|store| store.escrow_status().ok())
        .and_then(|status| status.recovery_code);
    EscrowSummary {
        state,
        recovery_code: RecoveryCodeSummary {
            issued: code.is_some(),
            issued_at: code.map(|code| code.issued_at),
        },
        openbao: OpenbaoSummary {
            configured: false,
            last_verified_at: None,
        },
        backup: BackupSummary {
            configured: false,
            last_success_at: None,
            last_failure_at: None,
        },
    }
}

/// The desktop's view: the summary plus what only the operator sees: the
/// current code's short id, the store's write counter and date, where its key
/// is held, and the recent acts.
pub async fn detail(orch: &Orchestrator) -> Result<Value, String> {
    let summary = summary();
    let store = secret_store::sealed().ok();
    let status = store
        .as_ref()
        .filter(|store| store.state() == StoreState::Ready)
        .and_then(|store| store.escrow_status().ok());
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
