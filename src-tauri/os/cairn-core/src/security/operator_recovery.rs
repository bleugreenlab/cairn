use std::sync::Arc;

use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, KeyBacking, PrincipalRef,
    VerificationMethod, VerificationRecord,
};
use cairn_common::remote_gui::ExecutorIndicators;
use cairn_db::storage::security_keys::SecurityKeyScope;
use cairn_db::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::security_key_acts::{
    RemoteClientEnrollmentIntent, DESKTOP_OPERATOR_CREDENTIAL_REF,
    REMOTE_CLIENT_GRANT_LIFETIME_SECONDS,
};
use crate::notifications::{Hold, HoldSource};
use crate::orchestrator::Orchestrator;

const REVOKED_BY_RECOVERY: &str = "operator_recovery";
const NO_PERMIT: &str =
    "Recovery did not permit this device to add an approval key, or the permit was used or has expired; run cairn-orch operator-recover again";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecoveringMac {
    pub machine_id: String,
    #[serde(default)]
    pub hostname: Option<String>,
    #[serde(default)]
    pub addresses: Vec<String>,
    #[serde(default)]
    pub host_key_fingerprints: Vec<String>,
    pub key_fingerprint: String,
    #[serde(default)]
    pub approval_key_fingerprint: Option<String>,
    #[serde(default)]
    pub held_approval_keys: Vec<String>,
    #[serde(default)]
    pub executor: ExecutorIndicators,
}

impl RecoveringMac {
    pub fn display_name(&self) -> String {
        self.hostname
            .as_deref()
            .map(|name| name.chars().take(40).collect::<String>())
            .filter(|name| cairn_common::identity::display::validate_device_name(name).is_ok())
            .unwrap_or_else(|| "Recovered Mac".into())
    }

    fn intent(&self, now: i64) -> RemoteClientEnrollmentIntent {
        RemoteClientEnrollmentIntent {
            display_name: self.display_name(),
            key_fingerprint: Some(self.key_fingerprint.clone()),
            grant_expires_at: now + REMOTE_CLIENT_GRANT_LIFETIME_SECONDS,
            key_backing: KeyBacking::OsBacked,
            host_key_fingerprints: self.host_key_fingerprints.clone(),
            host_identifiers: std::iter::once(self.machine_id.clone())
                .chain(self.hostname.clone())
                .chain(self.addresses.iter().cloned())
                .collect(),
            cutover: false,
            ran_executor: self.executor.leftover().is_some(),
            minted_on: None,
        }
    }

    fn check(&self, replace: bool) -> Result<(), String> {
        let digest = |value: &str| cairn_common::remote_gui::is_digest(value);
        if !cairn_common::machine::is_machine_id(&self.machine_id) {
            return Err("The request names no usable machine id; nothing was changed".into());
        }
        if !digest(&self.key_fingerprint) {
            return Err("The request names no usable device key".into());
        }
        if replace && !self.approval_key_fingerprint.as_deref().is_some_and(digest) {
            return Err(
                "The request names no new approval key, so replacing the old one would leave none. Copy the request again from a Mac that can make one (macOS 26 or later); nothing was changed"
                    .into(),
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostCheckReport {
    pub verdict: HostCheckVerdict,
    pub summary: String,
    pub acknowledged: bool,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum HostCheckVerdict {
    Passed,
    Failed,
    Unmeasured,
    Missing,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StandingKey {
    pub id: String,
    pub label: String,
    pub held_by_this_mac: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StandingDevice {
    pub id: String,
    pub name: String,
    pub expires_at: i64,
    pub expired: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Standing {
    pub installation_id: String,
    pub mac_keys: Vec<StandingKey>,
    pub devices: Vec<StandingDevice>,
    pub security_keys: Vec<String>,
    pub digest: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Granted {
    pub grant: String,
    pub expires_at: i64,
}

// WHY: `AnonDeviceManager::device_id` answers with an invented id when the stored one cannot be read.
// A recovery bound to that id would never be found again.
async fn installation(orch: &Orchestrator) -> Result<SecurityKeyScope, String> {
    let stored = orch
        .db
        .local
        .query_text(
            "SELECT device_id FROM anon_device ORDER BY created_at, device_id LIMIT 1",
            (),
        )
        .await
        .map_err(|error| format!("This installation's id could not be read: {error}"))?
        .ok_or("This installation's id is missing from its database, so nothing can be recovered into it")?;
    if orch.anon_device_manager.device_id() != stored {
        return Err(
            "cairn-orch started without reading this installation's id; restart it and try again"
                .into(),
        );
    }
    SecurityKeyScope::new(stored, DESKTOP_OPERATOR_CREDENTIAL_REF)
        .map_err(|error| error.to_string())
}

// WHY: rows are read as text and never parsed as keys, so an unreadable approval key is still named
// and can still be revoked.
async fn standing_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    held: &[String],
    now: i64,
) -> DbResult<Standing> {
    let (installation, credential) = (
        scope.installation_id().to_string(),
        scope.credential_scope().to_string(),
    );
    let mut rows = conn
        .query(
            "SELECT id, kind, label FROM security_keys
             WHERE state='active' AND installation_id=?1 AND credential_scope=?2 ORDER BY id",
            params![installation.clone(), credential],
        )
        .await?;
    let (mut mac_keys, mut security_keys) = (Vec::new(), Vec::new());
    let mut ids = Vec::new();
    while let Some(row) = rows.next().await? {
        let (id, label) = (row.text(0)?, row.text(2)?);
        ids.push(id.clone());
        if row.text(1)? == "mac_enclave" {
            let held_by_this_mac = held
                .iter()
                .any(|held| id.strip_prefix("mac-key:") == Some(held.as_str()));
            mac_keys.push(StandingKey {
                id,
                label,
                held_by_this_mac,
            });
        } else {
            security_keys.push(label);
        }
    }
    drop(rows);
    let mut rows = conn
        .query(
            "SELECT enrolled_endpoint_id, remote_display_name, expires_at FROM executor_enrollments
             WHERE device_kind='remote_client' AND runner_device_id=?1 AND revoked_at IS NULL
             ORDER BY enrolled_endpoint_id",
            params![installation.clone()],
        )
        .await?;
    let mut devices = Vec::new();
    while let Some(row) = rows.next().await? {
        let expires_at = row.i64(2)?;
        devices.push(StandingDevice {
            id: row.text(0)?,
            name: row.opt_text(1)?.unwrap_or_default(),
            expires_at,
            expired: expires_at <= now,
        });
    }
    drop(rows);
    ids.extend(devices.iter().map(|device| device.id.clone()));
    Ok(Standing {
        digest: format!("{:x}", Sha256::digest(ids.join("\n").as_bytes())),
        installation_id: installation,
        mac_keys,
        devices,
        security_keys,
    })
}

pub async fn preview(
    orch: &Orchestrator,
    mac: &RecoveringMac,
    replace: bool,
) -> Result<Standing, String> {
    mac.check(replace)?;
    admissible(orch, mac).await?;
    let (scope, held) = (installation(orch).await?, mac.held_approval_keys.clone());
    orch.db
        .local
        .read(move |conn| {
            let (scope, held) = (scope.clone(), held.clone());
            Box::pin(async move { standing_conn(conn, &scope, &held, now()).await })
        })
        .await
        .map_err(|error| error.to_string())
}

// WHY: this is the Mac's own claim, and redemption decides. It is checked here too, so that nothing is
// revoked for a Mac that could not come in.
async fn admissible(orch: &Orchestrator, mac: &RecoveringMac) -> Result<(), String> {
    if let Some(found) = mac.executor.describe() {
        return Err(format!(
            "{} cannot be enrolled because {found}; nothing was changed",
            mac.display_name()
        ));
    }
    let executors = cairn_fleet::executor_hosts::executor_hosts(orch).await?;
    mac.intent(now()).refuse_executor_host(&executors)
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn host_root(scope: &SecurityKeyScope) -> Result<AppearanceSnapshot, String> {
    let at = chrono::Utc::now().timestamp_millis();
    let principal = PrincipalRef::Machine {
        device_id: scope.installation_id().to_string(),
    };
    let verification = VerificationRecord::host_root(at).map_err(|error| error.to_string())?;
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::HostRoot,
        Address::None,
        verification,
        at,
        None,
    )
    .map_err(|error| error.to_string())?;
    AppearanceSnapshot::new(principal, evidence, Vec::new(), None)
        .map_err(|error| error.to_string())
}

pub async fn grant(
    orch: &Orchestrator,
    mac: &RecoveringMac,
    replace: bool,
    confirmed: &str,
    host_check: &HostCheckReport,
) -> Result<Granted, String> {
    use base64::Engine;
    mac.check(replace)?;
    if host_check.verdict != HostCheckVerdict::Passed && !host_check.acknowledged {
        return Err(
            "The host check did not pass and was not acknowledged; nothing was changed".into(),
        );
    }
    admissible(orch, mac).await?;
    let scope = installation(orch).await?;
    let appearance = host_root(&scope)?;
    let intent = mac.intent(now());
    let (host_keys, host_identifiers) = intent.host_facts()?.to_stored();
    let mut bytes = [0u8; 32];
    rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut bytes);
    let token = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let granted = Granted {
        expires_at: intent.grant_expires_at,
        grant: token.clone(),
    };
    let permit = replace
        .then(|| mac.approval_key_fingerprint.clone())
        .flatten();
    let (mac, confirmed, host_check) = (mac.clone(), confirmed.to_owned(), host_check.clone());
    let _access = orch.db.local.end_remote_client_access().await;
    orch.db
        .local
        .exclusive(move |conn| {
            let (scope, appearance, intent) = (scope.clone(), appearance.clone(), intent.clone());
            let (host_keys, host_identifiers) = (host_keys.clone(), host_identifiers.clone());
            let (permit, mac) = (permit.clone(), mac.clone());
            let (confirmed, host_check) = (confirmed.clone(), host_check.clone());
            let token = format!("{:x}", Sha256::digest(token.as_bytes()));
            Box::pin(async move {
                let now = now();
                let standing = standing_conn(conn, &scope, &mac.held_approval_keys, now).await?;
                if standing.digest != confirmed {
                    return Err(DbError::internal(
                        "The enrolled keys or devices changed while you were reading; nothing was changed. Run the command again",
                    ));
                }
                if replace {
                    revoke_everything_conn(conn, &scope, &standing, &appearance, now).await?;
                }
                conn.execute(
                    "INSERT INTO executor_enrollment_grants
                     (token_hash, device_kind, runner_device_id, expires_at, created_at,
                      enrolling_principal, remote_display_name, remote_key_fingerprint,
                      remote_enrollment_approval, remote_permitted_key_backing,
                      remote_host_key_fingerprints, remote_host_identifiers,
                      remote_approval_key_fingerprint, remote_machine_id)
                     VALUES (?1,'remote_client',?2,?3,?4,?5,?6,?7,?8,'os_backed',?9,?10,?11,?12)",
                    params![
                        token,
                        scope.installation_id().to_string(),
                        intent.grant_expires_at,
                        now,
                        encode(appearance.principal())?,
                        intent.display_name.clone(),
                        mac.key_fingerprint.clone(),
                        encode(&appearance)?,
                        host_keys,
                        host_identifiers,
                        permit.clone(),
                        mac.machine_id.clone()
                    ],
                )
                .await?;
                journal_conn(
                    conn,
                    "granted",
                    &appearance,
                    &json!({
                        "device": intent.display_name,
                        "machineId": mac.machine_id,
                        "keyFingerprint": mac.key_fingerprint,
                        "approvalKeyFingerprint": permit,
                        "replacedApprovalKey": replace,
                        "revoked": replace.then_some(json!({
                            "macKeys": standing.mac_keys,
                            "devices": standing.devices,
                        })),
                        "hostCheck": host_check,
                    }),
                    now,
                )
                .await
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    orch.db.local.remote_client_changed();
    super::mac_key_notices::refresh(orch).await;
    refresh_notices(orch).await;
    log::warn!("root on this machine ran operator-recover (replace approval key: {replace})");
    Ok(granted)
}

async fn revoke_everything_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    standing: &Standing,
    appearance: &AppearanceSnapshot,
    now: i64,
) -> DbResult<()> {
    let (principal, recorded) = (encode(appearance.principal())?, encode(appearance)?);
    for key in &standing.mac_keys {
        let pending = conn
            .execute(
                "UPDATE mac_key_forced_removals SET state='cancelled', settled_at_ms=?1
                 WHERE key_id=?2 AND state='pending'",
                params![now * 1000, key.id.clone()],
            )
            .await?;
        conn.execute(
            "UPDATE security_keys SET state='revoked', revoked_at_ms=?1
             WHERE id=?2 AND kind='mac_enclave' AND state='active'
               AND installation_id=?3 AND credential_scope=?4",
            params![
                now * 1000,
                key.id.clone(),
                scope.installation_id().to_string(),
                scope.credential_scope().to_string()
            ],
        )
        .await?;
        let acts = (pending > 0)
            .then_some("forced_removal_cancelled")
            .into_iter()
            .chain(["revoked"]);
        for act in acts {
            conn.execute(
                "INSERT INTO security_key_events (id,key_id,act,principal_json,appearance_json,at_ms)
                 VALUES (?1,?2,?3,?4,?5,?6)",
                params![
                    uuid::Uuid::new_v4().to_string(),
                    key.id.clone(),
                    act,
                    principal.clone(),
                    recorded.clone(),
                    now * 1000
                ],
            )
            .await?;
        }
    }
    conn.execute(
        "UPDATE executor_enrollments
         SET revoked_at=?1, updated_at=?1, remote_revocation_reason=?2
         WHERE device_kind='remote_client' AND runner_device_id=?3 AND revoked_at IS NULL",
        params![
            now,
            REVOKED_BY_RECOVERY,
            scope.installation_id().to_string()
        ],
    )
    .await?;
    conn.execute(
        "DELETE FROM executor_enrollment_grants
         WHERE device_kind='remote_client' AND runner_device_id=?1 AND consumed_at IS NULL",
        params![scope.installation_id().to_string()],
    )
    .await?;
    Ok(())
}

fn encode<T: Serialize>(value: &T) -> DbResult<String> {
    serde_json::to_string(value).map_err(|error| DbError::internal(error.to_string()))
}

async fn journal_conn(
    conn: &TrackedConnection,
    act: &str,
    appearance: &AppearanceSnapshot,
    detail: &Value,
    now: i64,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO operator_recovery_events (id,act,principal_json,appearance_json,detail_json,at)
         VALUES (?1,?2,?3,?4,?5,?6)",
        params![
            uuid::Uuid::new_v4().to_string(),
            act,
            encode(appearance.principal())?,
            encode(appearance)?,
            detail.to_string(),
            now
        ],
    )
    .await?;
    Ok(())
}

const LIVE_PERMIT: &str = "device_kind='remote_client' AND runner_device_id=?1
    AND enrolled_endpoint_id=?2 AND revoked_at IS NULL AND expires_at>?3
    AND remote_approval_key_fingerprint IS NOT NULL
    AND remote_approval_permit_used_at IS NULL AND remote_approval_permit_expires_at>?3";

pub(super) async fn permit(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    enrollment_id: &str,
    now_ms: i64,
) -> Result<AppearanceSnapshot, String> {
    let recorded = db
        .query_text(
            format!(
                "SELECT remote_enrollment_approval FROM executor_enrollments WHERE {LIVE_PERMIT}"
            ),
            (
                scope.installation_id().to_string(),
                enrollment_id.to_string(),
                now_ms / 1000,
            ),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or(NO_PERMIT)?;
    let appearance: AppearanceSnapshot =
        serde_json::from_str(&recorded).map_err(|error| error.to_string())?;
    if appearance.evidence().verification.method() != VerificationMethod::HostRoot {
        return Err(NO_PERMIT.into());
    }
    Ok(appearance)
}

pub(super) async fn spend_permit_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    enrollment_id: &str,
    fingerprint: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    now_ms: i64,
) -> DbResult<()> {
    if appearance.principal() != principal {
        return Err(DbError::internal(NO_PERMIT));
    }
    let now = now_ms / 1000;
    let spent = conn
        .execute(
            &format!(
                "UPDATE executor_enrollments SET remote_approval_permit_used_at=?3
                 WHERE {LIVE_PERMIT} AND remote_approval_key_fingerprint=?4"
            ),
            params![
                scope.installation_id().to_string(),
                enrollment_id.to_string(),
                now,
                fingerprint.to_string()
            ],
        )
        .await?;
    if spent != 1 {
        return Err(DbError::internal(NO_PERMIT));
    }
    journal_conn(
        conn,
        "approval_key_enrolled",
        appearance,
        &json!({ "enrollmentId": enrollment_id, "approvalKeyFingerprint": fingerprint }),
        now,
    )
    .await
}

pub async fn prepare_approval_key(
    orch: &Orchestrator,
    enrollment_id: &str,
    label: &str,
) -> Result<cairn_common::mac_key::Challenge, String> {
    let scope = installation(orch).await?;
    super::mac_key_enrollment::prepare_permitted(&orch.db.local, &scope, label, enrollment_id).await
}

struct Notices(Vec<Hold>);

impl HoldSource for Notices {
    fn name(&self) -> &'static str {
        REVOKED_BY_RECOVERY
    }

    fn holds(&self, _project_id: &str) -> Vec<Hold> {
        self.0.clone()
    }
}

fn notice(id: String, act: &str, detail: &Value, at: i64) -> Hold {
    let device = detail["device"].as_str().unwrap_or("a device");
    // WHY: the list shows the first 160 characters, so the warning comes before the details.
    let granted = act == "granted";
    let mut reason = if granted {
        format!("Root let \"{device}\" into Cairn with operator-recover.")
    } else {
        "The Mac that root let back in added its approval key.".to_string()
    };
    reason.push_str(" If that wasn't you, someone else has root there.");
    if detail["replacedApprovalKey"] == true {
        reason.push_str(" It revoked the old Mac key and every enrolled device.");
    }
    if granted && detail["hostCheck"]["verdict"] != "passed" {
        reason.push_str(" The machine's safety check did not pass, and that was accepted.");
    }
    Hold {
        id: format!("recovery:{id}"),
        project_id: None,
        reason,
        expected_release: None,
        override_label: None,
        source_uri: None,
        opened_at: at,
        released_at: None,
    }
}

// WHY: this is the one alarm for a misused recovery, so an event is announced until the operator
// dismisses it, however long ago it was.
pub async fn refresh_notices(orch: &Orchestrator) {
    let events = orch
        .db
        .local
        .query_all(
            "SELECT id, act, detail_json, at FROM operator_recovery_events e
             WHERE NOT EXISTS (SELECT 1 FROM operator_notification_dismissals
                               WHERE entry_key='hold:' || ?1 || ':recovery:' || e.id)
             ORDER BY at DESC",
            (REVOKED_BY_RECOVERY,),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)?)),
        )
        .await;
    match events {
        Ok(events) => orch.register_hold_source(Arc::new(Notices(
            events
                .into_iter()
                .map(|(id, act, detail, at)| {
                    let detail = serde_json::from_str(&detail).unwrap_or(Value::Null);
                    notice(id, &act, &detail, at)
                })
                .collect(),
        ))),
        Err(error) => log::warn!("recovery notices could not be read: {error}"),
    }
}
