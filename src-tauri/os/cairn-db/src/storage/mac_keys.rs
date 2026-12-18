//! The Mac Secure Enclave key's rows in the protected security-key registry
//! (`kind = 'mac_enclave'`), and its forced-removal cooldown.
//!
//! A Mac key is enrolled straight to active once the caller has verified its
//! possession signatures; at most one is active per scope (enforced again by
//! a partial unique index). It keeps no counter. Its public halves leave this
//! module only through [`ProtectedMacKey`], which has no serialization.
//!
//! A forced removal is the recovery path for a key whose holder can no longer
//! sign. It takes effect [`FORCED_REMOVAL_COOLDOWN_MS`] after its request, on
//! the runner's clock: [`settle_due_conn`] runs at the start of every registry
//! read and every device-owner admission, so nothing a client sends decides
//! when it is due. A signature by the key or an enrolled security key cancels
//! it first. Request, cancellation and completion are distinct journal acts.

use cairn_common::identity::{AppearanceSnapshot, PrincipalRef, VerificationMethod};
use cairn_common::security_key::{PublicKey, RP_ID};
use serde::Serialize;

use super::security_keys::{
    all, attribution_by, event, first, journal_conn, scoped, to_json, SecurityKeyAct,
    SecurityKeyEvent, SecurityKeyId, SecurityKeyLabel, SecurityKeyScope, SecurityKeyState,
    EVENT_COLUMNS,
};
use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::{Row, Value};

/// 72 hours. The schema pins the same interval; no caller supplies it.
pub const FORCED_REMOVAL_COOLDOWN_MS: i64 = 72 * 60 * 60 * 1000;

const MLDSA65_PUBLIC_KEY_LEN: usize = 1952;

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// The registry's one value for a Mac key's `kind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
pub enum MacEnclaveKind {
    #[default]
    #[serde(rename = "mac_enclave")]
    MacEnclave,
}

/// A pending forced removal as management reads it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ForcedRemoval {
    pub id: String,
    pub requested_at_ms: i64,
    pub effective_at_ms: i64,
}

/// A Mac key as the settings list shows it: no public key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MacKeySummary {
    pub kind: MacEnclaveKind,
    pub id: SecurityKeyId,
    pub label: SecurityKeyLabel,
    pub state: SecurityKeyState,
    /// False when it was enrolled on a device-owner check alone, with no
    /// security key to vouch for it.
    pub vouched: bool,
    pub created_at_ms: i64,
    pub revoked_at_ms: Option<i64>,
    pub last_used_at_ms: Option<i64>,
    pub forced_removal: Option<ForcedRemoval>,
}

/// A Mac key as the runner's verifier needs it.
#[derive(Clone)]
pub struct ProtectedMacKey {
    pub id: SecurityKeyId,
    pub state: SecurityKeyState,
    pub p256: PublicKey,
    pub mldsa65: Vec<u8>,
}

impl std::fmt::Debug for ProtectedMacKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProtectedMacKey")
            .field("id", &self.id)
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

/// A Mac key whose possession signatures the caller has verified.
#[derive(Clone)]
pub struct NewMacKey {
    pub scope: SecurityKeyScope,
    pub id: SecurityKeyId,
    pub label: SecurityKeyLabel,
    pub p256: PublicKey,
    pub mldsa65: Vec<u8>,
    /// Whether an enrolled security key vouched for the enrollment.
    pub vouched: bool,
    pub created_at_ms: i64,
}

impl std::fmt::Debug for NewMacKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NewMacKey")
            .field("id", &self.id)
            .field("vouched", &self.vouched)
            .finish_non_exhaustive()
    }
}

/// The verification each Mac key act's attribution must carry.
const ENROLL_VOUCHED: &[VerificationMethod] = &[VerificationMethod::Fido2SecurityKeyUserPresence];
const ENROLL_UNVOUCHED: &[VerificationMethod] = &[VerificationMethod::DeviceOwnerAuthentication];
const SIGNED: &[VerificationMethod] = &[
    VerificationMethod::MacSecureEnclaveUserPresence,
    VerificationMethod::Fido2SecurityKeyUserPresence,
];
const FORCED: &[VerificationMethod] = &[VerificationMethod::DeviceOwnerAuthentication];

const PROTECTED_COLUMNS: &str = "id,state,public_key_cose,public_key_mldsa65";

fn protected(row: &Row) -> DbResult<ProtectedMacKey> {
    let unreadable = |what: &str| DbError::internal(format!("unreadable Mac key {what}"));
    let id = SecurityKeyId::parse(&row.text(0)?)
        .filter(SecurityKeyId::is_mac_key)
        .ok_or_else(|| unreadable("id"))?;
    let p256 = PublicKey::from_cose(&row.blob(2)?).map_err(|_| unreadable("public key"))?;
    let mldsa65 = row.blob(3)?;
    if !matches!(p256, PublicKey::Es256 { .. }) || mldsa65.len() != MLDSA65_PUBLIC_KEY_LEN {
        return Err(unreadable("public key"));
    }
    Ok(ProtectedMacKey {
        id,
        state: super::security_keys::parse_state(&row.text(1)?)?,
        p256,
        mldsa65,
    })
}

/// The scope's active Mac key, if any.
pub async fn active(db: &LocalDb, scope: &SecurityKeyScope) -> DbResult<Option<ProtectedMacKey>> {
    let scope = scope.clone();
    db.read(move |conn| {
        let scope = scope.clone();
        Box::pin(async move { active_conn(conn, &scope).await })
    })
    .await
}

pub async fn active_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
) -> DbResult<Option<ProtectedMacKey>> {
    first(
        conn,
        &format!(
            "SELECT {PROTECTED_COLUMNS} FROM security_keys \
             WHERE kind='mac_enclave' AND state='active' AND installation_id=?1 AND credential_scope=?2"
        ),
        scoped(scope, Vec::new()),
        protected,
    )
    .await
}

/// The Mac key with this id in the scope, in any state.
pub async fn protected_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
) -> DbResult<Option<ProtectedMacKey>> {
    first(
        conn,
        &format!(
            "SELECT {PROTECTED_COLUMNS} FROM security_keys \
             WHERE kind='mac_enclave' AND id=?1 AND installation_id=?2 AND credential_scope=?3"
        ),
        scoped(scope, vec![Value::Text(id.as_str().to_string())]),
        protected,
    )
    .await
}

const SUMMARY_COLUMNS: &str =
    "k.id,k.label,k.state,k.created_at_ms,k.revoked_at_ms,k.last_used_at_ms,\
     NOT EXISTS (SELECT 1 FROM security_key_events e WHERE e.key_id=k.id \
      AND e.act='mac_key_enrolled_unvouched'),\
     f.id,f.requested_at_ms,f.effective_at_ms";

const SUMMARY_FROM: &str = "FROM security_keys k \
     LEFT JOIN mac_key_forced_removals f ON f.key_id=k.id AND f.state='pending'";

fn summary(row: &Row) -> DbResult<MacKeySummary> {
    let unreadable = |what: &str| DbError::internal(format!("unreadable Mac key {what}"));
    let forced_removal = match row.opt_text(7)? {
        Some(id) => Some(ForcedRemoval {
            id,
            requested_at_ms: row.i64(8)?,
            effective_at_ms: row.i64(9)?,
        }),
        None => None,
    };
    Ok(MacKeySummary {
        kind: MacEnclaveKind::MacEnclave,
        id: SecurityKeyId::parse(&row.text(0)?)
            .filter(SecurityKeyId::is_mac_key)
            .ok_or_else(|| unreadable("id"))?,
        label: SecurityKeyLabel::new(&row.text(1)?).map_err(|_| unreadable("label"))?,
        state: super::security_keys::parse_state(&row.text(2)?)?,
        created_at_ms: row.i64(3)?,
        revoked_at_ms: row.opt_i64(4)?,
        last_used_at_ms: row.opt_i64(5)?,
        vouched: row.i64(6)? != 0,
        forced_removal,
    })
}

/// Every Mac key in the scope, oldest first, revoked tombstones included.
pub async fn summaries_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
) -> DbResult<Vec<MacKeySummary>> {
    all(
        conn,
        &format!(
            "SELECT {SUMMARY_COLUMNS} {SUMMARY_FROM} \
             WHERE k.kind='mac_enclave' AND k.installation_id=?1 AND k.credential_scope=?2 \
             ORDER BY k.created_at_ms, k.id"
        ),
        scoped(scope, Vec::new()),
        summary,
    )
    .await
}

async fn summary_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
) -> DbResult<Option<MacKeySummary>> {
    first(
        conn,
        &format!(
            "SELECT {SUMMARY_COLUMNS} {SUMMARY_FROM} \
             WHERE k.kind='mac_enclave' AND k.id=?1 AND k.installation_id=?2 AND k.credential_scope=?3"
        ),
        scoped(scope, vec![Value::Text(id.as_str().to_string())]),
        summary,
    )
    .await
}

/// What the device-owner choke point needs to know about a scope, read after
/// settling any forced removal that has come due.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeSigners {
    pub mac_key: Option<MacKeySummary>,
    pub security_key_active: bool,
}

/// Settle what has come due at `now`, then report the scope's signers, in one
/// transaction.
pub async fn signers(db: &LocalDb, scope: &SecurityKeyScope, now: i64) -> DbResult<ScopeSigners> {
    let scope = scope.clone();
    db.write(move |conn| {
        let scope = scope.clone();
        Box::pin(async move { signers_conn(conn, &scope, now).await })
    })
    .await
}

pub async fn signers_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    now: i64,
) -> DbResult<ScopeSigners> {
    settle_due_conn(conn, scope, now).await?;
    let mac_key = first(
        conn,
        &format!(
            "SELECT {SUMMARY_COLUMNS} {SUMMARY_FROM} \
             WHERE k.kind='mac_enclave' AND k.state='active' \
             AND k.installation_id=?1 AND k.credential_scope=?2"
        ),
        scoped(scope, Vec::new()),
        summary,
    )
    .await?;
    let security_key_active = first(
        conn,
        "SELECT 1 FROM security_keys WHERE kind='fido2' AND state='active' \
         AND installation_id=?1 AND credential_scope=?2 LIMIT 1",
        scoped(scope, Vec::new()),
        |_| Ok(()),
    )
    .await?
    .is_some();
    Ok(ScopeSigners {
        mac_key,
        security_key_active,
    })
}

/// What [`insert_active_conn`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MacEnrollment {
    Enrolled {
        key: MacKeySummary,
        event: SecurityKeyEvent,
    },
    /// The scope already has an active Mac key; remove it first.
    AlreadyActive,
}

/// Insert a verified Mac key as active and journal its enrollment, in the
/// caller's transaction. A vouched enrollment's attribution is a security
/// key's verification; an unvouched one's is the device-owner check, and it
/// is journaled as `mac_key_enrolled_unvouched`.
pub async fn insert_active_conn(
    conn: &TrackedConnection,
    key: &NewMacKey,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> DbResult<MacEnrollment> {
    attribution_by(
        principal,
        appearance,
        if key.vouched {
            ENROLL_VOUCHED
        } else {
            ENROLL_UNVOUCHED
        },
    )?;
    if !key.id.is_mac_key()
        || !matches!(key.p256, PublicKey::Es256 { .. })
        || key.mldsa65.len() != MLDSA65_PUBLIC_KEY_LEN
    {
        return Err(DbError::internal("malformed Mac key"));
    }
    settle_due_conn(conn, &key.scope, key.created_at_ms).await?;
    if active_conn(conn, &key.scope).await?.is_some() {
        return Ok(MacEnrollment::AlreadyActive);
    }
    let handle: [u8; 16] = rand::random();
    conn.execute(
        "INSERT INTO security_keys (id,kind,installation_id,credential_scope,label,credential_id,\
         public_key_cose,public_key_mldsa65,algorithm,rp_id,sign_count,attestation_format,aaguid,\
         attestation_chain_sha256,state,created_at_ms,activated_at_ms) \
         VALUES (?1,'mac_enclave',?2,?3,?4,?5,?6,?7,'p256_mldsa65',?8,0,'none',?9,NULL,'active',?10,?10)",
        vec![
            Value::Text(key.id.as_str().to_string()),
            Value::Text(key.scope.installation_id().to_string()),
            Value::Text(key.scope.credential_scope().to_string()),
            Value::Text(key.label.as_str().to_string()),
            Value::Blob(handle.to_vec()),
            Value::Blob(key.p256.to_cose()),
            Value::Blob(key.mldsa65.clone()),
            Value::Text(RP_ID.to_string()),
            Value::Blob(vec![0; 16]),
            Value::Integer(key.created_at_ms),
        ],
    )
    .await?;
    let act = if key.vouched {
        SecurityKeyAct::Enrolled
    } else {
        SecurityKeyAct::MacKeyEnrolledUnvouched
    };
    let event = journal_conn(conn, &key.id, act, principal, appearance, key.created_at_ms).await?;
    let key = summary_conn(conn, &key.scope, &key.id)
        .await?
        .ok_or_else(|| DbError::internal("an enrolled Mac key did not read back"))?;
    Ok(MacEnrollment::Enrolled { key, event })
}

/// Stamp a signed use of the active key, in the transaction that consumes its
/// ceremony, so a removal committing concurrently conflicts with it. `false`
/// when the key is no longer active.
pub async fn mark_used_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    at_ms: i64,
) -> DbResult<bool> {
    let changed = conn
        .execute(
            "UPDATE security_keys SET last_used_at_ms=?1 \
             WHERE kind='mac_enclave' AND state='active' AND id=?2 \
             AND installation_id=?3 AND credential_scope=?4",
            scoped(
                scope,
                vec![Value::Integer(at_ms), Value::Text(id.as_str().to_string())],
            ),
        )
        .await?;
    Ok(changed == 1)
}

/// What [`revoke_conn`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MacRevocation {
    Revoked(SecurityKeyEvent),
    NotActive,
}

/// Revoke the Mac key now, on a signature by itself or an enrolled security
/// key, in the caller's transaction. A pending forced removal is cancelled
/// with it.
pub async fn revoke_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    at_ms: i64,
) -> DbResult<MacRevocation> {
    attribution_by(principal, appearance, SIGNED)?;
    cancel_pending_conn(conn, scope, id, principal, appearance, at_ms).await?;
    if !revoke_row_conn(conn, scope, id, at_ms).await? {
        return Ok(MacRevocation::NotActive);
    }
    let event = journal_conn(
        conn,
        id,
        SecurityKeyAct::Revoked,
        principal,
        appearance,
        at_ms,
    )
    .await?;
    Ok(MacRevocation::Revoked(event))
}

async fn revoke_row_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    at_ms: i64,
) -> DbResult<bool> {
    let changed = conn
        .execute(
            "UPDATE security_keys SET state='revoked',revoked_at_ms=?1 \
             WHERE kind='mac_enclave' AND state='active' AND id=?2 \
             AND installation_id=?3 AND credential_scope=?4",
            scoped(
                scope,
                vec![Value::Integer(at_ms), Value::Text(id.as_str().to_string())],
            ),
        )
        .await?;
    Ok(changed == 1)
}

/// What [`request_forced_removal_conn`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForcedRemovalRequest {
    Requested {
        removal: ForcedRemoval,
        event: SecurityKeyEvent,
    },
    /// One is already pending; its effective time stands.
    AlreadyPending(ForcedRemoval),
    NotActive,
}

/// Request the forced removal of the active Mac key `id` at the runner's
/// `now`, on a fresh device-owner check. It takes effect
/// [`FORCED_REMOVAL_COOLDOWN_MS`] later unless a signature cancels it.
pub async fn request_forced_removal_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    now: i64,
) -> DbResult<ForcedRemovalRequest> {
    attribution_by(principal, appearance, FORCED)?;
    settle_due_conn(conn, scope, now).await?;
    let Some(key) = summary_conn(conn, scope, id).await? else {
        return Ok(ForcedRemovalRequest::NotActive);
    };
    if key.state != SecurityKeyState::Active {
        return Ok(ForcedRemovalRequest::NotActive);
    }
    if let Some(pending) = key.forced_removal {
        return Ok(ForcedRemovalRequest::AlreadyPending(pending));
    }
    let suffix: [u8; 16] = rand::random();
    let removal = ForcedRemoval {
        id: format!(
            "mfr_{}",
            suffix
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        ),
        requested_at_ms: now,
        effective_at_ms: now + FORCED_REMOVAL_COOLDOWN_MS,
    };
    conn.execute(
        "INSERT INTO mac_key_forced_removals (id,key_id,installation_id,credential_scope,\
         requested_at_ms,effective_at_ms,state,principal_json,appearance_json) \
         VALUES (?1,?2,?3,?4,?5,?6,'pending',?7,?8)",
        vec![
            Value::Text(removal.id.clone()),
            Value::Text(id.as_str().to_string()),
            Value::Text(scope.installation_id().to_string()),
            Value::Text(scope.credential_scope().to_string()),
            Value::Integer(removal.requested_at_ms),
            Value::Integer(removal.effective_at_ms),
            Value::Text(to_json(principal)?),
            Value::Text(to_json(appearance)?),
        ],
    )
    .await?;
    let event = journal_conn(
        conn,
        id,
        SecurityKeyAct::ForcedRemovalRequested,
        principal,
        appearance,
        now,
    )
    .await?;
    Ok(ForcedRemovalRequest::Requested { removal, event })
}

/// Cancel a pending forced removal of `id` on a signature by the key or an
/// enrolled security key. `None` when none was pending.
pub async fn cancel_forced_removal_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    now: i64,
) -> DbResult<Option<SecurityKeyEvent>> {
    attribution_by(principal, appearance, SIGNED)?;
    settle_due_conn(conn, scope, now).await?;
    cancel_pending_conn(conn, scope, id, principal, appearance, now).await
}

async fn cancel_pending_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    now: i64,
) -> DbResult<Option<SecurityKeyEvent>> {
    let changed = conn
        .execute(
            "UPDATE mac_key_forced_removals SET state='cancelled',settled_at_ms=?1 \
             WHERE key_id=?2 AND state='pending' AND installation_id=?3 AND credential_scope=?4",
            scoped(
                scope,
                vec![Value::Integer(now), Value::Text(id.as_str().to_string())],
            ),
        )
        .await?;
    if changed == 0 {
        return Ok(None);
    }
    Ok(Some(
        journal_conn(
            conn,
            id,
            SecurityKeyAct::ForcedRemovalCancelled,
            principal,
            appearance,
            now,
        )
        .await?,
    ))
}

/// Complete every forced removal in the scope whose effective time is at or
/// before `now`: revoke the key and journal the completion and the
/// revocation, attributed to whoever requested it. Returns the completions.
pub async fn settle_due_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    now: i64,
) -> DbResult<Vec<SecurityKeyEvent>> {
    let due = all(
        conn,
        "SELECT id,key_id,principal_json,appearance_json FROM mac_key_forced_removals \
         WHERE state='pending' AND effective_at_ms<=?1 AND installation_id=?2 AND credential_scope=?3",
        scoped(scope, vec![Value::Integer(now)]),
        |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?)),
    )
    .await?;
    let mut completed = Vec::new();
    for (removal, key_id, principal, appearance) in due {
        let id = SecurityKeyId::parse(&key_id)
            .ok_or_else(|| DbError::internal("unreadable forced-removal key"))?;
        let principal: PrincipalRef = serde_json::from_str(&principal)
            .map_err(|e| DbError::internal(format!("unreadable forced-removal principal: {e}")))?;
        let appearance: AppearanceSnapshot = serde_json::from_str(&appearance)
            .map_err(|e| DbError::internal(format!("unreadable forced-removal appearance: {e}")))?;
        conn.execute(
            "UPDATE mac_key_forced_removals SET state='completed',settled_at_ms=?1 \
             WHERE id=?2 AND state='pending'",
            vec![Value::Integer(now), Value::Text(removal)],
        )
        .await?;
        revoke_row_conn(conn, scope, &id, now).await?;
        completed.push(
            journal_conn(
                conn,
                &id,
                SecurityKeyAct::ForcedRemovalCompleted,
                &principal,
                &appearance,
                now,
            )
            .await?,
        );
        journal_conn(
            conn,
            &id,
            SecurityKeyAct::Revoked,
            &principal,
            &appearance,
            now,
        )
        .await?;
    }
    Ok(completed)
}

/// How long a settled forced removal is still reported: in the notification
/// center as resolved, and in Settings beside this Mac's key.
pub const SETTLED_REMOVAL_SHOWN_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// How a forced removal ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RemovalOutcome {
    /// A signature by the key or a security key kept it.
    Cancelled,
    /// Its cooldown ran out and the key was revoked.
    Completed,
}

/// A forced removal that has ended, with the key it named.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettledRemoval {
    pub id: String,
    pub key_id: SecurityKeyId,
    pub label: SecurityKeyLabel,
    pub outcome: RemovalOutcome,
    pub requested_at_ms: i64,
    pub settled_at_ms: i64,
}

/// The scope's forced removals that ended at or after `since`, newest first.
/// Read from the removals' own committed state, so one settled by any path
/// (an approval's admission, a registry read, startup) is reported alike.
pub async fn settled_removals_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    since: i64,
) -> DbResult<Vec<SettledRemoval>> {
    all(
        conn,
        "SELECT f.id,f.key_id,k.label,f.state,f.requested_at_ms,f.settled_at_ms \
         FROM mac_key_forced_removals f JOIN security_keys k ON k.id=f.key_id \
         WHERE f.state IN ('cancelled','completed') AND f.settled_at_ms>=?1 \
         AND f.installation_id=?2 AND f.credential_scope=?3 \
         ORDER BY f.settled_at_ms DESC, f.id",
        scoped(scope, vec![Value::Integer(since)]),
        |row| {
            let unreadable =
                |what: &str| DbError::internal(format!("unreadable forced removal {what}"));
            Ok(SettledRemoval {
                id: row.text(0)?,
                key_id: SecurityKeyId::parse(&row.text(1)?).ok_or_else(|| unreadable("key"))?,
                label: SecurityKeyLabel::new(&row.text(2)?).map_err(|_| unreadable("label"))?,
                outcome: match row.text(3)?.as_str() {
                    "cancelled" => RemovalOutcome::Cancelled,
                    "completed" => RemovalOutcome::Completed,
                    _ => return Err(unreadable("state")),
                },
                requested_at_ms: row.i64(4)?,
                settled_at_ms: row.i64(5)?,
            })
        },
    )
    .await
}

/// [`settled_removals_conn`] after settling what is due at `now`.
pub async fn settled_removals(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    now: i64,
) -> DbResult<Vec<SettledRemoval>> {
    let scope = scope.clone();
    db.write(move |conn| {
        let scope = scope.clone();
        Box::pin(async move {
            settle_due_conn(conn, &scope, now).await?;
            settled_removals_conn(conn, &scope, now - SETTLED_REMOVAL_SHOWN_MS).await
        })
    })
    .await
}

/// The journal of one Mac key, oldest first.
pub async fn journal_of_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
) -> DbResult<Vec<SecurityKeyEvent>> {
    // The journal reads in insertion order (rowid). Event ids are random, and
    // `at_ms` is the time a caller stamped, which can share a millisecond with
    // another event or trail one inserted before it. One key's events are
    // written by acts that each follow the last, so insertion order is the
    // order they happened. The order stays stable because the table is
    // append-only and reclaim's copy preserves rowids.
    all(
        conn,
        &format!(
            "SELECT {EVENT_COLUMNS} FROM security_key_events e \
             JOIN security_keys k ON k.id=e.key_id \
             WHERE e.key_id=?1 AND k.installation_id=?2 AND k.credential_scope=?3 \
             ORDER BY e.rowid"
        ),
        scoped(scope, vec![Value::Text(id.as_str().to_string())]),
        event,
    )
    .await
}

#[cfg(test)]
#[path = "mac_keys/tests.rs"]
mod tests;
