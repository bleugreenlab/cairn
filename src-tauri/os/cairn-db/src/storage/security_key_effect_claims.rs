//! Durable claims for sealed-store effects a security-key tap authorized: a
//! `secret_slot` supply, and the secret store's recovery-code issuance, reset
//! and restore.
//!
//! The sealed secret store is a file, so no transaction spans it and this
//! database. A key-verified effect is therefore claimed first: [`claim`]
//! consumes the ceremony, checks the key is active, applies its counter and
//! inserts the claim in one transaction, and only then does the caller touch
//! the file. Whatever happens next, the ceremony is spent: a retry or a
//! duplicate completion finds it consumed and never repeats the effect.
//!
//! A store act then records how the file effect ended with [`settle`]. A slot
//! supply settles its claim as `done` inside the transaction that binds the
//! slot, mints its grant and writes the acceptance
//! (`requests::supply_secret_slot_with_key_proof`), which consumes and
//! advances nothing again. A claim left `claimed` (the runner stopped, or the
//! final settlement failed after the write) means the outcome is unknown,
//! never that nothing happened.
//!
//! A claim holds what the runner checked and the signed coverage that names
//! the act, like a request proof, and nothing secret: no value, code, backup
//! digest or raw credential id.

use cairn_common::identity::SignedCoverage;

use super::security_key_ceremonies::{
    self as ceremonies, algorithm_str, consume_for_proof_conn, CeremonyContext, CeremonyId,
    KeyProof, SecretStoreAct,
};
use super::security_keys::{SecurityKeyId, SecurityKeyScope};
use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::Value;

fn refused(message: impl Into<String>) -> DbError {
    DbError::internal(message)
}

/// How a claimed effect ended, as far as the runner knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimOutcome {
    /// Claimed; the effect's outcome is not recorded.
    Claimed,
    Done,
    /// The store refused the effect; it changed nothing.
    Refused,
}

impl ClaimOutcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::Claimed => "claimed",
            Self::Done => "done",
            Self::Refused => "refused",
        }
    }

    fn parse(text: &str) -> DbResult<Self> {
        Ok(match text {
            "claimed" => Self::Claimed,
            "done" => Self::Done,
            "refused" => Self::Refused,
            other => return Err(refused(format!("unreadable claim outcome {other}"))),
        })
    }
}

/// The act column a claimable ceremony names; `None` for a ceremony whose
/// effect is a database transaction and is never claimed here.
fn act_of(context: &CeremonyContext) -> Option<&'static str> {
    match context {
        CeremonyContext::SecretSlotSupply(_) => Some("secret_slot_supply"),
        CeremonyContext::SecretStore(act) => Some(match act {
            SecretStoreAct::IssueRecoveryCode { .. } => "issue_recovery_code",
            SecretStoreAct::Reset => "reset",
            SecretStoreAct::Restore { .. } => "restore",
        }),
        CeremonyContext::OperatorAct { .. }
        | CeremonyContext::OperatorRequest(_)
        | CeremonyContext::EnrollmentRegistration { .. }
        | CeremonyContext::EnrollmentPossession { .. }
        | CeremonyContext::MacKeyEnrollment { .. } => None,
    }
}

/// A claim as stored: the act, the key and signed coverage that authorized
/// it, its outcome, and when.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EffectClaim {
    pub ceremony_id: CeremonyId,
    pub act: String,
    pub key_id: SecurityKeyId,
    pub coverage: SignedCoverage,
    pub client_data_hash: [u8; 32],
    pub outcome: ClaimOutcome,
    pub claimed_at_ms: i64,
    pub settled_at_ms: Option<i64>,
}

/// Claim the effect `expected` names on `proof`, in one exclusive
/// transaction: consume the ceremony, which must have been issued for exactly
/// this context and still be unexpired when the transaction runs, apply the
/// key, and insert the claim. Any refusal rolls all of it back and the effect
/// must not run.
pub async fn claim(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    proof: &KeyProof,
    expected: &CeremonyContext,
) -> DbResult<()> {
    let act = act_of(expected)
        .ok_or_else(|| refused("only a sealed-store effect is claimed before it runs"))?;
    let coverage = serde_json::to_string(&proof.coverage)
        .map_err(|e| refused(format!("claim coverage encoding: {e}")))?;
    let (scope, proof, expected) = (scope.clone(), proof.clone(), expected.clone());
    db.exclusive(move |conn| {
        let (scope, proof, expected, coverage) = (
            scope.clone(),
            proof.clone(),
            expected.clone(),
            coverage.clone(),
        );
        Box::pin(async move {
            // Read here, not by the caller: a claim that queued for the
            // transaction past its ceremony's deadline must find it expired.
            let now_ms = chrono::Utc::now().timestamp_millis();
            let ceremony =
                consume_for_proof_conn(conn, &scope, &proof, expected.purpose(), now_ms).await?;
            if ceremony.context != expected {
                return Err(refused(
                    "the security-key ceremony was issued for another effect",
                ));
            }
            conn.execute(
                "INSERT INTO security_key_effect_claims(ceremony_id,act,key_id,algorithm,protocol,\
                 user_verified,sign_count,coverage_json,client_data_hash,authenticator_data,\
                 signature,claimed_at_ms,outcome,settled_at_ms,pq_signature) \
                 VALUES(?1,?2,?3,?4,?12,?5,?6,?7,?8,?9,?10,?11,'claimed',NULL,?13)",
                vec![
                    Value::Text(proof.ceremony_id.as_str().to_string()),
                    Value::Text(act.to_string()),
                    Value::Text(proof.key_id.as_str().to_string()),
                    Value::Text(algorithm_str(proof.algorithm).to_string()),
                    Value::Integer(i64::from(proof.user_verified)),
                    Value::Integer(i64::from(proof.sign_count)),
                    Value::Text(coverage),
                    Value::Blob(proof.client_data_hash.to_vec()),
                    Value::Blob(proof.authenticator_data.clone()),
                    Value::Blob(proof.signature.clone()),
                    Value::Integer(now_ms),
                    Value::Text(proof.algorithm.protocol().to_string()),
                    proof.pq_signature.clone().map_or(Value::Null, Value::Blob),
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
}

/// Record how a claimed effect ended, in the caller's transaction. False
/// when the claim was not open (already settled, or never made).
pub(super) async fn settle_conn(
    conn: &TrackedConnection,
    ceremony_id: &CeremonyId,
    outcome: ClaimOutcome,
    now_ms: i64,
) -> DbResult<bool> {
    if outcome == ClaimOutcome::Claimed {
        return Err(refused("a claim settles as done or refused"));
    }
    let changed = conn
        .execute(
            "UPDATE security_key_effect_claims SET outcome=?1,settled_at_ms=?2 \
             WHERE ceremony_id=?3 AND outcome='claimed'",
            vec![
                Value::Text(outcome.as_str().to_string()),
                Value::Integer(now_ms),
                Value::Text(ceremony_id.as_str().to_string()),
            ],
        )
        .await?;
    Ok(changed == 1)
}

/// [`settle_conn`] in its own transaction.
pub async fn settle(
    db: &LocalDb,
    ceremony_id: &CeremonyId,
    outcome: ClaimOutcome,
    now_ms: i64,
) -> DbResult<bool> {
    let id = ceremony_id.clone();
    db.exclusive(move |conn| {
        let id = id.clone();
        Box::pin(async move { settle_conn(conn, &id, outcome, now_ms).await })
    })
    .await
}

/// The claim on a ceremony of this scope, read in the caller's transaction.
/// Reached only through the scoped ceremony, so another installation's or
/// credential's claim is never read.
pub(super) async fn get_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    ceremony_id: &CeremonyId,
) -> DbResult<Option<EffectClaim>> {
    if ceremonies::get_conn(conn, scope, ceremony_id)
        .await?
        .is_none()
    {
        return Ok(None);
    }
    let mut rows = conn
        .query(
            "SELECT ceremony_id,act,key_id,coverage_json,client_data_hash,outcome,\
             claimed_at_ms,settled_at_ms FROM security_key_effect_claims WHERE ceremony_id=?1",
            vec![Value::Text(ceremony_id.as_str().to_string())],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let unreadable = || refused("unreadable security-key effect claim");
    Ok(Some(EffectClaim {
        ceremony_id: CeremonyId::parse(&row.text(0)?).ok_or_else(unreadable)?,
        act: row.text(1)?,
        key_id: SecurityKeyId::parse(&row.text(2)?).ok_or_else(unreadable)?,
        coverage: serde_json::from_str(&row.text(3)?).map_err(|_| unreadable())?,
        client_data_hash: row.blob(4)?.try_into().map_err(|_| unreadable())?,
        outcome: ClaimOutcome::parse(&row.text(5)?)?,
        claimed_at_ms: row.i64(6)?,
        settled_at_ms: row.opt_i64(7)?,
    }))
}

/// [`get_conn`] in its own read.
pub async fn get(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    ceremony_id: &CeremonyId,
) -> DbResult<Option<EffectClaim>> {
    let (scope, id) = (scope.clone(), ceremony_id.clone());
    db.read(move |conn| {
        let (scope, id) = (scope.clone(), id.clone());
        Box::pin(async move { get_conn(conn, &scope, &id).await })
    })
    .await
}
