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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimOutcome {
    Claimed,
    Done,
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

fn act_of(context: &CeremonyContext) -> Option<&'static str> {
    match context {
        CeremonyContext::SecretSlotSupply(_) => Some("secret_slot_supply"),
        CeremonyContext::SecretStore(act) => Some(match act {
            SecretStoreAct::IssueRecoveryCode { .. } => "issue_recovery_code",
            SecretStoreAct::Reset => "reset",
            SecretStoreAct::ConfigureBackup => return None,
            SecretStoreAct::Restore { .. } => "restore",
        }),
        CeremonyContext::OperatorAct { .. }
        | CeremonyContext::OperatorRequest(_)
        | CeremonyContext::EnrollmentRegistration { .. }
        | CeremonyContext::EnrollmentPossession { .. }
        | CeremonyContext::MacKeyEnrollment { .. } => None,
    }
}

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
            // WHY: read inside the transaction, so a claim that queued past its
            // ceremony's deadline finds it expired.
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
