use cairn_common::identity::{AppearanceSnapshot, PrincipalPosition, PrincipalRef};
use serde_json::Value;

use super::{DbError, DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EscrowAct {
    RecoveryCodeIssued,
    OpenbaoConfigured,
    OpenbaoVerified,
    BackupConfigured,
    Restored,
    RestoreRefused,
    Reset,
}

impl EscrowAct {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RecoveryCodeIssued => "recovery_code_issued",
            Self::OpenbaoConfigured => "openbao_configured",
            Self::OpenbaoVerified => "openbao_verified",
            Self::BackupConfigured => "backup_configured",
            Self::Restored => "restored",
            Self::RestoreRefused => "restore_refused",
            Self::Reset => "reset",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        [
            Self::RecoveryCodeIssued,
            Self::OpenbaoConfigured,
            Self::OpenbaoVerified,
            Self::BackupConfigured,
            Self::Restored,
            Self::RestoreRefused,
            Self::Reset,
        ]
        .into_iter()
        .find(|act| act.as_str() == text)
    }

    fn outcome(self) -> &'static str {
        match self {
            Self::RestoreRefused => "refused",
            _ => "done",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct EscrowEvent {
    pub id: String,
    pub act: EscrowAct,
    pub principal: PrincipalRef,
    pub appearance: AppearanceSnapshot,
    pub detail: Value,
    pub at: i64,
}

fn attribution(principal: &PrincipalRef, appearance: &AppearanceSnapshot) -> DbResult<()> {
    principal
        .validate_at(PrincipalPosition::DecisionActor)
        .map_err(|e| DbError::internal(format!("invalid escrow act principal: {e}")))?;
    appearance
        .validate()
        .map_err(|e| DbError::internal(format!("invalid escrow act appearance: {e}")))?;
    if appearance.principal() != principal {
        return Err(DbError::internal(
            "escrow act principal does not match its appearance's principal",
        ));
    }
    Ok(())
}

fn to_json<T: serde::Serialize>(value: &T) -> DbResult<String> {
    serde_json::to_string(value).map_err(|e| DbError::internal(e.to_string()))
}

fn from_json<T: serde::de::DeserializeOwned>(what: &str, json: &str) -> DbResult<T> {
    serde_json::from_str(json)
        .map_err(|e| DbError::internal(format!("unreadable escrow act {what}: {e}")))
}

pub async fn record(
    db: &LocalDb,
    act: EscrowAct,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    detail: &Value,
    at: i64,
) -> DbResult<EscrowEvent> {
    attribution(principal, appearance)?;
    let event = EscrowEvent {
        id: uuid::Uuid::new_v4().to_string(),
        act,
        principal: principal.clone(),
        appearance: appearance.clone(),
        detail: detail.clone(),
        at,
    };
    db.execute(
        "INSERT INTO secret_store_escrow_events \
         (id,act,outcome,principal_json,appearance_json,detail_json,at) \
         VALUES (?1,?2,?3,?4,?5,?6,?7)",
        (
            event.id.clone(),
            act.as_str(),
            act.outcome(),
            to_json(principal)?,
            to_json(appearance)?,
            to_json(detail)?,
            at,
        ),
    )
    .await?;
    Ok(event)
}

fn event(row: &crate::turso::Row) -> DbResult<EscrowEvent> {
    let act_text = row.text(1)?;
    let act = EscrowAct::parse(&act_text)
        .ok_or_else(|| DbError::internal(format!("unknown escrow act {act_text}")))?;
    let principal: PrincipalRef = from_json("principal", &row.text(2)?)?;
    let appearance: AppearanceSnapshot = from_json("appearance", &row.text(3)?)?;
    attribution(&principal, &appearance)?;
    Ok(EscrowEvent {
        id: row.text(0)?,
        act,
        principal,
        appearance,
        detail: from_json("detail", &row.text(4)?)?,
        at: row.i64(5)?,
    })
}

pub async fn list(db: &LocalDb, limit: i64) -> DbResult<Vec<EscrowEvent>> {
    db.query_all(
        "SELECT id,act,principal_json,appearance_json,detail_json,at \
         FROM secret_store_escrow_events ORDER BY at DESC, rowid DESC LIMIT ?1",
        (limit,),
        event,
    )
    .await
}
