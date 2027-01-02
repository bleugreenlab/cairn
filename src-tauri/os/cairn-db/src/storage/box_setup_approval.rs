use cairn_common::cairnos_act::{SetupAct, PAIRED_LIFETIME};
use cairn_common::operator_act::{Audience, Challenge, VERSION};
use cairn_common::security_key::RP_ID;

use super::mac_keys::{self, ProtectedMacKey};
use super::security_key_ceremonies::{
    settled_operator_act, Ceremony, CeremonyContext, CeremonyId, CeremonyState,
};
use super::security_keys::{
    active_keys_conn, ProtectedSecurityKey, SecurityKeyId, SecurityKeyScope,
};
use super::{DbResult, LocalDb};

pub const APPROVE_COMMAND: &str = "box_setup_approve";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoxSetupApproval {
    pub ceremony_id: CeremonyId,
    pub key_id: SecurityKeyId,
}

#[derive(Debug, Clone)]
pub struct UsableApprovalKeys {
    pub security_keys: Vec<ProtectedSecurityKey>,
    pub mac_key: Option<ProtectedMacKey>,
}

// WHY: the same keys an approval can be signed with, so a removal that has come due is applied first.
pub async fn usable_approval_keys(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    now_ms: i64,
) -> DbResult<UsableApprovalKeys> {
    let scope = scope.clone();
    db.write(move |conn| {
        let scope = scope.clone();
        Box::pin(async move {
            mac_keys::settle_due_conn(conn, &scope, now_ms).await?;
            Ok(UsableApprovalKeys {
                security_keys: active_keys_conn(conn, &scope).await?,
                mac_key: mac_keys::active_conn(conn, &scope).await?,
            })
        })
    })
    .await
}

// WHY: a wall clock may be corrected by a little between the signature and its use.
const CLOCK_CORRECTION_MS: i64 = 60 * 1000;

// WHY: no setup outlives its pairing by more than PAIRED_LIFETIME, so an older approval belongs to a closed one. This holds even when both of the setup's own records were put back.
fn recent(ceremony: &Ceremony, now_ms: i64) -> bool {
    ceremony
        .settled_at_ms
        .and_then(|settled| now_ms.checked_sub(settled))
        .is_some_and(|age| {
            age >= -CLOCK_CORRECTION_MS && i128::from(age) <= PAIRED_LIFETIME.as_millis() as i128
        })
}

// WHY: a ceremony stores only its act's hash, so the act is checked by encoding it again under that
// ceremony's own challenge.
pub fn approves(ceremony: &Ceremony, act: &SetupAct, now_ms: i64) -> bool {
    let Ok(nonce) = ceremony.id.as_str().as_bytes()[4..].try_into() else {
        return false;
    };
    let (Ok(issued_at_ms), Ok(expires_at_ms)) = (
        u64::try_from(ceremony.created_at_ms),
        u64::try_from(ceremony.expires_at_ms),
    ) else {
        return false;
    };
    let encoded = act.encode(
        Audience {
            installation_id: ceremony.scope.installation_id(),
            rp_id: RP_ID,
        },
        Challenge {
            nonce,
            issued_at_ms,
            expires_at_ms,
        },
    );
    ceremony.state == CeremonyState::Consumed
        && recent(ceremony, now_ms)
        && ceremony.context
            == CeremonyContext::OperatorAct {
                act_type: act.act_type(),
                version: u32::from(VERSION),
                command: APPROVE_COMMAND.into(),
            }
        && encoded.is_ok_and(|act| act.client_data_hash() == ceremony.client_data_hash)
}

pub async fn spent_approval(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    act: &SetupAct,
    ceremony_id: &str,
) -> DbResult<Option<BoxSetupApproval>> {
    let Some(id) = CeremonyId::parse(ceremony_id) else {
        return Ok(None);
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    Ok(settled_operator_act(db, scope, &id)
        .await?
        .filter(|(ceremony, proof)| {
            approves(ceremony, act, now_ms) && proof.client_data_hash == ceremony.client_data_hash
        })
        .map(|(_, proof)| BoxSetupApproval {
            ceremony_id: id,
            key_id: proof.key_id,
        }))
}
