use cairn_common::cairnos_act::SetupAct;
use cairn_common::operator_act::{Audience, Challenge, VERSION};
use cairn_common::security_key::RP_ID;

use super::security_key_ceremonies::{
    settled_operator_act, Ceremony, CeremonyContext, CeremonyId, CeremonyState,
};
use super::security_keys::{SecurityKeyId, SecurityKeyScope};
use super::{DbResult, LocalDb};

pub const APPROVE_COMMAND: &str = "box_setup_approve";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoxSetupApproval {
    pub ceremony_id: CeremonyId,
    pub key_id: SecurityKeyId,
}

// WHY: a ceremony stores only its act's hash, so the act is checked by encoding it again under that
// ceremony's own challenge.
pub fn approves(ceremony: &Ceremony, act: &SetupAct) -> bool {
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
    Ok(settled_operator_act(db, scope, &id)
        .await?
        .filter(|(ceremony, proof)| {
            approves(ceremony, act) && proof.client_data_hash == ceremony.client_data_hash
        })
        .map(|(_, proof)| BoxSetupApproval {
            ceremony_id: id,
            key_id: proof.key_id,
        }))
}
