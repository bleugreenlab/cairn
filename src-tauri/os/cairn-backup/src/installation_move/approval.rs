use cairn_common::identity::AppearanceSnapshot;
use cairn_common::installation_move::{MoveDirection, MoveTerms};
use cairn_common::mac_key::Signatures;
use cairn_common::mac_key_verification::{self as mac_verifier, EnrolledMacKey};
use cairn_common::security_key::{Assertion, Attachment, Protocol};
use cairn_common::security_key_verification as verifier;
use cairn_db::storage::installation_moves::{self, MoveAct, MoveEvent};
use cairn_db::storage::security_key_ceremonies::{
    self as ceremonies, CeremonyId, ProofKeyAlgorithm, RemoteBinding,
};
use cairn_db::storage::security_keys::{self as keys, SecurityKeyScope, SecurityKeyState};
use cairn_db::storage::LocalDb;
use serde::{Deserialize, Serialize};

use cairn_core::security::security_key_acts::{
    active_mac_key, now_ms, presenter, verify_operator_act, PresentedProof, Presenter, Refusal,
};

pub const APPROVE_COMMAND: &str = "installation_move_approve";
pub const APPROVAL_COMMAND: &str = "installation_move_approval";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RemoteEnvelope {
    pub enrollment_id: String,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "signer",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum ApprovalSignature {
    MacKey {
        key_id: String,
        p256: Vec<u8>,
        mldsa65: Vec<u8>,
    },
    SecurityKey {
        key_id: String,
        authenticator_data: Vec<u8>,
        signature: Vec<u8>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SignedApproval {
    pub terms: MoveTerms,
    pub installation_id: String,
    pub ceremony_id: String,
    pub issued_at_ms: i64,
    pub expires_at_ms: i64,
    pub remote: Option<RemoteEnvelope>,
    pub signature: ApprovalSignature,
}

// WHY: a security key is asked only for a touch. The Touch ID or password check made beside it
// leaves nothing a later machine can check, so a stored signature never claims it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Proved {
    UserVerified,
    TouchOnly,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedApproval {
    pub terms: MoveTerms,
    pub proved: Proved,
}

pub const RETURN_NEEDS_THE_MAC_KEY: &str = "Moving an installation back from another machine needs this Mac's key; a security key is not enough";

fn admit(
    direction: MoveDirection,
    presenter: &Presenter,
    presented: &PresentedProof,
    local_check: bool,
) -> Result<(), &'static str> {
    let remote = matches!(presenter, Presenter::RemoteClient { .. });
    if remote && direction == MoveDirection::Outbound {
        return Err("Moving this installation away is approved only in the Cairn app on the machine it runs on");
    }
    match presented {
        PresentedProof::MacKey(_) => Ok(()),
        PresentedProof::SecurityKey(_) if direction == MoveDirection::Return => {
            Err(RETURN_NEEDS_THE_MAC_KEY)
        }
        PresentedProof::SecurityKey(_) if !local_check => Err(
            "A security key shows only a touch, so this move also needs Touch ID or your password",
        ),
        PresentedProof::SecurityKey(_) => Ok(()),
    }
}

pub async fn approve(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    presented: &PresentedProof,
    template: &AppearanceSnapshot,
    terms: &MoveTerms,
    local_check: bool,
) -> Result<SignedApproval, Refusal> {
    let refused = |error: String| Refusal::Refused(error);
    let presenter = presenter(template).map_err(refused)?;
    admit(terms.direction, &presenter, presented, local_check)
        .map_err(|why| refused(why.into()))?;
    let (verified, context) = verify_operator_act(
        db,
        scope,
        APPROVE_COMMAND,
        presented,
        template,
        |id, issued, expires| terms.encode(scope.installation_id(), id.as_str(), issued, expires),
    )
    .await?;
    // WHY: the direction comes from this machine's own move record, and a return is asked for only by its
    // commands. What the caller says about itself is never written down.
    let by_command =
        terms.direction == MoveDirection::Return && matches!(presenter, Presenter::Desktop);
    let event = MoveEvent {
        id: uuid::Uuid::new_v4().to_string(),
        move_id: terms.move_id.clone(),
        act: MoveAct::Approved,
        principal: verified.principal.clone(),
        appearance: verified.appearance.clone(),
        detail: serde_json::to_value(ApprovedDetail {
            terms: terms.clone(),
            ceremony_id: verified.proof.ceremony_id.clone(),
            local_check,
            via: by_command.then(|| "box command".into()),
        })
        .map_err(|error| refused(error.to_string()))?,
        at: chrono::Utc::now().timestamp(),
    };
    let (tx_scope, proof) = (scope.clone(), verified.proof.clone());
    db.exclusive(move |conn| {
        let (scope, proof, context, event) = (
            tx_scope.clone(),
            proof.clone(),
            context.clone(),
            event.clone(),
        );
        Box::pin(async move {
            ceremonies::consume_operator_act_conn(conn, &scope, &proof, &context).await?;
            installation_moves::record_conn(conn, &event).await?;
            ceremonies::keep_operator_act_proof_conn(conn, &proof, &event.id).await
        })
    })
    .await
    .map_err(|error| refused(error.to_string()))?;
    load(db, scope, &terms.move_id)
        .await
        .map_err(refused)?
        .ok_or_else(|| refused("The approval was not kept".into()))
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ApprovedDetail {
    terms: MoveTerms,
    ceremony_id: CeremonyId,
    local_check: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    via: Option<String>,
}

pub async fn load(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    move_id: &str,
) -> Result<Option<SignedApproval>, String> {
    Ok(journaled(db, scope, move_id)
        .await?
        .map(|(approval, _)| approval))
}

// WHY: what was approved, also once that approval no longer counts.
pub(super) async fn approved_terms(
    db: &LocalDb,
    move_id: &str,
) -> Result<Option<MoveTerms>, String> {
    installation_moves::list(db, move_id)
        .await
        .map_err(|error| error.to_string())?
        .into_iter()
        .rev()
        .find(|event| event.act == MoveAct::Approved)
        .map(|event| approved_detail(event.detail).map(|detail| detail.terms))
        .transpose()
}

fn approved_detail(detail: serde_json::Value) -> Result<ApprovedDetail, String> {
    serde_json::from_value(detail)
        .map_err(|error| format!("The move's approval cannot be read: {error}"))
}

pub(super) async fn journaled(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    move_id: &str,
) -> Result<Option<(SignedApproval, bool)>, String> {
    let events = installation_moves::list(db, move_id)
        .await
        .map_err(|error| error.to_string())?;
    let Some(event) = events
        .into_iter()
        .rev()
        .find(|event| {
            matches!(event.act, MoveAct::Approved | MoveAct::Abandoned)
                || event.act.closes_release()
        })
        .filter(|event| event.act == MoveAct::Approved)
    else {
        return Ok(None);
    };
    let detail = approved_detail(event.detail)?;
    let (ceremony, proof) = ceremonies::settled_operator_act(db, scope, &detail.ceremony_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("The move's approval has no stored signature")?;
    let key_id = proof.key_id.as_str().to_string();
    let signature = match (proof.algorithm, proof.pq_signature) {
        (ProofKeyAlgorithm::P256MlDsa65, Some(mldsa65)) => ApprovalSignature::MacKey {
            key_id,
            p256: proof.signature,
            mldsa65,
        },
        (ProofKeyAlgorithm::Fido2(_), None) => ApprovalSignature::SecurityKey {
            key_id,
            authenticator_data: proof.authenticator_data,
            signature: proof.signature,
        },
        _ => return Err("The move's stored signature cannot be read".into()),
    };
    let remote = match ceremony.remote {
        None => None,
        Some(RemoteBinding {
            enrollment_id,
            text: Some(text),
        }) => Some(RemoteEnvelope {
            enrollment_id,
            text,
        }),
        Some(_) => return Err("The move's approval does not say what was shown".into()),
    };
    Ok(Some((
        SignedApproval {
            terms: detail.terms,
            installation_id: scope.installation_id().to_string(),
            ceremony_id: detail.ceremony_id.as_str().to_string(),
            issued_at_ms: ceremony.created_at_ms,
            expires_at_ms: ceremony.expires_at_ms,
            remote,
            signature,
        },
        detail.local_check,
    )))
}

// WHY: this proves only who signed what. Whether a step may go ahead is decided in `steps`.
pub async fn verify(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    approval: &SignedApproval,
) -> Result<VerifiedApproval, String> {
    if approval.installation_id != scope.installation_id() {
        return Err("This approval is for another installation".into());
    }
    let id =
        CeremonyId::parse(&approval.ceremony_id).ok_or("The approval names no approval request")?;
    let encoded = approval.terms.encode(
        scope.installation_id(),
        id.as_str(),
        approval.issued_at_ms,
        approval.expires_at_ms,
    )?;
    let remote = match &approval.remote {
        None => None,
        Some(_) if approval.terms.direction == MoveDirection::Outbound => {
            return Err("A move away cannot be approved from another machine".into())
        }
        Some(envelope) if envelope.text != encoded.summary => {
            return Err("The approval was shown different words than the move it is for".into())
        }
        Some(envelope) => Some(RemoteBinding {
            enrollment_id: envelope.enrollment_id.clone(),
            text: Some(envelope.text.clone()),
        }),
    };
    let signed = ceremonies::signed_hash(scope, &id, &encoded.client_data_hash(), remote.as_ref());
    let inactive = "The key that approved this move is no longer active; approve the move again";
    let proved = match &approval.signature {
        ApprovalSignature::MacKey {
            key_id,
            p256,
            mldsa65,
        } => {
            let key = active_mac_key(db, scope, now_ms())
                .await
                .map_err(|error| error.to_string())?
                .filter(|key| key.id.as_str() == key_id && key.state == SecurityKeyState::Active)
                .ok_or(inactive)?;
            let record = key
                .id
                .mac_record_id()
                .ok_or("This Mac's key has an unreadable id")?;
            mac_verifier::verify(
                &EnrolledMacKey {
                    key_id: record,
                    p256: &key.p256,
                    mldsa65: &key.mldsa65,
                },
                record,
                id.as_str(),
                &signed,
                &Signatures {
                    p256: p256.clone(),
                    mldsa65: mldsa65.clone(),
                },
            )
            .map_err(|error| error.to_string())?;
            Proved::UserVerified
        }
        ApprovalSignature::SecurityKey { .. }
            if approval.terms.direction == MoveDirection::Return =>
        {
            return Err(RETURN_NEEDS_THE_MAC_KEY.into())
        }
        ApprovalSignature::SecurityKey {
            key_id,
            authenticator_data,
            signature,
        } => {
            let key = keys::active_keys(db, scope)
                .await
                .map_err(|error| error.to_string())?
                .into_iter()
                .find(|key| key.id.as_str() == key_id)
                .ok_or(inactive)?;
            verifier::verify(
                &key.credential_id,
                &key.public_key,
                key.algorithm(),
                &signed,
                &Assertion {
                    credential_id: key.credential_id.clone(),
                    authenticator_data: authenticator_data.clone(),
                    signature: signature.clone(),
                    protocol: Protocol::Ctap2,
                    attachment: Attachment::CrossPlatform,
                },
            )
            .map_err(|error| error.to_string())?;
            Proved::TouchOnly
        }
    };
    Ok(VerifiedApproval {
        terms: approval.terms.clone(),
        proved,
    })
}
