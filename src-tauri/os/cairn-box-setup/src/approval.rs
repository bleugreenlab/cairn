use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_common::{
    mac_key, mac_key_verification,
    operator_act::{
        self, Audience, CairnosBox, CairnosJoin, CairnosPairing, Challenge, EncodedAct,
    },
    remote_approval::{self, Shown},
    security_key::{self, PublicKey},
    security_key_verification,
};

use crate::wire::Sequence;
use crate::{Fingerprint, Paired};

pub const APPROVAL_LIFETIME: Duration = Duration::from_secs(600);

#[derive(Debug, thiserror::Error)]
pub enum ApprovalError {
    #[error("The approval is for another installation, setup, box or pairing mode")]
    Target,
    #[error("The approval keys for this pairing are already fixed")]
    KeysFixed,
    #[error("The approval challenge expired, was already used or does not match")]
    Challenge,
    #[error("Could not generate an approval challenge")]
    Random,
    #[error("The remote approval text or envelope does not match the act")]
    Envelope,
    #[error("The operator signature does not match a key fixed at pairing")]
    Signature,
    #[error(transparent)]
    Encoding(#[from] operator_act::EncodingError),
}

pub enum ApprovalKey {
    Mac {
        key_id: String,
        p256: PublicKey,
        mldsa65: Vec<u8>,
    },
    SecurityKey {
        credential_id: Vec<u8>,
        key: PublicKey,
    },
}

pub enum OperatorSignature<'a> {
    Mac {
        key_id: &'a str,
        signatures: &'a mac_key::Signatures,
    },
    SecurityKey(&'a security_key::Assertion),
}

pub enum ApprovalProof<'a> {
    Local(OperatorSignature<'a>),
    Remote {
        envelope: &'a Shown,
        signature: OperatorSignature<'a>,
    },
}

pub struct SignedApproval<'a> {
    pub ceremony_id: &'a str,
    pub installation_id: &'a str,
    pub act_challenge: Challenge<'a>,
    pub proof: ApprovalProof<'a>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChallengePurpose {
    Join,
    Install { digest: [u8; 32], sequence: u64 },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Authorized {
    Join,
    Install,
}

struct BoxChallenge {
    purpose: ChallengePurpose,
    channel: Arc<()>,
    bytes: [u8; 32],
    issued: Instant,
}

pub struct ApprovalSession {
    installation_id: String,
    setup_id: String,
    box_certificate: Fingerprint,
    orchestrator: Fingerprint,
    keys: Vec<ApprovalKey>,
    challenge: Option<BoxChallenge>,
    pub(crate) authorized: Option<Authorized>,
}

impl ApprovalSession {
    // WHY: the box takes a ticket only for an approval it verified itself, so its own record chooses where a resumed connection starts. A box without a session starts at Sequence::paired.
    pub fn resumed_sequence(&self) -> Sequence {
        match self.authorized {
            None => Sequence::paired(),
            Some(Authorized::Join) => Sequence::resumed_after_join_approval(),
            Some(Authorized::Install) => Sequence::resumed_after_proceed(),
        }
    }

    pub fn from_pairing<S>(
        paired: &Paired<S>,
        installation_id: String,
        setup_id: String,
        keys: Vec<ApprovalKey>,
    ) -> Result<Self, ApprovalError> {
        let box_certificate = paired.box_certificate.ok_or(ApprovalError::Target)?;
        if !paired.claim_approval_session() {
            return Err(ApprovalError::KeysFixed);
        }
        Ok(Self {
            installation_id,
            setup_id,
            box_certificate,
            orchestrator: paired.pin().peer,
            keys,
            challenge: None,
            authorized: None,
        })
    }

    pub fn issue_join_challenge<S>(
        &mut self,
        paired: &Paired<S>,
    ) -> Result<[u8; 32], ApprovalError> {
        self.check_connection(paired)?;
        self.issue_challenge(&paired.channel, ChallengePurpose::Join)
    }

    pub(crate) fn check_connection<S>(&self, paired: &Paired<S>) -> Result<(), ApprovalError> {
        if paired.pin().peer != self.orchestrator
            || paired.box_certificate != Some(self.box_certificate)
        {
            return Err(ApprovalError::Target);
        }
        Ok(())
    }

    pub(crate) fn issue_challenge(
        &mut self,
        channel: &Arc<()>,
        purpose: ChallengePurpose,
    ) -> Result<[u8; 32], ApprovalError> {
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes).map_err(|_| ApprovalError::Random)?;
        self.authorized = None;
        self.challenge = Some(BoxChallenge {
            purpose,
            channel: Arc::clone(channel),
            bytes,
            issued: Instant::now(),
        });
        Ok(bytes)
    }

    pub fn authorize_join<S>(
        &mut self,
        paired: &Paired<S>,
        act: &CairnosJoin<'_>,
        signed: SignedApproval<'_>,
    ) -> Result<(), ApprovalError> {
        self.check_connection(paired)?;
        let audience = self.audience(&act.target, signed.installation_id)?;
        let encoded = operator_act::encode_cairnos_join(act, audience, signed.act_challenge)?;
        self.consume_challenge(
            &paired.channel,
            act.target.box_challenge,
            ChallengePurpose::Join,
        )?;
        self.verify(&encoded, signed.ceremony_id, signed.proof)?;
        self.authorized = Some(Authorized::Join);
        Ok(())
    }

    pub(crate) fn audience(
        &self,
        target: &CairnosBox<'_>,
        installation_id: &str,
    ) -> Result<Audience<'_>, ApprovalError> {
        if installation_id != self.installation_id
            || target.setup_id != self.setup_id
            || target.box_key_fingerprint != &self.box_certificate
            || target.paired_by != CairnosPairing::SetupStick
        {
            return Err(ApprovalError::Target);
        }
        Ok(Audience {
            installation_id: &self.installation_id,
            rp_id: security_key::RP_ID,
        })
    }

    pub(crate) fn consume_challenge(
        &mut self,
        channel: &Arc<()>,
        expected: &[u8; 32],
        purpose: ChallengePurpose,
    ) -> Result<Instant, ApprovalError> {
        let challenge = self.challenge.take().ok_or(ApprovalError::Challenge)?;
        if &challenge.bytes != expected
            || !Arc::ptr_eq(&challenge.channel, channel)
            || challenge.purpose != purpose
            || challenge.issued.elapsed() >= APPROVAL_LIFETIME
        {
            return Err(ApprovalError::Challenge);
        }
        Ok(challenge.issued + APPROVAL_LIFETIME)
    }

    pub(crate) fn verify(
        &self,
        act: &EncodedAct,
        ceremony_id: &str,
        proof: ApprovalProof<'_>,
    ) -> Result<(), ApprovalError> {
        let act_hash = act.client_data_hash();
        let (hash, signature) = match proof {
            ApprovalProof::Local(signature) => (act_hash, signature),
            ApprovalProof::Remote {
                envelope,
                signature,
            } => {
                if envelope.installation_id != self.installation_id
                    || envelope.act_hash != act_hash
                    || envelope.text != act.summary
                    || envelope.enrollment_id.is_empty()
                    || remote_approval::check_text(&envelope.text).is_err()
                {
                    return Err(ApprovalError::Envelope);
                }
                (envelope.signed_hash(ceremony_id), signature)
            }
        };

        let matches = self.keys.iter().any(|key| match (&signature, key) {
            (
                OperatorSignature::Mac { key_id, signatures },
                ApprovalKey::Mac {
                    key_id: enrolled,
                    p256,
                    mldsa65,
                },
            ) => mac_key_verification::verify(
                &mac_key_verification::EnrolledMacKey {
                    key_id: enrolled,
                    p256,
                    mldsa65,
                },
                key_id,
                ceremony_id,
                &hash,
                signatures,
            )
            .is_ok(),
            (
                OperatorSignature::SecurityKey(assertion),
                ApprovalKey::SecurityKey { credential_id, key },
            ) => security_key_verification::verify(
                credential_id,
                key,
                key.algorithm(),
                &hash,
                assertion,
            )
            .is_ok(),
            _ => false,
        });
        if matches {
            Ok(())
        } else {
            Err(ApprovalError::Signature)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_and_misdirected_challenges_cannot_be_reused() {
        let mut state = ApprovalSession {
            installation_id: "installation".into(),
            setup_id: "setup".into(),
            box_certificate: [0; 32],
            orchestrator: [1; 32],
            keys: Vec::new(),
            challenge: None,
            authorized: None,
        };
        let original = Arc::new(());
        let resumed = Arc::new(());
        let pending = state
            .issue_challenge(&original, ChallengePurpose::Join)
            .unwrap();
        assert!(matches!(
            state.consume_challenge(&resumed, &pending, ChallengePurpose::Join),
            Err(ApprovalError::Challenge)
        ));
        let expired = state
            .issue_challenge(&original, ChallengePurpose::Join)
            .unwrap();
        state.challenge.as_mut().unwrap().issued -= APPROVAL_LIFETIME;
        assert!(matches!(
            state.consume_challenge(&original, &expired, ChallengePurpose::Join),
            Err(ApprovalError::Challenge)
        ));
        let fresh = state
            .issue_challenge(&original, ChallengePurpose::Join)
            .unwrap();
        assert!(state
            .consume_challenge(&original, &expired, ChallengePurpose::Join)
            .is_err());
        assert!(state
            .consume_challenge(&original, &fresh, ChallengePurpose::Join)
            .is_err());
    }
}
