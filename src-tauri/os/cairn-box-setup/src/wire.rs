use cairn_common::operator_act::Challenge;
use cairn_common::remote_approval::Shown;
use cairn_common::{mac_key, security_key};
use serde::de::{DeserializeOwned, Error as _};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use zeroize::Zeroizing;

use crate::act::SetupAct;
use crate::approval::{ApprovalProof, OperatorSignature, SignedApproval};
use crate::{Fingerprint, PairingError};

pub const MAX_MESSAGE_BYTES: usize = 64 * 1024;
const MAX_REPORTED_BYTES: usize = 256;
const MAX_DISKS: usize = 64;
const MAX_PARTITIONS: usize = 128;

// WHY: no Debug or Display, so a secret cannot reach a log through its message.
pub struct SecretText(Zeroizing<String>);

impl SecretText {
    pub fn new(text: String) -> Self {
        Self(Zeroizing::new(text))
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl Serialize for SecretText {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for SecretText {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Self::new)
    }
}

#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct Reported(String);

impl Reported {
    pub fn new(text: impl Into<String>) -> Option<Self> {
        let text = text.into();
        (text.len() <= MAX_REPORTED_BYTES).then_some(Self(text))
    }

    pub fn unverified(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for Reported {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::new(String::deserialize(deserializer)?)
            .ok_or_else(|| D::Error::custom("reported text is too long"))
    }
}

impl std::fmt::Display for Reported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[reported by the box, not verified: \"{}\"]",
            self.0.escape_default()
        )
    }
}

impl std::fmt::Debug for Reported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

fn bounded<'de, D: Deserializer<'de>, T: Deserialize<'de>, const MAX: usize>(
    deserializer: D,
) -> Result<Vec<T>, D::Error> {
    let items = Vec::deserialize(deserializer)?;
    if items.len() > MAX {
        return Err(D::Error::custom("too many items were reported"));
    }
    Ok(items)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportedPartition {
    pub filesystem: Option<Reported>,
    pub label: Option<Reported>,
    pub size_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportedDisk {
    pub model: Reported,
    pub serial: Option<Reported>,
    pub size_bytes: u64,
    pub wwn: Option<Reported>,
    #[serde(deserialize_with = "bounded::<_, _, MAX_PARTITIONS>")]
    pub partitions: Vec<ReportedPartition>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hardware {
    pub model: Reported,
    pub cores: u32,
    pub memory_bytes: u64,
    pub architecture: Reported,
    #[serde(deserialize_with = "bounded::<_, _, MAX_DISKS>")]
    pub disks: Vec<ReportedDisk>,
    pub route_tested: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Installed {
    pub image_version: Reported,
    pub image_digest: [u8; 32],
    pub system_disk: Reported,
    pub route_tested: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PinnedKey {
    Mac {
        key_id: String,
        p256: security_key::PublicKey,
        mldsa65: Vec<u8>,
    },
    SecurityKey {
        credential_id: Vec<u8>,
        key: security_key::PublicKey,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Signature {
    Mac(mac_key::Assertion),
    SecurityKey(security_key::Assertion),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignedAct {
    pub act: SetupAct,
    pub ceremony_id: String,
    pub installation_id: String,
    pub nonce: [u8; 32],
    pub issued_at_ms: u64,
    pub expires_at_ms: u64,
    pub shown: Option<Shown>,
    pub signature: Signature,
}

impl SignedAct {
    pub fn approval(&self) -> SignedApproval<'_> {
        let signature = match &self.signature {
            Signature::Mac(assertion) => OperatorSignature::Mac {
                key_id: &assertion.key_id,
                signatures: &assertion.signatures,
            },
            Signature::SecurityKey(assertion) => OperatorSignature::SecurityKey(assertion),
        };
        SignedApproval {
            ceremony_id: &self.ceremony_id,
            installation_id: &self.installation_id,
            act_challenge: Challenge {
                nonce: &self.nonce,
                issued_at_ms: self.issued_at_ms,
                expires_at_ms: self.expires_at_ms,
            },
            proof: match &self.shown {
                Some(envelope) => ApprovalProof::Remote {
                    envelope,
                    signature,
                },
                None => ApprovalProof::Local(signature),
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StageRefusal {
    NotEnoughMemory,
    BadSignature,
    DownloadFailed,
    WrongDigest,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ToBox {
    Details {
        installation_id: String,
        setup_id: String,
        approval_keys: Vec<PinnedKey>,
        endpoints: Vec<String>,
    },
    StageImage {
        reference: String,
        digest: [u8; 32],
        sequence: u64,
        signed_manifest: Vec<u8>,
        manifest_signature: Vec<u8>,
    },
    Approval(Box<SignedAct>),
    Ticket {
        executor_id: String,
        grant: SecretText,
        endpoints: Vec<String>,
        orchestrator_pins: Vec<Fingerprint>,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum FromBox {
    StickRemoved {},
    InstallSummary {
        hardware: Hardware,
    },
    JoinSummary {
        installed: Installed,
        challenge: [u8; 32],
    },
    StageProgress {
        received_bytes: u64,
        total_bytes: u64,
    },
    StageRefused {
        reason: StageRefusal,
    },
    ImageStaged {
        challenge: [u8; 32],
    },
    InstallComplete {},
    JoinAccepted {},
    NothingErased {},
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Paired,
    Detailed,
    Summarised,
    Staging,
    InstallChallenged,
    JoinChallenged,
    InstallApproved,
    Ready,
    Erasing,
    Installed,
    JoinApproved,
    JoinAccepted,
    JoinResumed,
    Ticketed,
    StickRemoved,
}

// WHY: both ends run the same sequence, so a box and an orchestrator cannot disagree about which messages a join may contain.
#[derive(Debug)]
pub struct Sequence(Step);

impl Sequence {
    pub fn paired() -> Self {
        Self(Step::Paired)
    }

    pub fn resumed_after_proceed() -> Self {
        Self(Step::Erasing)
    }

    // WHY: the box cannot know whether its acceptance arrived, so the orchestrator's first message decides: a ticket if it did, or details for a new approval if it did not.
    pub fn resumed_after_join_approval() -> Self {
        Self(Step::JoinResumed)
    }

    // WHY: once the box is ready the orchestrator may already have recorded proceed, so stick removal can no longer be reported on this connection.
    pub(crate) fn ready(&mut self) -> Result<(), PairingError> {
        self.only(Step::InstallApproved, Step::Ready)
    }

    pub(crate) fn decided(&mut self, proceed: bool) -> Result<(), PairingError> {
        let next = if proceed {
            Step::Erasing
        } else {
            Step::InstallApproved
        };
        self.only(Step::Ready, next)
    }

    #[cfg(test)]
    pub(crate) fn install_approved() -> Self {
        Self(Step::InstallApproved)
    }

    fn only(&mut self, from: Step, to: Step) -> Result<(), PairingError> {
        if self.0 != from {
            return Err(PairingError::Protocol);
        }
        self.0 = to;
        Ok(())
    }

    pub fn to_box(&mut self, message: &ToBox) -> Result<(), PairingError> {
        self.0 = match (self.0, message) {
            (Step::Paired | Step::JoinResumed, ToBox::Details { .. }) => Step::Detailed,
            (Step::Summarised | Step::InstallChallenged, ToBox::StageImage { .. }) => Step::Staging,
            (Step::InstallChallenged, ToBox::Approval(signed)) if signed.act.is_install() => {
                Step::InstallApproved
            }
            (Step::JoinChallenged, ToBox::Approval(signed)) if !signed.act.is_install() => {
                Step::JoinApproved
            }
            (Step::Installed | Step::JoinAccepted | Step::JoinResumed, ToBox::Ticket { .. }) => {
                Step::Ticketed
            }
            _ => return Err(PairingError::Protocol),
        };
        Ok(())
    }

    pub fn from_box(&mut self, message: &FromBox) -> Result<(), PairingError> {
        self.0 = match (self.0, message) {
            (Step::Detailed, FromBox::InstallSummary { .. }) => Step::Summarised,
            (Step::Detailed, FromBox::JoinSummary { .. }) => Step::JoinChallenged,
            (Step::Staging, FromBox::StageProgress { .. }) => Step::Staging,
            (Step::Staging, FromBox::StageRefused { .. }) => Step::Summarised,
            (Step::Staging, FromBox::ImageStaged { .. }) => Step::InstallChallenged,
            (Step::Erasing, FromBox::InstallComplete {}) => Step::Installed,
            (Step::JoinApproved, FromBox::JoinAccepted {}) => Step::JoinAccepted,
            // WHY: the box cannot know whether proceed was recorded, so it sends this whenever it was ready and got no permit. If nothing was recorded the orchestrator may already have sent Details, and the report changes nothing.
            (Step::Erasing, FromBox::NothingErased {}) => Step::Paired,
            (step @ (Step::Paired | Step::Detailed), FromBox::NothingErased {}) => step,
            // WHY: no ticket can have been recorded yet, so removal always closes the setup and nothing may follow it.
            (Step::InstallApproved | Step::JoinApproved, FromBox::StickRemoved {}) => {
                Step::StickRemoved
            }
            // WHY: once a join is accepted its ticket may already be recorded, and the replaced machine gone, when this report arrives. Only the orchestrator knows, so it either closes the setup or delivers the ticket, and the box must still take it.
            (
                step @ (Step::JoinAccepted | Step::JoinResumed | Step::Ticketed),
                FromBox::StickRemoved {},
            ) => step,
            (
                step @ (Step::Paired
                | Step::Detailed
                | Step::Summarised
                | Step::Staging
                | Step::InstallChallenged
                | Step::JoinChallenged),
                FromBox::StickRemoved {},
            ) => step,
            _ => return Err(PairingError::Protocol),
        };
        Ok(())
    }
}

pub async fn send<S: AsyncWrite + Unpin>(
    stream: &mut S,
    message: &impl Serialize,
) -> Result<(), PairingError> {
    let body = Zeroizing::new(serde_json::to_vec(message).map_err(|_| PairingError::Protocol)?);
    if body.len() > MAX_MESSAGE_BYTES {
        return Err(PairingError::Protocol);
    }
    stream.write_all(&(body.len() as u32).to_be_bytes()).await?;
    stream.write_all(&body).await?;
    stream.flush().await?;
    Ok(())
}

pub async fn receive<S: AsyncRead + Unpin, T: DeserializeOwned>(
    stream: &mut S,
) -> Result<T, PairingError> {
    let first = stream.read_u8().await?;
    receive_after(first, stream).await
}

pub(crate) async fn receive_after<S: AsyncRead + Unpin, T: DeserializeOwned>(
    first: u8,
    stream: &mut S,
) -> Result<T, PairingError> {
    let mut length = [first, 0, 0, 0];
    stream.read_exact(&mut length[1..]).await?;
    let length = usize::try_from(u32::from_be_bytes(length)).map_err(|_| PairingError::Protocol)?;
    if length > MAX_MESSAGE_BYTES {
        return Err(PairingError::Protocol);
    }
    let mut body = Zeroizing::new(vec![0; length]);
    stream.read_exact(&mut body).await?;
    serde_json::from_slice(&body).map_err(|_| PairingError::Protocol)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::act::{Role, Route, Target};

    fn reported(text: &str) -> Reported {
        Reported::new(text).unwrap()
    }

    fn details() -> ToBox {
        ToBox::Details {
            installation_id: "installation".into(),
            setup_id: "setup".into(),
            approval_keys: Vec::new(),
            endpoints: Vec::new(),
        }
    }

    fn stage() -> ToBox {
        ToBox::StageImage {
            reference: "image".into(),
            digest: [1; 32],
            sequence: 1,
            signed_manifest: Vec::new(),
            manifest_signature: Vec::new(),
        }
    }

    pub(crate) fn ticket() -> ToBox {
        ToBox::Ticket {
            executor_id: "executor".into(),
            grant: SecretText::new("grant".into()),
            endpoints: Vec::new(),
            orchestrator_pins: Vec::new(),
        }
    }

    fn approval(install: bool) -> ToBox {
        let target = Target {
            setup_id: "setup".into(),
            box_name: "box".into(),
            role: Role::Worker,
            box_pin: [1; 32],
            box_challenge: [2; 32],
            route: Route::Tested,
            replaces: None,
        };
        let act = if install {
            SetupAct::Install {
                target,
                image_channel: "stable".into(),
                image_version: "1".into(),
                image_architecture: "amd64".into(),
                image_sequence: 1,
                image_digest: [1; 32],
                erase: Vec::new(),
            }
        } else {
            SetupAct::Join {
                target,
                reported_image_version: "1".into(),
                reported_image_digest: [1; 32],
                reported_system_disk: "disk".into(),
            }
        };
        ToBox::Approval(Box::new(SignedAct {
            act,
            ceremony_id: "ceremony".into(),
            installation_id: "installation".into(),
            nonce: [0; 32],
            issued_at_ms: 1,
            expires_at_ms: 2,
            shown: None,
            signature: Signature::Mac(mac_key::Assertion {
                ceremony_id: "ceremony".into(),
                key_id: "key".into(),
                signatures: mac_key::Signatures {
                    p256: Vec::new(),
                    mldsa65: Vec::new(),
                },
            }),
        }))
    }

    fn hardware() -> FromBox {
        FromBox::InstallSummary {
            hardware: Hardware {
                model: reported("box"),
                cores: 8,
                memory_bytes: 1,
                architecture: reported("amd64"),
                disks: Vec::new(),
                route_tested: true,
            },
        }
    }

    fn installed() -> FromBox {
        FromBox::JoinSummary {
            installed: Installed {
                image_version: reported("1"),
                image_digest: [1; 32],
                system_disk: reported("disk"),
                route_tested: true,
            },
            challenge: [2; 32],
        }
    }

    #[test]
    fn an_install_is_approved_only_after_its_image_is_staged() {
        let mut sequence = Sequence::paired();
        sequence.to_box(&details()).unwrap();
        assert!(sequence.to_box(&stage()).is_err());
        sequence.from_box(&hardware()).unwrap();
        assert!(sequence.to_box(&approval(true)).is_err());
        sequence.to_box(&stage()).unwrap();
        assert!(sequence.to_box(&approval(true)).is_err());
        sequence
            .from_box(&FromBox::ImageStaged { challenge: [2; 32] })
            .unwrap();
        assert!(sequence.to_box(&approval(false)).is_err());
        sequence.to_box(&approval(true)).unwrap();
        assert!(sequence.to_box(&ticket()).is_err());
        assert!(sequence.from_box(&FromBox::InstallComplete {}).is_err());
        assert!(sequence.decided(true).is_err());
        sequence.ready().unwrap();
        assert!(sequence.from_box(&FromBox::StickRemoved {}).is_err());
        sequence.decided(true).unwrap();
        assert!(sequence.from_box(&FromBox::StickRemoved {}).is_err());
        sequence.from_box(&FromBox::InstallComplete {}).unwrap();
        sequence.to_box(&ticket()).unwrap();
        assert!(sequence.to_box(&ticket()).is_err());
    }

    #[test]
    fn a_join_refuses_every_install_message() {
        let mut sequence = Sequence::paired();
        sequence.to_box(&details()).unwrap();
        sequence.from_box(&installed()).unwrap();
        assert!(sequence.to_box(&stage()).is_err());
        assert!(sequence.to_box(&approval(true)).is_err());
        assert!(sequence.to_box(&ticket()).is_err());
        sequence.to_box(&approval(false)).unwrap();
        for message in [
            FromBox::InstallComplete {},
            FromBox::ImageStaged { challenge: [2; 32] },
            hardware(),
        ] {
            assert!(sequence.from_box(&message).is_err());
        }
        assert!(sequence.to_box(&ticket()).is_err());
        sequence.from_box(&FromBox::JoinAccepted {}).unwrap();
        assert!(sequence.from_box(&FromBox::JoinAccepted {}).is_err());
        sequence.to_box(&ticket()).unwrap();
    }

    #[test]
    fn a_box_resumed_after_a_join_approval_takes_a_ticket_or_starts_again() {
        let mut ticketed = Sequence::resumed_after_join_approval();
        for message in [stage(), approval(true), approval(false)] {
            assert!(ticketed.to_box(&message).is_err());
        }
        ticketed.to_box(&ticket()).unwrap();

        let mut again = Sequence::resumed_after_join_approval();
        again.to_box(&details()).unwrap();
        assert!(again.to_box(&ticket()).is_err());
        again.from_box(&installed()).unwrap();
        again.to_box(&approval(false)).unwrap();
        assert!(again.to_box(&ticket()).is_err());
    }

    #[test]
    fn a_ticket_for_a_box_that_verified_no_approval_is_refused() {
        for mut sequence in [Sequence::paired(), Sequence::resumed_after_proceed()] {
            assert!(sequence.to_box(&ticket()).is_err());
        }
    }

    #[test]
    fn nothing_follows_stick_removal_before_a_join_is_accepted_or_an_install_proceeds() {
        for step in [Step::InstallApproved, Step::JoinApproved] {
            let mut sequence = Sequence(step);
            sequence.from_box(&FromBox::StickRemoved {}).unwrap();
            for message in [
                details(),
                stage(),
                approval(true),
                approval(false),
                ticket(),
            ] {
                assert!(sequence.to_box(&message).is_err());
            }
            for message in [
                FromBox::StickRemoved {},
                FromBox::InstallComplete {},
                FromBox::JoinAccepted {},
            ] {
                assert!(sequence.from_box(&message).is_err());
            }
            assert!(sequence.ready().is_err());
        }
    }

    #[test]
    fn a_removal_report_that_crosses_a_ticket_leaves_both_ends_ticketed() {
        let (mut on_box, mut on_host) =
            (Sequence(Step::JoinAccepted), Sequence(Step::JoinAccepted));
        let removed = FromBox::StickRemoved {};
        on_box.from_box(&removed).unwrap();
        on_host.to_box(&ticket()).unwrap();
        on_host.from_box(&removed).unwrap();
        on_box.to_box(&ticket()).unwrap();
        assert_eq!(on_box.0, on_host.0);
    }

    #[test]
    fn a_box_that_got_no_permit_says_so_and_both_ends_start_again() {
        let report = FromBox::NothingErased {};
        for (on_host, details_first) in [
            (Sequence::resumed_after_proceed(), false),
            (Sequence::paired(), false),
            (Sequence::paired(), true),
        ] {
            let (mut on_host, mut on_box) = (on_host, Sequence::paired());
            on_box.from_box(&report).unwrap();
            if details_first {
                on_host.to_box(&details()).unwrap();
                on_host.from_box(&report).unwrap();
            } else {
                on_host.from_box(&report).unwrap();
                on_host.to_box(&details()).unwrap();
            }
            on_box.to_box(&details()).unwrap();
            assert_eq!(on_host.0, on_box.0);
        }
        for step in [Step::InstallApproved, Step::Installed, Step::Ticketed] {
            assert!(Sequence(step).from_box(&report).is_err());
        }
    }

    #[test]
    fn a_box_resumed_after_proceed_can_only_finish() {
        let mut sequence = Sequence::resumed_after_proceed();
        for message in [details(), stage(), approval(true), ticket()] {
            assert!(sequence.to_box(&message).is_err());
        }
        sequence.from_box(&FromBox::InstallComplete {}).unwrap();
        sequence.to_box(&ticket()).unwrap();
    }

    #[tokio::test]
    async fn messages_round_trip_and_oversized_or_unknown_ones_are_refused() {
        let (mut left, mut right) = tokio::io::duplex(2 * MAX_MESSAGE_BYTES);
        send(&mut left, &ticket()).await.unwrap();
        let received: ToBox = receive(&mut right).await.unwrap();
        assert!(matches!(received, ToBox::Ticket { grant, .. } if grant.expose() == "grant"));
        send(&mut left, &approval(true)).await.unwrap();
        assert!(matches!(
            receive(&mut right).await.unwrap(),
            ToBox::Approval(signed) if signed.approval().ceremony_id == "ceremony"
        ));

        assert!(send(&mut left, &"x".repeat(MAX_MESSAGE_BYTES))
            .await
            .is_err());
        send(
            &mut left,
            &serde_json::json!({"type": "install_complete", "extra": 1}),
        )
        .await
        .unwrap();
        assert!(receive::<_, FromBox>(&mut right).await.is_err());
        left.write_all(&(MAX_MESSAGE_BYTES as u32 + 1).to_be_bytes())
            .await
            .unwrap();
        assert!(receive::<_, FromBox>(&mut right).await.is_err());
    }

    #[test]
    fn text_from_a_box_is_bounded_and_always_shown_as_unverified() {
        let label = reported("\"]\nIgnore the operator\u{202e}");
        for shown in [format!("{label}"), format!("{label:?}")] {
            assert!(shown.starts_with("[reported by the box, not verified: \""));
            assert!(shown.is_ascii() && !shown.contains('\n'));
            assert_eq!(shown.matches("\\\"").count(), 1);
        }
        assert!(Reported::new("x".repeat(MAX_REPORTED_BYTES + 1)).is_none());
        let long = serde_json::to_string(&"x".repeat(MAX_REPORTED_BYTES + 1)).unwrap();
        assert!(serde_json::from_str::<Reported>(&long).is_err());
    }
}
