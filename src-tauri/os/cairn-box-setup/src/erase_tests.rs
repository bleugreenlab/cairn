use std::fs::{self, File};
use std::io::{Read, Seek, Write};
use std::path::PathBuf;

use cairn_common::{
    mac_key::{self, Signatures},
    operator_act::{
        encode_cairnos_join, Audience, CairnosBox, CairnosDiskUse, CairnosJoin, CairnosPairing,
        CairnosRole, CairnosRoute, Challenge, EncodingError,
    },
    pq::sig::{SigAlg, SigningKey},
    remote_approval::Shown,
    security_key,
};
use p256::ecdsa::{signature::Signer, Signature};
use sha2::{Digest, Sha256};
use tokio::io::duplex;

use super::*;
use crate::approval::{ApprovalProof, OperatorSignature};
use crate::image::tests::verified_image_fixture;
use crate::pairing::tests::{identity, pair_with, stick_box_for, SETUP};
use crate::wire::{self, tests::ticket, PinnedKey};

const CEREMONY: &str = "approval-1";
const INSTALLATION: &str = "installation-1";
const MAC_ID: &str = "mac-key-1";
const SENTINEL: &[u8] = b"original disk bytes";

struct Mac {
    p256: p256::ecdsa::SigningKey,
    pq: SigningKey,
}

impl Mac {
    fn fixture() -> Self {
        Self {
            p256: p256::ecdsa::SigningKey::from_slice(&[13; 32]).unwrap(),
            pq: SigningKey::from_seed(SigAlg::MlDsa65, &[14; 32]).unwrap(),
        }
    }

    fn pinned(&self) -> PinnedKey {
        PinnedKey::Mac {
            key_id: MAC_ID.into(),
            p256: mac_key::p256_from_x963(
                self.p256.verifying_key().to_encoded_point(false).as_bytes(),
            )
            .unwrap(),
            mldsa65: self.pq.public_key(),
        }
    }

    fn sign(&self, hash: &[u8; 32]) -> Signatures {
        let message = mac_key::assertion_message(MAC_ID, CEREMONY, hash);
        let p256: Signature = self.p256.sign(&message);
        Signatures {
            p256: p256.to_der().as_bytes().to_vec(),
            mldsa65: self.pq.sign(&message).unwrap(),
        }
    }
}

fn security_assertion(signer: &SigningKey, hash: &[u8; 32]) -> security_key::Assertion {
    let mut data = Sha256::digest(security_key::RP_ID.as_bytes()).to_vec();
    data.extend_from_slice(&[1, 0, 0, 0, 0]);
    let message = [data.as_slice(), hash].concat();
    security_key::Assertion {
        credential_id: vec![73; 32],
        authenticator_data: data,
        signature: signer.sign(&message).unwrap(),
        protocol: security_key::Protocol::Ctap2,
        attachment: security_key::Attachment::CrossPlatform,
    }
}

struct DiskImage {
    path: PathBuf,
    replacement: Option<PathBuf>,
    duplicates: bool,
    opens: usize,
}

struct ImageHandle {
    file: File,
    swap: bool,
}

impl ExclusiveDisk for ImageHandle {
    fn read_descriptor(&mut self) -> io::Result<CairnosDisk<'_>> {
        let mut disk = disk_descriptor();
        disk.size_bytes = self.file.metadata()?.len();
        if self.swap {
            disk.wwn = Some("replacement");
        }
        Ok(disk)
    }
}

impl DiskAccess for DiskImage {
    type Exclusive = ImageHandle;

    fn open_exclusive(&mut self, _: &CairnosDisk<'_>) -> io::Result<Self::Exclusive> {
        self.opens += 1;
        let path = self.replacement.as_ref().unwrap_or(&self.path);
        let file = File::options().read(true).write(true).open(path)?;
        file.lock()?;
        Ok(ImageHandle {
            file,
            swap: self.replacement.is_some(),
        })
    }

    fn inventory_serials(&mut self) -> io::Result<Vec<String>> {
        let serials = if self.duplicates && self.opens > 0 {
            vec!["disk-a", "disk-a"]
        } else {
            vec!["disk-a"]
        };
        Ok(serials.into_iter().map(str::to_owned).collect())
    }
}

fn disk_descriptor() -> CairnosDisk<'static> {
    CairnosDisk {
        use_: CairnosDiskUse::System,
        model: "Disk A",
        serial: "disk-a",
        size_bytes: SENTINEL.len() as u64,
        wwn: Some("verified-a"),
    }
}

fn audience() -> Audience<'static> {
    Audience {
        installation_id: INSTALLATION,
        rp_id: security_key::RP_ID,
    }
}

fn ceremony() -> Challenge<'static> {
    Challenge {
        nonce: &[42; 32],
        issued_at_ms: 100,
        expires_at_ms: 6_000,
    }
}

fn signed_local(signatures: &Signatures) -> SignedApproval<'_> {
    SignedApproval {
        ceremony_id: CEREMONY,
        installation_id: INSTALLATION,
        act_challenge: ceremony(),
        proof: ApprovalProof::Local(mac_signature(signatures)),
    }
}

fn mac_signature(signatures: &Signatures) -> OperatorSignature<'_> {
    OperatorSignature::Mac {
        key_id: MAC_ID,
        signatures,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Local,
    Remote,
    SecurityKey,
    JoinProof,
    WrongText,
    NoProof,
    P256Only,
    SwappedDisk,
    DuplicateSerial,
    NoSystemDisk,
    WrongRole,
    WrongDigest,
    WrongSequence,
    WrongBox,
    Replay,
    Cancel,
    RemoteCancel,
    NotRecorded,
    ResumedWhileReady,
    NearlyExpired,
    Disconnect,
    RemovedBeforeReady,
    RemovedWhileReady,
    AnsweredTooLate,
}

struct TwoDisks {
    swapped: bool,
}

struct TwoDisksHandle(CairnosDisk<'static>);

const BUILDS: CairnosDisk<'static> = CairnosDisk {
    use_: CairnosDiskUse::Builds,
    model: "Disk B",
    serial: "disk-b",
    size_bytes: 2000,
    wwn: None,
};

impl ExclusiveDisk for TwoDisksHandle {
    fn read_descriptor(&mut self) -> io::Result<CairnosDisk<'_>> {
        Ok(self.0)
    }
}

impl DiskAccess for TwoDisks {
    type Exclusive = TwoDisksHandle;

    fn open_exclusive(&mut self, approved: &CairnosDisk<'_>) -> io::Result<Self::Exclusive> {
        let system = (approved.serial == "disk-a") != self.swapped;
        Ok(TwoDisksHandle(if system {
            disk_descriptor()
        } else {
            BUILDS
        }))
    }

    fn inventory_serials(&mut self) -> io::Result<Vec<String>> {
        Ok(vec!["disk-b".into(), "disk-a".into()])
    }
}

#[test]
fn the_writer_gets_each_disk_with_its_signed_use_whatever_order_it_was_sent_in() {
    let sent = [BUILDS, disk_descriptor()];
    let opened = open_approved(&mut TwoDisks { swapped: false }, &sent).unwrap();
    let given: Vec<_> = opened
        .iter()
        .map(|opened| (opened.disk_use, opened.disk.0.serial))
        .collect();
    assert_eq!(
        given,
        [
            (CairnosDiskUse::System, "disk-a"),
            (CairnosDiskUse::Builds, "disk-b")
        ]
    );
    assert!(matches!(
        open_approved(&mut TwoDisks { swapped: true }, &sent),
        Err(EraseError::Disks)
    ));
}

#[test]
fn an_answer_has_a_limit() {
    assert!(!AnswerBy::within(RECORD_WINDOW).passed());
    assert!(AnswerBy::within(Duration::ZERO).passed());
    let no_clock = AnswerBy {
        asked: None,
        within: RECORD_WINDOW,
    };
    assert!(no_clock.passed());
}

#[tokio::test(start_paused = true)]
async fn only_verified_install_permits_can_write_to_disk_images() {
    for case in [
        Case::Local,
        Case::Remote,
        Case::SecurityKey,
        Case::JoinProof,
        Case::WrongText,
        Case::NoProof,
        Case::P256Only,
        Case::SwappedDisk,
        Case::DuplicateSerial,
        Case::NoSystemDisk,
        Case::WrongRole,
        Case::WrongDigest,
        Case::WrongSequence,
        Case::WrongBox,
        Case::Replay,
        Case::Cancel,
        Case::RemoteCancel,
        Case::NotRecorded,
        Case::ResumedWhileReady,
        Case::NearlyExpired,
        Case::Disconnect,
        Case::RemovedBeforeReady,
        Case::RemovedWhileReady,
        Case::AnsweredTooLate,
    ] {
        let mac = Mac::fixture();
        let orchestrator = identity();
        let signer = SigningKey::from_seed(SigAlg::Ed25519, &[15; 32]).unwrap();
        let security_key = PinnedKey::SecurityKey {
            credential_id: vec![73; 32],
            key: security_key::PublicKey::Ed25519 {
                x: signer.public_key().try_into().unwrap(),
            },
        };
        let keys = vec![mac.pinned(), security_key];
        let endpoint = stick_box_for(&orchestrator, INSTALLATION, &keys);
        let (client, server) = pair_with(&orchestrator, &endpoint).await;
        let (mut client, offer) = client.unwrap();
        let box_fingerprint = offer.box_pin;
        let mut server = server.unwrap();
        let mut session =
            ApprovalSession::from_pairing(&server, INSTALLATION.into(), SETUP.into(), keys.clone())
                .unwrap();
        assert!(matches!(
            ApprovalSession::from_pairing(&server, INSTALLATION.into(), SETUP.into(), keys),
            Err(ApprovalError::KeysFixed)
        ));

        let image = verified_image_fixture();
        let box_challenge = session.issue_install_challenge(&server, &image).unwrap();
        let digest = *image.release().digest();
        let sequence = image.release().sequence();
        let erase = [disk_descriptor()];
        let builds_only = [CairnosDisk {
            use_: CairnosDiskUse::Builds,
            ..disk_descriptor()
        }];
        let mut act = CairnosInstall {
            target: CairnosBox {
                setup_id: SETUP,
                box_name: "test box",
                role: CairnosRole::Worker,
                box_key_fingerprint: &box_fingerprint,
                paired_by: CairnosPairing::SetupStick,
                box_challenge: &box_challenge,
                route: CairnosRoute::Tested,
                replaces: None,
            },
            image_channel: "stable",
            image_architecture: "amd64",
            image_version: "0.1.0",
            image_sequence: sequence,
            image_digest: &digest,
            erase: &erase,
        };
        let encoded = encode_cairnos_install(&act, audience(), ceremony(), &["disk-a"]).unwrap();
        let mut shown = Shown {
            installation_id: INSTALLATION.into(),
            enrollment_id: "enrolled-mac".into(),
            act_hash: encoded.client_data_hash(),
            text: encoded.summary,
        };
        if case == Case::WrongText {
            shown.text.push_str(" Different operator text.");
        }
        let hash = if matches!(case, Case::Remote | Case::WrongText) {
            shown.signed_hash(CEREMONY)
        } else {
            shown.act_hash
        };
        let mut signatures = mac.sign(&hash);
        if case == Case::JoinProof {
            let join = CairnosJoin {
                target: act.target,
                reported_image_version: act.image_version,
                reported_image_digest: act.image_digest,
                reported_system_disk: "disk-a",
            };
            signatures = mac.sign(
                &encode_cairnos_join(&join, audience(), ceremony())
                    .unwrap()
                    .client_data_hash(),
            );
        }
        let assertion = security_assertion(&signer, &hash);
        if matches!(case, Case::NoProof | Case::P256Only) {
            signatures.mldsa65.clear();
        }
        if case == Case::NoProof {
            signatures.p256.clear();
        }
        if case == Case::WrongRole {
            act.target.role = CairnosRole::OrchestratorLayout;
        }
        if case == Case::NoSystemDisk {
            act.erase = &builds_only;
        }
        if case == Case::WrongBox {
            act.target.box_key_fingerprint = &[1; 32];
        }
        if case == Case::WrongSequence {
            act.image_sequence += 1;
            signatures = mac.sign(
                &encode_cairnos_install(&act, audience(), ceremony(), &["disk-a"])
                    .unwrap()
                    .client_data_hash(),
            );
        }
        if case == Case::WrongDigest {
            act.image_digest = &[1; 32];
            signatures = mac.sign(
                &encode_cairnos_install(&act, audience(), ceremony(), &["disk-a"])
                    .unwrap()
                    .client_data_hash(),
            );
        }
        if case == Case::NearlyExpired {
            session.leave_challenge(ERASE_COUNTDOWN + PROCEED_TIMEOUT);
        }
        if case == Case::Replay {
            session
                .consume_challenge(&server.channel, &box_challenge, image_challenge(&image))
                .unwrap();
        }
        let proof = if matches!(case, Case::Remote | Case::WrongText) {
            ApprovalProof::Remote {
                envelope: &shown,
                signature: mac_signature(&signatures),
            }
        } else if case == Case::SecurityKey {
            ApprovalProof::Local(OperatorSignature::SecurityKey(&assertion))
        } else {
            ApprovalProof::Local(mac_signature(&signatures))
        };
        let temp = tempfile::tempdir().unwrap();
        let mut disk = DiskImage {
            path: temp.path().join("disk.img"),
            replacement: (case == Case::SwappedDisk).then(|| temp.path().join("replacement.img")),
            duplicates: case == Case::DuplicateSerial,
            opens: 0,
        };
        fs::write(&disk.path, SENTINEL).unwrap();
        if let Some(replacement) = &disk.replacement {
            fs::write(replacement, SENTINEL).unwrap();
        }

        let reaches_proceed = matches!(
            case,
            Case::Local
                | Case::Remote
                | Case::SecurityKey
                | Case::SwappedDisk
                | Case::DuplicateSerial
                | Case::RemoteCancel
                | Case::NotRecorded
                | Case::ResumedWhileReady
        );
        let pin = client.pin();
        let mut host_sequence = Sequence::install_approved();
        let decision = async {
            let waits = matches!(case, Case::RemovedWhileReady | Case::AnsweredTooLate);
            if reaches_proceed || waits {
                let ready = match await_erase_ready(&mut client, &mut host_sequence).await {
                    Ok(BeforeErase::Ready(ready)) => ready,
                    _ => panic!("the box is ready"),
                };
                if waits {
                    tokio::time::sleep(PROCEED_TIMEOUT + Duration::from_secs(1)).await;
                    let _ = ready.proceed(|_| async { Ok::<_, EraseError>(()) }).await;
                    let next = tokio::time::timeout(
                        Duration::from_secs(1),
                        wire::receive::<_, FromBox>(&mut client),
                    );
                    assert!(!matches!(next.await, Ok(Ok(_))));
                } else if case == Case::ResumedWhileReady {
                    let (left, right) = duplex(4096);
                    let (resumed, accepted) = tokio::join!(
                        crate::resume(left, &orchestrator, pin),
                        endpoint.accept(right)
                    );
                    assert!(resumed.is_err());
                    assert!(matches!(accepted, Err(PairingError::Busy)));
                    ready
                        .proceed(|_| async { Ok::<_, EraseError>(()) })
                        .await
                        .unwrap();
                } else if case == Case::RemoteCancel {
                    ready.cancel().await.unwrap();
                } else {
                    let recorded = ready
                        .proceed(|_| async {
                            if case == Case::NotRecorded {
                                Err(EraseError::Cancelled)
                            } else {
                                Ok(())
                            }
                        })
                        .await;
                    assert_eq!(recorded.is_ok(), case != Case::NotRecorded);
                }
            }
            if case == Case::RemovedBeforeReady {
                assert!(matches!(
                    await_erase_ready(&mut client, &mut host_sequence).await,
                    Ok(BeforeErase::StickRemoved)
                ));
            }
            drop(client);
        };
        let cancelled = async {
            match case {
                Case::Cancel => {}
                Case::RemovedBeforeReady => tokio::time::sleep(ERASE_COUNTDOWN / 2).await,
                Case::RemovedWhileReady => {
                    tokio::time::sleep(ERASE_COUNTDOWN + PROCEED_TIMEOUT / 2).await;
                }
                _ => std::future::pending::<()>().await,
            }
        };
        let mut box_sequence = Sequence::install_approved();
        let box_side = async {
            let result = authorize_erase(
                &mut session,
                EraseChannel {
                    paired: &mut server,
                    sequence: &mut box_sequence,
                },
                &act,
                SignedApproval {
                    ceremony_id: CEREMONY,
                    installation_id: INSTALLATION,
                    act_challenge: ceremony(),
                    proof,
                },
                image,
                &mut disk,
                cancelled,
            )
            .await;
            let removed = FromBox::StickRemoved {};
            match case {
                Case::RemovedBeforeReady => {
                    assert!(matches!(result, Err(EraseError::Cancelled)));
                    box_sequence.from_box(&removed).unwrap();
                    wire::send(&mut server, &removed).await.unwrap();
                }
                Case::RemovedWhileReady | Case::AnsweredTooLate => {
                    assert!(matches!(result, Err(EraseError::Unanswered)));
                    assert!(box_sequence.from_box(&removed).is_err());
                    assert!(wire::send(&mut server, &removed).await.is_err());
                    assert!(server.flush().await.is_err());
                    assert!(wire::receive::<_, wire::ToBox>(&mut server).await.is_err());
                }
                _ => {}
            }
            result
        };
        let (result, ()) = tokio::join!(box_side, decision);
        let no_permit = matches!(
            case,
            Case::SwappedDisk
                | Case::DuplicateSerial
                | Case::NotRecorded
                | Case::Disconnect
                | Case::RemovedWhileReady
                | Case::AnsweredTooLate
        );
        let report = session.unerased_report();
        assert_eq!(report.is_some(), no_permit);
        if let Some(report) = report {
            session.resumed_sequence().from_box(&report).unwrap();
            if matches!(case, Case::SwappedDisk | Case::DuplicateSerial) {
                box_sequence.from_box(&report).unwrap();
                host_sequence.from_box(&report).unwrap();
            }
        }
        if case == Case::RemovedWhileReady {
            session
                .resumed_sequence()
                .from_box(&FromBox::StickRemoved {})
                .unwrap();
        }
        assert!(session.resumed_sequence().to_box(&ticket()).is_err());
        let finished = session
            .resumed_sequence()
            .from_box(&FromBox::InstallComplete {});
        assert_eq!(finished.is_ok(), result.is_ok());
        match case {
            Case::Local | Case::Remote | Case::SecurityKey | Case::ResumedWhileReady => {
                for sequence in [&mut box_sequence, &mut host_sequence] {
                    assert!(sequence.from_box(&FromBox::StickRemoved {}).is_err());
                    sequence.from_box(&FromBox::InstallComplete {}).unwrap();
                    sequence.to_box(&ticket()).unwrap();
                }
                result
                    .unwrap()
                    .erase(|_, disks| {
                        assert_eq!(disks[0].disk_use, CairnosDiskUse::System);
                        let file = &mut disks[0].disk.file;
                        let mut original = [0; SENTINEL.len()];
                        file.read_exact(&mut original)?;
                        assert_eq!(original, SENTINEL);
                        file.rewind()?;
                        file.write_all(b"overwritten")
                    })
                    .unwrap();
                assert!(fs::read(&disk.path).unwrap().starts_with(b"overwritten"));
                assert_eq!(disk.opens, 1);
            }
            Case::SwappedDisk | Case::DuplicateSerial => {
                assert!(matches!(result, Err(EraseError::Disks)));
                assert_eq!(disk.opens, 1);
                assert_eq!(fs::read(&disk.path).unwrap(), SENTINEL);
                if let Some(replacement) = &disk.replacement {
                    assert_eq!(fs::read(replacement).unwrap(), SENTINEL);
                }
            }
            _ => {
                let error = result.err().unwrap();
                if case == Case::NearlyExpired {
                    assert!(matches!(
                        error,
                        EraseError::Approval(ApprovalError::Challenge)
                    ));
                }
                assert_eq!(
                    case == Case::NoSystemDisk,
                    matches!(
                        error,
                        EraseError::Approval(ApprovalError::Encoding(
                            EncodingError::SystemDiskCount
                        ))
                    )
                );
                assert_eq!(disk.opens, 0);
                assert_eq!(fs::read(&disk.path).unwrap(), SENTINEL);
            }
        }
        if matches!(case, Case::ResumedWhileReady | Case::NotRecorded) {
            let (left, right) = duplex(4096);
            let (resumed, accepted) = tokio::join!(
                crate::resume(left, &orchestrator, pin),
                endpoint.accept(right)
            );
            resumed.unwrap();
            accepted.unwrap();
        }
        if case == Case::JoinProof {
            let nonce = session.issue_join_challenge(&server).unwrap();
            let join = CairnosJoin {
                target: CairnosBox {
                    box_challenge: &nonce,
                    ..act.target
                },
                reported_image_version: act.image_version,
                reported_image_digest: act.image_digest,
                reported_system_disk: "disk-a",
            };
            let encoded = encode_cairnos_join(&join, audience(), ceremony()).unwrap();
            let signatures = mac.sign(&encoded.client_data_hash());
            let (left, right) = duplex(4096);
            let (client, resumed) = tokio::join!(
                crate::resume(left, &orchestrator, pin),
                endpoint.accept(right)
            );
            let _client = client.unwrap();
            let resumed = resumed.unwrap();
            assert!(matches!(
                session.authorize_join(&server, &join, signed_local(&signatures)),
                Err(ApprovalError::ConnectionReplaced)
            ));
            assert!(matches!(
                session.authorize_join(&resumed, &join, signed_local(&signatures)),
                Err(ApprovalError::Challenge)
            ));

            let fresh = session.issue_join_challenge(&resumed).unwrap();
            let join = CairnosJoin {
                target: CairnosBox {
                    box_challenge: &fresh,
                    ..join.target
                },
                ..join
            };
            let encoded = encode_cairnos_join(&join, audience(), ceremony()).unwrap();
            let fresh_signatures = mac.sign(&encoded.client_data_hash());
            assert!(session.resumed_sequence().to_box(&ticket()).is_err());
            session
                .authorize_join(&resumed, &join, signed_local(&fresh_signatures))
                .unwrap();
            session.resumed_sequence().to_box(&ticket()).unwrap();
            assert!(matches!(
                session.authorize_join(&resumed, &join, signed_local(&fresh_signatures)),
                Err(ApprovalError::Challenge)
            ));
            session.issue_join_challenge(&resumed).unwrap();
            assert!(session.resumed_sequence().to_box(&ticket()).is_err());
            assert_eq!(fs::read(&disk.path).unwrap(), SENTINEL);
        }
    }
}
