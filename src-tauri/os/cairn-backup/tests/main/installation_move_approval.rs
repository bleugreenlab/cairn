use base64::{engine::general_purpose::STANDARD, Engine};
use cairn_backup::installation_move::approval::{
    approve, load, verify, ApprovalSignature, Proved, SignedApproval, APPROVE_COMMAND,
};
use cairn_backup::installation_move::steps::{
    authorize_install, authorize_release, confirm_on_target, InstallStep, ReleaseStep,
    TargetConfirmation,
};
use cairn_backup::installation_move::BuildIdentity;
use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
    KeyBacking, KeyBackingEvidence, PrincipalRef, VerificationMethod, VerificationRecord,
    VerificationStatus, VerificationStrength, DEVICE_OWNER_AUTHENTICATION_ISSUER,
};
use cairn_common::installation_move::{
    BoxOffer, MoveDirection, MoveTerms, MovedSnapshot, RELEASE_WINDOW_MS,
};
use cairn_common::security_key::ActAssertion;
use cairn_core::security::security_key_acts::test_authenticator::{assert_over, enroll};
use cairn_core::security::security_key_acts::test_mac_key::TestMacKey;
use cairn_core::security::security_key_acts::{
    now_ms, prepare_operator_act, IssuedChallenge, PresentedProof, Signer,
    DESKTOP_OPERATOR_CREDENTIAL_REF,
};
use cairn_core_base::storage::migrated_test_db;
use cairn_db::storage::installation_moves;
use cairn_db::storage::security_keys::{self as keys, SecurityKeyId, SecurityKeyScope};
use cairn_db::storage::LocalDb;

const INSTALLATION: &str = "install-1";
const ENROLLMENT: &str = "remote-1";

fn scope() -> SecurityKeyScope {
    SecurityKeyScope::new(INSTALLATION, DESKTOP_OPERATOR_CREDENTIAL_REF).unwrap()
}

fn machine() -> PrincipalRef {
    PrincipalRef::Machine {
        device_id: "test-device".into(),
    }
}

fn desktop(method: VerificationMethod) -> AppearanceSnapshot {
    let device_owner = method == VerificationMethod::DeviceOwnerAuthentication;
    let record = VerificationRecord::new(
        method,
        VerificationStatus::Verified,
        device_owner.then(|| DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
        None,
        None,
        Some(CredentialRef::new(DESKTOP_OPERATOR_CREDENTIAL_REF).unwrap()),
        VerificationStrength::new("local_shared_secret").unwrap(),
        5,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: "test-device".into(),
        },
        record,
        5,
        None,
    )
    .unwrap();
    AppearanceSnapshot::new(machine(), evidence, vec![], None).unwrap()
}

fn remote() -> AppearanceSnapshot {
    let record = VerificationRecord::enrolled_device_credential(
        ENROLLMENT.into(),
        "1".into(),
        CredentialRef::new("remote-client:remote-1").unwrap(),
        KeyBackingEvidence::new(KeyBacking::OsBacked, KeyBacking::OsBacked),
        5,
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::RemoteClient,
        Address::Device {
            enrollment_id: ENROLLMENT.into(),
        },
        record,
        5,
        None,
    )
    .unwrap();
    AppearanceSnapshot::new(machine(), evidence, vec![], None).unwrap()
}

fn terms(direction: MoveDirection) -> MoveTerms {
    MoveTerms {
        move_id: "move-1".into(),
        direction,
        target_name: "halo".into(),
        target_home: "/home/cairn-orch/.cairn".into(),
        source_machine: "mac-1".into(),
        source_home: "/Users/op/.cairn".into(),
        offer: BoxOffer {
            recipient_key: STANDARD.encode([7u8; cairn_common::pq::xwing_hpke::PUBLIC_KEY_BYTES]),
            gui_certificate_pin: "c".repeat(64),
        },
        ssh_host_key_fingerprints: vec!["SHA256:host".into()],
        release_by_ms: now_ms() + RELEASE_WINDOW_MS - 60_000,
        snapshot: MovedSnapshot {
            snapshot_id: "20261229T120000Z-0a1b2c".into(),
            manifest_sha256: "e".repeat(64),
        },
    }
}

struct Rig {
    db: LocalDb,
    mac: TestMacKey,
    mac_id: SecurityKeyId,
}

async fn rig(name: &str) -> Rig {
    let db = migrated_test_db(name).await;
    let owner = desktop(VerificationMethod::DeviceOwnerAuthentication);
    let mac = TestMacKey::new(7);
    let mac_id = mac.enroll(&db, &scope(), &owner).await;
    enroll(&db, &scope(), &owner).await;
    db.execute(
        "INSERT INTO executor_enrollments
         (device_kind, enrolled_endpoint_id, device_id, runner_device_id, credential_hash,
          enrolled_at, updated_at, expires_at, enrolling_principal, remote_display_name,
          remote_public_key, remote_asserted_key_backing, credential_generation)
         VALUES ('remote_client', ?1, ?1, ?2, 'test', 1, 1, ?3, ?4, 'Mac', 'key', 'os_backed', 1)",
        (
            ENROLLMENT,
            INSTALLATION,
            now_ms() / 1000 + 3600,
            serde_json::to_string(&machine()).unwrap(),
        ),
    )
    .await
    .unwrap();
    Rig { db, mac, mac_id }
}

impl Rig {
    async fn sign(
        &self,
        terms: &MoveTerms,
        signer: Signer,
        template: &AppearanceSnapshot,
        counter: u32,
    ) -> PresentedProof {
        let (challenge, _) = prepare_operator_act(
            &self.db,
            &scope(),
            signer,
            template,
            APPROVE_COMMAND,
            |id, issued, expires| terms.encode(INSTALLATION, id.as_str(), issued, expires),
        )
        .await
        .unwrap();
        match challenge {
            IssuedChallenge::MacKey(challenge) => {
                PresentedProof::MacKey(self.mac.answer(&challenge))
            }
            IssuedChallenge::SecurityKey(challenge) => ActAssertion {
                assertion: assert_over(&challenge.client_data_hash, counter),
                ceremony_id: challenge.ceremony_id,
            }
            .into(),
        }
    }

    async fn approved(
        &self,
        terms: &MoveTerms,
        signer: Signer,
        template: &AppearanceSnapshot,
    ) -> SignedApproval {
        let presented = self.sign(terms, signer, template, 5).await;
        approve(&self.db, &scope(), &presented, template, terms, true)
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn every_signature_form_verifies_again_from_the_database_alone() {
    let local = desktop(VerificationMethod::DesktopCredential);
    for (name, direction, signer, template, proved) in [
        (
            "mac",
            MoveDirection::Outbound,
            Signer::MacKey,
            &local,
            Proved::UserVerified,
        ),
        (
            "fido",
            MoveDirection::Outbound,
            Signer::SecurityKey,
            &local,
            Proved::TouchOnly,
        ),
        (
            "remote",
            MoveDirection::Return,
            Signer::MacKey,
            &remote(),
            Proved::UserVerified,
        ),
    ] {
        let rig = rig(&format!("move-approval-{name}")).await;
        let terms = terms(direction);
        let approval = rig.approved(&terms, signer, template).await;
        assert_eq!(
            approval.remote.is_some(),
            direction == MoveDirection::Return
        );

        let loaded = load(&rig.db, &scope(), "move-1").await.unwrap().unwrap();
        assert_eq!(loaded, approval, "{name}");
        let carried: SignedApproval =
            serde_json::from_slice(&serde_json::to_vec(&loaded).unwrap()).unwrap();
        let verified = verify(&rig.db, &scope(), &carried).await.unwrap();
        assert_eq!((verified.terms, verified.proved), (terms, proved), "{name}");
    }
}

#[tokio::test]
async fn a_changed_approval_or_a_revoked_key_no_longer_counts() {
    let local = desktop(VerificationMethod::DesktopCredential);
    let rig = rig("move-approval-changed").await;
    let approval = rig
        .approved(&terms(MoveDirection::Return), Signer::MacKey, &remote())
        .await;
    type Edit = fn(&mut SignedApproval);
    let edits: Vec<(&str, Edit)> = vec![
        ("move", |a| a.terms.move_id = "move-2".into()),
        ("direction", |a| a.terms.direction = MoveDirection::Outbound),
        ("name", |a| a.terms.target_name = "other".into()),
        ("target home", |a| a.terms.target_home = "/tmp/x".into()),
        ("machine", |a| a.terms.source_machine = "mac-2".into()),
        ("source home", |a| a.terms.source_home = "/tmp/y".into()),
        ("recipient", |a| {
            a.terms.offer.recipient_key =
                STANDARD.encode([8u8; cairn_common::pq::xwing_hpke::PUBLIC_KEY_BYTES])
        }),
        ("pin", |a| {
            a.terms.offer.gui_certificate_pin = "d".repeat(64)
        }),
        ("host key", |a| {
            a.terms.ssh_host_key_fingerprints = vec!["SHA256:other".into()]
        }),
        ("deadline", |a| a.terms.release_by_ms += 1),
        ("snapshot", |a| a.terms.snapshot.snapshot_id.push('0')),
        ("manifest", |a| {
            a.terms.snapshot.manifest_sha256 = "f".repeat(64)
        }),
        ("installation", |a| a.installation_id = "install-2".into()),
        ("ceremony", |a| {
            a.ceremony_id = format!("skc_{}", "0".repeat(32))
        }),
        ("issued", |a| a.issued_at_ms += 1),
        ("expires", |a| a.expires_at_ms += 1),
        ("envelope", |a| a.remote = None),
        ("device", |a| {
            a.remote.as_mut().unwrap().enrollment_id = "remote-2".into()
        }),
        ("words", |a| a.remote.as_mut().unwrap().text.push('.')),
        ("classical signature", |a| {
            if let ApprovalSignature::MacKey { p256, .. } = &mut a.signature {
                *p256.last_mut().unwrap() ^= 1;
            }
        }),
        ("post-quantum signature", |a| {
            if let ApprovalSignature::MacKey { mldsa65, .. } = &mut a.signature {
                mldsa65[0] ^= 1;
            }
        }),
    ];
    for (what, edit) in edits {
        let mut changed = approval.clone();
        edit(&mut changed);
        assert_ne!(changed, approval, "{what}");
        assert!(verify(&rig.db, &scope(), &changed).await.is_err(), "{what}");
    }

    verify(&rig.db, &scope(), &approval).await.unwrap();
    TestMacKey::revoke(&rig.db, &scope(), &rig.mac_id).await;
    let refusal = verify(&rig.db, &scope(), &approval).await.unwrap_err();
    assert!(refusal.contains("no longer active"), "{refusal}");

    let terms = terms(MoveDirection::Outbound);
    let approval = rig.approved(&terms, Signer::SecurityKey, &local).await;
    verify(&rig.db, &scope(), &approval).await.unwrap();
    let ApprovalSignature::SecurityKey { key_id, .. } = &approval.signature else {
        panic!("a security key signed");
    };
    let (id, owner) = (
        SecurityKeyId::parse(key_id).unwrap(),
        desktop(VerificationMethod::DeviceOwnerAuthentication),
    );
    rig.db
        .write(move |conn| {
            let (id, owner) = (id.clone(), owner.clone());
            Box::pin(async move {
                keys::revoke_conn(conn, &scope(), &id, owner.principal(), &owner, now_ms()).await
            })
        })
        .await
        .unwrap();
    let refusal = verify(&rig.db, &scope(), &approval).await.unwrap_err();
    assert!(refusal.contains("no longer active"), "{refusal}");
}

#[tokio::test]
async fn a_key_whose_forced_removal_came_due_during_the_move_approves_nothing() {
    use cairn_db::storage::mac_keys::{
        request_forced_removal_conn, ForcedRemovalRequest, FORCED_REMOVAL_COOLDOWN_MS,
    };

    let local = desktop(VerificationMethod::DesktopCredential);
    for new_approval in [true, false] {
        let rig = rig(&format!("move-approval-due-removal-{new_approval}")).await;
        let terms = terms(MoveDirection::Outbound);
        let approval = rig.approved(&terms, Signer::MacKey, &local).await;
        let signed = rig.sign(&terms, Signer::MacKey, &local, 5).await;
        let (id, owner) = (
            rig.mac_id.clone(),
            desktop(VerificationMethod::DeviceOwnerAuthentication),
        );
        let asked = now_ms() - FORCED_REMOVAL_COOLDOWN_MS - 1;
        let request = rig
            .db
            .write(move |conn| {
                let (id, owner) = (id.clone(), owner.clone());
                Box::pin(async move {
                    request_forced_removal_conn(
                        conn,
                        &scope(),
                        &id,
                        owner.principal(),
                        &owner,
                        asked,
                    )
                    .await
                })
            })
            .await
            .unwrap();
        assert!(matches!(request, ForcedRemovalRequest::Requested { .. }));

        if new_approval {
            assert!(approve(&rig.db, &scope(), &signed, &local, &terms, true)
                .await
                .is_err());
        } else {
            let refusal = verify(&rig.db, &scope(), &approval).await.unwrap_err();
            assert!(refusal.contains("no longer active"), "{refusal}");
        }
        let completed = rig
            .db
            .query_opt_i64(
                "SELECT COUNT(*) FROM mac_key_forced_removals WHERE state='completed'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(completed, Some(1), "new approval: {new_approval}");
    }
}

fn build(commit: Option<&str>) -> BuildIdentity {
    BuildIdentity::of("1.0.0", commit)
}

#[tokio::test]
async fn an_approval_counts_only_in_the_direction_it_was_signed_for() {
    let local = desktop(VerificationMethod::DesktopCredential);
    for (signed, asked) in [
        (MoveDirection::Outbound, MoveDirection::Return),
        (MoveDirection::Return, MoveDirection::Outbound),
    ] {
        let rig = rig(&format!("move-direction-{}", signed.as_str())).await;
        let terms = terms(signed);
        let approval = rig.approved(&terms, Signer::MacKey, &local).await;
        let step = |direction| InstallStep {
            move_id: "move-1",
            direction,
            offer: &terms.offer,
            snapshot: &terms.snapshot,
            target_home: &terms.target_home,
        };
        let refusal = authorize_install(&rig.db, &scope(), &approval, &step(asked))
            .await
            .unwrap_err();
        assert!(refusal.contains("other direction"), "{refusal}");
        authorize_install(&rig.db, &scope(), &approval, &step(signed))
            .await
            .unwrap();

        let mut turned = approval.clone();
        turned.terms.direction = asked;
        assert!(
            verify(&rig.db, &scope(), &turned).await.is_err(),
            "the direction is signed"
        );
    }
}

#[tokio::test]
async fn release_needs_the_approved_step_and_the_targets_own_yes() {
    let local = desktop(VerificationMethod::DesktopCredential);
    let rig = rig("move-release-step").await;
    let terms = terms(MoveDirection::Outbound);
    let approval = rig.approved(&terms, Signer::MacKey, &local).await;
    let ours = build(Some("commit"));
    let install = InstallStep {
        move_id: "move-1",
        direction: MoveDirection::Outbound,
        offer: &terms.offer,
        snapshot: &terms.snapshot,
        target_home: &terms.target_home,
    };
    let yes = confirm_on_target(&rig.db, &scope(), &approval, &install, &ours, now_ms())
        .await
        .unwrap();
    assert!(confirm_on_target(
        &rig.db,
        &scope(),
        &approval,
        &install,
        &ours,
        terms.release_by_ms
    )
    .await
    .unwrap_err()
    .contains("has passed"));

    let step = || ReleaseStep {
        move_id: "move-1",
        direction: MoveDirection::Outbound,
        offer: &terms.offer,
        snapshot: &terms.snapshot,
        source_machine: "mac-1",
        source_home: "/Users/op/.cairn",
        build: &ours,
        confirmation: &yes,
        now_ms: now_ms(),
    };
    assert_eq!(
        authorize_release(&rig.db, &scope(), step()).await.unwrap(),
        approval
    );

    let mut other_offer = terms.offer.clone();
    other_offer.gui_certificate_pin = "d".repeat(64);
    let exported_again = MovedSnapshot {
        snapshot_id: "20261229T130000Z-0a1b2c".into(),
        ..terms.snapshot.clone()
    };
    let changed_copy = MovedSnapshot {
        manifest_sha256: "f".repeat(64),
        ..terms.snapshot.clone()
    };
    let (other_build, unnamed) = (build(Some("another")), build(None));
    let unconfirmed = TargetConfirmation {
        approval_sha256: "0".repeat(64),
        build: ours.clone(),
    };
    let unnamed_yes = TargetConfirmation {
        build: unnamed.clone(),
        ..yes.clone()
    };
    for (step, why) in [
        (
            ReleaseStep {
                move_id: "move-2",
                ..step()
            },
            "has not been approved",
        ),
        (
            ReleaseStep {
                direction: MoveDirection::Return,
                ..step()
            },
            "other direction",
        ),
        (
            ReleaseStep {
                offer: &other_offer,
                ..step()
            },
            "not the ones that were approved",
        ),
        (
            ReleaseStep {
                snapshot: &exported_again,
                ..step()
            },
            "Abandon this move",
        ),
        (
            ReleaseStep {
                source_machine: "mac-2",
                ..step()
            },
            "not this one",
        ),
        (
            ReleaseStep {
                source_home: "/tmp",
                ..step()
            },
            "not this one",
        ),
        (
            ReleaseStep {
                now_ms: terms.release_by_ms,
                ..step()
            },
            "has passed",
        ),
        (
            ReleaseStep {
                build: &other_build,
                ..step()
            },
            "same Cairn build",
        ),
        (
            ReleaseStep {
                build: &unnamed,
                confirmation: &unnamed_yes,
                ..step()
            },
            "same Cairn build",
        ),
        (
            ReleaseStep {
                confirmation: &unconfirmed,
                ..step()
            },
            "has not confirmed",
        ),
    ] {
        let refusal = authorize_release(&rig.db, &scope(), step)
            .await
            .unwrap_err();
        assert!(refusal.contains(why), "{refusal}");
    }

    for (step, why) in [
        (
            InstallStep {
                move_id: "move-2",
                ..install
            },
            "not move move-2",
        ),
        (
            InstallStep {
                direction: MoveDirection::Return,
                ..install
            },
            "other direction",
        ),
        (
            InstallStep {
                offer: &other_offer,
                ..install
            },
            "not the ones that were approved",
        ),
        (
            InstallStep {
                snapshot: &changed_copy,
                ..install
            },
            "Abandon this move",
        ),
        (
            InstallStep {
                target_home: "/tmp",
                ..install
            },
            "not /tmp",
        ),
    ] {
        let refusal = authorize_install(&rig.db, &scope(), &approval, &step)
            .await
            .unwrap_err();
        assert!(refusal.contains(why), "{refusal}");
    }

    TestMacKey::revoke(&rig.db, &scope(), &rig.mac_id).await;
    assert!(authorize_release(&rig.db, &scope(), step())
        .await
        .unwrap_err()
        .contains("no longer active"));
    assert!(authorize_install(&rig.db, &scope(), &approval, &install)
        .await
        .unwrap_err()
        .contains("no longer active"));
}

#[tokio::test]
async fn a_touch_without_its_recorded_local_check_releases_nothing() {
    let local = desktop(VerificationMethod::DesktopCredential);
    let rig = rig("move-release-touch").await;
    let terms = terms(MoveDirection::Outbound);
    let approval = rig.approved(&terms, Signer::SecurityKey, &local).await;
    let ours = build(Some("commit"));
    let install = InstallStep {
        move_id: "move-1",
        direction: MoveDirection::Outbound,
        offer: &terms.offer,
        snapshot: &terms.snapshot,
        target_home: &terms.target_home,
    };
    let yes = confirm_on_target(&rig.db, &scope(), &approval, &install, &ours, now_ms())
        .await
        .unwrap();
    let step = || ReleaseStep {
        move_id: "move-1",
        direction: MoveDirection::Outbound,
        offer: &terms.offer,
        snapshot: &terms.snapshot,
        source_machine: "mac-1",
        source_home: "/Users/op/.cairn",
        build: &ours,
        confirmation: &yes,
        now_ms: now_ms(),
    };
    authorize_release(&rig.db, &scope(), step()).await.unwrap();

    let mut event = installation_moves::list(&rig.db, "move-1")
        .await
        .unwrap()
        .pop()
        .unwrap();
    event.id = "without-local-check".into();
    event.detail["localCheck"] = false.into();
    installation_moves::record(&rig.db, &event).await.unwrap();
    let refusal = authorize_release(&rig.db, &scope(), step())
        .await
        .unwrap_err();
    assert!(refusal.contains("only a security key's touch"), "{refusal}");
}

#[tokio::test]
async fn a_move_is_approved_only_by_the_signer_its_direction_allows_and_only_once() {
    let local = desktop(VerificationMethod::DesktopCredential);
    let rig = rig("move-approval-refusals").await;
    let (away, back) = (terms(MoveDirection::Outbound), terms(MoveDirection::Return));
    for (terms, signer, template, local_check, why) in [
        (
            &away,
            Signer::MacKey,
            &remote(),
            true,
            "on the machine it runs on",
        ),
        (
            &away,
            Signer::SecurityKey,
            &local,
            false,
            "Touch ID or your password",
        ),
        (
            &back,
            Signer::SecurityKey,
            &remote(),
            true,
            "needs this Mac's key",
        ),
    ] {
        let presented = rig.sign(terms, signer, template, 5).await;
        let refusal = approve(&rig.db, &scope(), &presented, template, terms, local_check)
            .await
            .unwrap_err()
            .to_string();
        assert!(refusal.contains(why), "{refusal}");
    }
    assert!(load(&rig.db, &scope(), "move-1").await.unwrap().is_none());

    let presented = rig.sign(&away, Signer::MacKey, &local, 5).await;
    let mut swapped = away.clone();
    swapped.offer.gui_certificate_pin = "d".repeat(64);
    assert!(
        approve(&rig.db, &scope(), &presented, &local, &swapped, false)
            .await
            .is_err()
    );

    let presented = rig.sign(&away, Signer::MacKey, &local, 5).await;
    approve(&rig.db, &scope(), &presented, &local, &away, false)
        .await
        .unwrap();
    assert!(approve(&rig.db, &scope(), &presented, &local, &away, false)
        .await
        .is_err());
}

#[cfg(unix)]
mod overriding {
    use super::*;
    use cairn_backup::installation_move::old_copy::leftover_with;
    use cairn_backup::installation_move::overriding::{Overriding, OVERRIDE_COMMAND};
    use cairn_backup::installation_move::release::hand_over_again;
    use cairn_common::installation_move::{
        read_record, replaced_home, stage_home, write_record, KeyPacket, MoveBinding, MovePhase,
        MoveRecord, OtherSide, ReturnTrip, PACKET_FORMAT, PACKET_VERSION, RECORD_VERSION,
    };
    use cairn_common::mac_key::Assertion;
    use cairn_common::move_override::OverrideQuestion;
    use cairn_db::storage::installation_moves::{fixture_event, unresolved_release, MoveAct};
    use cairn_db::storage::security_key_ceremonies::{
        self as ceremonies, CeremonyContext, CeremonyId, CeremonySigner, NewCeremony,
        CEREMONY_LIFETIME_MS,
    };
    use cairn_secret_store::custody::{KeyCustody, KeyFileCustody};
    use cairn_secret_store::handoff::key_id_without_prompting;
    use cairn_secret_store::Dek;
    use std::path::{Path, PathBuf};

    struct Laptop {
        root: tempfile::TempDir,
        home: PathBuf,
        rig: Rig,
        custody: KeyFileCustody,
    }

    fn released(key_id: &str, other_side: OtherSide) -> MoveRecord {
        MoveRecord {
            version: RECORD_VERSION,
            move_id: "move-1".into(),
            since_ms: 1_799_053_920_000,
            destination: None,
            return_trip: None,
            state: MovePhase::Released {
                packet: Box::new(KeyPacket {
                    format: PACKET_FORMAT.into(),
                    version: PACKET_VERSION,
                    binding: MoveBinding {
                        move_id: "move-1".into(),
                        installation_id: INSTALLATION.into(),
                        instance_id: "before".into(),
                    },
                    recipient_fingerprint: "f".into(),
                    key_id: key_id.into(),
                    epoch: 1,
                    store_sha256: "s".into(),
                    enc: "e".into(),
                    ciphertext: "c".into(),
                }),
                export_remains: false,
                way_back: None,
                other_side,
            },
        }
    }

    async fn laptop(name: &str) -> Laptop {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().canonicalize().unwrap().join("home");
        std::fs::create_dir(&home).unwrap();
        std::fs::write(home.join("secrets.sealed"), "sealed").unwrap();
        let custody = KeyFileCustody::new(root.path().join("keys/secret-store-dev.key"));
        custody.create(&Dek::generate()).unwrap();

        let rig = rig(name).await;
        for sql in [
            "DELETE FROM anon_device",
            "DELETE FROM backup_instance",
            "INSERT INTO anon_device (device_id, created_at, updated_at) VALUES ('install-1', 1, 1)",
            "INSERT INTO backup_instance (singleton, instance_id, created_at) VALUES (1, 'before', 1)",
        ] {
            rig.db.execute(sql, ()).await.unwrap();
        }
        let terms = MoveTerms {
            source_home: home.to_string_lossy().into_owned(),
            ..terms(MoveDirection::Outbound)
        };
        let local = desktop(VerificationMethod::DesktopCredential);
        rig.approved(&terms, Signer::MacKey, &local).await;
        installation_moves::record(&rig.db, &fixture_event("move-1", MoveAct::Released))
            .await
            .unwrap();
        let laptop = Laptop {
            root,
            home,
            rig,
            custody,
        };
        laptop.write(&laptop.home, None);
        laptop
    }

    impl Laptop {
        fn key_id(&self) -> String {
            key_id_without_prompting(&self.custody).unwrap()
        }

        fn write(&self, home: &Path, trip: Option<ReturnTrip>) {
            let record = MoveRecord {
                return_trip: trip,
                ..released(&self.key_id(), OtherSide::Started)
            };
            write_record(home, &record).unwrap();
        }

        fn at<'a>(&'a self, home: &'a Path) -> Overriding<'a> {
            Overriding {
                home,
                db: &self.rig.db,
                custody: &self.custody,
            }
        }

        fn sign(&self, question: &OverrideQuestion) -> Assertion {
            self.rig.mac.answer(&question.challenge)
        }

        async fn instance(&self) -> String {
            self.rig
                .db
                .query_opt_text("SELECT instance_id FROM backup_instance", ())
                .await
                .unwrap()
                .unwrap()
        }

        async fn still_closed(&self) {
            assert_eq!(self.instance().await, "before");
            assert!(matches!(
                read_record(&self.home).unwrap().unwrap().state,
                MovePhase::Released { .. }
            ));
            assert_eq!(
                unresolved_release(&self.rig.db).await.unwrap().as_deref(),
                Some("move-1")
            );
        }

        async fn refuses(&self, home: &Path, why: &str) {
            let here = self.at(home);
            for refusal in [
                here.describe().await.map(drop).unwrap_err(),
                here.ask().await.map(drop).unwrap_err(),
            ] {
                assert!(refusal.contains(why), "{refusal}");
            }
            let asked = self
                .rig
                .db
                .query_opt_i64(
                    "SELECT COUNT(*) FROM security_key_ceremonies WHERE context_json LIKE '%installation_move_override%'",
                    (),
                )
                .await
                .unwrap();
            assert_eq!(asked, Some(0), "no challenge was issued");
        }
    }

    #[tokio::test]
    async fn a_signed_override_opens_the_home_under_the_backup_id_that_was_signed() {
        let laptop = laptop("override-signed").await;
        let here = laptop.at(&laptop.home);
        let described = here.describe().await.unwrap();
        assert!(!described.signed);
        let question = here.ask().await.unwrap().unwrap();
        assert_eq!(question.terms.statement, described.statement);
        let again = question
            .terms
            .encode(
                INSTALLATION,
                &question.challenge.ceremony_id,
                question.challenge.expires_at_ms - CEREMONY_LIFETIME_MS,
                question.challenge.expires_at_ms,
            )
            .unwrap();
        assert_eq!(
            again.client_data_hash(),
            question.challenge.client_data_hash
        );
        laptop.still_closed().await;

        let signed = laptop.sign(&question);
        here.answer(&question, signed.clone()).await.unwrap();
        assert_eq!(laptop.instance().await, question.terms.backup_instance_id);
        assert_eq!(unresolved_release(&laptop.rig.db).await.unwrap(), None);
        assert_eq!(
            read_record(&laptop.home).unwrap().unwrap().state,
            MovePhase::Abandoned
        );
        assert!(load(&laptop.rig.db, &scope(), "move-1")
            .await
            .unwrap()
            .is_none());
        assert!(here.ask().await.unwrap().is_none(), "already finished");
        assert!(here.describe().await.unwrap().signed);

        laptop.write(&laptop.home, None);
        assert!(here.describe().await.unwrap().signed);
        assert!(here.answer(&question, signed).await.is_err(), "signed once");
        assert!(here.ask().await.unwrap().is_none(), "finished unsigned");
        assert_eq!(
            read_record(&laptop.home).unwrap().unwrap().state,
            MovePhase::Abandoned
        );
        assert_eq!(laptop.instance().await, question.terms.backup_instance_id);
        let rows = installation_moves::list(&laptop.rig.db, "move-1")
            .await
            .unwrap();
        let overridden = rows.iter().filter(|row| row.act == MoveAct::Overridden);
        assert_eq!(overridden.count(), 1);
    }

    #[tokio::test]
    async fn an_old_signature_an_expired_one_or_another_key_opens_nothing() {
        let laptop = laptop("override-signatures").await;
        let here = laptop.at(&laptop.home);
        let first = here.ask().await.unwrap().unwrap();
        let signed_first = laptop.sign(&first);
        let second = here.ask().await.unwrap().unwrap();
        assert!(
            here.answer(&second, signed_first).await.is_err(),
            "replayed"
        );

        let second = here.ask().await.unwrap().unwrap();
        let stranger = TestMacKey::new(9).answer(&second.challenge);
        assert!(here.answer(&second, stranger).await.is_err(), "another key");

        let mut moved = here.ask().await.unwrap().unwrap();
        let signed = laptop.sign(&moved);
        moved.terms.backup_instance_id = "another".into();
        assert!(here.answer(&moved, signed).await.is_err(), "other terms");

        let mut late = here.ask().await.unwrap().unwrap();
        let (id, issued) = (CeremonyId::mint(), now_ms() - CEREMONY_LIFETIME_MS - 1);
        let expires = issued + CEREMONY_LIFETIME_MS;
        let encoded = late
            .terms
            .encode(INSTALLATION, id.as_str(), issued, expires)
            .unwrap();
        let hash = encoded.client_data_hash();
        late.challenge.client_data_hash = ceremonies::signed_hash(&scope(), &id, &hash, None);
        late.challenge.ceremony_id = id.as_str().into();
        ceremonies::prepare(
            &laptop.rig.db,
            &NewCeremony {
                id,
                scope: scope(),
                signer: CeremonySigner::MacKey(laptop.rig.mac_id.clone()),
                context: CeremonyContext::OperatorAct {
                    act_type: encoded.act_type,
                    version: 1,
                    command: OVERRIDE_COMMAND.into(),
                },
                client_data_hash: hash,
                remote: None,
                created_at_ms: issued,
                expires_at_ms: expires,
            },
        )
        .await
        .unwrap();
        let signed = laptop.sign(&late);
        let refusal = here.answer(&late, signed).await.unwrap_err();
        assert!(refusal.contains("expired"), "{refusal}");
        laptop.still_closed().await;

        let question = here.ask().await.unwrap().unwrap();
        let signed = laptop.sign(&question);
        TestMacKey::revoke(&laptop.rig.db, &scope(), &laptop.rig.mac_id).await;
        assert!(here.answer(&question, signed).await.is_err(), "revoked");
        assert!(here.ask().await.is_err(), "no key left to ask");
        laptop.still_closed().await;
    }

    #[tokio::test]
    async fn a_failed_write_changes_neither_the_history_nor_the_backup_id() {
        let laptop = laptop("override-atomic").await;
        let here = laptop.at(&laptop.home);
        let question = here.ask().await.unwrap().unwrap();
        let signed = laptop.sign(&question);
        laptop
            .rig
            .db
            .execute(
                "CREATE TRIGGER keep_backup_id BEFORE INSERT ON backup_instance
                 BEGIN SELECT RAISE(ABORT,'kept'); END",
                (),
            )
            .await
            .unwrap();
        let refusal = here.answer(&question, signed.clone()).await.unwrap_err();
        assert!(refusal.contains("kept"), "{refusal}");
        laptop.still_closed().await;

        laptop
            .rig
            .db
            .execute("DROP TRIGGER keep_backup_id", ())
            .await
            .unwrap();
        here.answer(&question, signed).await.unwrap();
        assert_eq!(laptop.instance().await, question.terms.backup_instance_id);
    }

    #[tokio::test]
    async fn a_replaced_home_or_one_without_its_secrets_is_refused_before_anything_is_asked() {
        let laptop = laptop("override-refusals").await;
        let home = &laptop.home;
        laptop.write(
            home,
            Some(ReturnTrip::Replaced {
                by: "back-1".into(),
            }),
        );
        laptop.refuses(home, "replaced").await;
        laptop.write(home, None);

        for elsewhere in [
            stage_home(home).unwrap(),
            replaced_home(home, "back-1").unwrap(),
        ] {
            std::fs::create_dir(&elsewhere).unwrap();
            std::fs::write(elsewhere.join("secrets.sealed"), "sealed").unwrap();
            laptop.write(&elsewhere, None);
            laptop
                .refuses(&elsewhere, "is not where this installation ran")
                .await;
            std::fs::remove_dir_all(&elsewhere).unwrap();
        }

        let stage = stage_home(home).unwrap();
        let offer = terms(MoveDirection::Return).offer;
        let beside = |state| {
            let record = MoveRecord {
                return_trip: Some(ReturnTrip::Arriving {
                    final_home: home.clone(),
                    held_key: None,
                }),
                state,
                ..released("k", OtherSide::Started)
            };
            write_record(&stage, &record).unwrap();
        };
        for state in [
            MovePhase::Installed {
                offer: offer.clone(),
                binding: MoveBinding {
                    move_id: "back-1".into(),
                    installation_id: INSTALLATION.into(),
                    instance_id: "before".into(),
                },
            },
            MovePhase::Arrived,
        ] {
            beside(state);
            laptop.refuses(home, "it is newer").await;
        }
        beside(MovePhase::Incoming {
            offer: Some(offer),
            restored: None,
            clearing: false,
        });
        laptop.at(home).describe().await.unwrap();
        std::fs::remove_dir_all(&stage).unwrap();

        let sealed = home.join("secrets.sealed");
        std::fs::remove_file(&sealed).unwrap();
        laptop.refuses(home, "secrets were deleted").await;
        std::fs::write(&sealed, "sealed").unwrap();

        let key = laptop.root.path().join("keys/secret-store-dev.key");
        let held = std::fs::read(&key).unwrap();
        std::fs::remove_file(&key).unwrap();
        if cfg!(target_os = "linux") {
            laptop
                .refuses(home, "key to this home's stored secrets was deleted")
                .await;
        }
        laptop.custody.create(&Dek::generate()).unwrap();
        laptop.refuses(home, "another Cairn installation").await;
        std::fs::write(&key, "damaged").unwrap();
        let unchecked = laptop.at(home).describe().await.unwrap().statement;
        assert!(unchecked.last().unwrap().contains("could not check"));
        std::fs::write(&key, held).unwrap();
        laptop.still_closed().await;
    }

    #[tokio::test]
    async fn an_overridden_home_hands_nothing_over_again() {
        let laptop = laptop("override-hand-over").await;
        let here = laptop.at(&laptop.home);
        let question = here.ask().await.unwrap().unwrap();
        here.answer(&question, laptop.sign(&question))
            .await
            .unwrap();
        let refusal = hand_over_again(&laptop.home).await.err().unwrap();
        assert!(refusal.contains("nothing to hand over"), "{refusal}");
    }

    #[tokio::test]
    async fn the_old_copy_is_named_only_once_the_other_machine_started_and_no_return_needs_it() {
        let laptop = laptop("old-copy").await;
        let home = &laptop.home;
        let found = |home: &Path, record: &MoveRecord| {
            leftover_with(home, record, &laptop.custody, || Some(false))
                .unwrap()
                .map(|copy| copy.delete)
        };
        let key_id = laptop.key_id();
        for heard in [OtherSide::Unknown, OtherSide::Installed] {
            assert_eq!(found(home, &released(&key_id, heard)), None, "{heard:?}");
        }
        let record = released(&key_id, OtherSide::Started);
        std::fs::write(home.join("secrets.sealed.replaced-1"), "older").unwrap();
        std::fs::create_dir(home.join(cairn_common::paths::AGY_HOME_DIR)).unwrap();
        let key = laptop.root.path().join("keys/secret-store-dev.key");
        let inside = |name: &str| home.join(name).display().to_string();
        assert_eq!(
            found(home, &record).unwrap(),
            [
                format!("the key file {}", key.display()),
                inside("secrets.sealed"),
                inside("secrets.sealed.replaced-1"),
                inside(cairn_common::paths::AGY_HOME_DIR),
            ]
        );

        let stage = stage_home(home).unwrap();
        std::fs::create_dir(&stage).unwrap();
        assert_eq!(found(home, &record), None, "a return is in progress");
        let link = laptop.root.path().join("link");
        std::os::unix::fs::symlink(home, &link).unwrap();
        assert_eq!(found(&link, &record), None, "also through a link");
        std::fs::write(stage.join("secrets.sealed"), "sealed").unwrap();
        assert_eq!(found(&stage, &record), None, "an old home without its mark");
        std::fs::remove_dir_all(&stage).unwrap();
        let replaced = MoveRecord {
            return_trip: Some(ReturnTrip::Replaced {
                by: "back-1".into(),
            }),
            ..record.clone()
        };
        assert_eq!(found(home, &replaced), None, "set aside");
        let returned = MoveRecord {
            state: MovePhase::Arrived,
            ..record.clone()
        };
        assert_eq!(found(home, &returned), None, "the installation came back");

        for name in ["secrets.sealed", "secrets.sealed.replaced-1"] {
            std::fs::remove_file(home.join(name)).unwrap();
        }
        assert!(found(home, &record).is_some(), "the key is still here");
        std::fs::remove_file(&key).unwrap();
        assert_eq!(found(home, &record), None, "all of it is gone");
    }

    #[tokio::test]
    async fn a_key_kept_in_a_file_and_in_the_keychain_is_named_in_both_places() {
        let laptop = laptop("old-copy-keychain").await;
        let record = released(&laptop.key_id(), OtherSide::Started);
        let path = laptop.root.path().join("keys/secret-store-dev.key");
        let file = format!("the key file {}", path.display());
        let keys = |in_keychain| -> Vec<String> {
            leftover_with(&laptop.home, &record, &laptop.custody, || in_keychain)
                .unwrap()
                .unwrap()
                .delete
                .into_iter()
                .filter(|item| !item.ends_with("secrets.sealed"))
                .collect()
        };
        let item = |keys: &[String]| keys.last().unwrap().contains("the login keychain item ");
        assert_eq!(keys(Some(false)), std::slice::from_ref(&file));
        for in_keychain in [Some(true), None] {
            let both = keys(in_keychain);
            assert_eq!(both[0], file);
            assert!(both.len() == 2 && item(&both), "{both:?}");
        }
        std::fs::remove_file(&path).unwrap();
        let left = keys(Some(true));
        assert!(left.len() == 1 && item(&left), "{left:?}");
        assert!(keys(Some(false)).is_empty());

        let prefix = cairn_common::private_file::staged_prefix("secret-store-dev.key");
        let staged = path.with_file_name(format!("{prefix}x"));
        std::fs::write(&staged, "a whole key").unwrap();
        std::fs::remove_file(laptop.home.join("secrets.sealed")).unwrap();
        let only_staged = [staged.display().to_string()];
        assert_eq!(keys(Some(false)), only_staged);
        laptop.custody.create(&Dek::generate()).unwrap();
        assert_eq!(keys(Some(false)), only_staged, "another key stays unnamed");
        std::fs::remove_file(&staged).unwrap();
        let nothing = leftover_with(&laptop.home, &record, &laptop.custody, || Some(false));
        assert_eq!(nothing.unwrap(), None);
    }

    #[tokio::test]
    async fn a_long_backup_history_can_still_be_approved() {
        use cairn_db::storage::backups::{
            finish_run, start_run, BackupOutcome, BackupStream, BackupTrigger, RunFinish,
        };

        let laptop = laptop("override-backups").await;
        let db = &laptop.rig.db;
        for n in 0..100 {
            let place = format!("{n:032}");
            let (stream, by) = (BackupStream::Db, BackupTrigger::Schedule);
            let at = 1_798_000_000_000 + n * 60_000;
            let run = start_run(db, &place, stream, "cairn.db", by, at)
                .await
                .unwrap();
            finish_run(db, run, &RunFinish::new(BackupOutcome::Ok), at)
                .await
                .unwrap();
        }
        let here = laptop.at(&laptop.home);
        let backups = here.describe().await.unwrap().statement[1].clone();
        assert!(backups.contains(&format!("before the move: {:032}, ", 99)));
        assert!(
            backups.contains("; and older ones in 97 other places."),
            "{backups}"
        );
        let question = here.ask().await.unwrap().unwrap();
        here.answer(&question, laptop.sign(&question))
            .await
            .unwrap();
    }
}
