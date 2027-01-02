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
