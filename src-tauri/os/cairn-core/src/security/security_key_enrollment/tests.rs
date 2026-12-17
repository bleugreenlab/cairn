//! Enrollment driven end to end through real storage and the production
//! verifier, with software ES256 and Ed25519 authenticators producing real
//! signatures.

use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceTransport, CredentialRef, VerificationMethod,
    VerificationRecord, VerificationStatus, VerificationStrength,
    DEVICE_OWNER_AUTHENTICATION_ISSUER,
};
use cairn_common::security_key::KeyAlgorithm;

use super::*;
use cairn_core_base::storage::migrated_test_db;

const T0: i64 = 1_700_000_000_000;

fn at(now: i64) -> Clock {
    Arc::new(move || now)
}

/// Reads `entry` the first time and `admitted` ever after: a step whose checks
/// ran in time but whose transaction was admitted later.
fn queued(entry: i64, admitted: i64) -> Clock {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    Arc::new(move || {
        if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            entry
        } else {
            admitted
        }
    })
}

async fn prepare_at(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    label: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    now: i64,
) -> Result<RegistrationChallenge, EnrollmentError> {
    super::prepare_at(db, scope, label, principal, appearance, at(now)).await
}

async fn stage_at(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    registration: &Registration,
    now: i64,
) -> Result<PossessionChallenge, EnrollmentError> {
    super::stage_at(db, scope, id, registration, at(now)).await
}

async fn finish_at(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    assertion: &Assertion,
    now: i64,
) -> Result<EnrolledKey, EnrollmentError> {
    super::finish_at(db, scope, id, assertion, at(now)).await
}

fn scope() -> SecurityKeyScope {
    SecurityKeyScope::new("install-1", "desktop_operator_credential").unwrap()
}

fn operator(verified_at: i64) -> (PrincipalRef, AppearanceSnapshot) {
    let principal = PrincipalRef::Machine {
        device_id: "test-device".into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DeviceOwnerAuthentication,
        VerificationStatus::Verified,
        Some(DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
        None,
        None,
        Some(CredentialRef::new("desktop_operator_credential").unwrap()),
        VerificationStrength::new("device").unwrap(),
        verified_at,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: "test-device".into(),
        },
        verification,
        verified_at,
        None,
    )
    .unwrap();
    let appearance = AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
    (principal, appearance)
}

/// A software authenticator holding one credential.
struct SoftKey {
    algorithm: KeyAlgorithm,
    credential_id: Vec<u8>,
    es: p256::ecdsa::SigningKey,
    ed: ed25519_dalek::SigningKey,
}

impl SoftKey {
    fn new(algorithm: KeyAlgorithm, seed: u8) -> Self {
        Self {
            algorithm,
            credential_id: vec![seed; 48],
            es: p256::ecdsa::SigningKey::from_slice(&[seed; 32]).unwrap(),
            ed: ed25519_dalek::SigningKey::from_bytes(&[seed; 32]),
        }
    }

    fn public_key(&self) -> PublicKey {
        match self.algorithm {
            KeyAlgorithm::Es256 => {
                let point = self.es.verifying_key().to_encoded_point(false);
                PublicKey::Es256 {
                    x: point.x().unwrap().as_slice().try_into().unwrap(),
                    y: point.y().unwrap().as_slice().try_into().unwrap(),
                }
            }
            KeyAlgorithm::Ed25519 => PublicKey::Ed25519 {
                x: self.ed.verifying_key().to_bytes(),
            },
        }
    }

    fn registration(&self, counter: u32) -> Registration {
        Registration {
            credential_id: self.credential_id.clone(),
            public_key: self.public_key(),
            aaguid: [0xab; 16],
            attestation_format: AttestationFormat::Packed,
            attestation_chain_sha256: Some([1; 32]),
            rp_id_hash: Sha256::digest(RP_ID.as_bytes()).into(),
            user_present: true,
            user_verified: false,
            counter,
            protocol: Protocol::Ctap2,
            attachment: Attachment::CrossPlatform,
        }
    }

    fn assert(&self, hash: &[u8; 32], counter: u32) -> Assertion {
        let mut data = Sha256::digest(RP_ID.as_bytes()).to_vec();
        data.push(0x01);
        data.extend_from_slice(&counter.to_be_bytes());
        let mut message = data.clone();
        message.extend_from_slice(hash);
        let signature = match self.algorithm {
            KeyAlgorithm::Es256 => {
                use p256::ecdsa::signature::Signer;
                let signature: p256::ecdsa::Signature = self.es.sign(&message);
                signature.to_der().as_bytes().to_vec()
            }
            KeyAlgorithm::Ed25519 => ed25519_dalek::Signer::sign(&self.ed, &message)
                .to_bytes()
                .to_vec(),
        };
        Assertion {
            credential_id: self.credential_id.clone(),
            authenticator_data: data,
            signature,
            protocol: Protocol::Ctap2,
            attachment: Attachment::CrossPlatform,
        }
    }
}

async fn prepare(db: &LocalDb, now: i64) -> RegistrationChallenge {
    let (principal, appearance) = operator(now - 1_000);
    prepare_at(db, &scope(), "Desk key", &principal, &appearance, now)
        .await
        .unwrap()
}

fn ceremony(id: &str) -> CeremonyId {
    CeremonyId::parse(id).unwrap()
}

async fn states(db: &LocalDb) -> Vec<SecurityKeyState> {
    store::registry(db, &scope())
        .await
        .unwrap()
        .keys
        .into_iter()
        .map(|key| key.state)
        .collect()
}

/// The lifecycle for both algorithms: registration leaves only a pending key,
/// possession is issued under the registration's deadline, a valid possession
/// assertion activates exactly once, and each step's ceremony is single-use.
#[tokio::test]
async fn possession_activates_once_under_the_original_deadline() {
    for (algorithm, seed) in [(KeyAlgorithm::Es256, 5u8), (KeyAlgorithm::Ed25519, 6)] {
        let db = migrated_test_db(&format!("enrollment-lifecycle-{seed}")).await;
        let key = SoftKey::new(algorithm, seed);

        let registration = prepare(&db, T0).await;
        let registration_id = ceremony(&registration.ceremony_id);
        assert_eq!(registration.expires_at_ms, T0 + CEREMONY_LIFETIME_MS);
        assert_eq!(
            registration.client_data_hash,
            registration_hash(&registration_id, &registration.user_handle)
        );
        assert!(registration.exclude.is_empty());

        let possession = stage_at(
            &db,
            &scope(),
            &registration_id,
            &key.registration(3),
            T0 + 10_000,
        )
        .await
        .unwrap();
        assert_eq!(possession.expires_at_ms, registration.expires_at_ms);
        assert_eq!(possession.credential_id, key.credential_id);
        assert_eq!(states(&db).await, [SecurityKeyState::Pending]);
        assert!(store::active_keys(&db, &scope()).await.unwrap().is_empty());
        assert_eq!(
            stage_at(
                &db,
                &scope(),
                &registration_id,
                &key.registration(3),
                T0 + 11_000
            )
            .await,
            Err(EnrollmentError::Ceremony)
        );

        let possession_id = ceremony(&possession.ceremony_id);
        let proof = key.assert(&possession.client_data_hash, 9);
        let enrolled = finish_at(&db, &scope(), &possession_id, &proof, T0 + 20_000)
            .await
            .unwrap();
        assert_eq!(enrolled.key.state, SecurityKeyState::Active);
        assert_eq!(enrolled.key.algorithm, algorithm);
        assert_eq!(enrolled.key.label.as_str(), "Desk key");
        assert_eq!(
            (&enrolled.event.key_id, enrolled.key.activated_at_ms),
            (&enrolled.key.id, Some(enrolled.event.at_ms))
        );
        assert_eq!(
            finish_at(&db, &scope(), &possession_id, &proof, T0 + 21_000).await,
            Err(EnrollmentError::Ceremony)
        );
        assert_eq!(states(&db).await, [SecurityKeyState::Active]);

        let next = prepare(&db, T0 + 30_000).await;
        assert_eq!(
            next.exclude.as_slice(),
            std::slice::from_ref(&key.credential_id)
        );
    }
}

/// A stale or missing device-owner check, a refused registration, a wrong
/// possession signature, the original deadline passing, a superseding
/// enrollment and a cancel each end the step without activating anything, and
/// a failed step cannot be retried with valid evidence.
#[tokio::test]
async fn no_failed_or_late_step_ever_activates() {
    let db = migrated_test_db("enrollment-failures").await;
    let key = SoftKey::new(KeyAlgorithm::Es256, 7);

    let (principal, stale) = operator(T0 - 60_001);
    assert!(matches!(
        prepare_at(&db, &scope(), "Desk key", &principal, &stale, T0).await,
        Err(EnrollmentError::Authorization(_))
    ));

    // A refused registration burns its ceremony.
    let refusals: [fn(&mut Registration); 6] = [
        |r| r.attestation_format = AttestationFormat::FidoU2f,
        |r| r.attestation_format = AttestationFormat::Other,
        |r| r.protocol = Protocol::Ctap1,
        |r| r.attachment = Attachment::Platform,
        |r| r.rp_id_hash[0] ^= 1,
        |r| r.user_present = false,
    ];
    for refuse in refusals {
        let id = ceremony(&prepare(&db, T0).await.ceremony_id);
        let mut bad = key.registration(0);
        refuse(&mut bad);
        assert!(matches!(
            stage_at(&db, &scope(), &id, &bad, T0 + 1_000).await,
            Err(EnrollmentError::Registration(_))
        ));
        assert_eq!(
            stage_at(&db, &scope(), &id, &key.registration(0), T0 + 2_000).await,
            Err(EnrollmentError::Ceremony)
        );
    }
    assert!(states(&db).await.is_empty());

    // A signature over anything but the issued possession hash fails, discards
    // the pending key, and leaves nothing a valid retry could complete.
    let mut wrongs = vec![Sha256::digest(b"").into()];
    let mut last = None;
    while let Some(wrong) = wrongs.pop() {
        let registration = prepare(&db, T0).await;
        // The registration's own hash is the other hash a key could be fooled into.
        if last.is_none() {
            wrongs.push(registration.client_data_hash);
        }
        let possession = stage_at(
            &db,
            &scope(),
            &ceremony(&registration.ceremony_id),
            &key.registration(0),
            T0 + 1_000,
        )
        .await
        .unwrap();
        let possession_id = ceremony(&possession.ceremony_id);
        let forged = key.assert(&wrong, 1);
        assert_eq!(
            finish_at(&db, &scope(), &possession_id, &forged, T0 + 2_000).await,
            Err(EnrollmentError::Possession(Rejected::Signature))
        );
        assert!(states(&db).await.is_empty());
        last = Some((possession_id, possession));
    }
    let (possession_id, possession) = last.unwrap();
    assert_eq!(
        finish_at(
            &db,
            &scope(),
            &possession_id,
            &key.assert(&possession.client_data_hash, 1),
            T0 + 3_000
        )
        .await,
        Err(EnrollmentError::Ceremony)
    );

    // Possession never outlives the registration's deadline.
    let registration = prepare(&db, T0).await;
    let possession = stage_at(
        &db,
        &scope(),
        &ceremony(&registration.ceremony_id),
        &key.registration(0),
        T0 + 1_000,
    )
    .await
    .unwrap();
    assert_eq!(
        finish_at(
            &db,
            &scope(),
            &ceremony(&possession.ceremony_id),
            &key.assert(&possession.client_data_hash, 1),
            T0 + CEREMONY_LIFETIME_MS
        )
        .await,
        Err(EnrollmentError::Ceremony)
    );
    assert!(states(&db).await.is_empty());

    // A new enrollment supersedes an unfinished one and discards its key.
    let first = prepare(&db, T0).await;
    let orphan = stage_at(
        &db,
        &scope(),
        &ceremony(&first.ceremony_id),
        &key.registration(0),
        T0 + 1_000,
    )
    .await
    .unwrap();
    prepare(&db, T0 + 2_000).await;
    assert!(states(&db).await.is_empty());
    assert_eq!(
        finish_at(
            &db,
            &scope(),
            &ceremony(&orphan.ceremony_id),
            &key.assert(&orphan.client_data_hash, 1),
            T0 + 3_000
        )
        .await,
        Err(EnrollmentError::Ceremony)
    );

    // Cancelling the possession step discards its key.
    let registration = prepare(&db, T0).await;
    let possession = stage_at(
        &db,
        &scope(),
        &ceremony(&registration.ceremony_id),
        &key.registration(0),
        T0 + 1_000,
    )
    .await
    .unwrap();
    let possession_id = ceremony(&possession.ceremony_id);
    assert!(cancel_enrollment(&db, &scope(), &possession_id)
        .await
        .unwrap());
    assert!(states(&db).await.is_empty());
    assert!(!cancel_enrollment(&db, &scope(), &possession_id)
        .await
        .unwrap());
}

/// An enrolled credential cannot be enrolled again, even as a new pending
/// record, and the refused attempt's ceremony ends.
#[tokio::test]
async fn an_enrolled_credential_is_refused_at_registration() {
    let db = migrated_test_db("enrollment-duplicate").await;
    let key = SoftKey::new(KeyAlgorithm::Ed25519, 8);
    let registration = prepare(&db, T0).await;
    let possession = stage_at(
        &db,
        &scope(),
        &ceremony(&registration.ceremony_id),
        &key.registration(0),
        T0 + 1_000,
    )
    .await
    .unwrap();
    finish_at(
        &db,
        &scope(),
        &ceremony(&possession.ceremony_id),
        &key.assert(&possession.client_data_hash, 0),
        T0 + 2_000,
    )
    .await
    .unwrap();

    let again = ceremony(&prepare(&db, T0 + 3_000).await.ceremony_id);
    assert_eq!(
        stage_at(&db, &scope(), &again, &key.registration(0), T0 + 4_000).await,
        Err(EnrollmentError::AlreadyEnrolled)
    );
    assert_eq!(
        ceremonies::get(&db, &scope(), &again)
            .await
            .unwrap()
            .unwrap()
            .state,
        CeremonyState::Failed
    );
    assert_eq!(states(&db).await, [SecurityKeyState::Active]);
}

/// Expiry is judged when each transaction is admitted, not when the step
/// began: a step that checked in time but reached the database after the
/// original deadline, or after the device-owner check went stale, changes
/// nothing and activates nothing.
#[tokio::test]
async fn a_step_admitted_after_its_deadline_never_takes_effect() {
    let db = migrated_test_db("enrollment-queued").await;
    let key = SoftKey::new(KeyAlgorithm::Es256, 9);
    let late = T0 + CEREMONY_LIFETIME_MS;

    let (principal, appearance) = operator(T0 - 1_000);
    assert!(super::prepare_at(
        &db,
        &scope(),
        "Desk key",
        &principal,
        &appearance,
        queued(T0, T0 + 60_000),
    )
    .await
    .is_err());

    let registration = ceremony(&prepare(&db, T0).await.ceremony_id);
    assert!(matches!(
        super::stage_at(
            &db,
            &scope(),
            &registration,
            &key.registration(0),
            queued(T0 + 1_000, late),
        )
        .await,
        Err(EnrollmentError::Storage(_))
    ));
    assert!(states(&db).await.is_empty());
    assert_eq!(
        ceremonies::get(&db, &scope(), &registration)
            .await
            .unwrap()
            .unwrap()
            .state,
        CeremonyState::Expired
    );

    let registration = prepare(&db, T0).await;
    let possession = stage_at(
        &db,
        &scope(),
        &ceremony(&registration.ceremony_id),
        &key.registration(0),
        T0 + 1_000,
    )
    .await
    .unwrap();
    let possession_id = ceremony(&possession.ceremony_id);
    assert!(matches!(
        super::finish_at(
            &db,
            &scope(),
            &possession_id,
            &key.assert(&possession.client_data_hash, 1),
            queued(T0 + 2_000, late),
        )
        .await,
        Err(EnrollmentError::Storage(_))
    ));
    assert!(states(&db).await.is_empty());
    assert_eq!(
        ceremonies::get(&db, &scope(), &possession_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        CeremonyState::Expired
    );
}
