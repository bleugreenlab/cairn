//! Secret-act encodings and their ceremonies, driven through the production
//! verifier and claim storage with a software Ed25519 authenticator that
//! produces real signatures.

use super::test_authenticator::{assert_over, enroll, CREDENTIAL};
use cairn_common::identity::{
    Address, AppearanceEvidence, VerificationStrength, DEVICE_OWNER_AUTHENTICATION_ISSUER,
};
use cairn_db::storage::security_key_ceremonies::{SecretStoreAct, SlotSupplyCeremony};
use cairn_db::storage::security_key_effect_claims::{self as claims, ClaimOutcome};

use super::*;
use cairn_core_base::storage::migrated_test_db;

fn scope() -> SecurityKeyScope {
    SecurityKeyScope::new("install-1", DESKTOP_OPERATOR_CREDENTIAL_REF).unwrap()
}

fn desktop(method: VerificationMethod) -> AppearanceSnapshot {
    let device_owner = method == VerificationMethod::DeviceOwnerAuthentication;
    let verification = VerificationRecord::new(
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
        verification,
        5,
        None,
    )
    .unwrap();
    AppearanceSnapshot::new(
        PrincipalRef::Machine {
            device_id: "test-device".into(),
        },
        evidence,
        vec![],
        None,
    )
    .unwrap()
}

async fn prepare_fido(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    context: CeremonyContext,
    act: &SecretAct<'_>,
) -> Result<ActChallenge, String> {
    match prepare(
        db,
        scope,
        Signer::SecurityKey,
        CeremonyId::mint(),
        context,
        act,
    )
    .await?
    {
        IssuedChallenge::SecurityKey(challenge) => Ok(challenge),
        IssuedChallenge::MacKey(_) => panic!("a security-key prepare issued a Mac key challenge"),
    }
}

async fn enrolled(db: &LocalDb) {
    let owner = desktop(VerificationMethod::DeviceOwnerAuthentication);
    enroll(db, &scope(), &owner).await;
}

fn values(secret: &str) -> BTreeMap<String, Zeroizing<String>> {
    BTreeMap::from([("token".to_string(), Zeroizing::new(secret.to_string()))])
}

fn supply<'a>(values: &'a BTreeMap<String, Zeroizing<String>>) -> SecretAct<'a> {
    SecretAct::SlotSupply {
        request_projection: [3; 32],
        scope: "workspace",
        name: "github",
        consumer: "{\"kind\":\"storage_backend\"}",
        audience: None,
        source: "typed",
        source_path: None,
        values,
    }
}

fn supply_context() -> CeremonyContext {
    CeremonyContext::SecretSlotSupply(SlotSupplyCeremony {
        request: ceremonies::RequestCeremony {
            workspace_id: "default".into(),
            cohort_id: "cohort-1".into(),
            request_id: "request-1".into(),
            kind: cairn_common::requests::RequestKind::SecretSlot,
            target_identity: "slot:github".into(),
            revision: 1,
            facts_version: 1,
            coverage: cairn_common::identity::SignedCoverage::SecretAct {
                purpose: cairn_common::identity::SecretActPurpose::Slot,
                version: SECRET_ACT_ENCODING_VERSION,
            },
        },
        scope: "workspace".into(),
        name: "github".into(),
        source: "typed".into(),
        field_names: vec!["token".into()],
    })
}

/// Each act signs under its own domain, and a secret reaches the signed bytes
/// only through a commitment that changes with the salt.
#[test]
fn encodings_are_domain_separated_and_commit_to_secrets_only_salted() {
    let (id, scope) = (CeremonyId::mint(), scope());
    let (salt, other_salt) = ([1u8; 32], [2u8; 32]);
    let secret = values("ghp_example_secret_value");
    let backup = b"sealed backup bytes".to_vec();
    let restore = SecretAct::Restore {
        backup: &backup,
        code: "CAIRN1-7KQ2M-ABCDE",
        file_name: Some("store.cairnbackup"),
        allow_older: false,
        replace_existing: false,
    };
    let acts = [
        supply(&secret),
        SecretAct::IssueRecoveryCode {
            replacing_code_id: None,
        },
        SecretAct::Reset,
        restore,
    ];
    let hashes: Vec<_> = acts
        .iter()
        .map(|act| act.client_data_hash(&id, &scope, &salt))
        .collect();
    for (i, a) in hashes.iter().enumerate() {
        for b in &hashes[i + 1..] {
            assert_ne!(a, b);
        }
    }
    let contains = |hay: &[u8], needle: &[u8]| hay.windows(needle.len()).any(|w| w == needle);
    assert!(!contains(
        &acts[0].encode(&id, &scope, &salt),
        b"ghp_example_secret_value"
    ));
    assert!(!contains(
        &acts[3].encode(&id, &scope, &salt),
        b"CAIRN1-7KQ2M-ABCDE"
    ));
    for (act, hash) in [(&acts[0], hashes[0]), (&acts[3], hashes[3])] {
        assert_ne!(act.client_data_hash(&id, &scope, &other_salt), hash);
        assert_ne!(
            act.client_data_hash(&CeremonyId::mint(), &scope, &salt),
            hash
        );
    }
    let changed = values("ghp_example_secret_valuf");
    assert_ne!(
        supply(&changed).client_data_hash(&id, &scope, &salt),
        hashes[0]
    );
}

/// A changed value ends its ceremony before anything is done; a valid tap
/// raises only the desktop credential's appearance, claims one store act
/// exactly once, and settles once; a replayed counter is refused.
#[tokio::test]
async fn a_tap_verifies_its_exact_act_and_claims_it_once() {
    let db = migrated_test_db("secret-key-acts").await;
    enrolled(&db).await;
    let scope = scope();
    let template = desktop(VerificationMethod::DesktopCredential);

    let typed = values("first");
    let challenge = prepare_fido(&db, &scope, supply_context(), &supply(&typed))
        .await
        .unwrap();
    assert_eq!(challenge.allow_credentials, vec![CREDENTIAL.to_vec()]);
    let presented: PresentedProof = ActAssertion {
        ceremony_id: challenge.ceremony_id.clone(),
        assertion: assert_over(&challenge.client_data_hash, 5),
    }
    .into();
    let swapped = values("second");
    let outcome = verify(
        &db,
        &scope,
        &presented,
        &supply_context(),
        &supply(&swapped),
        &template,
    )
    .await;
    assert_eq!(outcome.unwrap_err(), Refusal::Changed);
    let id = CeremonyId::parse(&challenge.ceremony_id).unwrap();
    let ended = ceremonies::get(&db, &scope, &id).await.unwrap().unwrap();
    assert_eq!(ended.state, CeremonyState::Changed);

    let act = SecretStoreAct::IssueRecoveryCode {
        replacing_code_id: Some("R-7F3K".into()),
    };
    let encoded = SecretAct::IssueRecoveryCode {
        replacing_code_id: Some("R-7F3K"),
    };
    let context = CeremonyContext::SecretStore(act.clone());
    let challenge = prepare_fido(&db, &scope, context.clone(), &encoded)
        .await
        .unwrap();
    let presented: PresentedProof = ActAssertion {
        ceremony_id: challenge.ceremony_id.clone(),
        assertion: assert_over(&challenge.client_data_hash, 5),
    }
    .into();
    let owner = desktop(VerificationMethod::DeviceOwnerAuthentication);
    assert!(matches!(
        verify(&db, &scope, &presented, &context, &encoded, &owner).await,
        Err(Refusal::Refused(_))
    ));
    let challenge = prepare_fido(&db, &scope, context.clone(), &encoded)
        .await
        .unwrap();
    let presented: PresentedProof = ActAssertion {
        ceremony_id: challenge.ceremony_id.clone(),
        assertion: assert_over(&challenge.client_data_hash, 5),
    }
    .into();
    let verified = verify(&db, &scope, &presented, &context, &encoded, &template)
        .await
        .unwrap();
    let record = &verified.appearance.evidence().verification;
    assert_eq!(
        record.method(),
        VerificationMethod::Fido2SecurityKeyUserPresence
    );
    assert_eq!(record.session(), Some(challenge.ceremony_id.as_str()));
    assert_eq!(
        record.signed().map(|p| p.digest_sha256().to_string()),
        Some(hex::encode(challenge.client_data_hash))
    );
    assert_eq!(verified.principal, *template.principal());
    // Taken: the same tap cannot be verified a second time.
    assert!(
        verify(&db, &scope, &presented, &context, &encoded, &template)
            .await
            .is_err()
    );

    let id = verified.proof.ceremony_id.clone();
    claims::claim(&db, &scope, &verified.proof, &context)
        .await
        .unwrap();
    assert!(claims::claim(&db, &scope, &verified.proof, &context)
        .await
        .is_err());
    let claim = claims::get(&db, &scope, &id).await.unwrap().unwrap();
    assert_eq!(claim.outcome, ClaimOutcome::Claimed);
    assert_eq!(claim.act, "issue_recovery_code");
    assert_eq!(claim.coverage, verified.proof.coverage);
    assert!(claims::settle(&db, &id, ClaimOutcome::Done, now_ms())
        .await
        .unwrap());
    assert!(!claims::settle(&db, &id, ClaimOutcome::Refused, now_ms())
        .await
        .unwrap());

    // The claim applied counter 5; a later tap reporting 5 again is refused.
    let challenge = prepare_fido(
        &db,
        &scope,
        CeremonyContext::SecretStore(SecretStoreAct::Reset),
        &SecretAct::Reset,
    )
    .await
    .unwrap();
    let replayed: PresentedProof = ActAssertion {
        ceremony_id: challenge.ceremony_id,
        assertion: assert_over(&challenge.client_data_hash, 5),
    }
    .into();
    assert!(matches!(
        verify(
            &db,
            &scope,
            &replayed,
            &CeremonyContext::SecretStore(SecretStoreAct::Reset),
            &SecretAct::Reset,
            &template,
        )
        .await,
        Err(Refusal::Refused(_))
    ));

    // A slot supply verified, then its key revoked before the claim: the
    // claim (which the supply takes before writing the sealed store) is
    // refused and leaves no claim, so nothing is written; and the tap's
    // salt is spent, so it cannot be verified again.
    let typed = values("first");
    let challenge = prepare_fido(&db, &scope, supply_context(), &supply(&typed))
        .await
        .unwrap();
    let presented: PresentedProof = ActAssertion {
        ceremony_id: challenge.ceremony_id.clone(),
        assertion: assert_over(&challenge.client_data_hash, 9),
    }
    .into();
    let verified = verify(
        &db,
        &scope,
        &presented,
        &supply_context(),
        &supply(&typed),
        &template,
    )
    .await
    .unwrap();
    let key = keys::protected_by_credential(&db, &scope, &CREDENTIAL)
        .await
        .unwrap()
        .unwrap();
    let owner = desktop(VerificationMethod::DeviceOwnerAuthentication);
    let revoke_scope = scope.clone();
    db.write(move |conn| {
        let (id, owner, scope) = (key.id.clone(), owner.clone(), revoke_scope.clone());
        Box::pin(async move {
            keys::revoke_conn(conn, &scope, &id, owner.principal(), &owner, now_ms()).await
        })
    })
    .await
    .unwrap();
    assert!(
        claims::claim(&db, &scope, &verified.proof, &supply_context())
            .await
            .is_err()
    );
    let id = verified.proof.ceremony_id.clone();
    assert!(claims::get(&db, &scope, &id).await.unwrap().is_none());
    assert!(verify(
        &db,
        &scope,
        &presented,
        &supply_context(),
        &supply(&typed),
        &template
    )
    .await
    .is_err());
}

mod mac_signer {
    use super::super::test_mac_key::TestMacKey;
    use super::*;
    use cairn_db::storage::mac_keys;

    async fn prepare_mac(
        db: &LocalDb,
        scope: &SecurityKeyScope,
        context: CeremonyContext,
        act: &SecretAct<'_>,
    ) -> Result<mac_key::Challenge, String> {
        match prepare(db, scope, Signer::MacKey, CeremonyId::mint(), context, act).await? {
            IssuedChallenge::MacKey(challenge) => Ok(challenge),
            IssuedChallenge::SecurityKey(_) => panic!("a Mac key prepare issued a FIDO2 challenge"),
        }
    }

    fn store_act() -> (CeremonyContext, SecretAct<'static>) {
        (
            CeremonyContext::SecretStore(SecretStoreAct::IssueRecoveryCode {
                replacing_code_id: None,
            }),
            SecretAct::IssueRecoveryCode {
                replacing_code_id: None,
            },
        )
    }

    /// A Mac key ceremony is bound to the active key and names it on the wire
    /// by its bare record id; its signature pair raises the desktop's
    /// appearance to the Mac key method and claims its exact act once. A
    /// replay, a signature over another hash, and a FIDO2 assertion on a Mac
    /// ceremony (or the reverse) are refused, as is any signature once the
    /// key is removed.
    #[tokio::test]
    async fn a_mac_key_signature_claims_its_exact_act_once() {
        let db = migrated_test_db("mac-key-acts").await;
        let scope = scope();
        let template = desktop(VerificationMethod::DesktopCredential);
        let owner = desktop(VerificationMethod::DeviceOwnerAuthentication);
        let (context, act) = store_act();

        // No Mac key yet: the chosen signer is refused, never substituted.
        assert!(prepare_mac(&db, &scope, context.clone(), &act)
            .await
            .is_err());
        let mac = TestMacKey::new(7);
        let key_id = mac.enroll(&db, &scope, &owner).await;
        enrolled(&db).await;

        let challenge = prepare_mac(&db, &scope, context.clone(), &act)
            .await
            .unwrap();
        assert_eq!(Some(challenge.key_id.as_str()), key_id.mac_record_id());
        let presented = PresentedProof::MacKey(mac.answer(&challenge));
        let verified = verify(&db, &scope, &presented, &context, &act, &template)
            .await
            .unwrap();
        let record = &verified.appearance.evidence().verification;
        assert_eq!(
            record.method(),
            VerificationMethod::MacSecureEnclaveUserPresence
        );
        assert_eq!(
            record.credential_ref().map(CredentialRef::as_str),
            Some(key_id.as_str())
        );
        assert_eq!(verified.proof.algorithm, ProofKeyAlgorithm::P256MlDsa65);
        assert_eq!(verified.proof.sign_count, 0);
        assert!(verified.proof.authenticator_data.is_empty());
        assert!(verified.proof.pq_signature.is_some());
        claims::claim(&db, &scope, &verified.proof, &context)
            .await
            .unwrap();
        assert!(
            claims::claim(&db, &scope, &verified.proof, &context)
                .await
                .is_err(),
            "a replayed Mac key proof claims nothing"
        );

        // A signature over another hash than the one issued.
        let challenge = prepare_mac(&db, &scope, context.clone(), &act)
            .await
            .unwrap();
        let mut forged = mac.answer(&challenge);
        forged.signatures = mac.sign(&challenge.key_id, &challenge.ceremony_id, &[0; 32]);
        assert!(matches!(
            verify(&db, &scope, &forged.into(), &context, &act, &template).await,
            Err(Refusal::Refused(_))
        ));

        // A FIDO2 assertion on a Mac ceremony, and a Mac signature on a
        // FIDO2 ceremony.
        let challenge = prepare_mac(&db, &scope, context.clone(), &act)
            .await
            .unwrap();
        let fido: PresentedProof = ActAssertion {
            ceremony_id: challenge.ceremony_id.clone(),
            assertion: assert_over(&challenge.client_data_hash, 20),
        }
        .into();
        assert!(verify(&db, &scope, &fido, &context, &act, &template)
            .await
            .is_err());
        let fido_challenge = prepare_fido(&db, &scope, context.clone(), &act)
            .await
            .unwrap();
        let wrong = mac_key::Challenge {
            ceremony_id: fido_challenge.ceremony_id.clone(),
            key_id: challenge.key_id.clone(),
            client_data_hash: fido_challenge.client_data_hash,
            expires_at_ms: fido_challenge.expires_at_ms,
        };
        assert!(verify(
            &db,
            &scope,
            &PresentedProof::MacKey(mac.answer(&wrong)),
            &context,
            &act,
            &template
        )
        .await
        .is_err());

        // Another key's signature, and any signature once the key is removed.
        let challenge = prepare_mac(&db, &scope, context.clone(), &act)
            .await
            .unwrap();
        let stranger = TestMacKey::new(8).answer(&challenge);
        assert!(
            verify(&db, &scope, &stranger.into(), &context, &act, &template)
                .await
                .is_err()
        );
        let challenge = prepare_mac(&db, &scope, context.clone(), &act)
            .await
            .unwrap();
        let signed = verify(
            &db,
            &scope,
            &PresentedProof::MacKey(mac.answer(&challenge)),
            &context,
            &act,
            &template,
        )
        .await
        .unwrap();
        let (remove_scope, remove_id) = (scope.clone(), key_id.clone());
        let appearance = signed.appearance.clone();
        db.write(move |conn| {
            let (scope, id, appearance) =
                (remove_scope.clone(), remove_id.clone(), appearance.clone());
            Box::pin(async move {
                mac_keys::revoke_conn(
                    conn,
                    &scope,
                    &id,
                    appearance.principal(),
                    &appearance,
                    now_ms(),
                )
                .await
            })
        })
        .await
        .unwrap();
        assert!(
            claims::claim(&db, &scope, &signed.proof, &context)
                .await
                .is_err(),
            "a removed key's verified signature settles nothing"
        );
        assert!(prepare_mac(&db, &scope, context.clone(), &act)
            .await
            .is_err());
    }
}
