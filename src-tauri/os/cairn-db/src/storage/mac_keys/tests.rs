use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceTransport, CredentialRef, SignedCoverage, SignedDigest,
    VerificationRecord, VerificationStatus, VerificationStrength,
    DEVICE_OWNER_AUTHENTICATION_ISSUER,
};

use super::*;
use crate::storage::migrated_test_db;

fn scope() -> SecurityKeyScope {
    SecurityKeyScope::new("install-1", "desktop_operator_credential").unwrap()
}

fn appearance(method: VerificationMethod) -> (PrincipalRef, AppearanceSnapshot) {
    let principal = PrincipalRef::Machine {
        device_id: "test-device".into(),
    };
    let signed =
        SignedDigest::new(SignedCoverage::MaterialProjection { version: 1 }, [7; 32]).unwrap();
    let verification = match method {
        VerificationMethod::DeviceOwnerAuthentication => VerificationRecord::new(
            method,
            VerificationStatus::Verified,
            Some(DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
            None,
            None,
            Some(CredentialRef::new("desktop_operator_credential").unwrap()),
            VerificationStrength::new("device_owner_authentication").unwrap(),
            5,
            Vec::new(),
        ),
        VerificationMethod::Fido2SecurityKeyUserPresence => {
            VerificationRecord::security_key_user_presence(
                "skc_1".into(),
                CredentialRef::new("security-key:sk_33c0dabe7ef94071a321966b3819b3e5").unwrap(),
                cairn_common::identity::ProofAlgorithm::Ed25519,
                signed,
                5,
            )
        }
        VerificationMethod::MacSecureEnclaveUserPresence => {
            VerificationRecord::mac_key_user_presence(
                "skc_1".into(),
                CredentialRef::new("mac-key:mk_33c0dabe7ef94071a321966b3819b3e5").unwrap(),
                signed,
                5,
            )
        }
        other => panic!("no test appearance for {other:?}"),
    }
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
    let appearance = AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
    (principal, appearance)
}

fn new_key(vouched: bool) -> NewMacKey {
    NewMacKey {
        scope: scope(),
        id: SecurityKeyId::mint_mac(),
        label: SecurityKeyLabel::new("This Mac").unwrap(),
        p256: PublicKey::Es256 {
            x: [1; 32],
            y: [2; 32],
        },
        mldsa65: vec![3; MLDSA65_PUBLIC_KEY_LEN],
        vouched,
        created_at_ms: 1_000,
    }
}

async fn enroll_as(
    db: &LocalDb,
    key: NewMacKey,
    method: VerificationMethod,
) -> DbResult<MacEnrollment> {
    let (principal, appearance) = appearance(method);
    db.write(move |conn| {
        let (key, principal, appearance) = (key.clone(), principal.clone(), appearance.clone());
        Box::pin(async move { insert_active_conn(conn, &key, &principal, &appearance).await })
    })
    .await
}

async fn enroll(db: &LocalDb, key: NewMacKey) -> DbResult<MacEnrollment> {
    let method = if key.vouched {
        VerificationMethod::Fido2SecurityKeyUserPresence
    } else {
        VerificationMethod::DeviceOwnerAuthentication
    };
    enroll_as(db, key, method).await
}

async fn request(db: &LocalDb, id: &SecurityKeyId, now: i64) -> DbResult<ForcedRemovalRequest> {
    let (principal, appearance) = appearance(VerificationMethod::DeviceOwnerAuthentication);
    let id = id.clone();
    db.write(move |conn| {
        let (id, principal, appearance) = (id.clone(), principal.clone(), appearance.clone());
        Box::pin(async move {
            request_forced_removal_conn(conn, &scope(), &id, &principal, &appearance, now).await
        })
    })
    .await
}

async fn cancel(
    db: &LocalDb,
    id: &SecurityKeyId,
    method: VerificationMethod,
    now: i64,
) -> DbResult<Option<SecurityKeyEvent>> {
    let (principal, appearance) = appearance(method);
    let id = id.clone();
    db.write(move |conn| {
        let (id, principal, appearance) = (id.clone(), principal.clone(), appearance.clone());
        Box::pin(async move {
            cancel_forced_removal_conn(conn, &scope(), &id, &principal, &appearance, now).await
        })
    })
    .await
}

async fn acts(db: &LocalDb, id: &SecurityKeyId) -> Vec<SecurityKeyAct> {
    let id = id.clone();
    db.write(move |conn| {
        let id = id.clone();
        Box::pin(async move { journal_of_conn(conn, &scope(), &id).await })
    })
    .await
    .unwrap()
    .into_iter()
    .map(|event| event.act)
    .collect()
}

/// One active key per scope; an unvouched enrollment is journaled as such and
/// needs the device-owner check, a vouched one a security key's signature.
#[tokio::test]
async fn enrollment_is_single_and_records_whether_it_was_vouched() {
    let db = migrated_test_db("mac-key-enrollment").await;
    let first = new_key(false);
    let MacEnrollment::Enrolled { key, .. } = enroll(&db, first.clone()).await.unwrap() else {
        panic!("not enrolled");
    };
    assert!(!key.vouched);
    assert_eq!(key.state, SecurityKeyState::Active);
    assert_eq!(
        acts(&db, &first.id).await,
        [SecurityKeyAct::MacKeyEnrolledUnvouched]
    );
    assert_eq!(
        enroll(&db, new_key(true)).await.unwrap(),
        MacEnrollment::AlreadyActive
    );
    assert_eq!(active(&db, &scope()).await.unwrap().unwrap().id, first.id);
    // The FIDO2 allow-list never offers a Mac key.
    assert!(super::super::security_keys::active_keys(&db, &scope())
        .await
        .unwrap()
        .is_empty());

    // A vouched enrollment's attribution must be a security key.
    let mut wrong = new_key(true);
    wrong.scope = SecurityKeyScope::new("install-2", "desktop_operator_credential").unwrap();
    assert!(
        enroll_as(&db, wrong, VerificationMethod::DeviceOwnerAuthentication)
            .await
            .is_err()
    );

    let registry = super::super::security_keys::registry(&db, &scope())
        .await
        .unwrap();
    assert!(registry.keys.is_empty());
    assert_eq!(registry.mac_keys.len(), 1);
    assert_eq!(
        serde_json::to_value(&registry.mac_keys[0]).unwrap()["kind"],
        "mac_enclave"
    );
}

/// During the cooldown the key stays active; at its effective time on the
/// runner's clock it is revoked; a signature cancels it first.
#[tokio::test]
async fn a_forced_removal_waits_72_hours_and_a_signature_cancels_it() {
    let db = migrated_test_db("mac-key-forced-removal").await;
    let key = new_key(false);
    enroll(&db, key.clone()).await.unwrap();
    let ForcedRemovalRequest::Requested { removal, .. } =
        request(&db, &key.id, 10_000).await.unwrap()
    else {
        panic!("not requested");
    };
    assert_eq!(removal.effective_at_ms, 10_000 + FORCED_REMOVAL_COOLDOWN_MS);
    assert!(matches!(
        request(&db, &key.id, 11_000).await.unwrap(),
        ForcedRemovalRequest::AlreadyPending(_)
    ));
    // Not yet due: still active, the removal pending.
    let before = signers(&db, &scope(), removal.effective_at_ms - 1)
        .await
        .unwrap();
    assert_eq!(
        before.mac_key.unwrap().forced_removal.unwrap().id,
        removal.id
    );

    // A device-owner check cannot cancel one; a Mac key signature does.
    assert!(cancel(
        &db,
        &key.id,
        VerificationMethod::DeviceOwnerAuthentication,
        20_000
    )
    .await
    .is_err());
    assert!(cancel(
        &db,
        &key.id,
        VerificationMethod::MacSecureEnclaveUserPresence,
        20_000
    )
    .await
    .unwrap()
    .is_some());

    // Requested again, it completes exactly at its effective time.
    let ForcedRemovalRequest::Requested { removal, .. } =
        request(&db, &key.id, 30_000).await.unwrap()
    else {
        panic!("not requested again");
    };
    let due = signers(&db, &scope(), removal.effective_at_ms)
        .await
        .unwrap();
    assert!(due.mac_key.is_none());
    // Both endings stay reported, newest first, from the removals' own state.
    let settled = settled_removals(&db, &scope(), removal.effective_at_ms)
        .await
        .unwrap();
    assert_eq!(
        settled
            .iter()
            .map(|r| (r.outcome, r.settled_at_ms))
            .collect::<Vec<_>>(),
        [
            (RemovalOutcome::Completed, removal.effective_at_ms),
            (RemovalOutcome::Cancelled, 20_000),
        ]
    );
    assert!(settled_removals(
        &db,
        &scope(),
        removal.effective_at_ms + SETTLED_REMOVAL_SHOWN_MS + 1
    )
    .await
    .unwrap()
    .is_empty());
    // Request, cancellation and completion are distinct acts; the completion
    // and its revocation share the runner's timestamp.
    assert_eq!(
        acts_sorted(&acts(&db, &key.id).await),
        acts_sorted(&[
            SecurityKeyAct::MacKeyEnrolledUnvouched,
            SecurityKeyAct::ForcedRemovalRequested,
            SecurityKeyAct::ForcedRemovalCancelled,
            SecurityKeyAct::ForcedRemovalRequested,
            SecurityKeyAct::ForcedRemovalCompleted,
            SecurityKeyAct::Revoked,
        ])
    );
}

fn acts_sorted(acts: &[SecurityKeyAct]) -> Vec<SecurityKeyAct> {
    let mut acts = acts.to_vec();
    acts.sort_by_key(|act| act.as_str());
    acts
}

/// The schema refuses a shortened cooldown and an early completion, whatever
/// the caller writes.
#[tokio::test]
async fn the_schema_pins_the_cooldown() {
    let db = migrated_test_db("mac-key-cooldown-pin").await;
    let key = new_key(false);
    enroll(&db, key.clone()).await.unwrap();
    let insert =
        |effective: i64| {
            let id = key.id.clone();
            let db = &db;
            async move {
                db.execute(
                "INSERT INTO mac_key_forced_removals (id,key_id,installation_id,credential_scope,\
                 requested_at_ms,effective_at_ms,state,principal_json,appearance_json) \
                 VALUES ('mfr_00000000000000000000000000000000',?1,'install-1',\
                 'desktop_operator_credential',0,?2,'pending','{}','{}')",
                vec![Value::Text(id.as_str().to_string()), Value::Integer(effective)],
            )
            .await
            }
        };
    assert!(insert(1_000).await.is_err());
    insert(FORCED_REMOVAL_COOLDOWN_MS).await.unwrap();
    assert!(db
        .execute(
            "UPDATE mac_key_forced_removals SET state='completed',settled_at_ms=1",
            Vec::<Value>::new(),
        )
        .await
        .is_err());
}
