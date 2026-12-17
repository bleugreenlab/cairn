//! Enrollment, removal and the forced-removal cooldown, driven through the
//! production ceremonies, verifier and registry with software keys that
//! produce real signatures.

use cairn_common::identity::{
    Address, AppearanceEvidence, CredentialRef, VerificationRecord, VerificationStrength,
    DEVICE_OWNER_AUTHENTICATION_ISSUER,
};
use cairn_common::operator_act::{self, Audience, EncodedAct, OperatorAct};
use cairn_common::security_key::{ActAssertion, RP_ID};
use cairn_db::storage::security_keys::SecurityKeyAct;

use super::*;
use crate::security::mac_key_notices;
use crate::security::security_key_acts::test_authenticator::{self, assert_over};
use crate::security::security_key_acts::test_mac_key::TestMacKey;
use crate::security::security_key_acts::{
    claim_operator_act, prepare_operator_act, IssuedChallenge, PresentedProof, Refusal, Signer,
    DESKTOP_OPERATOR_CREDENTIAL_REF,
};
use cairn_core_base::storage::migrated_test_db;

fn scope() -> SecurityKeyScope {
    SecurityKeyScope::new("install-1", DESKTOP_OPERATOR_CREDENTIAL_REF).unwrap()
}

fn desktop(method: VerificationMethod, verified_at: i64) -> AppearanceSnapshot {
    let device_owner = method == VerificationMethod::DeviceOwnerAuthentication;
    let verification = VerificationRecord::new(
        method,
        VerificationStatus::Verified,
        device_owner.then(|| DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
        None,
        None,
        Some(CredentialRef::new(DESKTOP_OPERATOR_CREDENTIAL_REF).unwrap()),
        VerificationStrength::new("local_shared_secret").unwrap(),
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

fn owner(now: i64) -> AppearanceSnapshot {
    desktop(VerificationMethod::DeviceOwnerAuthentication, now)
}

fn encode(
    act: &OperatorAct<'_>,
    id: &CeremonyId,
    issued: i64,
    expires: i64,
) -> Result<EncodedAct, String> {
    let nonce: &[u8; 32] = id.as_str().as_bytes()[4..].try_into().unwrap();
    operator_act::encode(
        act,
        Audience {
            installation_id: "install-1",
            rp_id: RP_ID,
        },
        operator_act::Challenge {
            nonce,
            issued_at_ms: issued as u64,
            expires_at_ms: expires as u64,
        },
        "An act",
    )
    .map_err(|error| error.to_string())
}

/// The desktop operator's appearance raised by a signature over `act`, as
/// the invoke floor gate claims it.
async fn signed(
    db: &LocalDb,
    signer: Signer,
    act: OperatorAct<'_>,
    answer: impl FnOnce(&IssuedChallenge) -> PresentedProof,
) -> Result<AppearanceSnapshot, Refusal> {
    let (challenge, _) = prepare_operator_act(db, &scope(), signer, "an_act", |id, i, e| {
        encode(&act, id, i, e)
    })
    .await
    .map_err(Refusal::Refused)?;
    let template = desktop(VerificationMethod::DesktopCredential, now_ms());
    claim_operator_act(
        db,
        &scope(),
        "an_act",
        &answer(&challenge),
        &template,
        |id, i, e| encode(&act, id, i, e),
    )
    .await
}

fn by_mac(mac: &TestMacKey) -> impl FnOnce(&IssuedChallenge) -> PresentedProof + '_ {
    move |challenge| match challenge {
        IssuedChallenge::MacKey(challenge) => mac.answer(challenge).into(),
        IssuedChallenge::SecurityKey(_) => panic!("expected a Mac key challenge"),
    }
}

fn by_security_key(counter: u32) -> impl FnOnce(&IssuedChallenge) -> PresentedProof {
    move |challenge| match challenge {
        IssuedChallenge::SecurityKey(challenge) => ActAssertion {
            ceremony_id: challenge.ceremony_id.clone(),
            assertion: assert_over(&challenge.client_data_hash, counter),
        }
        .into(),
        IssuedChallenge::MacKey(_) => panic!("expected a security-key challenge"),
    }
}

async fn journal(db: &LocalDb, id: &SecurityKeyId) -> Vec<SecurityKeyAct> {
    let (scope, id) = (scope(), id.clone());
    db.read(move |conn| {
        let (scope, id) = (scope.clone(), id.clone());
        Box::pin(async move { mac_keys::journal_of_conn(conn, &scope, &id).await })
    })
    .await
    .unwrap()
    .into_iter()
    .map(|event| event.act)
    .collect()
}

/// With no key in the scope, a fresh timestamp enrolls the first Mac key
/// under its carve-out; it is journaled unvouched and announced. A stale
/// timestamp is refused, and so is a second key while one is active.
#[tokio::test]
async fn a_first_key_enrolls_on_a_timestamp_unvouched_and_is_announced() {
    let db = migrated_test_db("mac-key-enroll-unvouched").await;
    let (scope, now) = (scope(), now_ms());
    let stale = owner(now - 120_000);
    assert!(
        prepare_at(&db, &scope, "This Mac", stale.principal(), &stale, now)
            .await
            .is_err(),
        "a stale timestamp enrolls nothing"
    );

    let fresh = owner(now);
    let challenge = prepare_at(&db, &scope, "This Mac", fresh.principal(), &fresh, now)
        .await
        .unwrap();
    assert!(challenge.key_id.starts_with("mk_"), "the bare record id");
    let mac = TestMacKey::new(3);

    // Possession must be the submitted key's over this challenge.
    let mut forged = mac.enrollment(&challenge);
    forged.public_keys = TestMacKey::new(4).public_keys();
    assert!(finish_at(&db, &scope, &forged, now).await.is_err());
    assert!(
        finish_at(&db, &scope, &mac.enrollment(&challenge), now)
            .await
            .is_err(),
        "a failed finish ends the ceremony"
    );

    let challenge = prepare_at(&db, &scope, "This Mac", fresh.principal(), &fresh, now)
        .await
        .unwrap();
    let enrolled = finish_at(&db, &scope, &mac.enrollment(&challenge), now)
        .await
        .unwrap();
    assert!(!enrolled.key.vouched);
    assert_eq!(enrolled.event.act, SecurityKeyAct::MacKeyEnrolledUnvouched);
    assert_eq!(
        enrolled.key.id.mac_record_id(),
        Some(challenge.key_id.as_str())
    );
    let notices = mac_key_notices::current(&db, &scope).await.unwrap();
    assert_eq!(notices.len(), 1);
    assert!(notices[0].id.starts_with("unvouched:"));
    assert!(notices[0].project_id.is_none(), "workspace-wide");

    assert!(
        prepare_at(&db, &scope, "Another", fresh.principal(), &fresh, now)
            .await
            .is_err(),
        "one active Mac key per scope"
    );
    // The new key signs; the enrollment ceremony cannot be replayed.
    assert!(finish_at(&db, &scope, &mac.enrollment(&challenge), now)
        .await
        .is_err());
    signed(
        &db,
        Signer::MacKey,
        OperatorAct::MacKeyRemove {
            key_id: &challenge.key_id,
            key_label: "This Mac",
        },
        by_mac(&mac),
    )
    .await
    .unwrap();
}

/// With a security key active, a timestamp is refused and only that key's
/// signature over `mac_key.enroll` enrolls, journaled as vouched and not
/// announced.
#[tokio::test]
async fn with_a_security_key_active_only_its_signature_enrolls() {
    let db = migrated_test_db("mac-key-enroll-vouched").await;
    let (scope, now) = (scope(), now_ms());
    test_authenticator::enroll(&db, &scope, &owner(now)).await;
    let fresh = owner(now);
    assert!(
        prepare_at(&db, &scope, "This Mac", fresh.principal(), &fresh, now)
            .await
            .is_err(),
        "no timestamp beside an active security key"
    );
    let vouched = signed(
        &db,
        Signer::SecurityKey,
        OperatorAct::MacKeyEnroll {
            key_label: "This Mac",
        },
        by_security_key(5),
    )
    .await
    .unwrap();
    let challenge = prepare_enrollment(&db, &scope, "This Mac", vouched.principal(), &vouched)
        .await
        .unwrap();
    let enrolled = finish_enrollment(&db, &scope, &TestMacKey::new(5).enrollment(&challenge))
        .await
        .unwrap();
    assert!(enrolled.key.vouched);
    assert_eq!(enrolled.event.act, SecurityKeyAct::Enrolled);
    assert!(mac_key_notices::current(&db, &scope)
        .await
        .unwrap()
        .is_empty());
}

/// While a Mac key is active the device-owner timestamp is refused; removal
/// needs a signature, after which the timestamp path reopens.
#[tokio::test]
async fn removal_needs_a_signature_and_reopens_the_timestamp_path() {
    let db = migrated_test_db("mac-key-remove").await;
    let (scope, now) = (scope(), now_ms());
    let mac = TestMacKey::new(6);
    let id = mac.enroll(&db, &scope, &owner(now)).await;
    assert_eq!(
        local_verification::device_owner_admissible(&db, &scope, now, None).await,
        Err(local_verification::MAC_KEY_ACTIVE_REFUSAL.into())
    );
    let fresh = owner(now_ms());
    assert!(remove(&db, &scope, &id, fresh.principal(), &fresh)
        .await
        .is_err());
    let record = id.mac_record_id().unwrap().to_string();
    let by_key = signed(
        &db,
        Signer::MacKey,
        OperatorAct::MacKeyRemove {
            key_id: &record,
            key_label: "This Mac",
        },
        by_mac(&mac),
    )
    .await
    .unwrap();
    let event = remove(&db, &scope, &id, by_key.principal(), &by_key)
        .await
        .unwrap();
    assert_eq!(event.act, SecurityKeyAct::Revoked);
    assert!(
        local_verification::device_owner_admissible(&db, &scope, now_ms(), None)
            .await
            .is_ok()
    );
    assert!(
        signed(
            &db,
            Signer::MacKey,
            OperatorAct::MacKeyRemove {
                key_id: &record,
                key_label: "This Mac",
            },
            by_mac(&mac),
        )
        .await
        .is_err(),
        "a removed key signs nothing"
    );
}

/// During a forced removal's cooldown the timestamp stays refused while acts
/// signed by the Mac key and by a security key are admitted; a signature
/// cancels it; once due on the runner's clock the key is revoked and the
/// timestamp path reopens. Request, cancellation and completion are distinct
/// journal events.
#[tokio::test]
async fn a_forced_removal_waits_out_its_cooldown_with_signed_acts_still_admitted() {
    let db = migrated_test_db("mac-key-forced-removal").await;
    let (scope, now) = (scope(), now_ms());
    let mac = TestMacKey::new(9);
    let id = mac.enroll(&db, &scope, &owner(now)).await;
    test_authenticator::enroll(&db, &scope, &owner(now)).await;
    let record = id.mac_record_id().unwrap().to_string();
    let remove_act = || OperatorAct::MacKeyForcedRemovalCancel {
        key_id: &record,
        key_label: "This Mac",
    };

    let by_key = signed(&db, Signer::MacKey, remove_act(), by_mac(&mac))
        .await
        .unwrap();
    assert!(
        request_forced_removal_at(&db, &scope, &id, by_key.principal(), &by_key, now)
            .await
            .is_err(),
        "a forced removal is the timestamp's carve-out, not a signed act"
    );
    let fresh = owner(now);
    let removal = request_forced_removal_at(&db, &scope, &id, fresh.principal(), &fresh, now)
        .await
        .unwrap();
    assert_eq!(
        removal.effective_at_ms - removal.requested_at_ms,
        mac_keys::FORCED_REMOVAL_COOLDOWN_MS
    );
    assert!(mac_key_notices::current(&db, &scope)
        .await
        .unwrap()
        .iter()
        .any(|hold| hold.id.starts_with("forced-removal:")));

    // Cooldown: timestamps refused, signatures admitted.
    assert!(
        local_verification::device_owner_admissible(&db, &scope, now_ms(), None)
            .await
            .is_err()
    );
    signed(&db, Signer::MacKey, remove_act(), by_mac(&mac))
        .await
        .unwrap();
    let by_security_key = signed(&db, Signer::SecurityKey, remove_act(), by_security_key(5))
        .await
        .unwrap();
    cancel_forced_removal(
        &db,
        &scope,
        &id,
        by_security_key.principal(),
        &by_security_key,
    )
    .await
    .unwrap();
    assert!(
        cancel_forced_removal(&db, &scope, &id, fresh.principal(), &fresh)
            .await
            .is_err(),
        "a timestamp cancels nothing"
    );

    let removal = request_forced_removal_at(&db, &scope, &id, fresh.principal(), &fresh, now)
        .await
        .unwrap();
    let due = removal.effective_at_ms;
    assert!(
        local_verification::device_owner_admissible(&db, &scope, due - 1, None)
            .await
            .is_err()
    );
    assert!(
        local_verification::device_owner_admissible(&db, &scope, due, None)
            .await
            .is_ok(),
        "due on the runner's clock: revoked, and the timestamp path reopens"
    );
    assert!(mac_keys::active(&db, &scope).await.unwrap().is_none());
    // Both endings are announced as resolved, the completion after a restart
    // or an approval's admission settled it alike.
    let resolved: Vec<_> = mac_key_notices::current_at(&db, &scope, due)
        .await
        .unwrap()
        .into_iter()
        .filter(|hold| hold.released_at.is_some())
        .map(|hold| hold.reason)
        .collect();
    assert_eq!(resolved.len(), 2, "{resolved:?}");
    assert!(resolved[0].contains("was removed"));
    assert!(resolved[1].contains("was cancelled"));
    assert_eq!(
        journal(&db, &id).await,
        vec![
            SecurityKeyAct::MacKeyEnrolledUnvouched,
            SecurityKeyAct::ForcedRemovalRequested,
            SecurityKeyAct::ForcedRemovalCancelled,
            SecurityKeyAct::ForcedRemovalRequested,
            SecurityKeyAct::ForcedRemovalCompleted,
            SecurityKeyAct::Revoked,
        ]
    );
}
