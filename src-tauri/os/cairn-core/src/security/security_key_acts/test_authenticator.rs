//! Software CTAP2 authenticator for exercising the real runner verifier.

use super::*;
use cairn_common::security_key::{Assertion, Attachment, Protocol, PublicKey, RP_ID};
use cairn_db::storage::security_keys::{
    CredentialMaterial, NewSecurityKey, PendingInsert, SecurityKeyLabel, UnverifiedAttestation,
};

pub const CREDENTIAL: [u8; 48] = [9; 48];

fn signer() -> ed25519_dalek::SigningKey {
    ed25519_dalek::SigningKey::from_bytes(&[9; 32])
}

pub fn assert_over(hash: &[u8; 32], counter: u32) -> Assertion {
    let mut data = Sha256::digest(RP_ID.as_bytes()).to_vec();
    data.push(0x01);
    data.extend_from_slice(&counter.to_be_bytes());
    let mut message = data.clone();
    message.extend_from_slice(hash);
    Assertion {
        credential_id: CREDENTIAL.to_vec(),
        authenticator_data: data,
        signature: ed25519_dalek::Signer::sign(&signer(), &message)
            .to_bytes()
            .to_vec(),
        protocol: Protocol::Ctap2,
        attachment: Attachment::CrossPlatform,
    }
}

pub async fn enroll(db: &LocalDb, scope: &SecurityKeyScope, owner: &AppearanceSnapshot) {
    let public_key = PublicKey::Ed25519 {
        x: signer().verifying_key().to_bytes(),
    };
    let key = NewSecurityKey {
        scope: scope.clone(),
        label: SecurityKeyLabel::new("Desk key").unwrap(),
        material: CredentialMaterial::new(
            CREDENTIAL.to_vec(),
            &public_key.to_cose(),
            KeyAlgorithm::Ed25519,
        )
        .unwrap(),
        registration_counter: 1,
        attestation: UnverifiedAttestation::new("packed", [0xab; 16], None).unwrap(),
        created_at_ms: 1_000,
    };
    let PendingInsert::Inserted(id) = keys::insert_pending(db, &key).await.unwrap() else {
        panic!("not inserted");
    };
    let scope = scope.clone();
    let owner = owner.clone();
    db.write(move |conn| {
        let (scope, id, owner) = (scope.clone(), id.clone(), owner.clone());
        Box::pin(async move {
            keys::activate_conn(conn, &scope, &id, 2, owner.principal(), &owner, 2_000).await
        })
    })
    .await
    .unwrap();
}
