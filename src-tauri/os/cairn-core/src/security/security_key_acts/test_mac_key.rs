use cairn_common::identity::AppearanceSnapshot;
use cairn_common::mac_key::{self, Assertion, Challenge, PublicKeys, Signatures};
use cairn_common::pq::sig::{SigAlg, SigningKey};
use cairn_db::storage::mac_keys::{self, MacEnrollment, NewMacKey};
use cairn_db::storage::security_keys::{SecurityKeyId, SecurityKeyLabel, SecurityKeyScope};
use cairn_db::storage::LocalDb;

pub fn desktop_operator(
    installation: &str,
    method: cairn_common::identity::VerificationMethod,
) -> AppearanceSnapshot {
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceTransport, CredentialRef, PrincipalRef,
        VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
        DEVICE_OWNER_AUTHENTICATION_ISSUER,
    };

    let device_owner = method == VerificationMethod::DeviceOwnerAuthentication;
    let record = VerificationRecord::new(
        method,
        VerificationStatus::Verified,
        device_owner.then(|| DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
        None,
        None,
        Some(CredentialRef::new(super::DESKTOP_OPERATOR_CREDENTIAL_REF).unwrap()),
        VerificationStrength::new("local_shared_secret").unwrap(),
        5,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: installation.into(),
        },
        record,
        5,
        None,
    )
    .unwrap();
    let machine = PrincipalRef::Machine {
        device_id: installation.into(),
    };
    AppearanceSnapshot::new(machine, evidence, vec![], None).unwrap()
}

pub struct TestMacKey {
    p256: p256::ecdsa::SigningKey,
    mldsa65: SigningKey,
}

impl TestMacKey {
    pub fn new(seed: u8) -> Self {
        let seed = seed.max(1);
        Self {
            p256: p256::ecdsa::SigningKey::from_bytes(&[seed; 32].into()).expect("a P-256 scalar"),
            mldsa65: SigningKey::from_seed(SigAlg::MlDsa65, &[seed; 32]).expect("an ML-DSA seed"),
        }
    }

    pub fn public_keys(&self) -> PublicKeys {
        PublicKeys {
            p256: self
                .p256
                .verifying_key()
                .to_encoded_point(false)
                .as_bytes()
                .to_vec(),
            mldsa65: self.mldsa65.public_key(),
        }
    }

    pub fn sign(&self, key_id: &str, ceremony_id: &str, hash: &[u8; 32]) -> Signatures {
        use p256::ecdsa::signature::Signer;
        let message = mac_key::assertion_message(key_id, ceremony_id, hash);
        let p256: p256::ecdsa::Signature = self.p256.sign(&message);
        Signatures {
            p256: p256.to_der().as_bytes().to_vec(),
            mldsa65: self.mldsa65.sign(&message).expect("ML-DSA signs"),
        }
    }

    pub fn answer(&self, challenge: &Challenge) -> Assertion {
        Assertion {
            ceremony_id: challenge.ceremony_id.clone(),
            key_id: challenge.key_id.clone(),
            signatures: self.sign(
                &challenge.key_id,
                &challenge.ceremony_id,
                &challenge.client_data_hash,
            ),
        }
    }

    pub fn enrollment(&self, challenge: &Challenge) -> mac_key::Enrollment {
        mac_key::Enrollment {
            ceremony_id: challenge.ceremony_id.clone(),
            key_id: challenge.key_id.clone(),
            public_keys: self.public_keys(),
            signatures: self.sign(
                &challenge.key_id,
                &challenge.ceremony_id,
                &challenge.client_data_hash,
            ),
        }
    }

    pub async fn enroll(
        &self,
        db: &LocalDb,
        scope: &SecurityKeyScope,
        owner: &AppearanceSnapshot,
    ) -> SecurityKeyId {
        let key = NewMacKey {
            scope: scope.clone(),
            id: SecurityKeyId::mint_mac(),
            label: SecurityKeyLabel::new("This Mac").unwrap(),
            p256: mac_key::p256_from_x963(&self.public_keys().p256).unwrap(),
            mldsa65: self.public_keys().mldsa65,
            vouched: false,
            created_at_ms: 1_000,
        };
        let id = key.id.clone();
        let owner = owner.clone();
        let enrolled = db
            .write(move |conn| {
                let (key, owner) = (key.clone(), owner.clone());
                Box::pin(async move {
                    mac_keys::insert_active_conn(conn, &key, owner.principal(), &owner).await
                })
            })
            .await
            .unwrap();
        assert!(matches!(enrolled, MacEnrollment::Enrolled { .. }));
        id
    }

    pub async fn revoke(db: &LocalDb, scope: &SecurityKeyScope, id: &SecurityKeyId) {
        use cairn_common::identity::{
            Address, AppearanceEvidence, AppearanceTransport, CredentialRef, PrincipalRef,
            SignedCoverage, SignedDigest, VerificationRecord,
        };
        use cairn_common::operator_act::OperatorActType;
        use cairn_db::storage::security_key_ceremonies::CeremonyId;
        let now = chrono::Utc::now().timestamp_millis();
        let record = VerificationRecord::mac_key_user_presence(
            CeremonyId::mint().as_str().to_string(),
            CredentialRef::new(id.as_str()).unwrap(),
            SignedDigest::new(
                SignedCoverage::OperatorAct {
                    act_type: OperatorActType::MacKeyRemove,
                    version: 1,
                },
                [0; 32],
            )
            .unwrap(),
            now,
        )
        .unwrap();
        let principal = PrincipalRef::Machine {
            device_id: "test-device".into(),
        };
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedDesktop,
            Address::Desktop {
                device_id: "test-device".into(),
            },
            record,
            now,
            None,
        )
        .unwrap();
        let appearance = AppearanceSnapshot::new(principal, evidence, vec![], None).unwrap();
        let (scope, id) = (scope.clone(), id.clone());
        let revoked = db
            .write(move |conn| {
                let (scope, id, appearance) = (scope.clone(), id.clone(), appearance.clone());
                Box::pin(async move {
                    mac_keys::revoke_conn(
                        conn,
                        &scope,
                        &id,
                        appearance.principal(),
                        &appearance,
                        now,
                    )
                    .await
                })
            })
            .await
            .unwrap();
        assert!(matches!(revoked, mac_keys::MacRevocation::Revoked(_)));
    }
}
