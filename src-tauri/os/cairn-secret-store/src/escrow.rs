use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EscrowKind {
    RecoveryCode,
    OpenbaoTransit,
    OpenbaoKv,
}

impl EscrowKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RecoveryCode => "recoveryCode",
            Self::OpenbaoTransit => "openbaoTransit",
            Self::OpenbaoKv => "openbaoKv",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::RecoveryCode => "recovery code",
            Self::OpenbaoTransit => "OpenBao transit key",
            Self::OpenbaoKv => "OpenBao KV entry",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IssuedBy {
    pub principal: PrincipalRef,
    pub appearance: AppearanceSnapshot,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub(crate) enum EscrowRecord {
    RecoveryCode(RecoveryCodeRecord),
    OpenbaoTransit(OpenbaoTransitRecord),
    OpenbaoKv(OpenbaoKvRecord),
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct RecoveryCodeRecord {
    pub code_id: String,
    pub wrapped: String,
    pub issued_at: i64,
    pub issued_by_sealed: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct OpenbaoTransitRecord {
    pub address: String,
    #[serde(default)]
    pub namespace: Option<String>,
    pub mount: String,
    pub key: String,
    pub key_version: u32,
    pub wrapped: String,
    #[serde(default)]
    pub ca_fingerprint: Option<String>,
    pub issued_at: i64,
    #[serde(default)]
    pub last_verified_at: Option<i64>,
    pub issued_by_sealed: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct OpenbaoKvRecord {
    pub address: String,
    #[serde(default)]
    pub namespace: Option<String>,
    pub mount: String,
    pub path: String,
    pub kv_version: u64,
    #[serde(default)]
    pub ca_fingerprint: Option<String>,
    pub issued_at: i64,
    #[serde(default)]
    pub last_verified_at: Option<i64>,
    pub issued_by_sealed: String,
}

impl EscrowRecord {
    pub fn kind(&self) -> EscrowKind {
        match self {
            Self::RecoveryCode(_) => EscrowKind::RecoveryCode,
            Self::OpenbaoTransit(_) => EscrowKind::OpenbaoTransit,
            Self::OpenbaoKv(_) => EscrowKind::OpenbaoKv,
        }
    }

    pub fn issued_at(&self) -> i64 {
        match self {
            Self::RecoveryCode(record) => record.issued_at,
            Self::OpenbaoTransit(record) => record.issued_at,
            Self::OpenbaoKv(record) => record.issued_at,
        }
    }

    pub fn issued_by_sealed(&self) -> &str {
        match self {
            Self::RecoveryCode(record) => &record.issued_by_sealed,
            Self::OpenbaoTransit(record) => &record.issued_by_sealed,
            Self::OpenbaoKv(record) => &record.issued_by_sealed,
        }
    }
}

pub(crate) fn wrap_aad(kind: EscrowKind, key_id: &str) -> Vec<u8> {
    let mut aad = b"cairn-secret-store/v2/escrow\0".to_vec();
    aad.extend_from_slice(kind.as_str().as_bytes());
    aad.push(0);
    aad.extend_from_slice(key_id.as_bytes());
    aad
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EscrowStatus {
    pub key_id: String,
    pub epoch: u64,
    pub written_at: Option<i64>,
    pub slots: usize,
    pub recovery_code: Option<RecoveryCodeStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryCodeStatus {
    pub code_id: String,
    pub issued_at: i64,
}
