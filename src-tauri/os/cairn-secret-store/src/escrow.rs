//! Escrow: copies of the data key wrapped for a second holder, carried inside
//! the sealed file itself.
//!
//! Each record wraps the data key under a key the store never keeps: a
//! recovery code the operator wrote down ([`crate::recovery`]), or an OpenBao
//! transit key. The wrapped key is ciphertext, so it travels with every copy
//! of the file, and a copy plus its unwrapping key is a working store on any
//! machine. The platform holder is never involved: escrow wraps the key into
//! the file, it does not export it from custody.
//!
//! What restore needs before it can unlock is in the clear: the kind, the
//! code's short id, the wrapped key, when it was issued, and for OpenBao the
//! server's locator. Who issued the record is sealed under the data key
//! ([`IssuedBy`]), so a copied backup names no principal, device or
//! appearance.
//!
//! At most one record of each kind: issuing a new recovery code replaces the
//! old record, though backups taken before still carry it and still open with
//! the old code.

use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use serde::{Deserialize, Serialize};

/// Which kind of escrow a record is.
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

    /// How the operator knows it.
    pub fn label(self) -> &'static str {
        match self {
            Self::RecoveryCode => "recovery code",
            Self::OpenbaoTransit => "OpenBao transit key",
            Self::OpenbaoKv => "OpenBao KV entry",
        }
    }
}

/// The principal who set up an escrow record and how they appeared, as this
/// machine recorded it. Sealed into the record; a restore elsewhere reads it
/// as what the backup asserts, never as something it witnessed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IssuedBy {
    pub principal: PrincipalRef,
    pub appearance: AppearanceSnapshot,
}

/// One escrow record, as the file carries it.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub(crate) enum EscrowRecord {
    RecoveryCode(RecoveryCodeRecord),
    OpenbaoTransit(OpenbaoTransitRecord),
    OpenbaoKv(OpenbaoKvRecord),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct RecoveryCodeRecord {
    /// `R-` and four Crockford characters derived from the code: tells a
    /// wrong code from a corrupt record without revealing the code.
    pub code_id: String,
    /// The data key under the code's wrap key: base64 nonce, ciphertext, tag.
    pub wrapped: String,
    /// Unix seconds.
    pub issued_at: i64,
    pub issued_by_sealed: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct OpenbaoTransitRecord {
    pub address: String,
    #[serde(default)]
    pub namespace: Option<String>,
    pub mount: String,
    pub key: String,
    pub key_version: u32,
    /// OpenBao's `vault:vN:...` ciphertext of the data key.
    pub wrapped: String,
    #[serde(default)]
    pub ca_fingerprint: Option<String>,
    pub issued_at: i64,
    #[serde(default)]
    pub last_verified_at: Option<i64>,
    pub issued_by_sealed: String,
}

#[derive(Clone, Serialize, Deserialize)]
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

/// The associated data a wrapped data key is sealed under: the record's kind
/// and the id of the key it wraps, so a wrap is bound to its own store. The
/// same bytes go to OpenBao transit as `associated_data`.
pub(crate) fn wrap_aad(kind: EscrowKind, key_id: &str) -> Vec<u8> {
    let mut aad = b"cairn-secret-store/v2/escrow\0".to_vec();
    aad.extend_from_slice(kind.as_str().as_bytes());
    aad.push(0);
    aad.extend_from_slice(key_id.as_bytes());
    aad
}

/// What the store's escrow looks like, for the operator and for the
/// agent-visible settings summary. Non-secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EscrowStatus {
    pub key_id: String,
    pub epoch: u64,
    /// Unix seconds; absent in a file last written before format v2.
    pub written_at: Option<i64>,
    pub slots: usize,
    pub recovery_code: Option<RecoveryCodeStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryCodeStatus {
    pub code_id: String,
    pub issued_at: i64,
}
