//! Canonical bytes accepted by native operator-act signers.
use std::fmt::Write;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const VERSION: u16 = 1;
pub const DOMAIN: &[u8] = b"cairn.operator_act.v1\0";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OperatorActType {
    #[serde(rename = "permission.allow_lifetime")]
    PermissionAllowLifetime,
    #[serde(rename = "permission.allow_all")]
    PermissionAllowAll,
    #[serde(rename = "base_merge_policy.set")]
    BaseMergePolicySet,
    #[serde(rename = "conversation.agent_text.set")]
    ConversationAgentTextSet,
    #[serde(rename = "fence.widen_agent")]
    FenceWidenAgent,
    #[serde(rename = "fence.accept_command")]
    FenceAcceptCommand,
    #[serde(rename = "mac_key.enroll")]
    MacKeyEnroll,
    #[serde(rename = "mac_key.remove")]
    MacKeyRemove,
    #[serde(rename = "mac_key.forced_removal_cancel")]
    MacKeyForcedRemovalCancel,
    #[serde(rename = "security_key.enroll")]
    SecurityKeyEnroll,
    #[serde(rename = "security_key.revoke")]
    SecurityKeyRevoke,
    #[serde(rename = "capacity_grant.mint")]
    CapacityGrantMint,
    #[serde(rename = "storage.backend.set")]
    StorageBackendSet,
    #[serde(rename = "storage.backup.reduce")]
    StorageBackupReduce,
    #[serde(rename = "storage.backup.destination.add")]
    StorageBackupDestinationAdd,
    #[serde(rename = "storage.backup.destination.retarget")]
    StorageBackupDestinationRetarget,
    #[serde(rename = "storage.backup.destination.reduce")]
    StorageBackupDestinationReduce,
    #[serde(rename = "storage.backup.destination.remove")]
    StorageBackupDestinationRemove,
    #[serde(rename = "remote_client.enroll")]
    RemoteClientEnroll,
    #[serde(rename = "workspace.export")]
    WorkspaceExport,
    #[serde(rename = "workspace.reset")]
    WorkspaceReset,
    #[serde(rename = "workspace.uninstall")]
    WorkspaceUninstall,
}

#[derive(Clone, Copy)]
pub enum StorageBackupDestinationAct {
    Add,
    Retarget,
    Reduce,
    Remove,
}

impl From<StorageBackupDestinationAct> for OperatorActType {
    fn from(act: StorageBackupDestinationAct) -> Self {
        match act {
            StorageBackupDestinationAct::Add => Self::StorageBackupDestinationAdd,
            StorageBackupDestinationAct::Retarget => Self::StorageBackupDestinationRetarget,
            StorageBackupDestinationAct::Reduce => Self::StorageBackupDestinationReduce,
            StorageBackupDestinationAct::Remove => Self::StorageBackupDestinationRemove,
        }
    }
}

impl OperatorActType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PermissionAllowLifetime => "permission.allow_lifetime",
            Self::PermissionAllowAll => "permission.allow_all",
            Self::BaseMergePolicySet => "base_merge_policy.set",
            Self::ConversationAgentTextSet => "conversation.agent_text.set",
            Self::FenceWidenAgent => "fence.widen_agent",
            Self::FenceAcceptCommand => "fence.accept_command",
            Self::MacKeyEnroll => "mac_key.enroll",
            Self::MacKeyRemove => "mac_key.remove",
            Self::MacKeyForcedRemovalCancel => "mac_key.forced_removal_cancel",
            Self::SecurityKeyEnroll => "security_key.enroll",
            Self::SecurityKeyRevoke => "security_key.revoke",
            Self::CapacityGrantMint => "capacity_grant.mint",
            Self::StorageBackendSet => "storage.backend.set",
            Self::StorageBackupReduce => "storage.backup.reduce",
            Self::StorageBackupDestinationAdd => "storage.backup.destination.add",
            Self::StorageBackupDestinationRetarget => "storage.backup.destination.retarget",
            Self::StorageBackupDestinationReduce => "storage.backup.destination.reduce",
            Self::StorageBackupDestinationRemove => "storage.backup.destination.remove",
            Self::RemoteClientEnroll => "remote_client.enroll",
            Self::WorkspaceExport => "workspace.export",
            Self::WorkspaceReset => "workspace.reset",
            Self::WorkspaceUninstall => "workspace.uninstall",
        }
    }
}

pub enum OperatorAct<'a> {
    RemoteClientEnroll {
        display_name: &'a str,
        key_fingerprint: Option<&'a str>,
        grant_expiry: &'a str,
        principal: &'a str,
        key_backing: &'a str,
        host_key_fingerprints: Option<&'a str>,
        host_identifiers: Option<&'a str>,
    },
    WorkspaceExport {
        destination: &'a str,
        sqlite: bool,
        json_markdown: bool,
    },
    WorkspaceReset {
        plan_digest: &'a str,
    },
    WorkspaceUninstall {
        plan_digest: &'a str,
    },
    PermissionAllowLifetime {
        request_id: &'a str,
        scope: &'a str,
        mode: &'a str,
        lifetime: &'a str,
    },
    PermissionAllowAll {
        request_id: &'a str,
        node: &'a str,
        agent_id: &'a str,
    },
    BaseMergePolicySet {
        project_id: &'a str,
        state: &'a str,
        approval_enrollment_id: Option<&'a str>,
    },
    ConversationAgentTextSet {
        address: &'a str,
        target: &'a str,
        enabled: bool,
    },
    FenceWidenAgent {
        target: &'a str,
        from: &'a str,
        to: &'a str,
    },
    FenceAcceptCommand {
        project_id: &'a str,
        command: &'a str,
    },
    /// Enrolling this Mac's key, signed by an enrolled security key.
    MacKeyEnroll {
        key_label: &'a str,
    },
    /// Removing this Mac's key now; `key_id` is its bare `mk_` record id.
    MacKeyRemove {
        key_id: &'a str,
        key_label: &'a str,
    },
    MacKeyForcedRemovalCancel {
        key_id: &'a str,
        key_label: &'a str,
    },
    /// Enrolling a security key, signed by this Mac's key.
    SecurityKeyEnroll {
        key_label: &'a str,
    },
    /// Removing a security key, signed by this Mac's key; `key_id` is its
    /// registry reference.
    SecurityKeyRevoke {
        key_id: &'a str,
        key_label: &'a str,
    },
    CapacityGrantMint {
        executor_id: &'a str,
        service_run_id: &'a str,
        service_principal: &'a str,
        max_cores: &'a str,
        max_memory_bytes: &'a str,
    },
    /// Changing `storage.backend`; `from` and `to` are the in-force and
    /// proposed backend descriptors.
    StorageBackendSet {
        from: &'a str,
        to: &'a str,
    },
    /// A `storage.backup` edit that reduces recovery depth; `from` and `to`
    /// are the in-force and proposed backup descriptors.
    StorageBackupReduce {
        from: &'a str,
        to: &'a str,
    },
    StorageBackupDestination {
        act_type: StorageBackupDestinationAct,
        destination: &'a str,
        from: &'a str,
        to: &'a str,
    },
}

enum Field<'a> {
    String(&'a str),
    Bool(bool),
    Absent,
}

impl<'a> OperatorAct<'a> {
    fn schema(&self) -> (OperatorActType, Vec<(&'static str, Field<'a>)>) {
        use Field::{Absent, Bool, String as Text};
        use OperatorActType::*;
        match *self {
            Self::RemoteClientEnroll {
                display_name,
                key_fingerprint,
                grant_expiry,
                principal,
                key_backing,
                host_key_fingerprints,
                host_identifiers,
            } => (
                RemoteClientEnroll,
                vec![
                    ("device_kind", Text("remote_client")),
                    ("display_name", Text(display_name)),
                    ("key_fingerprint", key_fingerprint.map_or(Absent, Text)),
                    ("grant_expiry", Text(grant_expiry)),
                    ("principal", Text(principal)),
                    ("key_backing", Text(key_backing)),
                    (
                        "host_key_fingerprints",
                        host_key_fingerprints.map_or(Absent, Text),
                    ),
                    ("host_identifiers", host_identifiers.map_or(Absent, Text)),
                ],
            ),
            Self::WorkspaceExport {
                destination,
                sqlite,
                json_markdown,
            } => (
                WorkspaceExport,
                vec![
                    ("destination", Text(destination)),
                    ("sqlite", Bool(sqlite)),
                    ("json_markdown", Bool(json_markdown)),
                ],
            ),
            Self::WorkspaceReset { plan_digest } => {
                (WorkspaceReset, vec![("plan_digest", Text(plan_digest))])
            }
            Self::WorkspaceUninstall { plan_digest } => {
                (WorkspaceUninstall, vec![("plan_digest", Text(plan_digest))])
            }
            Self::PermissionAllowLifetime {
                request_id,
                scope,
                mode,
                lifetime,
            } => (
                PermissionAllowLifetime,
                vec![
                    ("request_id", Text(request_id)),
                    ("scope", Text(scope)),
                    ("mode", Text(mode)),
                    ("lifetime", Text(lifetime)),
                ],
            ),
            Self::PermissionAllowAll {
                request_id,
                node,
                agent_id,
            } => (
                PermissionAllowAll,
                vec![
                    ("request_id", Text(request_id)),
                    ("node", Text(node)),
                    ("agent_id", Text(agent_id)),
                ],
            ),
            Self::BaseMergePolicySet {
                project_id,
                state,
                approval_enrollment_id,
            } => (
                BaseMergePolicySet,
                vec![
                    ("project_id", Text(project_id)),
                    ("state", Text(state)),
                    (
                        "approval_enrollment_id",
                        approval_enrollment_id.map_or(Absent, Text),
                    ),
                ],
            ),
            Self::ConversationAgentTextSet {
                address,
                target,
                enabled,
            } => (
                ConversationAgentTextSet,
                vec![
                    ("address", Text(address)),
                    ("target", Text(target)),
                    ("enabled", Bool(enabled)),
                ],
            ),
            Self::FenceWidenAgent { target, from, to } => (
                FenceWidenAgent,
                vec![
                    ("target", Text(target)),
                    ("from", Text(from)),
                    ("to", Text(to)),
                ],
            ),
            Self::FenceAcceptCommand {
                project_id,
                command,
            } => (
                FenceAcceptCommand,
                vec![("project_id", Text(project_id)), ("command", Text(command))],
            ),
            Self::MacKeyEnroll { key_label } => {
                (MacKeyEnroll, vec![("key_label", Text(key_label))])
            }
            Self::MacKeyRemove { key_id, key_label } => (
                MacKeyRemove,
                vec![("key_id", Text(key_id)), ("key_label", Text(key_label))],
            ),
            Self::MacKeyForcedRemovalCancel { key_id, key_label } => (
                MacKeyForcedRemovalCancel,
                vec![("key_id", Text(key_id)), ("key_label", Text(key_label))],
            ),
            Self::SecurityKeyEnroll { key_label } => {
                (SecurityKeyEnroll, vec![("key_label", Text(key_label))])
            }
            Self::SecurityKeyRevoke { key_id, key_label } => (
                SecurityKeyRevoke,
                vec![("key_id", Text(key_id)), ("key_label", Text(key_label))],
            ),
            Self::CapacityGrantMint {
                executor_id,
                service_run_id,
                service_principal,
                max_cores,
                max_memory_bytes,
            } => (
                CapacityGrantMint,
                vec![
                    ("executor_id", Text(executor_id)),
                    ("service_run_id", Text(service_run_id)),
                    ("service_principal", Text(service_principal)),
                    ("max_cores", Text(max_cores)),
                    ("max_memory_bytes", Text(max_memory_bytes)),
                ],
            ),
            Self::StorageBackendSet { from, to } => (
                StorageBackendSet,
                vec![("from", Text(from)), ("to", Text(to))],
            ),
            Self::StorageBackupReduce { from, to } => (
                StorageBackupReduce,
                vec![("from", Text(from)), ("to", Text(to))],
            ),
            Self::StorageBackupDestination {
                act_type,
                destination,
                from,
                to,
            } => (
                act_type.into(),
                vec![
                    ("destination", Text(destination)),
                    ("from", Text(from)),
                    ("to", Text(to)),
                ],
            ),
        }
    }
}

pub struct Audience<'a> {
    pub installation_id: &'a str,
    pub rp_id: &'a str,
}

pub struct Challenge<'a> {
    pub nonce: &'a [u8; 32],
    pub issued_at_ms: u64,
    pub expires_at_ms: u64,
}

pub struct EncodedAct {
    pub act_type: OperatorActType,
    pub bytes: Vec<u8>,
    pub summary: String,
}

impl EncodedAct {
    pub fn client_data_hash(&self) -> [u8; 32] {
        Sha256::digest(&self.bytes).into()
    }
}

pub const MAX_TEXT_BYTES: usize = 4 * 1024;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum EncodingError {
    #[error("The operator act's summary exceeds 4096 escaped bytes")]
    SummaryTooLong,
    #[error("The operator act's field {0} exceeds 4096 escaped bytes")]
    FieldTooLong(&'static str),
    #[error("The operator act's challenge expires before or at issue time")]
    InvalidExpiry,
    #[error(
        "The operator act's audience field {0} must be printable ASCII and at most 4096 bytes"
    )]
    InvalidAudience(&'static str),
    #[error("An operator act field does not fit its length prefix")]
    LengthOverflow,
    #[error("The operator act's plan digest must be 64 lowercase hex characters")]
    InvalidPlanDigest,
}

fn ascii(text: &str) -> String {
    let mut escaped = String::new();
    for ch in text.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            ' '..='~' => escaped.push(ch),
            _ => write!(escaped, "\\u{{{:x}}}", ch as u32).expect("writing to a String"),
        }
    }
    escaped
}

/// `text`'s length as an act's summary encodes it, escaped for display.
pub fn escaped_len(text: &str) -> usize {
    ascii(text).len()
}

fn variable(bytes: &mut Vec<u8>, value: &[u8]) -> Result<(), EncodingError> {
    let len = u32::try_from(value.len()).map_err(|_| EncodingError::LengthOverflow)?;
    bytes.extend(len.to_be_bytes());
    bytes.extend(value);
    Ok(())
}

/// `summary` is the runner's rendering of validated, current act facts.
/// Fields retain their original UTF-8 bytes. The signer uses the same escaping
/// for display, which is injective because a literal backslash is doubled.
pub fn encode(
    act: &OperatorAct<'_>,
    audience: Audience<'_>,
    challenge: Challenge<'_>,
    summary: &str,
) -> Result<EncodedAct, EncodingError> {
    if challenge.expires_at_ms <= challenge.issued_at_ms {
        return Err(EncodingError::InvalidExpiry);
    }
    if summary.len() > MAX_TEXT_BYTES {
        return Err(EncodingError::SummaryTooLong);
    }
    let summary = ascii(summary);
    if summary.len() > MAX_TEXT_BYTES {
        return Err(EncodingError::SummaryTooLong);
    }
    for (field, value) in [
        ("installation_id", audience.installation_id),
        ("rp_id", audience.rp_id),
    ] {
        if value.len() > MAX_TEXT_BYTES || !value.bytes().all(|byte| (b' '..=b'~').contains(&byte))
        {
            return Err(EncodingError::InvalidAudience(field));
        }
    }
    if let OperatorAct::WorkspaceReset { plan_digest }
    | OperatorAct::WorkspaceUninstall { plan_digest } = act
    {
        if plan_digest.len() != 64
            || !plan_digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(EncodingError::InvalidPlanDigest);
        }
    }
    let (act_type, fields) = act.schema();
    let mut bytes = DOMAIN.to_vec();
    bytes.extend(VERSION.to_be_bytes());
    variable(&mut bytes, act_type.as_str().as_bytes())?;
    bytes.extend(VERSION.to_be_bytes());
    variable(&mut bytes, audience.installation_id.as_bytes())?;
    variable(&mut bytes, audience.rp_id.as_bytes())?;
    bytes.extend(challenge.nonce);
    bytes.extend(challenge.issued_at_ms.to_be_bytes());
    bytes.extend(challenge.expires_at_ms.to_be_bytes());
    variable(&mut bytes, summary.as_bytes())?;
    bytes.extend((fields.len() as u16).to_be_bytes());
    for (name, value) in fields {
        variable(&mut bytes, name.as_bytes())?;
        match value {
            Field::String(value) => {
                if value.len() > MAX_TEXT_BYTES || ascii(value).len() > MAX_TEXT_BYTES {
                    return Err(EncodingError::FieldTooLong(name));
                }
                bytes.push(1);
                variable(&mut bytes, value.as_bytes())?;
            }
            Field::Bool(value) => bytes.extend([3, u8::from(value)]),
            Field::Absent => bytes.push(5),
        }
    }
    Ok(EncodedAct {
        act_type,
        bytes,
        summary,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security_key::RP_ID;

    fn fixture(act: &OperatorAct<'_>, summary: &str) -> Result<EncodedAct, EncodingError> {
        encode(
            act,
            Audience {
                installation_id: "install-1",
                rp_id: RP_ID,
            },
            Challenge {
                nonce: b"00000000000000000000000000000000",
                issued_at_ms: 1000,
                expires_at_ms: 121000,
            },
            summary,
        )
    }

    #[test]
    fn all_v1_schemas_match_published_vectors() {
        let spec = include_str!("../../../../docs/security/operator-act-encoding.md");
        let mut vectors = spec.split("Hex bytes:\n\n```text\n").skip(1).map(|block| {
            let (bytes, rest) = block.split_once("\n```").expect("published hex block");
            let (_, hash) = rest.split_once("SHA-256: `").expect("published digest");
            let (hash, _) = hash.split_once('`').expect("closing digest delimiter");
            (bytes, hash)
        });
        let mut assert_vector = |encoded: EncodedAct| {
            let (bytes, hash) = vectors.next().expect("published signing vector");
            assert_eq!(hex::encode(&encoded.bytes), bytes);
            assert_eq!(hex::encode(encoded.client_data_hash()), hash);
        };
        let encoded = fixture(
            &OperatorAct::PermissionAllowLifetime {
                request_id: "r1",
                scope: "workspace",
                mode: "shell",
                lifetime: "session",
            },
            "Allow shell for this session in the workspace",
        )
        .unwrap();
        assert_vector(encoded);
        let encoded = fixture(
            &OperatorAct::PermissionAllowAll {
                request_id: "r1",
                node: "cairn://p/demo/1/1/builder",
                agent_id: "builder",
            },
            "Turn off sandbox for builder in run 1",
        )
        .unwrap();
        assert_vector(encoded);
        let encoded = fixture(
            &OperatorAct::BaseMergePolicySet {
                project_id: "demo",
                state: "disabled",
                approval_enrollment_id: None,
            },
            "Disable phone approval for demo",
        )
        .unwrap();
        assert_vector(encoded);
        let encoded = fixture(
            &OperatorAct::ConversationAgentTextSet {
                address: "matrix:1",
                target: "cairn://p/demo/general",
                enabled: true,
            },
            "Allow agent text in Matrix room 1",
        )
        .unwrap();
        assert_vector(encoded);
        let encoded = fixture(
            &OperatorAct::FenceWidenAgent {
                target: "builder",
                from: "deny",
                to: "ask",
            },
            "Widen builder fence from deny to ask",
        )
        .unwrap();
        assert_vector(encoded);
        let encoded = fixture(
            &OperatorAct::FenceAcceptCommand {
                project_id: "demo",
                command: "ls",
            },
            "Accept ls for demo's fence",
        )
        .unwrap();
        assert_vector(encoded);
        let mac = "mk_00000000000000000000000000000001";
        for (act, summary) in [
            (
                OperatorAct::MacKeyEnroll {
                    key_label: "This Mac",
                },
                "Enroll this Mac's key \"This Mac\"",
            ),
            (
                OperatorAct::MacKeyRemove {
                    key_id: mac,
                    key_label: "This Mac",
                },
                "Remove this Mac's key \"This Mac\"",
            ),
            (
                OperatorAct::MacKeyForcedRemovalCancel {
                    key_id: mac,
                    key_label: "This Mac",
                },
                "Cancel the forced removal of this Mac's key \"This Mac\"",
            ),
            (
                OperatorAct::SecurityKeyEnroll {
                    key_label: "YubiKey",
                },
                "Enroll security key \"YubiKey\"",
            ),
            (
                OperatorAct::SecurityKeyRevoke {
                    key_id: "security-key:sk_00000000000000000000000000000002",
                    key_label: "YubiKey",
                },
                "Remove security key \"YubiKey\"",
            ),
        ] {
            assert_vector(fixture(&act, summary).unwrap());
        }
        let local = "local";
        let s3 = "s3 endpoint=https%3A%2F%2Fs3.example.com region=us-east-1 bucket=cairn \
                  prefix=%00 pathStyle=true slot=s3.cairn project=%00";
        assert_vector(
            fixture(
                &OperatorAct::StorageBackendSet {
                    from: local,
                    to: s3,
                },
                &format!("Change where this installation stores its data: {local} -> {s3}"),
            )
            .unwrap(),
        );
        let from =
            "enabled=true interval=db:86400/jj:21600 retention=24/14/8/2 minFree=10737418240";
        let to = "enabled=false interval=db:86400/jj:21600 retention=24/14/8/2 minFree=10737418240";
        assert_vector(
            fixture(
                &OperatorAct::StorageBackupReduce { from, to },
                &format!("Reduce backup recovery depth: {from} -> {to}"),
            )
            .unwrap(),
        );
        for (act_type, from, to, summary) in destination_vectors() {
            assert_vector(
                fixture(
                    &OperatorAct::StorageBackupDestination {
                        act_type,
                        destination: "nas",
                        from,
                        to,
                    },
                    summary,
                )
                .unwrap(),
            );
        }
        assert!(vectors.next().is_none(), "extra published vector");
    }

    #[test]
    fn a_teardown_act_accepts_only_a_lowercase_hex_plan_digest() {
        let digest = "0123456789abcdef".repeat(4);
        for act in [
            OperatorAct::WorkspaceReset {
                plan_digest: &digest,
            },
            OperatorAct::WorkspaceUninstall {
                plan_digest: &digest,
            },
        ] {
            assert!(fixture(&act, "reset").is_ok());
        }
        let upper = digest.to_ascii_uppercase();
        let short = &digest[..63];
        let foreign = format!("{}g", &digest[..63]);
        for bad in [upper.as_str(), short, foreign.as_str(), ""] {
            assert!(matches!(
                fixture(&OperatorAct::WorkspaceReset { plan_digest: bad }, "reset"),
                Err(EncodingError::InvalidPlanDigest)
            ));
        }
    }

    #[test]
    fn audience_fields_require_bounded_printable_ascii() {
        let installation_id = "550e8400-e29b-41d4-a716-446655440000";
        let encode_for = |installation_id: &str, rp_id: &str| {
            encode(
                &OperatorAct::MacKeyEnroll { key_label: "k" },
                Audience {
                    installation_id,
                    rp_id,
                },
                Challenge {
                    nonce: &[0; 32],
                    issued_at_ms: 1,
                    expires_at_ms: 2,
                },
                "ok",
            )
        };

        assert!(encode_for(installation_id, RP_ID).is_ok());
        let limit = " ~".repeat(MAX_TEXT_BYTES / 2);
        assert!(encode_for(&limit, RP_ID).is_ok());
        assert!(encode_for(installation_id, &limit).is_ok());

        let oversized = format!("{limit}x");
        for invalid in [oversized.as_str(), "\0", "\n", "\x7f", "é"] {
            assert_eq!(
                encode_for(invalid, RP_ID).err(),
                Some(EncodingError::InvalidAudience("installation_id"))
            );
            assert_eq!(
                encode_for(installation_id, invalid).err(),
                Some(EncodingError::InvalidAudience("rp_id"))
            );
        }
    }

    fn destination_vectors() -> [(
        StorageBackupDestinationAct,
        &'static str,
        &'static str,
        &'static str,
    ); 4] {
        const NAS: &str = "id=nas label=NAS target=(directory path=%2FVolumes%2Fnas) \
             enabled=true interval=db:86400/jj:21600 retention=24/14/8/2 minFree=10737418240";
        const MOVED: &str = "id=nas label=NAS target=(directory path=%2FVolumes%2Fnas2) \
             enabled=true interval=db:86400/jj:21600 retention=24/14/8/2 minFree=10737418240";
        const OFF: &str = "id=nas label=NAS target=(directory path=%2FVolumes%2Fnas) \
             enabled=false interval=db:86400/jj:21600 retention=24/14/8/2 minFree=10737418240";
        [
            (
                StorageBackupDestinationAct::Add,
                "absent",
                NAS,
                "Add backup destination \"NAS\" (id nas): send backups to directory \
                 path=%2FVolumes%2Fnas; enabled=true interval=db:86400/jj:21600 \
                 retention=24/14/8/2 minFree=10737418240",
            ),
            (
                StorageBackupDestinationAct::Retarget,
                NAS,
                MOVED,
                "Move backup destination \"NAS\" (id nas) from directory path=%2FVolumes%2Fnas \
                 to directory path=%2FVolumes%2Fnas2",
            ),
            (
                StorageBackupDestinationAct::Reduce,
                NAS,
                OFF,
                "Reduce backup recovery depth for \"NAS\" (id nas, directory \
                 path=%2FVolumes%2Fnas): disable backups; enabled=true interval=db:86400/jj:21600 \
                 retention=24/14/8/2 minFree=10737418240 -> enabled=false \
                 interval=db:86400/jj:21600 retention=24/14/8/2 minFree=10737418240",
            ),
            (
                StorageBackupDestinationAct::Remove,
                NAS,
                "removed",
                "Remove backup destination \"NAS\" (id nas, directory path=%2FVolumes%2Fnas); \
                 snapshots already there are kept",
            ),
        ]
    }

    #[test]
    fn summary_is_ascii_and_never_truncated() {
        let act = OperatorAct::FenceAcceptCommand {
            project_id: "demo",
            command: "ls",
        };
        assert_eq!(
            fixture(&act, "Allow café\n").unwrap().summary,
            r"Allow caf\u{e9}\u{a}",
        );
        assert!(fixture(&act, &"x".repeat(MAX_TEXT_BYTES)).is_ok());
        assert!(matches!(
            fixture(&act, &"x".repeat(MAX_TEXT_BYTES + 1)),
            Err(EncodingError::SummaryTooLong)
        ));
    }
}
