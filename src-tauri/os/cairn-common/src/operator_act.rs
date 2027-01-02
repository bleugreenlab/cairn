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
    #[serde(rename = "base_merge_authority.set")]
    BaseMergeAuthoritySet,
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
    #[serde(rename = "cairnos.install")]
    CairnosInstall,
    #[serde(rename = "cairnos.join")]
    CairnosJoin,
    #[serde(rename = "installation.move")]
    InstallationMove,
    #[serde(rename = "installation.move_override")]
    InstallationMoveOverride,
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
            Self::BaseMergeAuthoritySet => "base_merge_authority.set",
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
            Self::CairnosInstall => "cairnos.install",
            Self::CairnosJoin => "cairnos.join",
            Self::InstallationMove => "installation.move",
            Self::InstallationMoveOverride => "installation.move_override",
        }
    }
}

pub enum OperatorAct<'a> {
    InstallationMove {
        move_id: &'a str,
        direction: &'a str,
        target_name: &'a str,
        target_home: &'a str,
        source_machine: &'a str,
        source_home: &'a str,
        offer_fingerprint: &'a str,
        recipient_key_fingerprint: &'a str,
        gui_certificate_pin: &'a str,
        ssh_host_key_fingerprints: &'a str,
        release_by_ms: u64,
        snapshot_id: &'a str,
        manifest_sha256: &'a str,
    },
    InstallationMoveOverride {
        move_id: &'a str,
        machine: &'a str,
        home: &'a str,
        released_at_ms: u64,
        backup_instance_id: &'a str,
    },
    RemoteClientEnroll {
        display_name: &'a str,
        key_fingerprint: Option<&'a str>,
        grant_expiry: &'a str,
        principal: &'a str,
        key_backing: &'a str,
        host_key_fingerprints: Option<&'a str>,
        host_identifiers: Option<&'a str>,
        reserved_by_machine: Option<&'a str>,
        ran_executor: bool,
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
    BaseMergeAuthoritySet {
        project_id: &'a str,
        authority: &'a str,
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
    MacKeyEnroll {
        key_label: &'a str,
    },
    MacKeyRemove {
        key_id: &'a str,
        key_label: &'a str,
    },
    MacKeyForcedRemovalCancel {
        key_id: &'a str,
        key_label: &'a str,
    },
    SecurityKeyEnroll {
        key_label: &'a str,
    },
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
    StorageBackendSet {
        from: &'a str,
        to: &'a str,
    },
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
    Integer(u64),
    Bool(bool),
    Absent,
}

impl<'a> OperatorAct<'a> {
    fn schema(&self) -> (OperatorActType, Vec<(&'static str, Field<'a>)>) {
        use Field::{Absent, Bool, Integer, String as Text};
        use OperatorActType::*;
        match *self {
            Self::InstallationMove {
                move_id,
                direction,
                target_name,
                target_home,
                source_machine,
                source_home,
                offer_fingerprint,
                recipient_key_fingerprint,
                gui_certificate_pin,
                ssh_host_key_fingerprints,
                release_by_ms,
                snapshot_id,
                manifest_sha256,
            } => (
                InstallationMove,
                vec![
                    ("move_id", Text(move_id)),
                    ("direction", Text(direction)),
                    ("target_name", Text(target_name)),
                    ("target_home", Text(target_home)),
                    ("source_machine", Text(source_machine)),
                    ("source_home", Text(source_home)),
                    ("offer_fingerprint", Text(offer_fingerprint)),
                    ("recipient_key_fingerprint", Text(recipient_key_fingerprint)),
                    ("gui_certificate_pin", Text(gui_certificate_pin)),
                    ("ssh_host_key_fingerprints", Text(ssh_host_key_fingerprints)),
                    ("release_by_ms", Integer(release_by_ms)),
                    ("snapshot_id", Text(snapshot_id)),
                    ("manifest_sha256", Text(manifest_sha256)),
                ],
            ),
            Self::InstallationMoveOverride {
                move_id,
                machine,
                home,
                released_at_ms,
                backup_instance_id,
            } => (
                InstallationMoveOverride,
                vec![
                    ("move_id", Text(move_id)),
                    ("machine", Text(machine)),
                    ("home", Text(home)),
                    ("released_at_ms", Integer(released_at_ms)),
                    ("backup_instance_id", Text(backup_instance_id)),
                ],
            ),
            Self::RemoteClientEnroll {
                display_name,
                key_fingerprint,
                grant_expiry,
                principal,
                key_backing,
                host_key_fingerprints,
                host_identifiers,
                reserved_by_machine,
                ran_executor,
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
                    (
                        "reserved_by_machine",
                        reserved_by_machine.map_or(Absent, Text),
                    ),
                    ("ran_executor", Bool(ran_executor)),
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
            Self::BaseMergeAuthoritySet {
                project_id,
                authority,
            } => (
                BaseMergeAuthoritySet,
                vec![
                    ("project_id", Text(project_id)),
                    ("authority", Text(authority)),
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
    #[error("The operator act's field {0} is empty or contains a NUL")]
    InvalidCairnosField(&'static str),
    #[error("The operator act must select at least one disk to erase")]
    EmptyErase,
    #[error("The operator act must select exactly one system disk")]
    SystemDiskCount,
    #[error("A selected disk's serial is not unique")]
    DuplicateSerial,
    #[error("A selected disk's serial is absent from the inventory")]
    MissingDiskSerial,
}

pub(crate) fn ascii(text: &str) -> String {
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

pub fn escaped_len(text: &str) -> usize {
    ascii(text).len()
}

fn variable(bytes: &mut Vec<u8>, value: &[u8]) -> Result<(), EncodingError> {
    let len = u32::try_from(value.len()).map_err(|_| EncodingError::LengthOverflow)?;
    bytes.extend(len.to_be_bytes());
    bytes.extend(value);
    Ok(())
}

pub fn encode(
    act: &OperatorAct<'_>,
    audience: Audience<'_>,
    challenge: Challenge<'_>,
    summary: &str,
) -> Result<EncodedAct, EncodingError> {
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
    encode_fields(act_type, fields, audience, challenge, summary)
}

fn encode_fields(
    act_type: OperatorActType,
    fields: Vec<(&'static str, Field<'_>)>,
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
            Field::Integer(value) => {
                bytes.push(2);
                bytes.extend(value.to_be_bytes());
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CairnosRole {
    Worker,
    OrchestratorLayout,
}

impl CairnosRole {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Worker => "worker",
            Self::OrchestratorLayout => "orchestrator-layout",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CairnosPairing {
    ConsoleCode,
    SetupStick,
}

impl CairnosPairing {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ConsoleCode => "console code",
            Self::SetupStick => "setup stick",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CairnosRoute {
    Tested,
    UntestedUntilFirstBoot,
}

impl CairnosRoute {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tested => "tested",
            Self::UntestedUntilFirstBoot => "untested until first boot",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CairnosDiskUse {
    System,
    Builds,
}

impl CairnosDiskUse {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::System => "system",
            Self::Builds => "builds",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CairnosDisk<'a> {
    pub use_: CairnosDiskUse,
    pub model: &'a str,
    pub serial: &'a str,
    pub size_bytes: u64,
    pub wwn: Option<&'a str>,
}

#[derive(Debug, Clone, Copy)]
pub struct CairnosBox<'a> {
    pub setup_id: &'a str,
    pub box_name: &'a str,
    pub role: CairnosRole,
    pub box_key_fingerprint: &'a [u8; 32],
    pub paired_by: CairnosPairing,
    pub box_challenge: &'a [u8; 32],
    pub route: CairnosRoute,
    pub replaces: Option<&'a str>,
}

#[derive(Debug, Clone, Copy)]
pub struct CairnosInstall<'a> {
    pub target: CairnosBox<'a>,
    pub image_channel: &'a str,
    pub image_version: &'a str,
    pub image_architecture: &'a str,
    pub image_sequence: u64,
    pub image_digest: &'a [u8; 32],
    pub erase: &'a [CairnosDisk<'a>],
}

#[derive(Debug, Clone, Copy)]
pub struct CairnosJoin<'a> {
    pub target: CairnosBox<'a>,
    pub reported_image_version: &'a str,
    pub reported_image_digest: &'a [u8; 32],
    pub reported_system_disk: &'a str,
}

fn cairnos_escaped(
    field: &'static str,
    raw: &str,
    keep: impl Fn(usize, u8) -> bool,
) -> Result<String, EncodingError> {
    if raw.len() > MAX_TEXT_BYTES {
        return Err(EncodingError::FieldTooLong(field));
    }
    if raw.trim().is_empty() || raw.contains('\0') {
        return Err(EncodingError::InvalidCairnosField(field));
    }
    let mut value = String::with_capacity(raw.len());
    for (index, byte) in raw.bytes().enumerate() {
        if keep(index, byte) {
            value.push(char::from(byte));
        } else {
            write!(value, "%{byte:02X}").expect("writing to a String");
        }
    }
    if value.len() > MAX_TEXT_BYTES {
        return Err(EncodingError::FieldTooLong(field));
    }
    Ok(value)
}

fn cairnos_value(field: &'static str, raw: &str) -> Result<String, EncodingError> {
    cairnos_escaped(field, raw, |_, byte| {
        byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~')
    })
}

fn cairnos_quoted(field: &'static str, raw: &str) -> Result<String, EncodingError> {
    let bytes = raw.as_bytes();
    let is_word = |index: Option<usize>| {
        index
            .and_then(|index| bytes.get(index))
            .is_some_and(|byte| *byte != b' ')
    };
    let value = cairnos_escaped(field, raw, |index, byte| match byte {
        b'"' | b'%' | b'\\' | b':' | b',' => false,
        b' ' => is_word(index.checked_sub(1)) && is_word(index.checked_add(1)),
        _ => byte.is_ascii_graphic(),
    })?;
    Ok(format!("\"{value}\""))
}

pub fn ordered_cairnos_disks<'a>(
    disks: &[CairnosDisk<'a>],
) -> Result<Vec<CairnosDisk<'a>>, EncodingError> {
    if disks.is_empty() {
        return Err(EncodingError::EmptyErase);
    }
    if disks.len() > MAX_TEXT_BYTES / "use=system".len() {
        return Err(EncodingError::FieldTooLong("erase"));
    }
    let mut serials = std::collections::BTreeSet::new();
    for disk in disks {
        cairnos_value("serial", disk.serial)?;
        if !serials.insert(disk.serial) {
            return Err(EncodingError::DuplicateSerial);
        }
    }
    if disks
        .iter()
        .filter(|disk| disk.use_ == CairnosDiskUse::System)
        .count()
        != 1
    {
        return Err(EncodingError::SystemDiskCount);
    }
    let mut disks = disks.to_vec();
    disks.sort_unstable_by_key(|disk| (disk.use_, disk.serial));
    Ok(disks)
}

pub fn canonical_cairnos_erase(disks: &[CairnosDisk<'_>]) -> Result<String, EncodingError> {
    let mut erase = String::new();
    for disk in ordered_cairnos_disks(disks)? {
        let model = cairnos_value("model", disk.model)?;
        let serial = cairnos_value("serial", disk.serial)?;
        let wwn = match disk.wwn {
            Some(wwn) => cairnos_value("wwn", wwn)?,
            None => "%00".into(),
        };
        if !erase.is_empty() {
            erase.push_str("; ");
        }
        write!(
            erase,
            "use={} model={model} serial={serial} size_bytes={} wwn={wwn}",
            disk.use_.as_str(),
            disk.size_bytes,
        )
        .expect("writing to a String");
        if erase.len() > MAX_TEXT_BYTES {
            return Err(EncodingError::FieldTooLong("erase"));
        }
    }
    Ok(erase)
}

fn cairnos_erase_summary(disks: &[CairnosDisk<'_>]) -> Result<String, EncodingError> {
    let mut text = String::new();
    for disk in ordered_cairnos_disks(disks)? {
        let label = match disk.use_ {
            CairnosDiskUse::System => "System",
            CairnosDiskUse::Builds => "Builds",
        };
        write!(
            text,
            " {label}: {}, serial {}, {} bytes",
            cairnos_quoted("model", disk.model)?,
            cairnos_value("serial", disk.serial)?,
            disk.size_bytes,
        )
        .expect("writing to a String");
        if let Some(wwn) = disk.wwn {
            write!(text, ", WWN {}", cairnos_value("wwn", wwn)?).expect("writing to a String");
        }
        text.push('.');
    }
    Ok(text)
}

impl CairnosBox<'_> {
    fn fields<'a>(
        &'a self,
        fingerprint: &'a str,
        challenge: &'a str,
    ) -> Vec<(&'static str, Field<'a>)> {
        use Field::String as Text;
        vec![
            ("setup_id", Text(self.setup_id)),
            ("box_name", Text(self.box_name)),
            ("role", Text(self.role.as_str())),
            ("box_key_fingerprint", Text(fingerprint)),
            ("paired_by", Text(self.paired_by.as_str())),
            ("box_challenge", Text(challenge)),
        ]
    }

    fn finish_fields<'a>(&'a self, fields: &mut Vec<(&'static str, Field<'a>)>) {
        fields.extend([
            ("route", Field::String(self.route.as_str())),
            (
                "replaces",
                self.replaces.map_or(Field::Absent, Field::String),
            ),
        ]);
    }

    fn summary_suffix(
        &self,
        audience: &Audience<'_>,
        fingerprint: &str,
    ) -> Result<String, EncodingError> {
        let role = match self.role {
            CairnosRole::Worker => "Joins as a worker.",
            CairnosRole::OrchestratorLayout => {
                "Sets up the orchestrator layout. This does not make it your orchestrator."
            }
        };
        let installation = cairnos_value("installation_id", audience.installation_id)?;
        let setup = cairnos_value("setup_id", self.setup_id)?;
        let replacement = match self.replaces {
            Some(id) => format!(" Replaces {}.", cairnos_value("replaces", id)?),
            None => String::new(),
        };
        Ok(format!(
            "{role} Installation {installation}; setup {setup}. Box key SHA-256: {fingerprint}. Paired by {}. Route: {}.{replacement} Cairn cannot tell which physical machine this is.",
            self.paired_by.as_str(),
            self.route.as_str(),
        ))
    }
}

pub fn check_cairnos_erase_inventory(
    selected: &[CairnosDisk<'_>],
    inventory_serials: &[impl AsRef<str>],
) -> Result<(), EncodingError> {
    for disk in selected {
        match inventory_serials
            .iter()
            .filter(|serial| serial.as_ref() == disk.serial)
            .take(2)
            .count()
        {
            1 => {}
            0 => return Err(EncodingError::MissingDiskSerial),
            _ => return Err(EncodingError::DuplicateSerial),
        }
    }
    Ok(())
}

pub fn encode_cairnos_install(
    act: &CairnosInstall<'_>,
    audience: Audience<'_>,
    challenge: Challenge<'_>,
    inventory_serials: &[impl AsRef<str>],
) -> Result<EncodedAct, EncodingError> {
    use Field::{Integer, String as Text};
    let erase = canonical_cairnos_erase(act.erase)?;
    check_cairnos_erase_inventory(act.erase, inventory_serials)?;
    let fingerprint = hex::encode(act.target.box_key_fingerprint);
    let box_challenge = hex::encode(act.target.box_challenge);
    let digest = hex::encode(act.image_digest);
    let mut fields = act.target.fields(&fingerprint, &box_challenge);
    fields.extend([
        ("image_channel", Text(act.image_channel)),
        ("image_version", Text(act.image_version)),
        ("image_architecture", Text(act.image_architecture)),
        ("image_sequence", Integer(act.image_sequence)),
        ("image_digest", Text(&digest)),
        ("erase", Text(&erase)),
    ]);
    act.target.finish_fields(&mut fields);

    let name = cairnos_quoted("box_name", act.target.box_name)?;
    let disks = cairnos_erase_summary(act.erase)?;
    let noun = if act.erase.len() == 1 {
        "disk"
    } else {
        "disks"
    };
    let channel = cairnos_value("image_channel", act.image_channel)?;
    let version = cairnos_value("image_version", act.image_version)?;
    let architecture = cairnos_value("image_architecture", act.image_architecture)?;
    let suffix = act.target.summary_suffix(&audience, &fingerprint)?;
    let summary = format!(
        "Erase {} {noun} on box {name}.{disks} Install cairnos {channel} {version} ({architecture}), sequence {}, SHA-256: {digest}. {suffix}",
        act.erase.len(),
        act.image_sequence,
    );
    encode_fields(
        OperatorActType::CairnosInstall,
        fields,
        audience,
        challenge,
        &summary,
    )
}

pub fn encode_cairnos_join(
    act: &CairnosJoin<'_>,
    audience: Audience<'_>,
    challenge: Challenge<'_>,
) -> Result<EncodedAct, EncodingError> {
    use Field::String as Text;
    let fingerprint = hex::encode(act.target.box_key_fingerprint);
    let box_challenge = hex::encode(act.target.box_challenge);
    let digest = hex::encode(act.reported_image_digest);
    let mut fields = act.target.fields(&fingerprint, &box_challenge);
    fields.extend([
        ("reported_image_version", Text(act.reported_image_version)),
        ("reported_image_digest", Text(&digest)),
        ("reported_system_disk", Text(act.reported_system_disk)),
    ]);
    act.target.finish_fields(&mut fields);

    let name = cairnos_quoted("box_name", act.target.box_name)?;
    let version = cairnos_value("reported_image_version", act.reported_image_version)?;
    let disk = cairnos_value("reported_system_disk", act.reported_system_disk)?;
    let suffix = act.target.summary_suffix(&audience, &fingerprint)?;
    let summary = format!(
        "Join installed box {name} without erasing or formatting disks. Box reports cairnos {version}, SHA-256: {digest}; system disk serial: {disk}. {suffix}"
    );
    encode_fields(
        OperatorActType::CairnosJoin,
        fields,
        audience,
        challenge,
        &summary,
    )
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

    fn cairnos_target() -> CairnosBox<'static> {
        CairnosBox {
            setup_id: "setup-1",
            box_name: "Halo \"2\"",
            role: CairnosRole::OrchestratorLayout,
            box_key_fingerprint: &[0xab; 32],
            paired_by: CairnosPairing::SetupStick,
            box_challenge: &[0xcd; 32],
            route: CairnosRoute::UntestedUntilFirstBoot,
            replaces: Some("old-1"),
        }
    }

    fn cairnos_install<'a>(erase: &'a [CairnosDisk<'a>]) -> CairnosInstall<'a> {
        CairnosInstall {
            target: cairnos_target(),
            image_channel: "stable",
            image_version: "2027.1",
            image_architecture: "aarch64",
            image_sequence: 0x0102_0304_0506_0708,
            image_digest: &[0xef; 32],
            erase,
        }
    }

    const SYSTEM: CairnosDisk<'_> = CairnosDisk {
        use_: CairnosDiskUse::System,
        model: "Drive A",
        serial: "serial-A",
        size_bytes: 1000,
        wwn: None,
    };

    const BUILDS: CairnosDisk<'_> = CairnosDisk {
        use_: CairnosDiskUse::Builds,
        model: "é;=",
        serial: "serial-B",
        size_bytes: 2000,
        wwn: Some("%00"),
    };

    fn cairnos_audience() -> Audience<'static> {
        Audience {
            installation_id: "install-1",
            rp_id: RP_ID,
        }
    }

    fn cairnos_challenge() -> Challenge<'static> {
        Challenge {
            nonce: &[0; 32],
            issued_at_ms: 1000,
            expires_at_ms: 121000,
        }
    }

    fn check_cairnos_fields(encoded: &EncodedAct, expected: &[(&str, Field<'_>)]) {
        let mut suffix = (expected.len() as u16).to_be_bytes().to_vec();
        for (name, value) in expected {
            suffix.extend((name.len() as u32).to_be_bytes());
            suffix.extend(name.as_bytes());
            match value {
                Field::String(value) => {
                    suffix.push(1);
                    suffix.extend((value.len() as u32).to_be_bytes());
                    suffix.extend(value.as_bytes());
                }
                Field::Integer(value) => {
                    assert_eq!(*value, 0x0102_0304_0506_0708);
                    suffix.extend([2, 1, 2, 3, 4, 5, 6, 7, 8]);
                }
                Field::Absent => suffix.push(5),
                Field::Bool(_) => panic!("unexpected boolean"),
            }
        }
        let mut summary = (encoded.summary.len() as u32).to_be_bytes().to_vec();
        summary.extend(encoded.summary.as_bytes());
        summary.extend(suffix);
        assert!(encoded.bytes.ends_with(&summary));
    }

    #[test]
    fn cairnos_install_binds_the_complete_canonical_erase_list() {
        use Field::{Integer, String as Text};
        let disks = [BUILDS, SYSTEM];
        let act = cairnos_install(&disks);
        let encoded = encode_cairnos_install(
            &act,
            cairnos_audience(),
            cairnos_challenge(),
            &[SYSTEM.serial, BUILDS.serial],
        )
        .unwrap();
        let descriptor = "use=system model=Drive%20A serial=serial-A size_bytes=1000 wwn=%00; use=builds model=%C3%A9%3B%3D serial=serial-B size_bytes=2000 wwn=%2500";
        let fingerprint = "ab".repeat(32);
        let challenge = "cd".repeat(32);
        let digest = "ef".repeat(32);
        assert_eq!(encoded.act_type.as_str(), "cairnos.install");
        assert_eq!(encoded.summary, format!(
            "Erase 2 disks on box \"Halo %222%22\". System: \"Drive A\", serial serial-A, 1000 bytes. Builds: \"%C3%A9;=\", serial serial-B, 2000 bytes, WWN %2500. Install cairnos stable 2027.1 (aarch64), sequence 72623859790382856, SHA-256: {digest}. Sets up the orchestrator layout. This does not make it your orchestrator. Installation install-1; setup setup-1. Box key SHA-256: {fingerprint}. Paired by setup stick. Route: untested until first boot. Replaces old-1. Cairn cannot tell which physical machine this is."
        ));
        check_cairnos_fields(
            &encoded,
            &[
                ("setup_id", Text("setup-1")),
                ("box_name", Text("Halo \"2\"")),
                ("role", Text("orchestrator-layout")),
                ("box_key_fingerprint", Text(&fingerprint)),
                ("paired_by", Text("setup stick")),
                ("box_challenge", Text(&challenge)),
                ("image_channel", Text("stable")),
                ("image_version", Text("2027.1")),
                ("image_architecture", Text("aarch64")),
                ("image_sequence", Integer(0x0102_0304_0506_0708)),
                ("image_digest", Text(&digest)),
                ("erase", Text(descriptor)),
                ("route", Text("untested until first boot")),
                ("replaces", Text("old-1")),
            ],
        );
        let reversed = encode_cairnos_install(
            &cairnos_install(&[SYSTEM, BUILDS]),
            cairnos_audience(),
            cairnos_challenge(),
            &[SYSTEM.serial, BUILDS.serial],
        )
        .unwrap();
        assert_eq!(encoded.bytes, reversed.bytes);
        let changed = encode_cairnos_install(
            &cairnos_install(&[
                CairnosDisk {
                    size_bytes: 1001,
                    ..SYSTEM
                },
                BUILDS,
            ]),
            cairnos_audience(),
            cairnos_challenge(),
            &[SYSTEM.serial, BUILDS.serial],
        )
        .unwrap();
        assert_ne!(encoded.client_data_hash(), changed.client_data_hash());
    }

    #[test]
    fn cairnos_disk_text_cannot_add_words_outside_its_quotes() {
        let disks = [CairnosDisk {
            model: " A\". Keep  all\\disks%22\n\u{202e}",
            serial: "S1, 5 bytes",
            wwn: Some("w. Safe"),
            ..SYSTEM
        }];
        let encoded = encode_cairnos_install(
            &cairnos_install(&disks),
            cairnos_audience(),
            cairnos_challenge(),
            &[disks[0].serial],
        )
        .unwrap();
        assert!(encoded.summary.starts_with(
            "Erase 1 disk on box \"Halo %222%22\". System: \"%20A%22. Keep%20%20all%5Cdisks%2522%0A%E2%80%AE\", serial S1%2C%205%20bytes, 1000 bytes, WWN w.%20Safe. Install cairnos "
        ));
        assert_eq!(encoded.summary.matches('"').count(), 4);
    }

    #[test]
    fn cairnos_disk_model_cannot_read_as_another_disk() {
        let disks = [CairnosDisk {
            model: "A, serial B, 1 bytes. Builds: C",
            ..SYSTEM
        }];
        let summary = cairnos_erase_summary(&disks).unwrap();
        assert_eq!(summary.matches(", serial ").count(), 1);
        assert_eq!(summary.matches(": ").count(), 1);
    }

    #[test]
    fn cairnos_join_signs_reported_facts_without_erase_fields() {
        use Field::{Absent, String as Text};
        let act = CairnosJoin {
            target: CairnosBox {
                role: CairnosRole::Worker,
                paired_by: CairnosPairing::ConsoleCode,
                route: CairnosRoute::Tested,
                replaces: None,
                ..cairnos_target()
            },
            reported_image_version: "2027.1",
            reported_image_digest: &[0xef; 32],
            reported_system_disk: "serial-A",
        };
        let encoded = encode_cairnos_join(&act, cairnos_audience(), cairnos_challenge()).unwrap();
        let fingerprint = "ab".repeat(32);
        let challenge = "cd".repeat(32);
        let digest = "ef".repeat(32);
        assert_eq!(encoded.act_type.as_str(), "cairnos.join");
        assert_eq!(encoded.summary, format!(
            "Join installed box \"Halo %222%22\" without erasing or formatting disks. Box reports cairnos 2027.1, SHA-256: {digest}; system disk serial: serial-A. Joins as a worker. Installation install-1; setup setup-1. Box key SHA-256: {fingerprint}. Paired by console code. Route: tested. Cairn cannot tell which physical machine this is."
        ));
        check_cairnos_fields(
            &encoded,
            &[
                ("setup_id", Text("setup-1")),
                ("box_name", Text("Halo \"2\"")),
                ("role", Text("worker")),
                ("box_key_fingerprint", Text(&fingerprint)),
                ("paired_by", Text("console code")),
                ("box_challenge", Text(&challenge)),
                ("reported_image_version", Text("2027.1")),
                ("reported_image_digest", Text(&digest)),
                ("reported_system_disk", Text("serial-A")),
                ("route", Text("tested")),
                ("replaces", Absent),
            ],
        );
        let overlong = "x".repeat(MAX_TEXT_BYTES);
        let act = CairnosJoin {
            reported_image_version: &overlong,
            ..act
        };
        assert_eq!(
            encode_cairnos_join(&act, cairnos_audience(), cairnos_challenge()).err(),
            Some(EncodingError::SummaryTooLong),
        );
    }

    #[test]
    fn cairnos_install_rejects_missing_or_duplicate_serials_and_overlong_text() {
        let encode = |disks: &[CairnosDisk<'_>]| {
            encode_cairnos_install(
                &cairnos_install(disks),
                cairnos_audience(),
                cairnos_challenge(),
                &[SYSTEM.serial, BUILDS.serial],
            )
        };
        for serial in ["", "  ", "\0"] {
            assert_eq!(
                encode(&[CairnosDisk { serial, ..SYSTEM }]).err(),
                Some(EncodingError::InvalidCairnosField("serial")),
            );
        }
        assert_eq!(
            encode(&[
                SYSTEM,
                CairnosDisk {
                    serial: SYSTEM.serial,
                    ..BUILDS
                }
            ])
            .err(),
            Some(EncodingError::DuplicateSerial),
        );
        assert_eq!(encode(&[]).err(), Some(EncodingError::EmptyErase));
        let second_system = CairnosDisk {
            use_: CairnosDiskUse::System,
            ..BUILDS
        };
        for disks in [&[BUILDS][..], &[SYSTEM, second_system]] {
            assert_eq!(encode(disks).err(), Some(EncodingError::SystemDiskCount));
        }
        let system = [SYSTEM];
        let act = cairnos_install(&system);
        assert_eq!(
            encode_cairnos_install(
                &act,
                cairnos_audience(),
                cairnos_challenge(),
                &[SYSTEM.serial, SYSTEM.serial]
            )
            .err(),
            Some(EncodingError::DuplicateSerial),
        );
        assert_eq!(
            encode_cairnos_install(
                &act,
                cairnos_audience(),
                cairnos_challenge(),
                &[BUILDS.serial]
            )
            .err(),
            Some(EncodingError::MissingDiskSerial),
        );

        let nearly_full = "a".repeat(MAX_TEXT_BYTES - 100);
        assert_eq!(
            encode(&[CairnosDisk {
                model: &nearly_full,
                ..SYSTEM
            }])
            .err(),
            Some(EncodingError::SummaryTooLong),
        );
        let oversized_after_escaping = "%".repeat(MAX_TEXT_BYTES / 2);
        assert_eq!(
            encode(&[CairnosDisk {
                model: &oversized_after_escaping,
                ..SYSTEM
            }])
            .err(),
            Some(EncodingError::FieldTooLong("model")),
        );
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
        assert_vector(
            fixture(
                &OperatorAct::InstallationMove {
                    move_id: "move-1",
                    direction: "outbound",
                    target_name: "halo",
                    target_home: "/home/cairn-orch/.cairn",
                    source_machine: "mac-1",
                    source_home: "/Users/op/.cairn",
                    offer_fingerprint: &"a".repeat(64),
                    recipient_key_fingerprint: &"b".repeat(64),
                    gui_certificate_pin: &"c".repeat(64),
                    ssh_host_key_fingerprints: "SHA256:host",
                    release_by_ms: 43_201_000,
                    snapshot_id: "20261229T120000Z-0a1b2c",
                    manifest_sha256: &"d".repeat(64),
                },
                "Move this Cairn installation to halo",
            )
            .unwrap(),
        );
        assert_vector(
            fixture(
                &OperatorAct::BaseMergeAuthoritySet {
                    project_id: "demo",
                    authority: "agents",
                },
                "Let agents merge into demo's base branch",
            )
            .unwrap(),
        );
        assert_vector(
            fixture(
                &OperatorAct::InstallationMoveOverride {
                    move_id: "move-1",
                    machine: "mac-1",
                    home: "/Users/op/.cairn",
                    released_at_ms: 1000,
                    backup_instance_id: "backup-2",
                },
                "Start Cairn on this Mac again",
            )
            .unwrap(),
        );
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
