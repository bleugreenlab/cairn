use crate::check_declaration::MemoryClass;
use cairn_common::executor_protocol::{CellCommandClass, CommandResourceIdentity};

pub fn suite_key(
    project_id: &str,
    identity: Option<&CommandResourceIdentity>,
    class: CellCommandClass,
) -> Option<String> {
    match identity.and_then(|identity| identity.suite.as_deref()) {
        Some(suite) => Some(format!("{project_id}/{suite}")),
        None if class == CellCommandClass::Other => None,
        None => Some(format!(
            "{project_id}/{CLASS_SUITE_PREFIX}{}",
            class.as_str()
        )),
    }
}

pub fn ad_hoc_identity(
    project_id: &str,
    command: &str,
    class: CellCommandClass,
) -> Option<CommandResourceIdentity> {
    use sha2::{Digest, Sha256};
    if class == CellCommandClass::Other {
        return None;
    }
    const SHELL_SYNTAX: &[char] = &[';', '|', '&', '<', '>', '`', '$', '(', ')', '\n', '\r'];
    let tokens: Vec<&str> = command.split_whitespace().collect();
    let plain_cargo = tokens.first() == Some(&"cargo") && !command.contains(SHELL_SYNTAX);
    let compiled = match tokens.iter().position(|token| *token == "--") {
        Some(at) if plain_cargo => &tokens[..at],
        _ => &tokens[..],
    };
    let normalized = compiled.join(" ");
    let mut hasher = Sha256::new();
    for field in ["ad-hoc-command-v1", project_id, normalized.as_str()] {
        hasher.update(field.len().to_be_bytes());
        hasher.update(field.as_bytes());
    }
    Some(CommandResourceIdentity {
        version: cairn_common::executor_protocol::COMMAND_RESOURCE_IDENTITY_VERSION,
        key: format!(
            "{}{:x}",
            cairn_db::storage::retention::AD_HOC_COMMAND_KEY_PREFIX,
            hasher.finalize()
        ),
        suite: None,
    })
}

pub fn stated_identity(
    project_id: &str,
    command: &str,
    stdin: Option<&str>,
    class: CellCommandClass,
) -> Option<CommandResourceIdentity> {
    use sha2::{Digest, Sha256};
    if class == CellCommandClass::Other {
        return None;
    }
    let normalized = command.split_whitespace().collect::<Vec<_>>().join(" ");
    let stdin_digest = stdin
        .map(|stdin| format!("{:x}", Sha256::digest(stdin.as_bytes())))
        .unwrap_or_default();
    let mut hasher = Sha256::new();
    for field in [
        "stated-command-v1",
        project_id,
        normalized.as_str(),
        stdin_digest.as_str(),
        class.as_str(),
    ] {
        hasher.update(field.len().to_be_bytes());
        hasher.update(field.as_bytes());
    }
    Some(CommandResourceIdentity {
        version: cairn_common::executor_protocol::COMMAND_RESOURCE_IDENTITY_VERSION,
        key: format!(
            "{}{:x}",
            cairn_db::storage::retention::AD_HOC_COMMAND_KEY_PREFIX,
            hasher.finalize()
        ),
        suite: None,
    })
}

pub(super) const NARROW_CLASS_SUFFIX: &str = ":narrow";

pub fn narrow_identity(identity: &CommandResourceIdentity) -> CommandResourceIdentity {
    let heavy = heavy_identity(identity);
    CommandResourceIdentity {
        key: format!("{}{NARROW_CLASS_SUFFIX}", heavy.key),
        suite: heavy
            .suite
            .map(|suite| format!("{suite}{NARROW_CLASS_SUFFIX}")),
        ..heavy
    }
}

pub(super) fn heavy_identity(identity: &CommandResourceIdentity) -> CommandResourceIdentity {
    let unmarked = |value: &str| {
        value
            .strip_suffix(NARROW_CLASS_SUFFIX)
            .unwrap_or(value)
            .to_string()
    };
    CommandResourceIdentity {
        key: unmarked(&identity.key),
        suite: identity.suite.as_deref().map(unmarked),
        ..identity.clone()
    }
}

pub fn learning_identity(
    placed: &CommandResourceIdentity,
    declared: Option<MemoryClass>,
) -> CommandResourceIdentity {
    if placed.suite.is_none() {
        return placed.clone();
    }
    match declared {
        Some(MemoryClass::Narrow) => narrow_identity(placed),
        Some(MemoryClass::Heavy) | None => heavy_identity(placed),
    }
}

pub fn learned_as(
    project_id: &str,
    placed: Option<&CommandResourceIdentity>,
    placed_suite: Option<&str>,
    class: CellCommandClass,
    output: &str,
) -> (Option<CommandResourceIdentity>, Option<String>) {
    match placed {
        Some(placed) if placed.suite.is_some() => {
            let identity = learning_identity(
                placed,
                crate::check_declaration::declared_memory_class(output),
            );
            let suite = suite_key(project_id, Some(&identity), class);
            (Some(identity), suite)
        }
        _ => (placed.cloned(), placed_suite.map(str::to_owned)),
    }
}

pub fn narrow_class_suite_key(project_id: &str, class: CellCommandClass) -> String {
    format!(
        "{project_id}/{CLASS_SUITE_PREFIX}{}{NARROW_CLASS_SUFFIX}",
        class.as_str()
    )
}

pub(super) fn is_narrow_suite(suite: &str) -> bool {
    suite.ends_with(NARROW_CLASS_SUFFIX)
}

const CLASS_SUITE_PREFIX: &str = "class:";

pub(super) fn is_class_suite(suite_key: &str) -> bool {
    suite_display(suite_key).starts_with(CLASS_SUITE_PREFIX)
}

pub(super) fn suite_display(suite_key: &str) -> String {
    suite_key
        .split_once('/')
        .map_or(suite_key, |(_, suite)| suite)
        .to_string()
}

pub(crate) fn test_phase_key(identity: &CommandResourceIdentity) -> String {
    format!("test-phase:{}:{}", identity.version, identity.key)
}
