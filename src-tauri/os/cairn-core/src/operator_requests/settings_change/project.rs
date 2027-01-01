use cairn_common::identity::VerificationLevel;
use cairn_common::requests::{
    SettingsChangeFacts, SettingsProject, SettingsValueChange, SettingsValueChangeKind,
};
use cairn_uri::SettingsSection;
use serde_json::{json, Value};

use super::DraftRevision;
use crate::channels::preferred_transport;
use crate::internal::orchestrator::Orchestrator;

pub(super) async fn facts(
    orch: &Orchestrator,
    project: &SettingsProject,
    section: SettingsSection,
    value: Value,
    from_digest: Option<&str>,
    revision: DraftRevision,
) -> Result<SettingsChangeFacts, String> {
    if section != SettingsSection::Channels {
        return Err(format!("{section} is not a project setting"));
    }
    let saved = preferred_transport::by_id(orch, &project.id).await?;
    let digest = preferred_transport::digest(&saved);
    if from_digest.is_some_and(|expected| expected != digest) {
        return Err("Settings changed; read this section and propose again".into());
    }
    let next = preferred_transport::parse_project_value(&value)?;
    let key = &saved.project.key;
    let summary = match next {
        Some(provider) => format!("Prefer {} for agents in {key}", provider.display_name()),
        None => format!("Use the workspace's preferred transport for agents in {key}"),
    };
    let kind = match (saved.preferred, next) {
        (from, to) if from == to => None,
        (None, _) => Some(SettingsValueChangeKind::Added),
        (_, None) => Some(SettingsValueChangeKind::Removed),
        _ => Some(SettingsValueChangeKind::Changed),
    };
    Ok(SettingsChangeFacts {
        section,
        diff: kind
            .map(|kind| SettingsValueChange {
                path: vec!["preferredTransport".into()],
                from: json!(saved.preferred),
                to: json!(next),
                kind,
            })
            .into_iter()
            .collect(),
        project: Some(saved.project),
        config_digest: None,
        value,
        consequences: vec![],
        secret_slots: vec![],
        from_digest: digest,
        summary,
        rationale: revision.rationale,
        proposer: revision.proposer,
        edited_by_operator: revision.edited_by_operator,
        floor: VerificationLevel::OperatorCredential,
        revision: revision.number,
    })
}
