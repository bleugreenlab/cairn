use cairn_common::requests::{settings_address, SettingsProject};
use cairn_core_base::projects::preferred_transport::{self as store, ProjectTransport};
use cairn_core_base::storage::{requests, DbError};
use cairn_uri::SettingsSection;
use serde_json::{json, Value};

use super::settings::{
    parse_transport, save_preferred_transport, saved_config_digest, PREFERRED_TRANSPORT,
};
use super::ConversationProvider;
use crate::authorization::WORKSPACE_ID;
use crate::operator_requests::installation_appearance;
use crate::orchestrator::Orchestrator;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreferenceSource {
    Project,
    Workspace,
}

impl PreferenceSource {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Project => "project override",
            Self::Workspace => "workspace default",
        }
    }
}

pub fn workspace_default(orch: &Orchestrator) -> Option<ConversationProvider> {
    crate::config::settings::load_settings(&orch.config_dir)
        .channels
        .preferred_transport
}

pub async fn effective(
    orch: &Orchestrator,
    project_key: Option<&str>,
) -> Result<Option<(ConversationProvider, PreferenceSource)>, String> {
    if let Some(key) = project_key {
        if let Some(preferred) = by_key(orch, key).await?.preferred {
            return Ok(Some((preferred, PreferenceSource::Project)));
        }
    }
    Ok(workspace_default(orch).map(|preferred| (preferred, PreferenceSource::Workspace)))
}

pub async fn by_key(orch: &Orchestrator, key: &str) -> Result<ProjectTransport, String> {
    store::by_key(&orch.db.local, key)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("project {key} does not exist"))
}

pub(crate) async fn by_id(orch: &Orchestrator, id: &str) -> Result<ProjectTransport, String> {
    store::by_id(&orch.db.local, id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "the project no longer exists".to_string())
}

pub fn digest(saved: &ProjectTransport) -> String {
    saved.digest()
}

pub(crate) fn parse_project_value(value: &Value) -> Result<Option<ConversationProvider>, String> {
    value
        .as_object()
        .filter(|fields| fields.len() == 1)
        .and_then(|fields| fields.get(PREFERRED_TRANSPORT))
        .ok_or_else(|| {
            format!("A project's channel settings hold only {{{PREFERRED_TRANSPORT}: imessage | telegram | null}}")
        })
        .and_then(parse_transport)
}

pub(crate) async fn apply_draft(
    orch: &Orchestrator,
    project: &SettingsProject,
    value: &Value,
    from_digest: &str,
) -> Result<(), String> {
    let next = parse_project_value(value)?;
    save_project(orch, &project.id, Some(from_digest), next).await
}

fn row_error(error: DbError) -> String {
    match error {
        DbError::Row(why) => why,
        other => other.to_string(),
    }
}

async fn save_project(
    orch: &Orchestrator,
    project_id: &str,
    from_digest: Option<&str>,
    next: Option<ConversationProvider>,
) -> Result<(), String> {
    let now = chrono::Utc::now().timestamp();
    store::save(
        &orch.db.local,
        project_id,
        from_digest,
        next,
        WORKSPACE_ID,
        installation_appearance(orch, now)?,
        now,
    )
    .await
    .map_err(row_error)?;
    crate::operator_requests::delivery::kick();
    let _ = orch.services.emitter.emit(
        "db-change",
        json!({"table": "projects", "action": "update"}),
    );
    Ok(())
}

// WHY: callers have already verified the desktop operator credential.
pub async fn save_as_operator(
    orch: &Orchestrator,
    project_id: Option<&str>,
    next: Option<ConversationProvider>,
) -> Result<(), String> {
    if let Some(id) = project_id {
        return save_project(orch, id, None, next).await;
    }
    let changed = save_preferred_transport(&orch.config_dir, next)?;
    let _ = orch
        .services
        .emitter
        .emit("config-changed", json!({"entity_type": "settings"}));
    close_overtaken_workspace_drafts(orch, changed)
        .await
        .map_err(|error| {
            format!("The preference was saved, but open proposals were not checked: {error}")
        })
}

// WHY: the saved digest is read inside the transaction that closes drafts. A draft already
// filed read its baseline earlier, so a mismatch here means the draft is stale and never that
// this save was itself overtaken. A draft with no digest was filed by an earlier version, so
// only a save that changed the value overtook it.
#[doc(hidden)]
pub async fn close_overtaken_workspace_drafts(
    orch: &Orchestrator,
    changed: bool,
) -> Result<(), String> {
    let now = chrono::Utc::now().timestamp();
    let appearance = installation_appearance(orch, now)?;
    let address = settings_address(None, SettingsSection::Channels);
    let config_dir = orch.config_dir.clone();
    orch.db
        .local
        .exclusive(move |conn| {
            let (appearance, address) = (appearance.clone(), address.clone());
            let config_dir = config_dir.clone();
            Box::pin(async move {
                let digest = saved_config_digest(&config_dir).map_err(DbError::Row)?;
                requests::stale_settings_drafts_conn(
                    conn,
                    WORKSPACE_ID,
                    &address,
                    requests::DraftBaseline::Config {
                        digest: &digest,
                        close_unrecorded: changed,
                    },
                    now,
                    appearance,
                )
                .await
            })
        })
        .await
        .map_err(row_error)?;
    crate::operator_requests::delivery::kick();
    Ok(())
}
