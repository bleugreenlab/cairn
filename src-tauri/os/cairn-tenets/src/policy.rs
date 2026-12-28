use serde::Serialize;

use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::{LocalDb, RowExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TenetRelease {
    Answered,
    Ratified,
}

impl TenetRelease {
    pub fn as_str(self) -> &'static str {
        match self {
            TenetRelease::Answered => "answered",
            TenetRelease::Ratified => "ratified",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "answered" => Some(TenetRelease::Answered),
            "ratified" => Some(TenetRelease::Ratified),
            _ => None,
        }
    }
}

pub const RATIFIED_REFUSAL: &str = "no verified authenticator path exists yet";

pub const OPERATOR_ONLY_POLICY_REFUSAL: &str = "the tenet release policy is an operator-only project setting: it cannot be changed through an agent resource mutation, and it is kept out of .cairn/config.yaml so no branch can change what releases its own work";

const OPERATOR_ONLY_KEYS: &[&str] = &["tenetRelease", "tenet_release"];

pub fn operator_only_policy_refusal(payload: Option<&serde_json::Value>) -> Option<&'static str> {
    let map = payload?.as_object()?;
    OPERATOR_ONLY_KEYS
        .iter()
        .any(|key| map.contains_key(*key))
        .then_some(OPERATOR_ONLY_POLICY_REFUSAL)
}

pub fn release_label(release: TenetRelease) -> String {
    match release {
        TenetRelease::Answered => "Releases on: answered (unverified desktop answer)".to_string(),
        TenetRelease::Ratified => "Releases on: ratified (verified authenticator)".to_string(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetPolicy {
    pub release: TenetRelease,
}

impl TenetPolicy {
    pub fn label(&self) -> String {
        release_label(self.release)
    }
}

pub async fn load_policy(db: &LocalDb, project_id: &str) -> Result<TenetPolicy, String> {
    let release = db
        .query_opt(
            "SELECT tenet_release FROM projects WHERE id = ?1",
            (project_id.to_string(),),
            |row| row.text(0),
        )
        .await
        .map_err(|error| format!("Failed to load tenet policy: {error}"))?
        .ok_or_else(|| format!("project not found: {project_id}"))?;
    Ok(TenetPolicy {
        release: TenetRelease::parse(&release)
            .ok_or_else(|| format!("unknown tenet release policy: {release}"))?,
    })
}

fn emit_project_changed(emitter: &dyn EventEmitter) {
    if let Err(error) = emitter.emit(
        "db-change",
        serde_json::json!({"table": "projects", "action": "update"}),
    ) {
        tracing::warn!(%error, "failed to emit projects db-change notification");
    }
}

pub async fn set_release(
    db: &LocalDb,
    emitter: &dyn EventEmitter,
    project_id: &str,
    release: &str,
) -> Result<TenetRelease, String> {
    let release = match TenetRelease::parse(release.trim()) {
        Some(TenetRelease::Answered) => TenetRelease::Answered,
        Some(TenetRelease::Ratified) => {
            return Err(format!(
                "tenet release `ratified` is refused: {RATIFIED_REFUSAL}"
            ))
        }
        None => {
            return Err(format!(
                "unknown tenet release policy `{release}`: expected `answered`"
            ))
        }
    };
    db.execute(
        "UPDATE projects SET tenet_release = ?1 WHERE id = ?2",
        (release.as_str().to_string(), project_id.to_string()),
    )
    .await
    .map_err(|error| format!("Failed to set tenet release policy: {error}"))?;
    emit_project_changed(emitter);
    Ok(release)
}
