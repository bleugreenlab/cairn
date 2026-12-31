use std::collections::BTreeMap;

use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_inference::{Engine, InferenceProfile};
use serde::Serialize;
use serde_json::Value;

use super::StatedHardware;

pub const RUNNING: &str = "running";

pub const STARTING: &str = "starting";

pub const VERIFIED: &str = "verified";

pub const RETIRED_WORKFLOW: &str = "inference-generate";

static PROFILE_TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub async fn profile_turn() -> tokio::sync::MutexGuard<'static, ()> {
    PROFILE_TURN.lock().await
}

pub fn requester(generation: &str) -> String {
    format!("trial:{generation}")
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerationRow {
    pub id: String,
    pub project_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub issue_id: Option<String>,
    pub job_id: String,
    pub mode: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
    pub attempts: i64,
    pub draft_revision: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub draft_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verification_id: Option<String>,
    pub cleanup_pending: bool,
    pub node_uri: String,
    pub model: String,
    pub pool: String,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub draft_profile: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub draft_written_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_artifact_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_revision: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_surface_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_verification_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_confirmed_at: Option<i64>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub hardware: BTreeMap<String, StatedHardware>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<Value>,
    pub started_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<i64>,
}

impl GenerationRow {
    pub fn is_open(&self) -> bool {
        self.state == RUNNING
    }
}

pub const GENERATION_COLUMNS: &str =
    "id, project_id, issue_id, job_id, node_uri, model, pool, state, \
     draft_profile, hardware_json, outcome_json, started_at, finished_at, draft_written_at, \
     profile_artifact_id, mode, execution_id, attempts, draft_revision, draft_digest, \
     profile_revision, profile_surface_digest, profile_verification_id, verification_id, \
     cleanup_pending, profile_confirmed_at";

pub fn generation_of(
    row: &cairn_db::turso::Row,
) -> cairn_core_base::storage::DbResult<GenerationRow> {
    Ok(GenerationRow {
        id: row.text(0)?,
        project_id: row.text(1)?,
        issue_id: row.opt_text(2)?,
        job_id: row.text(3)?,
        node_uri: cairn_uri::canonical_home(&row.text(4)?),
        model: row.text(5)?,
        pool: row.text(6)?,
        state: row.text(7)?,
        draft_profile: row.opt_text(8)?,
        hardware: row
            .opt_text(9)?
            .and_then(|json| serde_json::from_str(&json).ok())
            .unwrap_or_default(),
        outcome: row
            .opt_text(10)?
            .and_then(|json| serde_json::from_str(&json).ok()),
        started_at: row.i64(11)?,
        finished_at: row.opt_i64(12)?,
        draft_written_at: row.opt_i64(13)?,
        profile_artifact_id: row.opt_text(14)?,
        mode: row.text(15)?,
        execution_id: row.opt_text(16)?,
        attempts: row.i64(17)?,
        draft_revision: row.i64(18)?,
        draft_digest: row.opt_text(19)?,
        profile_revision: row.opt_i64(20)?,
        profile_surface_digest: row.opt_text(21)?,
        profile_verification_id: row.opt_text(22)?,
        verification_id: row.opt_text(23)?,
        cleanup_pending: row.i64(24)? != 0,
        profile_confirmed_at: row.opt_i64(25)?,
    })
}

#[doc(hidden)]
pub async fn select_generations(
    db: &LocalDb,
    clause: &'static str,
    arg: Option<String>,
) -> Result<Vec<GenerationRow>, String> {
    db.read(move |conn| {
        let arg = arg.clone();
        Box::pin(async move {
            let sql = format!("SELECT {GENERATION_COLUMNS} FROM inference_generations {clause}");
            let mut rows = match arg {
                Some(arg) => conn.query(&sql, (arg.as_str(),)).await?,
                None => conn.query(&sql, ()).await?,
            };
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(generation_of(&row)?);
            }
            Ok(out)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn list_generations(db: &LocalDb) -> Result<Vec<GenerationRow>, String> {
    select_generations(db, "ORDER BY started_at DESC, id DESC", None).await
}

pub async fn get_generation(db: &LocalDb, id: &str) -> Result<Option<GenerationRow>, String> {
    Ok(
        select_generations(db, "WHERE id = ?1", Some(id.to_string()))
            .await?
            .pop(),
    )
}

pub async fn open_generation_for_job(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<GenerationRow>, String> {
    Ok(select_generations(
        db,
        "WHERE job_id = ?1 AND state = 'running'",
        Some(job_id.to_string()),
    )
    .await?
    .pop())
}

pub async fn insert_generation(db: &LocalDb, row: &GenerationRow) -> Result<(), String> {
    let row = row.clone();
    db.write(move |conn| {
        let row = row.clone();
        Box::pin(async move { insert_generation_in(conn, &row).await })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn insert_generation_in(
    conn: &cairn_core_base::storage::TrackedConnection,
    row: &GenerationRow,
) -> cairn_core_base::storage::DbResult<()> {
    let hardware = serde_json::to_string(&row.hardware)
        .map_err(|error| cairn_core_base::storage::DbError::Row(error.to_string()))?;
    let outcome = row.outcome.as_ref().map(Value::to_string);
    conn.execute(
        &format!(
            "INSERT INTO inference_generations ({GENERATION_COLUMNS}) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26)"
        ),
        cairn_db::turso::params![
            row.id.as_str(),
            row.project_id.as_str(),
            row.issue_id.as_deref(),
            row.job_id.as_str(),
            row.node_uri.as_str(),
            row.model.as_str(),
            row.pool.as_str(),
            row.state.as_str(),
            row.draft_profile.as_deref(),
            hardware.as_str(),
            outcome.as_deref(),
            row.started_at,
            row.finished_at,
            row.draft_written_at,
            row.profile_artifact_id.as_deref(),
            row.mode.as_str(),
            row.execution_id.as_deref(),
            row.attempts,
            row.draft_revision,
            row.draft_digest.as_deref(),
            row.profile_revision,
            row.profile_surface_digest.as_deref(),
            row.profile_verification_id.as_deref(),
            row.verification_id.as_deref(),
            i64::from(row.cleanup_pending),
            row.profile_confirmed_at
        ],
    )
    .await?;
    Ok(())
}

pub fn runnable_surface(profile: &InferenceProfile) -> Option<Value> {
    let container = match &profile.engine {
        Engine::Container(container) => container,
        Engine::Native(native) => {
            let mut surface = serde_json::json!({
                "schema": 2,
                "engine": "native",
                "weights": profile.model.weights,
                "configFiles": profile.model.config_files,
                "server": native.server,
                "accelerator": profile.requirements.accelerator,
                "artifact": native.artifact,
                "program": native.program,
                "args": native.args,
                "env": native.env,
            });
            if let Some(context) = native.context {
                surface["context"] = serde_json::json!(context);
            }
            if let Some(draft) = &profile.model.draft {
                surface["draft"] = serde_json::json!(draft);
            }
            return Some(surface);
        }
        Engine::Command { .. } => return None,
    };
    Some(serde_json::json!({
        "schema": 2,
        "weights": profile.model.weights,
        "configFiles": profile.model.config_files,
        "server": container.server,
        "accelerator": profile.requirements.accelerator,
        "image": container.image,
        "entrypoint": container.entrypoint,
        "args": container.args,
        "env": container.env,
        "mounts": container.mounts,
        "host": container.host,
        "files": container.files,
        "ranks": container.ranks,
    }))
}

pub fn surface_digest(surface: &Value) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(surface.to_string().as_bytes()))
}
