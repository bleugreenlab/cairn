use cairn_core::internal::orchestrator::inference_records::{load_states, StateRow};
use cairn_fleet::models::settings::FootprintSource;
use std::collections::BTreeMap;
use std::sync::Arc;

use cairn_common::executor_protocol::{StartProgress, StartTiming};
use cairn_db::turso::params;
use cairn_inference::control::{LoadOutcome, Phase};
use cairn_inference::{Deployment, DeploymentId};

use super::LOADS_KEPT;
use cairn_core_base::storage::{LocalDb, RowExt};

type Decide = dyn Fn(Option<&StateRow>) -> Option<(Phase, Option<String>)> + Send + Sync;

pub(super) async fn transition(
    db: &LocalDb,
    id: &DeploymentId,
    now_ms: i64,
    decide: Arc<Decide>,
) -> Result<Option<(Option<Phase>, StateRow)>, String> {
    let id = id.as_str().to_string();
    db.write(move |conn| {
        let id = id.clone();
        let decide = Arc::clone(&decide);
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT phase_json, command_id, updated_at
                       FROM inference_deployment_state WHERE deployment_id = ?1",
                    params![id.as_str()],
                )
                .await?;
            let current = match rows.next().await? {
                Some(row) => {
                    let json = row.text(0)?;
                    let command_id = row.opt_text(1)?;
                    let updated_at = row.i64(2)?;
                    serde_json::from_str::<Phase>(&json)
                        .ok()
                        .map(|phase| StateRow {
                            phase,
                            command_id,
                            updated_at,
                        })
                }
                None => None,
            };
            drop(rows);
            let Some((phase, command_id)) = decide(current.as_ref()) else {
                return Ok(None);
            };
            let json = serde_json::to_string(&phase).expect("phases serialize");
            let keeps_progress = matches!(phase, Phase::Starting { .. })
                && current
                    .as_ref()
                    .is_some_and(|row| row.command_id == command_id);
            conn.execute(
                "INSERT INTO inference_deployment_state
                   (deployment_id, phase_json, command_id, updated_at)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(deployment_id) DO UPDATE SET
                   phase_json = excluded.phase_json,
                   command_id = excluded.command_id,
                   updated_at = excluded.updated_at,
                   progress_json = CASE WHEN ?5 = 1 THEN progress_json ELSE NULL END",
                params![
                    id.as_str(),
                    json,
                    command_id.clone(),
                    now_ms,
                    i64::from(keeps_progress)
                ],
            )
            .await?;
            Ok(Some((
                current.map(|row| row.phase),
                StateRow {
                    phase,
                    command_id,
                    updated_at: now_ms,
                },
            )))
        })
    })
    .await
    .map_err(|error| format!("write inference_deployment_state: {error}"))
}

pub(super) async fn record_load(
    db: &LocalDb,
    deployment: &Deployment,
    before: &Phase,
    outcome: LoadOutcome,
    now_ms: i64,
) -> Result<(), String> {
    let (requested_at, sent_at) = match before {
        Phase::Starting {
            since_ms,
            requested_ms,
            ..
        } => (*requested_ms, Some(*since_ms)),
        other => (other.since_ms(), None),
    };
    let (outcome, load_ms, reason) = match outcome {
        LoadOutcome::Healthy { load_ms } => ("healthy", Some(load_ms as i64), None),
        LoadOutcome::Failed { reason } => ("failed", None, Some(reason)),
    };
    let id = deployment.id.as_str().to_string();
    let profile = deployment.profile.as_str().to_string();
    db.write(move |conn| {
        let (id, profile, reason) = (id.clone(), profile.clone(), reason.clone());
        Box::pin(async move {
            conn.execute(
                "INSERT INTO inference_deployment_loads
                   (deployment_id, profile_id, requested_at, sent_at, finished_at, outcome, load_ms, reason)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![id.as_str(), profile, requested_at, sent_at, now_ms, outcome, load_ms, reason],
            )
            .await?;
            conn.execute(
                "DELETE FROM inference_deployment_loads
                  WHERE deployment_id = ?1
                    AND id NOT IN (SELECT id FROM inference_deployment_loads
                                    WHERE deployment_id = ?1 ORDER BY id DESC LIMIT ?2)",
                params![id.as_str(), LOADS_KEPT],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("write inference_deployment_loads: {error}"))
}

pub(super) async fn record_late_exit(
    db: &LocalDb,
    id: &DeploymentId,
    finished_at: i64,
    reason: &str,
) -> Result<(), String> {
    db.execute(
        "UPDATE inference_deployment_loads SET reason = ?3
          WHERE deployment_id = ?1 AND finished_at = ?2 AND outcome = 'healthy'",
        params![id.as_str(), finished_at, reason],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_deployment_loads: {error}"))
}

pub(super) async fn record_timing(
    db: &LocalDb,
    id: &DeploymentId,
    command_id: &str,
    timing: &StartTiming,
) -> Result<(), String> {
    let Some(row) = load_states(db).await?.remove(id) else {
        return Ok(());
    };
    let Phase::Healthy { since_ms, .. } = row.phase else {
        return Ok(());
    };
    if row.command_id.as_deref() != Some(command_id) {
        return Ok(());
    }
    let json = serde_json::to_string(timing).expect("timings serialize");
    db.execute(
        "UPDATE inference_deployment_loads SET timing_json = ?3
          WHERE deployment_id = ?1 AND finished_at = ?2 AND outcome = 'healthy'",
        params![id.as_str(), since_ms, json],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_deployment_loads: {error}"))
}

pub(super) async fn record_progress(
    db: &LocalDb,
    id: &DeploymentId,
    command_id: &str,
    progress: &StartProgress,
) -> Result<(), String> {
    let Some(row) = load_states(db).await?.remove(id) else {
        return Ok(());
    };
    if !matches!(row.phase, Phase::Starting { .. }) || row.command_id.as_deref() != Some(command_id)
    {
        return Ok(());
    }
    let json = serde_json::to_string(progress).expect("progress serializes");
    db.execute(
        "UPDATE inference_deployment_state SET progress_json = ?3
          WHERE deployment_id = ?1 AND command_id = ?2",
        params![id.as_str(), command_id, json],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_deployment_state: {error}"))
}

pub async fn start_progress(db: &LocalDb) -> Result<BTreeMap<DeploymentId, StartProgress>, String> {
    let rows = db
        .query_all(
            "SELECT deployment_id, progress_json FROM inference_deployment_state
              WHERE progress_json IS NOT NULL",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("read inference_deployment_state: {error}"))?;
    Ok(rows
        .into_iter()
        .filter_map(|(id, json)| Some((DeploymentId::new(id), serde_json::from_str(&json).ok()?)))
        .collect())
}

pub(super) async fn record_footprint(
    db: &LocalDb,
    id: &DeploymentId,
    finished_at: i64,
    footprint: &BTreeMap<String, u64>,
    source: FootprintSource,
    peak: Option<&BTreeMap<String, u64>>,
    attributed_only: bool,
) -> Result<(), String> {
    let json = serde_json::to_string(footprint).expect("footprints serialize");
    db.execute(
        "UPDATE inference_deployment_loads SET footprint_json = ?3, footprint_source = ?4, peak_json = ?6
          WHERE deployment_id = ?1 AND finished_at = ?2 AND outcome = 'healthy'
            AND (footprint_json IS NULL
                 OR (?5 = 1 AND (footprint_source IS NULL OR footprint_source <> 'engine_tree')))",
        params![
            id.as_str(),
            finished_at,
            json,
            source.as_str(),
            i64::from(attributed_only),
            peak.map(|peak| serde_json::to_string(peak).expect("peaks serialize"))
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_deployment_loads: {error}"))
}
