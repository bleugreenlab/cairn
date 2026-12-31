use cairn_core::internal::orchestrator::inference_records::load_verification;
use cairn_fleet::models::settings::FootprintSource;
use std::collections::BTreeMap;

use cairn_common::executor_protocol::StartTiming;
use cairn_db::turso::params;
use cairn_inference::control::FailureCause;
use cairn_inference::verify::{Speeds, Stage};

use super::Failure;
use cairn_core_base::storage::LocalDb;

pub(super) async fn set_stage(db: &LocalDb, id: &str, stage: Stage) -> Result<(), String> {
    db.execute(
        "UPDATE inference_verifications SET stage = ?2 WHERE id = ?1 AND outcome = 'running'",
        params![id, stage.as_str()],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_verifications: {error}"))
}

pub(super) async fn finish(
    db: &LocalDb,
    id: &str,
    failure: Option<Failure>,
    at: i64,
) -> Result<bool, String> {
    match failure {
        None => end_as(db, id, "passed", None, None, at).await,
        Some(failure) => {
            end_as(
                db,
                id,
                "failed",
                Some(failure.reason),
                Some(failure.cause),
                at,
            )
            .await
        }
    }
}

pub(super) async fn end_as(
    db: &LocalDb,
    id: &str,
    outcome: &str,
    reason: Option<String>,
    cause: Option<FailureCause>,
    at: i64,
) -> Result<bool, String> {
    db.execute(
        "UPDATE inference_verifications SET outcome = ?2, reason = ?3, finished_at = ?4,
                stage = CASE WHEN ?2 = 'passed' THEN 'done' ELSE stage END, cause = ?5
          WHERE id = ?1 AND outcome = 'running'",
        params![id, outcome, reason, at, cause.map(FailureCause::as_str)],
    )
    .await
    .map(|changed| changed > 0)
    .map_err(|error| format!("write inference_verifications: {error}"))
}

pub(super) async fn still_running(db: &LocalDb, id: &str) -> Result<bool, String> {
    Ok(load_verification(db, id)
        .await?
        .is_some_and(|row| row.outcome == "running"))
}

#[derive(Debug, Default)]
pub(super) struct Measured {
    pub(super) load_ms: Option<u64>,
    pub(super) timing: Option<StartTiming>,
    pub(super) footprint: Option<BTreeMap<String, u64>>,
    pub(super) footprint_source: Option<FootprintSource>,
    pub(super) context: Option<u64>,
    pub(super) endpoint_max: Option<u64>,
    pub(super) kv: Option<u64>,
    pub(super) version: Option<String>,
    pub(super) speeds: Speeds,
}

pub(super) async fn record(db: &LocalDb, id: &str, m: &Measured) -> Result<(), String> {
    db.execute(
        "UPDATE inference_verifications SET load_ms = ?2, footprint_json = ?3, context_tokens = ?4,
                kv_tokens = ?5, ttft_ms = ?6, decode_tps = ?7, prefill_tps = ?8, embed_tps = ?9,
                engine_version = ?10, footprint_source = ?11, endpoint_max_tokens = ?12,
                timing_json = ?13, decide_ms = ?14
          WHERE id = ?1 AND outcome = 'running'",
        params![
            id,
            m.load_ms.map(|v| v as i64),
            m.footprint
                .as_ref()
                .map(|f| serde_json::to_string(f).expect("footprints serialize")),
            m.context.map(|v| v as i64),
            m.kv.map(|v| v as i64),
            m.speeds.ttft_ms.map(|v| v.round() as i64),
            m.speeds.decode_tps,
            m.speeds.prefill_tps,
            m.speeds.embed_tps,
            m.version.clone(),
            m.footprint_source.map(FootprintSource::as_str),
            m.endpoint_max.map(|v| v as i64),
            m.timing
                .as_ref()
                .map(|t| serde_json::to_string(t).expect("timings serialize")),
            m.speeds.decide_ms.map(|v| v.round() as i64)
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_verifications: {error}"))
}

pub(super) async fn set_digest(db: &LocalDb, id: &str, digest: &str) -> Result<(), String> {
    db.execute(
        "UPDATE inference_verifications SET profile_digest = ?2 WHERE id = ?1",
        params![id, digest],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_verifications: {error}"))
}
