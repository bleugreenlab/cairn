use std::collections::BTreeMap;

use cairn_common::executor_protocol::StartTiming;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_fleet::models::settings::{FootprintSource, LoadRow};
use cairn_inference::control::FailureCause;
use cairn_inference::verify;
use cairn_inference::{InferenceProfile, InferenceProfileId, Inventory};
use sha2::{Digest, Sha256};

use super::requires_attributed_footprint;

pub fn digest(profile: &InferenceProfile) -> String {
    Sha256::digest(verify::canonical(profile).as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VerificationRow {
    pub id: String,
    pub profile: String,
    pub profile_digest: String,
    pub pool: String,
    pub deployment: String,
    pub machines: Vec<String>,
    pub requested_by: String,
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub outcome: String,
    pub stage: String,
    pub reason: Option<String>,
    pub load_ms: Option<i64>,
    pub footprint: Option<BTreeMap<String, u64>>,
    pub footprint_source: Option<String>,
    pub timing: Option<StartTiming>,
    pub context_tokens: Option<i64>,
    pub endpoint_max_tokens: Option<i64>,
    pub kv_tokens: Option<i64>,
    pub ttft_ms: Option<i64>,
    pub decode_tps: Option<f64>,
    pub prefill_tps: Option<f64>,
    pub embed_tps: Option<f64>,
    pub decide_ms: Option<i64>,
    pub engine_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<i64>,
    pub created_deployment: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause: Option<FailureCause>,
}

impl VerificationRow {
    pub fn infrastructure_failure(&self) -> bool {
        self.outcome != "running"
            && self.outcome != "passed"
            && self.cause == Some(FailureCause::Infrastructure)
    }

    pub fn measured_load<'a>(&self, loads: Option<&'a Vec<LoadRow>>) -> Option<&'a LoadRow> {
        loads?.iter().find(|load| {
            load.profile == self.profile
                && load.finished_at >= self.started_at
                && self.finished_at.is_some_and(|end| load.finished_at <= end)
        })
    }

    pub fn footprint_evidence(
        &self,
        profile: Option<&InferenceProfile>,
    ) -> Option<&BTreeMap<String, u64>> {
        let attributed =
            self.footprint_source.as_deref() == Some(FootprintSource::EngineTree.as_str());
        self.footprint
            .as_ref()
            .filter(|_| attributed || !profile.is_some_and(requires_attributed_footprint))
    }

    pub fn stale(&self, inventory: &Inventory) -> bool {
        inventory
            .profiles
            .get(&InferenceProfileId::from(self.profile.as_str()))
            .is_none_or(|profile| digest(profile) != self.profile_digest)
    }
}

const COLUMNS: &str =
    "id, profile_id, profile_digest, pool_id, deployment_id, machines_json, requested_by,
    started_at, finished_at, outcome, stage, reason, load_ms, footprint_json, context_tokens,
    kv_tokens, ttft_ms, decode_tps, prefill_tps, embed_tps, engine_version, generation_id, run_id,
    created_deployment, footprint_source, endpoint_max_tokens, timing_json, decide_ms, cause";

fn row_of(row: &cairn_db::turso::Row) -> Result<VerificationRow, cairn_db::storage::DbError> {
    Ok(VerificationRow {
        id: row.text(0)?,
        profile: row.text(1)?,
        profile_digest: row.text(2)?,
        pool: row.text(3)?,
        deployment: row.text(4)?,
        machines: serde_json::from_str(&row.text(5)?).unwrap_or_default(),
        requested_by: cairn_uri::canonical_home(&row.text(6)?),
        started_at: row.i64(7)?,
        finished_at: row.opt_i64(8)?,
        outcome: row.text(9)?,
        stage: row.text(10)?,
        reason: row.opt_text(11)?,
        load_ms: row.opt_i64(12)?,
        footprint: row
            .opt_text(13)?
            .and_then(|json| serde_json::from_str(&json).ok()),
        context_tokens: row.opt_i64(14)?,
        kv_tokens: row.opt_i64(15)?,
        ttft_ms: row.opt_i64(16)?,
        decode_tps: row.opt_f64(17)?,
        prefill_tps: row.opt_f64(18)?,
        embed_tps: row.opt_f64(19)?,
        decide_ms: row.opt_i64(27)?,
        engine_version: row.opt_text(20)?,
        generation_id: row.opt_text(21)?,
        run_id: row.opt_i64(22)?,
        created_deployment: row.i64(23)? != 0,
        footprint_source: row.opt_text(24)?,
        endpoint_max_tokens: row.opt_i64(25)?,
        timing: row
            .opt_text(26)?
            .and_then(|json| serde_json::from_str(&json).ok()),
        cause: row.opt_text(28)?.map(|cause| FailureCause::parse(&cause)),
    })
}

pub async fn load_verification(db: &LocalDb, id: &str) -> Result<Option<VerificationRow>, String> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM inference_verifications WHERE id = ?1"),
        params![id],
        row_of,
    )
    .await
    .map_err(|error| format!("read inference_verifications: {error}"))
}

pub async fn load_verifications(db: &LocalDb) -> Result<Vec<VerificationRow>, String> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM inference_verifications ORDER BY started_at DESC, id DESC"),
        (),
        row_of,
    )
    .await
    .map_err(|error| format!("read inference_verifications: {error}"))
}

pub async fn running_on_machine(db: &LocalDb, machine: &str) -> Result<Option<String>, String> {
    let rows = db
        .query_all(
            "SELECT id, machines_json FROM inference_verifications WHERE outcome = 'running'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("read running verifications: {error}"))?;
    Ok(rows.into_iter().find_map(|(id, machines)| {
        serde_json::from_str::<Vec<String>>(&machines)
            .ok()?
            .iter()
            .any(|m| m == machine)
            .then_some(id)
    }))
}
