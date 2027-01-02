use super::super::corpus::*;
use crate::runner_events::RunnerEventKind;
use cairn_common::executor_protocol::{
    admission_kind_of_attempt, CellCommandClass, PlacementWorkClass,
};
use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};
use cairn_db::turso::{Connection, Value};
use serde::Deserialize;
use serde_json::Value as Json;
use std::cmp::Ordering;

pub(super) type Res<T> = Result<T, String>;
pub(super) const QUEUE: &str = "SELECT event_id,entry_id,request_id,project_id,state,executor_id,generation,decline_reason,constraints_json,scoring_json,horizon_unix_ms,created_at,sequence,attempt_id FROM execution_queue ORDER BY created_at,entry_id,sequence,event_id";
pub(super) const RUNNER: &str = "SELECT id,kind,occurred_at_ms,executor_id,detail_json FROM runner_events ORDER BY occurred_at_ms,id";
pub(super) const PROFILE: &str = "SELECT command_identity,executor_class,warmth,updated_at_unix_ms,recent_duration_ms,os,arch,toolchain_fingerprint FROM command_duration_profiles ORDER BY command_identity,executor_class,warmth";
pub(super) const LEDGER: &str =
    "SELECT version,name,applied_at FROM cairn_schema_migrations ORDER BY version";
pub(super) const OBS: &str = "SELECT id,project_id,commit_sha,check_name,executor_id,executor_connection_generation,executor_started_at_unix_ms,duration_ms,phase_compile_ms,execution_warmth,executor_device_id,toolchain_fingerprint,executor_finished_at_unix_ms FROM check_result_observations ORDER BY executor_started_at_unix_ms,id";
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Constraints {
    #[serde(default)]
    pub(super) selector: Option<cairn_common::executor_protocol::ExecutorSelector>,
    #[serde(default)]
    pub(super) repository: String,
    #[serde(default)]
    pub(super) pinned_executor_id: Option<String>,
    #[serde(default)]
    pub(super) verdict_platforms: Vec<String>,
    pub(super) mobility: cairn_common::executor_protocol::PlacementMobility,
    #[serde(default)]
    pub(super) required_peer_features: Vec<String>,
    #[serde(default)]
    pub(super) home_affinity: Option<Home>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Home {
    pub(super) previous_executor_id: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Scoring {
    pub(super) priority: CellPriority,
    pub(super) reservation: cairn_common::executor_protocol::ResourceReservation,
    #[serde(default)]
    pub(super) affinity_key: Option<String>,
    #[serde(
        default,
        deserialize_with = "super::super::corpus::deserialize_optional_work_class"
    )]
    pub(super) work_class: Option<PlacementWorkClass>,
    #[serde(default)]
    pub(super) command_class: Option<CellCommandClass>,
    #[serde(default)]
    pub(super) waiting_since_unix_ms: Option<u64>,
    #[serde(default)]
    pub(super) learned_estimate: Option<cairn_common::executor_protocol::LearnedResourceEstimate>,
    #[serde(default)]
    pub(super) standing: bool,
}
#[derive(Clone)]
pub(super) struct Row {
    pub(super) event: String,
    pub(super) entry: String,
    pub(super) request: String,
    pub(super) project: String,
    pub(super) state: String,
    pub(super) machine: Option<String>,
    pub(super) generation: u64,
    pub(super) decline: Option<String>,
    pub(super) constraints: String,
    pub(super) scoring: String,
    pub(super) horizon: u64,
    pub(super) at: u64,
    pub(super) sequence: u64,
    pub(super) source_order: u64,
    pub(super) attempt: String,
}
impl Row {
    pub(super) fn binding_transition(&self, state: &str) -> bool {
        if self.state != state {
            return false;
        }
        let Ok(scoring) = serde_json::from_str::<Json>(&self.scoring) else {
            return true;
        };
        scoring
            .get("placement_replay_schema_version")
            .and_then(Json::as_u64)
            != Some(3)
            || (scoring.get("placementDecision").is_none() && scoring.get("journalEvent").is_none())
    }
}

pub(super) struct RunnerRow {
    pub(super) at: u64,
    pub(super) kind: RunnerEventKind,
    pub(super) id: String,
}
pub(super) struct JoinedRequest {
    pub(super) project: String,
    pub(super) revision: String,
    pub(super) suite: String,
    pub(super) selection: RequestedSelectionProvenance,
    pub(super) origin: RequestOrigin,
}
pub(super) struct UnknownResident {
    pub(super) start: u64,
    pub(super) end: u64,
}
pub(super) struct Historical {
    pub(super) known_arrival: bool,
    pub(super) arrival: Arrival,
    pub(super) queued: u64,
    pub(super) claim: Option<u64>,
    pub(super) end: u64,
    pub(super) rows: Vec<Row>,
}
pub(super) struct Observation {
    pub(super) id: String,
    pub(super) project: String,
    pub(super) revision: String,
    pub(super) suite: String,
    pub(super) machine: String,
    pub(super) generation: u64,
    pub(super) at: u64,
    pub(super) duration: u64,
    pub(super) compile: bool,
    pub(super) warm: Option<bool>,
    pub(super) device: Option<String>,
    pub(super) toolchain: Option<String>,
    pub(super) finished: u64,
}
pub(super) fn text(v: &Value) -> Res<String> {
    if let Value::Text(s) = v {
        Ok(s.clone())
    } else {
        Err("expected text".into())
    }
}
pub(super) fn opt_text(v: &Value) -> Option<String> {
    if let Value::Text(s) = v {
        Some(s.clone())
    } else {
        None
    }
}
pub(super) fn int(v: &Value) -> Res<u64> {
    if let Value::Integer(n) = v {
        u64::try_from(*n).map_err(|_| "negative integer".into())
    } else {
        Err("expected integer".into())
    }
}
pub(super) fn opt_int(v: &Value) -> u64 {
    if let Value::Integer(n) = v {
        (*n).max(0) as u64
    } else {
        0
    }
}
pub(super) fn nullable_text(v: &Value) -> Res<Option<String>> {
    match v {
        Value::Null => Ok(None),
        Value::Text(s) => Ok(Some(s.clone())),
        _ => Err("expected text or null".into()),
    }
}
pub(super) fn entry_admission_kind(rows: &[Row]) -> Res<CellAdmissionKind> {
    let (first, rest) = rows.split_first().ok_or("journal entry has no rows")?;
    if first.attempt.is_empty() {
        return Err("journal entry has an empty attempt_id".into());
    }
    if rest.iter().any(|row| row.attempt != first.attempt) {
        return Err("journal entry's attempt_id differs between its rows".into());
    }
    Ok(admission_kind_of_attempt(&first.attempt))
}
pub(super) async fn query(conn: &Connection, sql: &str, order: &[usize]) -> Res<Vec<Vec<Value>>> {
    let (scan, _) = sql
        .rsplit_once(" ORDER BY ")
        .ok_or("expected canonical SQL ordering")?;
    let mut rows = conn.query(scan, ()).await.map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.map_err(|e| e.to_string())? {
        out.push(
            (0..row.column_count())
                .map(|i| row.get_value(i).map_err(|e| e.to_string()))
                .collect::<Res<Vec<_>>>()?,
        );
    }
    // WHY: profile rows can tie on all ORDER BY keys; the SQL sorter retains scan order.
    out.sort_by(|a, b| {
        order
            .iter()
            .map(|&i| sqlite_cmp(&a[i], &b[i]))
            .find(|&cmp| cmp != Ordering::Equal)
            .unwrap_or(Ordering::Equal)
    });
    Ok(out)
}

fn sqlite_cmp(a: &Value, b: &Value) -> Ordering {
    fn rank(v: &Value) -> u8 {
        match v {
            Value::Null => 0,
            Value::Integer(_) | Value::Real(_) => 1,
            Value::Text(_) => 2,
            Value::Blob(_) => 3,
        }
    }
    fn integer_real(i: i64, r: f64) -> Ordering {
        if r >= -(i64::MIN as f64) {
            Ordering::Less
        } else if r < i64::MIN as f64 {
            Ordering::Greater
        } else {
            i.cmp(&(r as i64))
                .then_with(|| 0.0_f64.partial_cmp(&r.fract()).unwrap_or(Ordering::Equal))
        }
    }
    match (a, b) {
        (Value::Integer(a), Value::Integer(b)) => a.cmp(b),
        (Value::Real(a), Value::Real(b)) => a.partial_cmp(b).unwrap_or(Ordering::Equal),
        (Value::Integer(a), Value::Real(b)) => integer_real(*a, *b),
        (Value::Real(a), Value::Integer(b)) => integer_real(*b, *a).reverse(),
        (Value::Text(a), Value::Text(b)) => a.cmp(b),
        (Value::Blob(a), Value::Blob(b)) => a.cmp(b),
        _ => rank(a).cmp(&rank(b)),
    }
}
