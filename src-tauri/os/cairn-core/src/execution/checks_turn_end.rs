use crate::config::project_source::{resolve, Revision};
use crate::config::tree_readers::JjStoreTree;
use std::collections::BTreeSet;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use cairn_uri::{build_node_checks_uri, build_task_checks_uri};
use sha2::{Digest, Sha256};

use crate::execution::checks::{
    check_input_hashes, load_checks_contract_at_commit_detailed, resolve_check_timeout_ms,
    turn_end_plans, CheckConsumer, CheckExecMode, CheckFailureKind, CheckOutcome, CheckProducer,
    CheckStatusBoard, PlannedCheckBatchItem, PlannedCheckRequest, DEFAULT_REVIEW_CHECK_TIMEOUT_MS,
};
use crate::execution::inputs::{
    any_check_declares_inputs, ResolvedInputs, TreeBlobs, TreeSnapshot,
};
use crate::execution::selection::{plan_checks, CheckPlan};
use crate::execution::wire::CheckResourceIdentityInput;
use crate::fleet::CellPriority;
use crate::orchestrator::{
    attention_push, Orchestrator, TurnEndCancel, TurnEndCancelReason, TurnEndSlot, TurnEndSuccessor,
};
use cairn_core_base::jj::{
    logical_changed_files, logical_tree_hash, tree_entries, GraphFileChange,
};
use cairn_core_base::storage::{LocalDb, RowExt};

#[doc(hidden)]
pub const LOG_TAIL_CHARS: usize = 2_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnEndAttempt {
    pub id: String,
    pub state: String,
    pub reason: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WavePlan {
    pub head: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub governing_revision: Option<cairn_config::project_source::ConfigRevision>,
    pub base: String,
    pub tree_hash: String,
    pub checks: std::collections::HashMap<String, crate::config::project_settings::CheckCommand>,
    pub applicable_names: std::collections::HashSet<String>,
    pub input_hashes: std::collections::HashMap<String, String>,
    #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
    pub whole_suite_hashes: std::collections::HashMap<String, String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub expected_toolchain: String,
    #[serde(
        default,
        skip_serializing_if = "std::collections::BTreeMap::is_empty",
        with = "recorded_unsupported"
    )]
    pub unsupported:
        std::collections::BTreeMap<String, crate::config::project_settings::UnsupportedCheck>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture: Option<crate::execution::checks::CheckCapture>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_lint: Option<crate::execution::lint_baseline::ReaderBaseKeys>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_paths: Option<std::collections::BTreeSet<String>>,
}

mod recorded_unsupported {
    use crate::config::project_settings::UnsupportedCheck;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::BTreeMap;

    #[derive(Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Recorded {
        field: String,
        value: String,
        #[serde(default)]
        known: Vec<String>,
        notice: String,
        #[serde(default)]
        declared: serde_yaml::Value,
    }

    pub(super) fn serialize<S: Serializer>(
        checks: &BTreeMap<String, UnsupportedCheck>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        checks
            .iter()
            .map(|(name, check)| {
                (
                    name,
                    Recorded {
                        field: check.field.clone(),
                        value: check.value.clone(),
                        known: check.known.clone(),
                        notice: check.notice.clone(),
                        declared: check.declared.clone(),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>()
            .serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<BTreeMap<String, UnsupportedCheck>, D::Error> {
        Ok(BTreeMap::<String, Recorded>::deserialize(deserializer)?
            .into_iter()
            .map(|(name, recorded)| {
                (
                    name,
                    UnsupportedCheck {
                        field: recorded.field,
                        value: recorded.value,
                        known: recorded.known,
                        notice: recorded.notice,
                        declared: recorded.declared,
                    },
                )
            })
            .collect())
    }
}

async fn record_wave_plan(db: &LocalDb, job_id: &str, attempt_id: &str, plan: &WavePlan) {
    let recorded = match serde_json::to_string(plan) {
        Ok(json) => db
            .execute(
                "UPDATE turn_end_check_attempts SET sealed_commit = ?1, plan_json = ?2
                  WHERE id = ?3 AND job_id = ?4",
                (plan.head.as_str(), json.as_str(), attempt_id, job_id),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string()),
        Err(error) => Err(error.to_string()),
    };
    if let Err(error) = recorded {
        log::warn!(
            "turn-end checks for job {}: could not record the wave's plan ({error}); \
             this head's lanes will not be readable once its branch retires",
            short_id(job_id)
        );
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum TurnEndDisposition {
    Skipped(&'static str),
    Withdrawn(String),
    CacheCovered(&'static str),
    Cancelled(String),
    ConflictsWithBase(String),
    Unprepared(String),
    CompletedWithDelivery,
    LanesCancelled {
        reason: String,
        by_runner_stop: bool,
    },
}
impl TurnEndDisposition {
    #[doc(hidden)]
    pub fn terminal(&self) -> (&'static str, String) {
        match self {
            Self::ConflictsWithBase(r) => ("conflicts_with_base", r.clone()),
            Self::Unprepared(r) => ("unprepared", r.clone()),
            Self::Skipped(r) => ("skipped", (*r).into()),
            Self::Withdrawn(r) => ("withdrawn", r.clone()),
            Self::CacheCovered(r) => ("cache_covered", (*r).into()),
            Self::Cancelled(r) => ("cancelled", r.clone()),
            Self::CompletedWithDelivery => (
                "completed",
                "check wave completed and delivery was persisted".into(),
            ),
            Self::LanesCancelled {
                reason,
                by_runner_stop: true,
            } => ("failed", reason.clone()),
            Self::LanesCancelled {
                reason,
                by_runner_stop: false,
            } => ("cancelled", reason.clone()),
        }
    }
}

pub fn request_turn_end_attempt(orch: &Orchestrator, job_id: &str) -> Result<String, String> {
    request_turn_end_attempt_inner(orch, job_id, false)?
        .ok_or_else(|| "unconditional turn-end request was not inserted".to_owned())
}

#[doc(hidden)]
pub fn request_recovery_attempt(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<Option<String>, String> {
    request_turn_end_attempt_inner(orch, job_id, true)
}

fn request_turn_end_attempt_inner(
    orch: &Orchestrator,
    job_id: &str,
    recovery: bool,
) -> Result<Option<String>, String> {
    let attempt_id = cairn_common::ids::mint_child(job_id);
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    cairn_core_base::storage::run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        db.write(move |conn| {
            let (id, job) = (attempt_id.clone(), job_id.clone());
            Box::pin(async move {
                if recovery {
                    let mut rows = conn.query(
                        "SELECT 1 FROM jobs j
                           JOIN turn_end_check_attempts a ON a.id=j.current_turn_id AND a.job_id=j.id
                          WHERE j.id=?1 AND a.state IN ('requested','claimed','runtime_started','deferred','submitted')",
                        (job.as_str(),),
                    ).await?;
                    if rows.next().await?.is_some() {
                        return Ok(None);
                    }
                    let mut pending = conn.query(
                        "SELECT successor_attempt_id FROM check_compile_holds
                         WHERE job_id=?1 AND state='rearm_pending' LIMIT 1", (job.as_str(),)
                    ).await?;
                    if let Some(row) = pending.next().await? {
                        use cairn_core_base::storage::RowExt;
                        return Ok(Some(row.text(0)?));
                    }
                }
                insert_turn_end_request(conn, &job, &id).await?;
                Ok::<_, cairn_core_base::storage::DbError>(Some(id))
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

async fn insert_turn_end_request(
    conn: &cairn_db::storage::TrackedConnection,
    job: &str,
    id: &str,
) -> cairn_core_base::storage::DbResult<()> {
    conn.execute(
        "INSERT INTO turn_end_check_attempts(id,job_id,state,reason,created_at,updated_at)
         VALUES (?1,?2,'requested',NULL,unixepoch()*1000,unixepoch()*1000)",
        (id, job),
    )
    .await?;
    point_idle_job_at_request(conn, job, id, "requested").await
}

async fn point_idle_job_at_request(
    conn: &cairn_db::storage::TrackedConnection,
    job: &str,
    id: &str,
    state: &str,
) -> cairn_core_base::storage::DbResult<()> {
    let repointed = conn.execute(
        "UPDATE jobs SET turn_end_check_attempt_id=?1 WHERE id=?2
           AND NOT EXISTS (SELECT 1 FROM turn_end_check_attempts current
                            WHERE current.id=jobs.turn_end_check_attempt_id
                              AND current.state IN ('requested','claimed','runtime_started','deferred','submitted'))",
        (id, job),
    ).await?;
    if repointed > 0 {
        let _ = cairn_db::stored_status::jobs::set_turn_end_attempt_state(conn, job, Some(state))
            .await?;
    }
    Ok(())
}

pub(crate) async fn request_checks_for_completed_turn(
    conn: &cairn_db::storage::TrackedConnection,
    turn: &str,
) -> cairn_core_base::storage::DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT j.id, j.recipe_node_id, j.execution_id
           FROM turns t JOIN jobs j ON j.id=t.job_id AND j.current_turn_id=t.id
          WHERE t.id=?1",
            (turn,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(());
    };
    let job = row.text(0)?;
    let (Some(node), Some(execution)) = (row.opt_text(1)?, row.opt_text(2)?) else {
        return Ok(());
    };
    drop(rows);
    match crate::execution::jobs::node_ships_a_pr_conn(conn, &node, &execution).await {
        Ok(false) => Ok(()),
        Ok(true) => insert_turn_end_request(conn, &job, turn).await,
        Err(error) => {
            log::warn!(
                "turn-end checks for job {job}: PR topology unresolved ({error}); recording intent"
            );
            insert_turn_end_request(conn, &job, turn).await
        }
    }
}

pub(crate) enum PreparedTurnEndAttempt {
    Missing,
    AlreadyTaken,
    Taken,
}

pub(crate) fn take_prepared_turn_end_attempt(
    orch: &Orchestrator,
    job: &str,
    turn: &str,
) -> Result<PreparedTurnEndAttempt, String> {
    let dbs = orch.db.clone();
    let (job, turn) = (job.to_string(), turn.to_string());
    cairn_core_base::storage::run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job)
            .await
            .map_err(|e| e.to_string())?;
        db.write(move |conn| {
            let (job, turn) = (job.clone(), turn.clone());
            Box::pin(async move {
                let taken = conn.execute(
                    "UPDATE turn_end_check_attempts SET state='claimed',updated_at=unixepoch()*1000
                       WHERE id=?1 AND job_id=?2 AND state='requested'",
                    (turn.as_str(), job.as_str()),
                ).await?;
                if taken == 0 {
                    let mut rows = conn
                        .query(
                            "SELECT 1 FROM turn_end_check_attempts WHERE id=?1 AND job_id=?2",
                            (turn.as_str(), job.as_str()),
                        )
                        .await?;
                    return Ok(if rows.next().await?.is_some() {
                        PreparedTurnEndAttempt::AlreadyTaken
                    } else {
                        PreparedTurnEndAttempt::Missing
                    });
                }
                let _ = cairn_db::stored_status::jobs::set_turn_end_attempt_state_if_pointed(
                    conn, &job, &turn, "claimed",
                )
                .await?;
                Ok::<_, cairn_core_base::storage::DbError>(PreparedTurnEndAttempt::Taken)
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

async fn promote_prepared_turn_end_attempt(
    conn: &cairn_db::storage::TrackedConnection,
    job: &str,
) -> cairn_core_base::storage::DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT a.id, a.state FROM jobs j
           JOIN turn_end_check_attempts a ON a.id=j.current_turn_id AND a.job_id=j.id
          WHERE j.id=?1 AND a.state IN ('requested','claimed')",
            (job,),
        )
        .await?;
    if let Some(row) = rows.next().await? {
        let (id, state) = (row.text(0)?, row.text(1)?);
        drop(rows);
        point_idle_job_at_request(conn, job, &id, &state).await?;
    }
    Ok(())
}

#[doc(hidden)]
pub const BRANCH_ADVANCE_PREFIX: &str = "Branch advance: ";
#[doc(hidden)]
pub const BRANCH_ADVANCE_SEPARATOR: &str = " — ";
#[doc(hidden)]
pub const BRANCH_ADVANCE_KEPT: &str =
    "kept; verdicts remain at the wave's original head, not the advanced head";

#[doc(hidden)]
pub fn kept_branch_advances(reason: &str) -> Vec<String> {
    reason
        .lines()
        .filter_map(|line| line.strip_prefix(BRANCH_ADVANCE_PREFIX))
        .filter_map(|advance| advance.rsplit_once(BRANCH_ADVANCE_SEPARATOR))
        .filter(|(_, disposition)| *disposition == BRANCH_ADVANCE_KEPT)
        .map(|(described, _)| described.to_string())
        .collect()
}

const DECLINED_CARRY_PREFIX: &str = "Carry declined: onto ";
const DECLINED_CARRY_DISPOSITION: &str = "own patch replays unchanged, so nothing was \
     installed and the handed-off head is judged as it stands; a commit, a check request or \
     the merge carries it";

#[doc(hidden)]
pub fn declined_carry_onto(reason: &str) -> Option<String> {
    reason
        .lines()
        .filter_map(|line| line.strip_prefix(DECLINED_CARRY_PREFIX))
        .filter_map(|line| line.split_once(BRANCH_ADVANCE_SEPARATOR))
        .map(|(onto, _)| onto.to_string())
        .next_back()
}

#[doc(hidden)]
pub fn declined_carry_evidence(base_branch: &str, onto_base: &str, head: &str) -> String {
    format!(
        "\n{DECLINED_CARRY_PREFIX}{base_branch}@{}{BRANCH_ADVANCE_SEPARATOR}judging `{}`: \
         {DECLINED_CARRY_DISPOSITION}",
        &onto_base[..onto_base.len().min(12)],
        &head[..head.len().min(12)],
    )
}

async fn record_declined_carry(
    db: &LocalDb,
    job_id: &str,
    attempt_id: &str,
    base_branch: &str,
    onto_base: &str,
    head: &str,
) -> Result<(), String> {
    let evidence = declined_carry_evidence(base_branch, onto_base, head);
    let changed = db
        .execute(
            "UPDATE turn_end_check_attempts
            SET branch_advance_reason = branch_advance_reason || ?1,
                reason = COALESCE(reason,'') || ?1
          WHERE id = ?2 AND job_id = ?3",
            (evidence.as_str(), attempt_id, job_id),
        )
        .await
        .map_err(|error| error.to_string())?;
    if changed != 1 {
        return Err(format!(
            "turn-end attempt {attempt_id} for job {job_id} was not found"
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct SettledWaveHead {
    #[doc(hidden)]
    pub attempt_id: String,
    #[doc(hidden)]
    pub head: String,
    #[doc(hidden)]
    pub kept_across: Vec<String>,
    #[doc(hidden)]
    pub declined_onto: Option<String>,
}

fn wave_is_moving(state: &str) -> bool {
    matches!(
        state,
        "requested" | "claimed" | "runtime_started" | "deferred" | "submitted"
    )
}

pub(crate) async fn wave_active_at(db: &LocalDb, job_id: &str, head: &str) -> Result<bool, String> {
    let state = db
        .query_opt_text(
            "SELECT a.state
               FROM jobs j JOIN turn_end_check_attempts a ON a.id = j.turn_end_check_attempt_id
              WHERE j.id = ?1 AND a.sealed_commit = ?2",
            (job_id.to_string(), head.to_string()),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(state.as_deref().is_some_and(wave_is_moving))
}

#[doc(hidden)]
pub async fn settled_wave_head(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<SettledWaveHead>, String> {
    let row = db
        .query_opt(
            "SELECT a.state, a.reason, a.sealed_commit, COALESCE(a.branch_advance_reason, ''), a.id
               FROM jobs j JOIN turn_end_check_attempts a ON a.id = j.turn_end_check_attempt_id
              WHERE j.id = ?1",
            (job_id.to_string(),),
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_text(1)?,
                    row.opt_text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((state, reason, Some(head), advances, attempt_id)) = row else {
        return Ok(None);
    };
    if wave_is_moving(&state) || attempt_interrupted_by_restart(&state, reason.as_deref()) {
        return Ok(None);
    }
    Ok(Some(SettledWaveHead {
        attempt_id,
        head,
        kept_across: kept_branch_advances(&advances),
        declined_onto: declined_carry_onto(&advances),
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HandoffAttempt {
    pub(crate) created_at_ms: i64,
    pub(crate) handoff_notice_json: Option<String>,
}

pub(crate) async fn handoff_attempt(
    db: &LocalDb,
    attempt_id: &str,
) -> Result<Option<HandoffAttempt>, String> {
    db.query_opt(
        "SELECT created_at, handoff_notice_json FROM turn_end_check_attempts WHERE id = ?1",
        (attempt_id.to_string(),),
        |row| {
            Ok(HandoffAttempt {
                created_at_ms: row.opt_i64(0)?.unwrap_or_default(),
                handoff_notice_json: row.opt_text(1)?,
            })
        },
    )
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn record_handoff_notice(
    db: &LocalDb,
    attempt_id: &str,
    json: &str,
) -> Result<Option<String>, String> {
    db.execute(
        "UPDATE turn_end_check_attempts SET handoff_notice_json = ?1
          WHERE id = ?2 AND handoff_notice_json IS NULL",
        (json, attempt_id),
    )
    .await
    .map_err(|error| error.to_string())?;
    db.query_opt(
        "SELECT handoff_notice_json FROM turn_end_check_attempts WHERE id = ?1",
        (attempt_id.to_string(),),
        |row| row.opt_text(0),
    )
    .await
    .map(Option::flatten)
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[doc(hidden)]
pub struct WaveConflict {
    #[doc(hidden)]
    pub head: String,
    #[doc(hidden)]
    pub base_branch: String,
    #[doc(hidden)]
    pub base: String,
    #[doc(hidden)]
    pub paths: Vec<String>,
}

impl WaveConflict {
    #[doc(hidden)]
    pub fn of(conflict: &crate::orchestrator::base_advance::preparation::BaseConflict) -> Self {
        let mut paths = conflict.paths.clone();
        paths.sort();
        Self {
            head: conflict.head.clone(),
            base_branch: conflict.base_branch.clone(),
            base: conflict.base_commit.clone(),
            paths,
        }
    }
}

#[doc(hidden)]
pub async fn record_wave_conflict(
    db: &LocalDb,
    job_id: &str,
    attempt_id: &str,
    conflict: &WaveConflict,
) {
    let recorded = match serde_json::to_string(conflict) {
        Ok(json) => db
            .execute(
                "UPDATE turn_end_check_attempts SET conflict_json = ?1 WHERE id = ?2 AND job_id = ?3",
                (json.as_str(), attempt_id, job_id),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string()),
        Err(error) => Err(error.to_string()),
    };
    if let Err(error) = recorded {
        log::warn!(
            "turn-end checks for job {}: could not record the wave's base conflict ({error}); \
             its reviewers will not hear of it",
            short_id(job_id)
        );
    }
}

#[doc(hidden)]
pub async fn conflicted_wave(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<(String, WaveConflict)>, String> {
    let row = db
        .query_opt(
            "SELECT a.id, a.conflict_json
               FROM jobs j JOIN turn_end_check_attempts a ON a.id = j.turn_end_check_attempt_id
              WHERE j.id = ?1 AND a.state = 'conflicts_with_base'",
            (job_id.to_string(),),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((attempt_id, Some(json))) = row else {
        return Ok(None);
    };
    serde_json::from_str(&json)
        .map(|conflict| Some((attempt_id, conflict)))
        .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn record_branch_advance(
    db: &LocalDb,
    job_id: &str,
    attempt_id: &str,
    advance: &crate::execution::checks::BranchAdvance,
) -> Result<(), String> {
    let disposition = if advance.supersedes_review() {
        "superseded; cancellation requested"
    } else {
        BRANCH_ADVANCE_KEPT
    };
    let evidence = format!(
        "\n{BRANCH_ADVANCE_PREFIX}{}{BRANCH_ADVANCE_SEPARATOR}{disposition}",
        advance.describe()
    );
    #[cfg(any(test, feature = "test-utils"))]
    branch_advance_pause::wait(attempt_id).await;
    let changed = db
        .execute(
            "UPDATE turn_end_check_attempts
            SET branch_advance_reason = branch_advance_reason || ?1,
                reason = COALESCE(reason,'') || ?1
          WHERE id = ?2 AND job_id = ?3",
            (evidence.as_str(), attempt_id, job_id),
        )
        .await
        .map_err(|error| error.to_string())?;
    if changed != 1 {
        return Err(format!(
            "turn-end attempt {attempt_id} for job {job_id} was not found"
        ));
    }
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod branch_advance_pause {
    use std::sync::{Arc, Mutex};
    use tokio::sync::Notify;

    struct Pause {
        entered: Notify,
        resume: Notify,
    }

    static PAUSES: Mutex<Vec<(String, Arc<Pause>)>> = Mutex::new(Vec::new());

    #[doc(hidden)]
    pub struct Guard {
        attempt: String,
        pause: Arc<Pause>,
    }

    #[doc(hidden)]
    pub fn hold(attempt: &str) -> Guard {
        let pause = Arc::new(Pause {
            entered: Notify::new(),
            resume: Notify::new(),
        });
        let mut pauses = PAUSES.lock().unwrap();
        assert!(!pauses.iter().any(|(id, _)| id == attempt));
        pauses.push((attempt.to_string(), pause.clone()));
        Guard {
            attempt: attempt.to_string(),
            pause,
        }
    }

    impl Guard {
        #[doc(hidden)]
        pub async fn entered(&self) {
            self.pause.entered.notified().await;
        }
    }

    impl Drop for Guard {
        fn drop(&mut self) {
            PAUSES.lock().unwrap().retain(|(id, _)| id != &self.attempt);
            self.pause.resume.notify_one();
        }
    }

    pub(super) async fn wait(attempt: &str) {
        let pause = {
            let mut pauses = PAUSES.lock().unwrap();
            pauses
                .iter()
                .position(|(id, _)| id == attempt)
                .map(|index| pauses.remove(index).1)
        };
        if let Some(pause) = pause {
            pause.entered.notify_one();
            pause.resume.notified().await;
        }
    }
}

pub fn transition_turn_end_attempt(
    orch: &Orchestrator,
    job_id: &str,
    attempt_id: &str,
    state: &str,
    reason: Option<&str>,
) -> Result<(), String> {
    let dbs = orch.db.clone();
    let job = job_id.to_string();
    let id = attempt_id.to_string();
    let state = state.to_string();
    let reason = reason.map(str::to_string);
    #[cfg(any(test, feature = "test-utils"))]
    if transition_faults::take(&job, &state) {
        return Err(format!("injected {state} write failure for attempt {id}"));
    }
    cairn_core_base::storage::run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job)
            .await
            .map_err(|e| e.to_string())?;
        db.write(move |conn| { let job=job.clone(); let id=id.clone(); let state=state.clone(); let reason=reason.clone(); Box::pin(async move {
            if matches!(state.as_str(), "claimed" | "superseded") {
                let mut claimed = conn.query(
                    "SELECT 1 FROM check_compile_holds
                     WHERE job_id=?1 AND successor_attempt_id=?2 AND state='rearmed' LIMIT 1",
                    (job.as_str(), id.as_str()),
                ).await?;
                if claimed.next().await?.is_some() {
                    return if state == "claimed" {
                        Err(cairn_core_base::storage::DbError::Row(format!(
                            "compile recovery attempt {id} for job {job} was already claimed"
                        )))
                    } else {
                        Ok(())
                    };
                }
            }
            let mut changed=conn.execute("UPDATE turn_end_check_attempts SET state=?1,reason=NULLIF(COALESCE(?2,'') || branch_advance_reason,''),updated_at=unixepoch()*1000 WHERE id=?3 AND job_id=?4",(state.as_str(),reason.as_deref(),id.as_str(),job.as_str())).await?;
            if changed == 0 {
                use crate::execution::checks_base_compile::store;
                if state == "claimed" {
                    if matches!(store::claim_rearm_conn(conn, &job, &id, chrono::Utc::now().timestamp_millis()).await?, store::ClaimOutcome::Claimed(_)) {
                        changed = conn.execute(
                            "INSERT INTO turn_end_check_attempts(id,job_id,state,reason,created_at,updated_at)
                             VALUES (?1,?2,'claimed',?3,unixepoch()*1000,unixepoch()*1000)",
                            (id.as_str(), job.as_str(), reason.as_deref()),
                        ).await?;
                    }
                } else if matches!(state.as_str(), "superseded" | "withdrawn" | "skipped") {
                    let mut pending = conn.query(
                        "SELECT 1 FROM check_compile_holds
                         WHERE job_id=?1 AND successor_attempt_id=?2 AND state='rearm_pending' LIMIT 1",
                        (job.as_str(), id.as_str()),
                    ).await?;
                    if pending.next().await?.is_some() {
                        return Ok(());
                    }
                }
            }
            if changed != 1 { return Err(cairn_core_base::storage::DbError::Row(format!("turn-end attempt {id} for job {job} was not found"))); }
            if matches!(state.as_str(), "completed" | "cache_covered") {
                crate::execution::checks_base_compile::store::retire_superseded_conn(conn, &job, &id).await?;
            }
            if state == "claimed" {
                conn.execute(
                    "UPDATE jobs SET turn_end_check_attempt_id=?1 WHERE id=?2",
                    (id.as_str(), job.as_str()),
                ).await?;
                let _ = cairn_db::stored_status::jobs::set_turn_end_attempt_state(conn, &job, Some(&state)).await?;
            } else {
                let _ = cairn_db::stored_status::jobs::set_turn_end_attempt_state_if_pointed(conn, &job, &id, &state).await?;
                if !matches!(state.as_str(), "requested" | "runtime_started" | "deferred" | "submitted") {
                    promote_prepared_turn_end_attempt(conn, &job).await?;
                }
            }
            Ok::<_,cairn_core_base::storage::DbError>(())
        })}).await.map_err(|e|e.to_string())
    })
}

pub fn abandon_turn_end_attempt(
    orch: &Orchestrator,
    job_id: &str,
    attempt_id: &str,
    reason: &str,
) -> Result<(), String> {
    #[cfg(test)]
    if transition_faults::take(job_id, "abandoned") {
        return Err(format!(
            "injected abandoned-attempt write failure for attempt {attempt_id}"
        ));
    }
    let dbs = orch.db.clone();
    let job = job_id.to_string();
    let id = attempt_id.to_string();
    let reason = reason.to_string();
    cairn_core_base::storage::run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job)
            .await
            .map_err(|e| e.to_string())?;
        db.write(move |conn| {
            let (job, id, reason) = (job.clone(), id.clone(), reason.clone());
            Box::pin(async move {
                let abandoned = conn
                    .execute(
                        "UPDATE turn_end_check_attempts SET state='failed',reason=?1 || branch_advance_reason,updated_at=unixepoch()*1000
                          WHERE id=?2 AND job_id=?3
                            AND state IN ('requested','claimed','runtime_started','deferred','submitted')",
                        (reason.as_str(), id.as_str(), job.as_str()),
                    )
                    .await?;
                if abandoned > 0 {
                    let _ = cairn_db::stored_status::jobs::set_turn_end_attempt_state_if_pointed(
                        conn, &job, &id, "failed",
                    )
                    .await?;
                    promote_prepared_turn_end_attempt(conn, &job).await?;
                }
                Ok(())
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod transition_faults {
    use std::sync::Mutex;

    static FAULTS: Mutex<Vec<(String, String, usize)>> = Mutex::new(Vec::new());

    #[doc(hidden)]
    pub fn fail(job_id: &str, state: &str, times: usize) {
        FAULTS
            .lock()
            .unwrap()
            .push((job_id.to_string(), state.to_string(), times));
    }

    pub(super) fn take(job_id: &str, state: &str) -> bool {
        let mut faults = FAULTS.lock().unwrap_or_else(|p| p.into_inner());
        let Some(fault) = faults
            .iter_mut()
            .find(|(job, s, left)| job == job_id && s == state && *left > 0)
        else {
            return false;
        };
        fault.2 -= 1;
        true
    }
}

pub async fn current_turn_end_attempt(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<TurnEndAttempt>, String> {
    db.read(|conn| { let job=job_id.to_string(); Box::pin(async move {
        let mut rows=conn.query("SELECT a.id,a.state,a.reason,a.created_at,a.updated_at FROM jobs j LEFT JOIN turn_end_check_attempts a ON a.id=j.turn_end_check_attempt_id WHERE j.id=?1",(job.as_str(),)).await?;
        let Some(row)=rows.next().await? else{return Ok(None)}; let (Some(id),Some(state))=(row.opt_text(0)?,row.opt_text(1)?) else{return Ok(None)};
        Ok(Some(TurnEndAttempt{id,state,reason:row.opt_text(2)?,created_at:row.opt_i64(3)?.unwrap_or_default(),updated_at:row.opt_i64(4)?.unwrap_or_default()}))
    })}).await.map_err(|e|e.to_string())
}

#[doc(hidden)]
pub const RESTART_INTERRUPTED_REASON: &str =
    "host restarted before the turn-end check attempt reached a durable terminal state";

#[doc(hidden)]
pub const RUNNER_STOP_CANCELLED_REASON: &str = "the runner stopped while the check wave ran";

#[doc(hidden)]
pub fn attempt_interrupted_by_restart(state: &str, reason: Option<&str>) -> bool {
    state == "failed"
        && reason.is_some_and(|reason| {
            reason.split(BRANCH_ADVANCE_SUFFIX).next() == Some(RESTART_INTERRUPTED_REASON)
                || reason.starts_with(RUNNER_STOP_CANCELLED_REASON)
        })
}

const BRANCH_ADVANCE_SUFFIX: &str = "\nBranch advance: ";

pub(crate) fn attempt_interrupted_by_restart_sql(alias: &str) -> String {
    let literal = |text: &str| text.replace('\'', "''").replace('\n', "' || char(10) || '");
    let prefix = |text: &str| {
        format!(
            "substr({alias}.reason, 1, {}) = '{}'",
            text.chars().count(),
            literal(text)
        )
    };
    format!(
        "({alias}.state = 'failed' AND ({alias}.reason = '{interrupted}' OR {advanced} OR {stopped}))",
        interrupted = literal(RESTART_INTERRUPTED_REASON),
        advanced = prefix(&format!(
            "{RESTART_INTERRUPTED_REASON}{BRANCH_ADVANCE_SUFFIX}"
        )),
        stopped = prefix(RUNNER_STOP_CANCELLED_REASON),
    )
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub struct CancelledLane {
    pub name: String,
    pub input_hash: String,
    pub cause: String,
}

#[doc(hidden)]
pub fn cancelled_lanes(
    plans: &[(CheckPlan, String)],
    outcomes: &[CheckOutcome],
    runner_stopping: bool,
) -> Vec<CancelledLane> {
    plans
        .iter()
        .zip(outcomes)
        .filter_map(|((_, input_hash), outcome)| {
            let cause = match outcome.failure_kind {
                Some(CheckFailureKind::BaseCompileHeld) => return None,
                Some(CheckFailureKind::Cancelled) => match &outcome.cancelled {
                    Some(cause) => cause.sentence(),
                    None => outcome
                        .not_recorded
                        .as_deref()
                        .and_then(|reason| reason.strip_prefix("cancelled: "))
                        .unwrap_or("cause not recorded")
                        .to_string(),
                },
                Some(_)
                    if super::checks::StopEnding::of(outcome).ended_by_stop(runner_stopping) =>
                {
                    cairn_fleet::execution_lifetime::CancelCause::RunnerStopping.sentence()
                }
                _ => return None,
            };
            Some(CancelledLane {
                name: outcome.name.clone(),
                input_hash: input_hash.clone(),
                cause,
            })
        })
        .collect()
}

#[doc(hidden)]
pub fn lanes_cancelled_reason(
    cancelled: &[CancelledLane],
    planned: usize,
    by_runner_stop: bool,
) -> String {
    let names = cancelled
        .iter()
        .map(|lane| lane.name.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let count = cancelled.len();
    if by_runner_stop {
        format!(
            "{RUNNER_STOP_CANCELLED_REASON}: {count} of {planned} lane(s) cancelled with no \
             verdict ({names}); the next boot re-runs this wave"
        )
    } else {
        let causes = cancelled
            .iter()
            .map(|lane| format!("{}: {}", lane.name, lane.cause))
            .collect::<Vec<_>>()
            .join("; ");
        format!(
            "check wave delivered with {count} of {planned} lane(s) cancelled before a verdict \
             ({causes}); they run again on the next wave for this tree"
        )
    }
}

async fn record_cancelled_lanes(
    db: &LocalDb,
    job_id: &str,
    attempt_id: &str,
    lanes: &[CancelledLane],
) -> Result<(), String> {
    let json = serde_json::to_string(lanes).map_err(|error| error.to_string())?;
    db.execute(
        "UPDATE turn_end_check_attempts SET cancelled_lanes_json = ?1
          WHERE id = ?2 AND job_id = ?3",
        (json.as_str(), attempt_id, job_id),
    )
    .await
    .map(|_| ())
    .map_err(|error| {
        format!(
            "could not record the wave's cancelled lanes ({error}); delivering nothing rather \
             than a notice that would read their earlier rows as this head's"
        )
    })
}

#[doc(hidden)]
pub async fn record_wave_submission(
    db: &LocalDb,
    job_id: &str,
    attempt_id: &str,
    settle_ms: u64,
    submitted_at_ms: u64,
    budget_ms: Option<u64>,
) {
    if let Err(error) = db
        .execute(
            "UPDATE turn_end_check_attempts
                SET settle_ms = ?1, lanes_submitted_at_ms = ?2, budget_ms = ?3
              WHERE id = ?4 AND job_id = ?5",
            (
                settle_ms as i64,
                submitted_at_ms as i64,
                budget_ms.map(|ms| ms as i64),
                attempt_id,
                job_id,
            ),
        )
        .await
    {
        log::warn!(
            "turn-end checks for job {}: could not record the wave's submission time: {error}",
            short_id(job_id)
        );
    }
}

#[doc(hidden)]
pub async fn record_wave_finish(
    db: &LocalDb,
    job_id: &str,
    attempt_id: &str,
    finished_at_ms: u64,
    observation_ids: &[String],
) {
    let ids = serde_json::to_string(observation_ids).unwrap_or_else(|_| "[]".to_string());
    if let Err(error) = db
        .execute(
            "UPDATE turn_end_check_attempts
                SET lanes_finished_at_ms = ?1, lane_observations_json = ?2
              WHERE id = ?3 AND job_id = ?4",
            (finished_at_ms as i64, ids.as_str(), attempt_id, job_id),
        )
        .await
    {
        log::warn!(
            "turn-end checks for job {}: could not record the wave's finish time: {error}",
            short_id(job_id)
        );
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct WaveTiming {
    #[doc(hidden)]
    pub settle_ms: Option<u64>,
    #[doc(hidden)]
    pub submitted_at_ms: u64,
    #[doc(hidden)]
    pub finished_at_ms: u64,
    #[doc(hidden)]
    pub budget_ms: Option<u64>,
    #[doc(hidden)]
    pub lanes: Vec<WaveLaneTiming>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct WaveLaneTiming {
    pub(crate) name: String,
    pub(crate) slot: Option<String>,
    pub(crate) warmth: Option<String>,
    pub(crate) dependency_units: Option<u64>,
    pub(crate) started_at_ms: Option<u64>,
    pub(crate) finished_at_ms: Option<u64>,
    pub(crate) compile_ms: Option<u64>,
    pub(crate) test_ms: Option<u64>,
}

#[doc(hidden)]
pub async fn recorded_wave_timing(db: &LocalDb, job_id: &str) -> Option<WaveTiming> {
    let job = job_id.to_string();
    db.read(|conn| {
        Box::pin(async move {
            let unsigned = |value: Option<i64>| value.map(|value| value.max(0) as u64);
            let (mut timing, ids) = {
                let mut rows = conn
                    .query(
                        "SELECT a.settle_ms, a.lanes_submitted_at_ms, a.lanes_finished_at_ms,
                                a.budget_ms, a.lane_observations_json
                           FROM jobs j JOIN turn_end_check_attempts a
                             ON a.id = j.turn_end_check_attempt_id
                          WHERE j.id = ?1",
                        (job.as_str(),),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let (Some(submitted), Some(finished)) = (row.opt_i64(1)?, row.opt_i64(2)?) else {
                    return Ok(None);
                };
                (
                    WaveTiming {
                        settle_ms: unsigned(row.opt_i64(0)?),
                        submitted_at_ms: submitted.max(0) as u64,
                        finished_at_ms: finished.max(0) as u64,
                        budget_ms: unsigned(row.opt_i64(3)?),
                        lanes: Vec::new(),
                    },
                    row.opt_text(4)?.unwrap_or_else(|| "[]".to_string()),
                )
            };
            let mut lanes = conn
                .query(
                    "SELECT o.executor_slot_id, o.executor_started_at_unix_ms,
                            o.executor_finished_at_unix_ms, o.phase_compile_ms, o.phase_test_ms,
                            o.check_name, o.execution_warmth, o.phase_passes_json
                       FROM check_result_observations o
                      WHERE o.id IN (SELECT value FROM json_each(?1))
                      ORDER BY o.executor_started_at_unix_ms",
                    (ids.as_str(),),
                )
                .await?;
            while let Some(lane) = lanes.next().await? {
                timing.lanes.push(WaveLaneTiming {
                    name: lane.opt_text(5)?.unwrap_or_default(),
                    slot: lane.opt_text(0)?,
                    warmth: lane.opt_text(6)?,
                    dependency_units: lane
                        .opt_text(7)?
                        .as_deref()
                        .and_then(dependency_units_compiled),
                    started_at_ms: unsigned(lane.opt_i64(1)?),
                    finished_at_ms: unsigned(lane.opt_i64(2)?),
                    compile_ms: unsigned(lane.opt_i64(3)?),
                    test_ms: unsigned(lane.opt_i64(4)?),
                });
            }
            Ok::<_, cairn_core_base::storage::DbError>(Some(timing))
        })
    })
    .await
    .ok()
    .flatten()
}

#[doc(hidden)]
pub fn dependency_units_compiled(passes_json: &str) -> Option<u64> {
    let passes: Vec<crate::execution::check_parsers::CheckPhasePass> =
        serde_json::from_str(passes_json).ok()?;
    if passes.is_empty() {
        return None;
    }
    passes
        .iter()
        .map(|pass| {
            pass.local_units
                .map(|local| pass.compiled_units.saturating_sub(local))
        })
        .sum()
}

fn placement_miss(lane: &WaveLaneTiming) -> Option<String> {
    let name = if lane.name.is_empty() {
        "a lane"
    } else {
        lane.name.as_str()
    };
    if lane.warmth.as_deref() == Some("cold") {
        return Some(format!("placement miss: {name} ran in a cold cell"));
    }
    match lane.dependency_units {
        Some(units) if units > 0 => Some(format!(
            "placement miss: {name} compiled {units} dependency unit(s) (a warm cell compiles none unless Cargo.lock moved)"
        )),
        _ => None,
    }
}

fn seconds(ms: u64) -> String {
    format!("{} s", (ms + 500) / 1_000)
}

pub(crate) fn wave_budget_line(timing: &WaveTiming) -> Option<String> {
    let budget = timing.budget_ms?;
    let wall = timing.finished_at_ms.saturating_sub(timing.submitted_at_ms);
    let standing = if wall > budget {
        format!("+{} over", seconds(wall - budget))
    } else {
        "within budget".to_string()
    };
    let mut parts = vec![format!(
        "Wave wall {} of {} budget ({standing})",
        seconds(wall),
        seconds(budget)
    )];
    let mut cells: std::collections::BTreeMap<String, Vec<&WaveLaneTiming>> =
        std::collections::BTreeMap::new();
    for (index, lane) in timing.lanes.iter().enumerate() {
        let key = lane.slot.clone().unwrap_or_else(|| format!("\u{0}{index}"));
        cells.entry(key).or_default().push(lane);
    }
    let critical = cells
        .values()
        .filter(|lanes| lanes.iter().any(|lane| lane.finished_at_ms.is_some()))
        .max_by_key(|lanes| lanes.iter().filter_map(|lane| lane.finished_at_ms).max());
    if let Some(lanes) = critical {
        let mut split = Vec::new();
        if let Some(started) = lanes.iter().filter_map(|lane| lane.started_at_ms).min() {
            split.push(format!(
                "queue {}",
                seconds(started.saturating_sub(timing.submitted_at_ms))
            ));
        }
        let sum = |pick: fn(&WaveLaneTiming) -> Option<u64>| -> Option<u64> {
            lanes
                .iter()
                .filter_map(|lane| pick(lane))
                .reduce(|a, b| a + b)
        };
        if let Some(compile) = sum(|lane| lane.compile_ms) {
            split.push(format!("compile {}", seconds(compile)));
        }
        if let Some(test) = sum(|lane| lane.test_ms) {
            split.push(format!("test {}", seconds(test)));
        }
        if !split.is_empty() {
            parts.push(format!("critical cell: {}", split.join(" · ")));
        }
    }
    if let Some(settle) = timing.settle_ms {
        parts.push(format!("settle {}, not charged", seconds(settle)));
    }
    parts.extend(timing.lanes.iter().filter_map(placement_miss));
    Some(parts.join(" · "))
}

#[doc(hidden)]
pub async fn reconcile_turn_end_attempts_on_startup(orch: &Orchestrator) {
    const REASON: &str = RESTART_INTERRUPTED_REASON;
    for db in orch.db.all_dbs().await {
        if let Err(error)=db.write(|conn| Box::pin(async move {
            let mut rows = conn.query("UPDATE turn_end_check_attempts SET state='failed',reason=?1 || branch_advance_reason,updated_at=unixepoch()*1000 WHERE state IN ('requested','claimed','runtime_started','deferred','submitted') RETURNING id, job_id",(REASON,)).await?;
            let mut failed = Vec::new();
            while let Some(row) = rows.next().await? { failed.push((row.text(0)?, row.text(1)?)); }
            drop(rows);
            for (id, job) in &failed {
                conn.execute(
                    "UPDATE jobs SET turn_end_check_attempt_id=?2
                       WHERE id=?1 AND current_turn_id=?2",
                    (job.as_str(), id.as_str()),
                ).await?;
                let _ = cairn_db::stored_status::jobs::set_turn_end_attempt_state_if_pointed(conn, job, id, "failed").await?;
            }
            Ok::<_,cairn_core_base::storage::DbError>(())
        })).await { log::warn!("startup turn-end attempt reconciliation failed: {error}"); }
    }
}

#[doc(hidden)]
pub async fn run_turn_end_checks(orch: Orchestrator, job_id: String, slot: TurnEndSlot) {
    let attempt_id = slot.attempt_id().to_string();
    let mut pin_bump_head = None;
    let result =
        match transition_turn_end_attempt(&orch, &job_id, &attempt_id, "runtime_started", None) {
            Ok(()) => {
                run_turn_end_checks_inner(
                    &orch,
                    &job_id,
                    &attempt_id,
                    slot.cancel(),
                    &mut pin_bump_head,
                )
                .await
            }
            Err(error) => Err(error),
        };
    if matches!(
        result,
        Ok(TurnEndDisposition::Skipped(_)
            | TurnEndDisposition::CacheCovered(_)
            | TurnEndDisposition::Withdrawn(_))
    ) {
        orch.review_deferrals.close(&job_id);
    }
    let (state, reason) = match result {
        Ok(disposition) => disposition.terminal(),
        Err(error) => {
            log::warn!("turn-end checks for job {}: {}", short_id(&job_id), error);
            ("failed", error)
        }
    };
    if matches!(state, "withdrawn" | "cancelled") {
        if let Some(head) = pin_bump_head {
            match cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id).await {
                Ok(db) => {
                    crate::execution::checks::requests::cancel_pin_bump_requests(
                        &orch, &db, &job_id, &head, false, &reason,
                    )
                    .await
                }
                Err(error) => log::warn!("could not cancel pinBump requests of {job_id}: {error}"),
            }
        }
    }
    slot.finish(state, &reason).await;
}

#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct GateLanes(std::collections::BTreeSet<usize>);

impl GateLanes {
    #[doc(hidden)]
    pub fn of(
        plans: &[(CheckPlan, String)],
        checks: &std::collections::HashMap<String, crate::config::project_settings::CheckCommand>,
    ) -> Self {
        Self(
            plans
                .iter()
                .enumerate()
                .filter(|(_, (plan, _))| {
                    checks.get(&plan.name).is_none_or(|check| {
                        crate::execution::checks_status::is_gate_policy(check.policy.as_str())
                    })
                })
                .map(|(index, _)| index)
                .collect(),
        )
    }

    #[doc(hidden)]
    pub fn any_of(&self, indices: &[usize]) -> bool {
        indices.iter().any(|index| self.0.contains(index))
    }
}

#[doc(hidden)]
pub fn review_wave_board(
    orch: &Orchestrator,
    job_id: &str,
    plans: &[(CheckPlan, String)],
    gates: &GateLanes,
) -> CheckStatusBoard {
    let orch = orch.clone();
    let job_id = job_id.to_string();
    let gates = gates.clone();
    let announced = std::sync::Mutex::new(None);
    CheckStatusBoard::for_review_wave(
        plans.iter().map(|(plan, _)| plan.name.clone()),
        move |entries| {
            orch.invalidate_node_check_status(&job_id, "turn-end-wave-progress");
            let standing: Vec<_> = entries
                .iter()
                .filter(|entry| gates.0.contains(&entry.index))
                .map(|entry| (entry.index, entry.state.clone(), entry.annotation.clone()))
                .collect();
            let gates_moved = {
                let mut announced = announced
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let moved = announced.as_ref() != Some(&standing);
                *announced = Some(standing);
                moved
            };
            let _ = orch.services.emitter.emit(
                "db-change",
                crate::notify::check_result_cache_db_change(
                    "update",
                    Some(&job_id),
                    None,
                    gates_moved,
                ),
            );
        },
    )
}

pub(crate) async fn settle_released_turn_end_slot(
    orch: &Orchestrator,
    job_id: &str,
    successor: TurnEndSuccessor,
) {
    crate::orchestrator::lifecycle::arm_turn_end_successor(orch, job_id, successor).await;
    let _ = crate::execution::checks_base_compile::recheck_compile_holds(orch, None, Some(job_id))
        .await;
    if let Some(issue_id) = issue_id_for_job(&orch.db.local, job_id).await {
        crate::orchestrator::lifecycle::evaluate_review_readiness(orch, &issue_id).await;
    }
    orch.pr().merge_inputs_changed(orch, job_id);
    let _ = crate::orchestrator::wakes::route_checks_settled_edge(orch, job_id).await;
}

#[derive(Debug)]
#[doc(hidden)]
pub struct TurnCheckOutcomeDelivery {
    fingerprint: Option<String>,
    #[doc(hidden)]
    pub any_genuine_failed: bool,
    #[doc(hidden)]
    pub delivery: TurnCheckDelivery,
    #[doc(hidden)]
    pub wake: Option<attention_push::Wake>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct TurnCheckNotice {
    #[doc(hidden)]
    pub state: Option<String>,
    #[doc(hidden)]
    pub news: Option<String>,
    #[doc(hidden)]
    pub red: bool,
}

impl TurnCheckNotice {
    #[doc(hidden)]
    pub fn of(tree_hash: &str, outcomes: &[CheckOutcome]) -> Self {
        Self {
            state: turn_check_fingerprint(tree_hash, outcomes),
            news: turn_check_news(outcomes),
            red: outcomes.iter().any(CheckOutcome::is_genuine_failure),
        }
    }

    #[doc(hidden)]
    pub fn stored(&self) -> String {
        format!(
            "{} news={} red={}",
            self.state.as_deref().unwrap_or("-"),
            self.news.as_deref().unwrap_or("-"),
            u8::from(self.red)
        )
    }

    #[doc(hidden)]
    pub fn parse(stored: Option<&str>) -> Self {
        let mut notice = Self::default();
        let Some(stored) = stored else {
            return notice;
        };
        let known = |value: &str| (value != "-" && !value.is_empty()).then(|| value.to_string());
        for (index, token) in stored.split_whitespace().enumerate() {
            if let Some(news) = token.strip_prefix("news=") {
                notice.news = known(news);
            } else if let Some(red) = token.strip_prefix("red=") {
                notice.red = red == "1";
            } else if index == 0 {
                notice.state = known(token);
            }
        }
        notice
    }
}

#[doc(hidden)]
pub async fn deliver_turn_check_outcomes(
    db: &LocalDb,
    recipient: &str,
    checks_uri: &str,
    tree_hash: &str,
    sealed_commit: &str,
    outcomes: &[CheckOutcome],
) -> Result<TurnCheckOutcomeDelivery, String> {
    let notice = TurnCheckNotice::of(tree_hash, outcomes);
    let warning_delivery = if let Some(warning) = configuration_warning_notice(outcomes) {
        let key = format!("turn-checks-configuration:{checks_uri}");
        Some(persist_check_delivery_under(db, recipient, checks_uri, &key, &warning, true).await?)
    } else {
        None
    };
    if !notice.red
        && outcomes
            .iter()
            .any(|outcome| outcome.failure_kind == Some(CheckFailureKind::BaseCompileHeld))
    {
        let held = held_notice(db, recipient, sealed_commit, outcomes).await;
        let key = format!("turn-checks-held:{checks_uri}");
        let (delivery, wake) =
            persist_check_delivery_under(db, recipient, checks_uri, &key, &held, true).await?;
        return Ok(TurnCheckOutcomeDelivery {
            fingerprint: notice.state,
            any_genuine_failed: false,
            delivery: match delivery {
                TurnCheckDelivery::Deliver(_) => TurnCheckDelivery::Deliver("held"),
                suppressed => suppressed,
            },
            wake,
        });
    }
    let has_verdict = notice.red || outcomes.iter().any(|outcome| outcome.passed);
    let (delivery, wake) = if !has_verdict && warning_delivery.is_some() {
        (TurnCheckDelivery::Suppress, None)
    } else {
        persist_turn_check_delivery(db, recipient, checks_uri, &notice).await?
    };
    let (delivery, wake) = match (delivery, warning_delivery) {
        (TurnCheckDelivery::Suppress, Some((TurnCheckDelivery::Deliver(_), warning_wake))) => (
            TurnCheckDelivery::Deliver("configuration warning"),
            warning_wake,
        ),
        (delivery, _) => (delivery, wake),
    };
    Ok(TurnCheckOutcomeDelivery {
        any_genuine_failed: notice.red,
        fingerprint: notice.state,
        delivery,
        wake,
    })
}

pub(crate) async fn deliver_handoff_outcome(
    db: &LocalDb,
    recipient: &str,
    checks_uri: &str,
    suite: &str,
    tree_hash: &str,
    outcome: CheckOutcome,
) -> Result<Option<attention_push::Wake>, String> {
    let notice = TurnCheckNotice::of(tree_hash, std::slice::from_ref(&outcome));
    let key = format!("handoff-checks:{checks_uri}#{suite}");
    let (_, wake) =
        persist_check_delivery_under(db, recipient, checks_uri, &key, &notice, false).await?;
    Ok(wake)
}

async fn held_notice(
    db: &LocalDb,
    recipient: &str,
    sealed_commit: &str,
    outcomes: &[CheckOutcome],
) -> TurnCheckNotice {
    let records =
        crate::execution::checks_base_compile::store::held_for_head(db, recipient, sealed_commit)
            .await
            .unwrap_or_else(|error| {
                log::warn!(
            "turn-end checks for job {}: hold records unreadable, identifying held lanes by \
             their lines: {error}",
            short_id(recipient)
        );
                Vec::new()
            });
    let mut lanes: Vec<(&str, Vec<String>)> = outcomes
        .iter()
        .filter(|outcome| outcome.failure_kind == Some(CheckFailureKind::BaseCompileHeld))
        .map(|outcome| {
            let mut cited: Vec<String> = records
                .iter()
                .filter(|record| record.key.check_name == outcome.name)
                .map(|record| record.evidence.observation_id.clone())
                .collect();
            if cited.is_empty() {
                cited.push(format!(
                    "line:{:x}",
                    Sha256::digest(outcome.output_tail.as_bytes())
                ));
            }
            cited.sort();
            cited.dedup();
            (outcome.name.as_str(), cited)
        })
        .collect();
    lanes.sort();
    let identity = serde_json::to_vec(&("held-v1", &lanes))
        .ok()
        .map(|payload| format!("sha256:{:x}", Sha256::digest(payload)));
    TurnCheckNotice {
        state: identity.clone(),
        news: identity,
        red: false,
    }
}

#[doc(hidden)]
pub fn configuration_warning_notice(outcomes: &[CheckOutcome]) -> Option<TurnCheckNotice> {
    let mut warnings: Vec<_> = outcomes
        .iter()
        .filter(|outcome| outcome.failure_kind == Some(CheckFailureKind::UnknownExecutorName))
        .map(|outcome| (outcome.name.as_str(), outcome.output_tail.as_str()))
        .collect();
    if warnings.is_empty() {
        return None;
    }
    warnings.sort_unstable();
    let payload = serde_json::to_vec(&warnings).ok()?;
    let identity = format!("sha256:{:x}", Sha256::digest(payload));
    Some(TurnCheckNotice {
        state: Some(identity.clone()),
        news: Some(identity),
        red: false,
    })
}

#[doc(hidden)]
pub async fn persist_turn_check_delivery(
    db: &LocalDb,
    recipient: &str,
    checks_uri: &str,
    notice: &TurnCheckNotice,
) -> Result<(TurnCheckDelivery, Option<attention_push::Wake>), String> {
    let key = format!("turn-checks:{checks_uri}");
    persist_check_delivery_under(db, recipient, checks_uri, &key, notice, false).await
}

async fn persist_check_delivery_under(
    db: &LocalDb,
    recipient: &str,
    checks_uri: &str,
    key: &str,
    notice: &TurnCheckNotice,
    passive_only: bool,
) -> Result<(TurnCheckDelivery, Option<attention_push::Wake>), String> {
    let key = key.to_string();
    let latest = attention_push::latest_push_fingerprint(db, recipient, &key)
        .await
        .map_err(|error| format!("failed to read turn-check fingerprint: {error}"))?
        .map(|stored| TurnCheckNotice::parse(stored.as_deref()));
    let delivery = turn_check_delivery(
        latest.as_ref().map(|previous| previous.state.as_deref()),
        notice.state.as_deref(),
        notice.red,
    );
    if delivery == TurnCheckDelivery::Suppress {
        return Ok((delivery, None));
    }
    let mut wake = if passive_only {
        attention_push::Wake::Passive
    } else {
        notice_wake(latest.as_ref(), notice)
    };
    if wake == attention_push::Wake::Passive && !passive_only {
        let canonical_key = cairn_uri::canonicalize_uri_identity(&key);
        let pending_wake = attention_push::list_pending(db, recipient)
            .await
            .map_err(|error| format!("failed to read pending turn-check push: {error}"))?
            .into_iter()
            .any(|push| push.key == canonical_key && push.wake != attention_push::Wake::Passive);
        if pending_wake {
            wake = attention_push::Wake::Wake;
        }
    }
    let wake = match crate::execution::canonical::fence_for_job(db, recipient).await {
        Ok(fence) if fence.is_superseded() => {
            log::info!(
                "canonical_fence: turn-check verdict for superseded job {} recorded passively \
                 rather than waking it",
                short_id(recipient)
            );
            attention_push::Wake::Passive
        }
        Ok(_) => wake,
        Err(error) => {
            log::warn!(
                "canonical_fence: could not read lineage for {}; recording the turn-check verdict \
                 passively rather than risking a resurrection: {error}",
                short_id(recipient)
            );
            attention_push::Wake::Passive
        }
    };
    let stored = notice.stored();
    let (_, effective_wake) = attention_push::push_with_fingerprint(
        db,
        recipient,
        checks_uri,
        wake,
        attention_push::Boundary::Event,
        &key,
        Some(&stored),
    )
    .await
    .map_err(|error| format!("failed to queue turn-check results push: {error}"))?;
    Ok((delivery, Some(effective_wake)))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[doc(hidden)]
pub enum TurnCheckDelivery {
    Suppress,
    Deliver(&'static str),
}

#[doc(hidden)]
pub fn turn_check_delivery(
    latest: Option<Option<&str>>,
    fingerprint: Option<&str>,
    any_genuine_failed: bool,
) -> TurnCheckDelivery {
    let Some(fingerprint) = fingerprint else {
        return TurnCheckDelivery::Deliver("ambiguous/fail-open");
    };
    if latest.flatten() == Some(fingerprint) {
        return TurnCheckDelivery::Suppress;
    }
    if !any_genuine_failed {
        TurnCheckDelivery::Deliver("green")
    } else if latest.is_none() {
        TurnCheckDelivery::Deliver("new")
    } else {
        TurnCheckDelivery::Deliver("changed")
    }
}

#[doc(hidden)]
pub async fn cancel_turn_end_checks_for_issue(
    orch: &Orchestrator,
    db: &LocalDb,
    issue_id: &str,
) -> Result<(), String> {
    let issue_id_owned = issue_id.to_string();
    let job_ids = db
        .read(|conn| {
            let issue_id = issue_id_owned.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id FROM jobs WHERE issue_id = ?1",
                        (issue_id.as_str(),),
                    )
                    .await?;
                let mut ids = Vec::new();
                while let Some(row) = rows.next().await? {
                    ids.push(row.text(0)?);
                }
                Ok(ids)
            })
        })
        .await;
    let signalled = match job_ids {
        Ok(ids) => {
            for job_id in &ids {
                orch.cancel_turn_end_checks(job_id, TurnEndCancelReason::IssueResolved);
            }
            log::debug!(
                "cancel_turn_end_checks_for_issue({}): signalled {} job(s)",
                short_id(issue_id),
                ids.len()
            );
            Ok(())
        }
        Err(e) => {
            log::warn!(
                "cancel_turn_end_checks_for_issue({}): failed to enumerate jobs: {}",
                short_id(issue_id),
                e
            );
            Err(format!("turn-end checks were not signalled: {e}"))
        }
    };
    let retired = crate::execution::checks_base_compile::store::retire_issue(
        db,
        issue_id,
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map(|_| ())
    .map_err(|error| {
        log::warn!("could not retire compile holds for issue {issue_id}: {error}");
        format!("compile holds were not retired: {error}")
    });
    signalled.and(retired)
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum WaveLaunchability {
    Ready,
    Withdrawn(WaveWithdrawal),
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum WaveWithdrawal {
    IssueResolved(String),
    JobCancelled,
    JobUnknown,
}

impl WaveWithdrawal {
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::IssueResolved(status) => format!("its issue is already {status}"),
            Self::JobCancelled => "the job was cancelled".to_string(),
            Self::JobUnknown => "the job no longer resolves".to_string(),
        }
    }
}

#[doc(hidden)]
pub async fn turn_end_launchability(orch: &Orchestrator, job_id: &str) -> WaveLaunchability {
    let db = match cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await {
        Ok(db) => db,
        Err(error) => {
            log::warn!(
                "turn-end launchability for job {}: owning database unresolved ({error}); \
                 treating the wave as launchable",
                short_id(job_id)
            );
            return WaveLaunchability::Ready;
        }
    };
    let owned_job_id = job_id.to_string();
    let statuses = db
        .read(|conn| {
            let job_id = owned_job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT i.status, j.status
                         FROM jobs j JOIN issues i ON i.id = j.issue_id
                         WHERE j.id = ?1 LIMIT 1",
                        (job_id.as_str(),),
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some((row.text(0)?, row.text(1)?))),
                    None => Ok(None),
                }
            })
        })
        .await;
    match statuses {
        Ok(Some((issue_status, job_status))) => {
            if matches!(issue_status.as_str(), "merged" | "closed" | "done") {
                return WaveLaunchability::Withdrawn(WaveWithdrawal::IssueResolved(issue_status));
            }
            if job_status == "cancelled" {
                return WaveLaunchability::Withdrawn(WaveWithdrawal::JobCancelled);
            }
        }
        Ok(None) => return WaveLaunchability::Withdrawn(WaveWithdrawal::JobUnknown),
        Err(error) => {
            log::warn!(
                "turn-end launchability for job {}: status read failed ({error}); \
                 treating the wave as launchable",
                short_id(job_id)
            );
            return WaveLaunchability::Ready;
        }
    }
    WaveLaunchability::Ready
}

async fn issue_id_for_job(db: &LocalDb, job_id: &str) -> Option<String> {
    db.read(|conn| {
        let job_id = job_id.to_string();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT issue_id FROM jobs WHERE id = ?1",
                    (job_id.as_str(),),
                )
                .await?;
            cairn_core_base::storage::next_opt_text(&mut rows, 0).await
        })
    })
    .await
    .ok()
    .flatten()
}

#[doc(hidden)]
pub const WAVE_SETTLE_POLL_MS: u64 = 3_000;

#[doc(hidden)]
pub const WAVE_SETTLE_CEILING_MS: u64 = 10 * 60 * 1_000;

#[derive(Default)]
#[doc(hidden)]
pub struct ReviewDeferrals {
    since: std::sync::Mutex<std::collections::HashMap<String, tokio::time::Instant>>,
}

impl ReviewDeferrals {
    #[doc(hidden)]
    pub fn open(&self, job_id: &str) -> std::time::Duration {
        let mut since = self
            .since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        since
            .entry(job_id.to_string())
            .or_insert_with(tokio::time::Instant::now)
            .elapsed()
    }

    pub(crate) fn close(&self, job_id: &str) {
        self.since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(job_id);
    }

    #[doc(hidden)]
    pub fn unreviewed_for(&self, job_id: &str) -> Option<std::time::Duration> {
        self.since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(job_id)
            .map(tokio::time::Instant::elapsed)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct NodeWorkInFlight {
    #[doc(hidden)]
    pub requests: usize,
    #[doc(hidden)]
    pub command: String,
}

impl NodeWorkInFlight {
    fn describe(&self) -> String {
        match self.requests {
            0 => self.command.clone(),
            1 => format!("its own `{}`", self.command),
            n => format!("{n} commands of its own, including `{}`", self.command),
        }
    }
}

#[doc(hidden)]
pub fn node_work_in_flight(
    snapshot: &cairn_common::executor_protocol::FleetSnapshot,
    jobs: &BTreeSet<String>,
) -> Option<NodeWorkInFlight> {
    if jobs.is_empty() {
        return None;
    }
    let owned = |requesting: Option<&str>,
                 owner: Option<&cairn_common::executor_protocol::CellOwnerRef>| {
        requesting.is_some_and(|job| jobs.contains(job))
            || owner
                .and_then(|owner| owner.job_id.as_deref())
                .is_some_and(|job| jobs.contains(job))
    };
    let running = snapshot
        .cells
        .iter()
        .filter_map(|cell| cell.occupancy.command.as_ref())
        .filter(|active| owned(active.requesting_job_id.as_deref(), active.owner.as_ref()))
        .map(|active| active.command.as_str());
    let queued = snapshot
        .queued_requests
        .iter()
        .filter(|queued| owned(queued.requesting_job_id.as_deref(), queued.owner.as_ref()))
        .map(|queued| queued.command.as_str());
    let mut commands: Vec<&str> = running.chain(queued).collect();
    if commands.is_empty() {
        return None;
    }
    commands.sort_unstable();
    Some(NodeWorkInFlight {
        requests: commands.len(),
        command: summarize_command(commands[0]),
    })
}

fn summarize_command(command: &str) -> String {
    const MAX: usize = 60;
    let first = command
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap_or(command)
        .trim();
    match first.char_indices().nth(MAX) {
        Some((cut, _)) => format!("{}\u{2026}", &first[..cut]),
        None => first.to_string(),
    }
}

#[doc(hidden)]
pub const TURN_END_EFFECTIVE_ENV: &[(String, String)] = &[];

#[doc(hidden)]
pub fn turn_end_input_hashes(
    checks: &std::collections::HashMap<String, crate::config::project_settings::CheckCommand>,
    plans: &[CheckPlan],
    inputs: &ResolvedInputs,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    basis: crate::execution::checks::ChangeBasis<'_>,
) -> std::collections::HashMap<String, String> {
    let mut executed = std::borrow::Cow::Borrowed(checks);
    for plan in plans {
        let check = &checks[&plan.name];
        let command = crate::execution::selection::related_check_command(check, Some(plan));
        if command != check.command {
            executed
                .to_mut()
                .get_mut(&plan.name)
                .expect("configured check")
                .command = command.to_owned();
        }
    }
    check_input_hashes(&executed, inputs, entries, tree_hash, basis)
}

#[doc(hidden)]
pub fn lanes_to_submit(
    lanes: &[(CheckPlan, String)],
    covered: impl Fn(&CheckPlan, &str) -> bool,
) -> Vec<usize> {
    lanes
        .iter()
        .enumerate()
        .filter(|(_, (plan, input_hash))| !covered(plan, input_hash))
        .map(|(index, _)| index)
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SettleDecision {
    Proceed,
    Wait,
    ProceedUnsettled,
}

fn settle_decision(busy: bool, waited_ms: u64) -> SettleDecision {
    if !busy {
        return SettleDecision::Proceed;
    }
    if waited_ms >= WAVE_SETTLE_CEILING_MS {
        SettleDecision::ProceedUnsettled
    } else {
        SettleDecision::Wait
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum WaveSettle {
    Proceed,
    Cancelled {
        waited_ms: u64,
        reason: TurnEndCancelReason,
    },
}

#[doc(hidden)]
pub async fn defer_until_node_settles(
    orch: &Orchestrator,
    job_id: &str,
    attempt_id: &str,
    cancel: &TurnEndCancel,
) -> WaveSettle {
    settle_wave(
        &orch.review_deferrals,
        job_id,
        cancel,
        move || async move {
            let mut jobs: BTreeSet<String> =
                crate::execution::checks::jobs_sharing_branch(&orch.db.local, job_id)
                    .await
                    .into_iter()
                    .collect();
            jobs.insert(job_id.to_string());
            if let Some(work) = node_work_in_flight(&orch.fleet.snapshot(), &jobs) {
                return Some(work);
            }
            crate::messages::delivery::head_turn_for_job_async(orch, job_id)
                .await
                .mid_work_reason()
                .map(|reason| NodeWorkInFlight {
                    requests: 0,
                    command: reason.to_string(),
                })
        },
        |state, reason| record_settle(orch, job_id, attempt_id, state, reason),
    )
    .await
}

#[doc(hidden)]
pub async fn settle_wave<W, F>(
    deferrals: &ReviewDeferrals,
    job_id: &str,
    cancel: &TurnEndCancel,
    mut node_work: W,
    mut record: impl FnMut(&str, &str),
) -> WaveSettle
where
    W: FnMut() -> F,
    F: std::future::Future<Output = Option<NodeWorkInFlight>>,
{
    let started = tokio::time::Instant::now();
    let mut deferred = false;
    let withdrawn = |reason: TurnEndCancelReason| {
        if reason != TurnEndCancelReason::BranchAdvanced {
            deferrals.close(job_id);
        }
        WaveSettle::Cancelled {
            waited_ms: started.elapsed().as_millis() as u64,
            reason,
        }
    };
    loop {
        if let Some(reason) = cancel.cancel_reason() {
            return withdrawn(reason);
        }
        let work = node_work().await;
        let unreviewed_ms = match work {
            Some(_) => deferrals.open(job_id),
            None => deferrals.unreviewed_for(job_id).unwrap_or_default(),
        }
        .as_millis() as u64;
        match settle_decision(work.is_some(), unreviewed_ms) {
            SettleDecision::Proceed => {
                deferrals.close(job_id);
                if deferred {
                    let reason = format!(
                        "the node settled after {}s; releasing node-work deferral before fleet admission",
                        started.elapsed().as_secs()
                    );
                    record("runtime_started", &reason);
                    log::info!("turn-end checks for job {}: {reason}", short_id(job_id));
                }
                return WaveSettle::Proceed;
            }
            SettleDecision::ProceedUnsettled => {
                deferrals.close(job_id);
                let work = work.map(|work| work.describe()).unwrap_or_default();
                let reason = format!(
                    "the node remains busy ({work}), and its review has deferred node work for \
                     {}s; releasing node-work deferral to request fleet capacity rather than \
                     letting a deferral become a dropped review gate",
                    unreviewed_ms / 1_000
                );
                record("runtime_started", &reason);
                log::warn!("turn-end checks for job {}: {reason}", short_id(job_id));
                return WaveSettle::Proceed;
            }
            SettleDecision::Wait => {
                if !deferred {
                    let work = work.map(|work| work.describe()).unwrap_or_default();
                    let reason = format!(
                        "deferring: the node remains busy ({work}), which has right of way over its \
                         own review wave; node-work deferral has lasted {}s, and the wave \
                         leaves node-work deferral at {}s (fleet capacity and cells may still wait)",
                        unreviewed_ms / 1_000,
                        WAVE_SETTLE_CEILING_MS / 1_000
                    );
                    record("deferred", &reason);
                    log::info!("turn-end checks for job {}: {reason}", short_id(job_id));
                    deferred = true;
                }
                tokio::select! {
                    biased;
                    reason = cancel.cancelled() => return withdrawn(reason),
                    _ = tokio::time::sleep(std::time::Duration::from_millis(WAVE_SETTLE_POLL_MS)) => {}
                }
            }
        }
    }
}

fn record_settle(orch: &Orchestrator, job_id: &str, attempt_id: &str, state: &str, reason: &str) {
    if let Err(error) = transition_turn_end_attempt(orch, job_id, attempt_id, state, Some(reason)) {
        log::warn!(
            "turn-end checks for job {}: could not record the {state} step ({error})",
            short_id(job_id)
        );
    }
}

async fn run_turn_end_checks_inner(
    orch: &Orchestrator,
    job_id: &str,
    attempt_id: &str,
    cancel: &TurnEndCancel,
    pin_bump_head: &mut Option<String>,
) -> Result<TurnEndDisposition, String> {
    let owning_db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let Some(coords) = resolve_job_coords(&owning_db, job_id).await? else {
        return Ok(TurnEndDisposition::Skipped(
            "job coordinates are unavailable",
        ));
    };
    if let WaveLaunchability::Withdrawn(withdrawal) = turn_end_launchability(orch, job_id).await {
        log::info!(
            "turn-end checks for job {}: {}; nothing to run",
            short_id(job_id),
            withdrawal.describe()
        );
        return Ok(TurnEndDisposition::Withdrawn(withdrawal.describe()));
    }
    let repo_root = PathBuf::from(&coords.repository_path);
    let logical_repository = {
        let jj_binary_path = orch.jj_binary_path.clone();
        let config_dir = orch.config_dir.clone();
        let project_repo = repo_root.clone();
        tokio::task::spawn_blocking(move || {
            let jj = cairn_core_base::jj::environment(&jj_binary_path, &config_dir);
            cairn_core_base::jj::coordinate_repository(&jj, &config_dir, &project_repo)
        })
        .await
        .map_err(|error| format!("turn-end coordinate repository task failed: {error}"))??
    };
    let store_dir = logical_repository.clone();
    let capture = match capture_review_head(
        orch,
        &owning_db,
        job_id,
        &coords,
        logical_repository.clone(),
    )
    .await
    {
        Ok(capture) => capture,
        Err(refusal) => {
            log::info!(
                "turn-end checks for job {}: nothing to run: {refusal}",
                short_id(job_id)
            );
            return Ok(if let Some(conflict) = refusal.base_conflict() {
                record_wave_conflict(&owning_db, job_id, attempt_id, &WaveConflict::of(conflict))
                    .await;
                TurnEndDisposition::ConflictsWithBase(format!(
                    "{refusal} Once this node has handed off, its reviewers are told the same \
                     through the handoff."
                ))
            } else {
                TurnEndDisposition::Unprepared(refusal.to_string())
            });
        }
    };
    let prepared = capture
        .prepared
        .clone()
        .expect("a review wave captures its node's managed branch");
    log::info!(
        "turn-end checks for job {}: {}",
        short_id(job_id),
        capture.provenance()
    );
    if let Some(declined) = &prepared.declined_carry {
        if let Err(error) = record_declined_carry(
            &owning_db,
            job_id,
            attempt_id,
            &prepared.base_branch,
            &declined.onto_base,
            &prepared.head_after,
        )
        .await
        {
            log::warn!(
                "turn-end checks for job {}: the declined carry was not recorded ({error})",
                short_id(job_id)
            );
        }
    }
    let sealed_commit = capture.commit_id.clone();
    let base = prepared.base_commit.clone();
    let target_head = prepared.base_commit.clone();

    let (
        checks,
        extra_inputs,
        unsupported,
        budgets,
        governing_revision,
        workspace_policy,
        sealed_workspace_check,
    ) = match load_checks_contract_at_commit_detailed(
        &owning_db,
        &orch.config_dir,
        &coords.project_id,
        &repo_root,
        &sealed_commit,
    )
    .await
    {
        Ok(loaded) => {
            let sealed_workspace_check = loaded.workspace_check_config();
            (
                loaded.contract.checks,
                loaded.contract.extra_inputs,
                loaded.contract.unsupported,
                loaded.contract.budgets,
                loaded.governing_revision,
                loaded.workspace_policy,
                sealed_workspace_check,
            )
        }
        Err(
            crate::execution::checks::CommitChecksContractError::Missing
            | crate::execution::checks::CommitChecksContractError::NoChecks
            | crate::execution::checks::CommitChecksContractError::Untrusted(_),
        ) => {
            log::debug!(
                "turn-end checks for job {}: commit {} declares no checks; nothing to run",
                short_id(job_id),
                sealed_commit
            );
            return Ok(TurnEndDisposition::Skipped(
                "selected configuration declares no review checks",
            ));
        }
        Err(error) => return Err(error.manual_diagnostic(&sealed_commit)),
    };
    if let cairn_config::project_source::ConfigRevision::InTreeCommit(commit) = &governing_revision
    {
        assert_eq!(
            commit, &sealed_commit,
            "InTree review checks must evaluate their defining commit"
        );
    }

    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;

    let wave_base = base.clone();
    let key_base = base.clone();
    let jj = match crate::execution::checks::immutable_read_jj(
        &cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir),
        &logical_repository,
        &[sealed_commit.as_str(), base.as_str()],
    ) {
        Ok(jj) => jj,
        Err(error) => {
            log::warn!(
                "turn-end checks for job {}: nothing to run: {error}",
                short_id(job_id)
            );
            return Ok(TurnEndDisposition::Unprepared(error));
        }
    };
    let changed_jj = jj.clone();
    let changed_repo = logical_repository.clone();
    let changed_head = sealed_commit.clone();
    let changed = match tokio::task::spawn_blocking(move || {
        logical_changed_files(&changed_jj, &changed_repo, &base, &changed_head)
    })
    .await
    .map_err(|error| format!("turn-end changed-file task failed: {error}"))?
    {
        Ok(changed) => changed,
        Err(error) => {
            log::warn!(
                "turn-end checks for job {}: changed-file set unresolvable; nothing to run: {error}",
                short_id(job_id)
            );
            return Ok(TurnEndDisposition::Skipped(
                "changed-file set is unresolvable",
            ));
        }
    };
    if changed.is_empty() && workspace_policy.is_none() {
        log::debug!(
            "turn-end checks for job {}: empty changed-file set; nothing to run",
            short_id(job_id)
        );
        return Ok(TurnEndDisposition::Skipped("changed-file set is empty"));
    }

    let config_jj = jj.clone();
    let config_repository = logical_repository.clone();
    let config_tip = target_head.clone();
    let config_context = crate::config::project_source_context::ProjectSourceContext::load_in(
        &owning_db,
        &orch.config_dir,
        &coords.project_id,
    )
    .await?;
    let owed = tokio::task::spawn_blocking(move || {
        resolve(
            &config_context.source(),
            Revision::At {
                commit: &config_tip,
                reader: &JjStoreTree {
                    jj: &config_jj,
                    store: &config_repository,
                },
            },
        )
        .map_err(|error| error.to_string())
        .and_then(|resolved| {
            resolved
                .bytes
                .map(String::from_utf8)
                .transpose()
                .map_err(|error| error.to_string())
        })
    })
    .await
    .map_err(|error| format!("the target config task failed: {error}"))
    .and_then(|read| read)
    .and_then(|text| pin_bump_lanes_owed(text.as_deref(), &changed));
    match owed {
        Ok(lanes) if lanes.is_empty() => {}
        Ok(lanes) => {
            *pin_bump_head = Some(sealed_commit.clone());
            let plan = serde_json::json!({"head": sealed_commit, "lanes": lanes}).to_string();
            if let Err(error) = owning_db.execute(
                "UPDATE turn_end_check_attempts SET pin_bump_plan_json=?1 WHERE id=?2 AND job_id=?3",
                (plan, attempt_id.to_string(), job_id.to_string()),
            ).await {
                log::warn!("pinBump plan for {job_id} was not recorded: {error}");
            }
            orch.node_check_status_cache.invalidate(job_id, "pinBump plan recorded");
            file_pin_bump_lanes(orch, &owning_db, job_id, &coords, &capture, lanes).await;
        }
        Err(error) => log::warn!(
            "turn-end checks for job {}: the target's pinBumps at {target_head} are unreadable, so this wave requests no pinBump lanes: {error}",
            short_id(job_id)
        ),
    }

    let planning_policy = workspace_policy.clone();
    let planning_revision = governing_revision.clone();
    let planning_checks = checks.clone();
    let planning_extra_inputs = extra_inputs.clone();
    let planning_changed = changed.clone();
    let planning_repo = repo_root.clone();
    let planning_jj = jj.clone();
    let planning_repository = logical_repository.clone();
    let planning_commit = sealed_commit.clone();
    let planning_db = orch.db.local.clone();
    let planning_project = coords.project_id.clone();
    let planning_base_label = prepared.base_branch.clone();
    let (
        plans,
        applicable_names,
        (input_hashes, whole_suite_hashes),
        tree_hash,
        expected_toolchain,
        base_findings,
        compile_proofs,
    ) = tokio::task::spawn_blocking(move || {
        let entries = if planning_policy.is_some()
            || any_check_declares_inputs(planning_checks.values())
            || planning_checks
                .values()
                .any(|check| crate::execution::selection::can_prove_rust_compile(&check.command))
        {
            tree_entries(&planning_jj, &planning_repository, &planning_commit).ok()
        } else {
            None
        };
        let blobs = TreeBlobs {
            jj: &planning_jj,
            repository: &planning_repository,
        };
        let snapshot = TreeSnapshot::new(entries.as_deref(), &blobs);
        if planning_policy.is_some() {
            if let Some(name) = planning_checks.keys().next() {
                crate::execution::inputs::workspace_runner_support(&snapshot)
                    .map_err(|error| format!("Workspace review check {name:?}: {error}"))?;
            }
        }
        let inputs = ResolvedInputs::resolve(&planning_checks, &planning_extra_inputs, &snapshot);
        let expected_toolchain = crate::execution::check_identity::expected_planning_toolchain(
            &planning_checks,
            &planning_repo,
        );
        let mut every = plan_checks(
            &planning_checks,
            &inputs,
            &planning_changed,
            &expected_toolchain,
        );
        if planning_policy.is_some() {
            crate::execution::selection::consider_workspace_inputs(&mut every);
        }
        let applicable_names = every
            .iter()
            .filter(|plan| plan.applies)
            .map(|plan| plan.name.clone())
            .collect::<std::collections::HashSet<_>>();
        let mut plans = turn_end_plans(every, &planning_checks);
        if let Some(policy) = planning_policy.as_ref() {
            for plan in &mut plans {
                plan.workspace_inputs_reusable =
                    crate::execution::check_identity::workspace_inputs_reusable(policy);
            }
        }
        let compile_proofs = crate::execution::checks_base_compile::review_compile_proofs(
            &plans,
            &planning_checks,
            &inputs,
            &planning_changed,
            &snapshot,
        );
        if plans.is_empty() {
            return Ok((
                plans,
                applicable_names,
                (
                    std::collections::HashMap::new(),
                    std::collections::HashMap::new(),
                ),
                String::new(),
                String::new(),
                None,
                compile_proofs,
            ));
        }
        let tree_hash = logical_tree_hash(&planning_jj, &planning_repository, &planning_commit)
            .map_err(|error| error.to_string())?;
        let base_entries = crate::execution::checks::key_base_entries(
            &planning_checks,
            &planning_jj,
            &planning_repository,
            &key_base,
            &planning_commit,
            &planning_changed,
        );
        let base_findings = crate::execution::lint_baseline::lint_baseline_for(
            &crate::execution::lint_baseline::LintBaselineSource {
                governing: &crate::execution::lint_baseline::BaselineGoverning::sealed(
                    &planning_revision,
                    &planning_checks,
                    &planning_extra_inputs,
                    planning_policy.as_ref(),
                ),
                jj: &planning_jj,
                object_repository: &planning_repo,
                repository: &planning_repository,
                base: &key_base,
                head: &planning_commit,
                base_label: Some(&planning_base_label),
            },
            planning_db,
            &planning_project,
            planning_checks.keys().map(String::as_str),
        );
        let basis = crate::execution::checks::ChangeBasis::Against {
            changed: &planning_changed,
            base_entries: base_entries.as_deref(),
            base_findings: base_findings.as_ref(),
        };
        let mut input_hashes = turn_end_input_hashes(
            &planning_checks,
            &plans,
            &inputs,
            entries.as_deref(),
            &tree_hash,
            basis,
        );
        let mut whole_suite_hashes = crate::execution::checks::whole_suite_input_hashes(
            &planning_checks,
            &inputs,
            entries.as_deref(),
            &tree_hash,
            basis,
        );
        if let Some(policy) = planning_policy.as_ref() {
            for (name, hash) in input_hashes.iter_mut().chain(whole_suite_hashes.iter_mut()) {
                *hash = crate::execution::check_identity::workspace_input_hash(
                    hash,
                    &planning_checks[name],
                    policy,
                    &planning_extra_inputs,
                );
            }
        }
        Ok::<_, String>((
            plans,
            applicable_names,
            (input_hashes, whole_suite_hashes),
            tree_hash,
            expected_toolchain,
            base_findings,
            compile_proofs,
        ))
    })
    .await
    .map_err(|error| format!("turn-end check planning task failed: {error}"))??;
    if plans.is_empty() {
        log::debug!(
            "turn-end checks for job {}: no applicable review check; nothing to run",
            short_id(job_id)
        );
        return Ok(TurnEndDisposition::Skipped(
            "no review check applies to the changed files",
        ));
    }

    let canonical_repo = coords.repository_path.clone();

    let tree_matches_base = {
        let (base_jj, base_repo, base_commit) = (
            jj.clone(),
            logical_repository.clone(),
            prepared.base_commit.clone(),
        );
        tokio::task::spawn_blocking(move || logical_tree_hash(&base_jj, &base_repo, &base_commit))
            .await
            .ok()
            .and_then(Result::ok)
            .is_some_and(|base_tree| base_tree == tree_hash)
    };

    let plan = std::sync::Arc::new(WavePlan {
        head: sealed_commit.clone(),
        governing_revision: Some(governing_revision.clone()),
        base: wave_base,
        tree_hash: tree_hash.clone(),
        checks: checks.clone(),
        applicable_names,
        input_hashes: input_hashes.clone(),
        whole_suite_hashes,
        expected_toolchain,
        unsupported,
        capture: Some(crate::execution::checks::CheckCapture::of(&capture)),
        changed_paths: Some(changed.iter().map(|change| change.path.clone()).collect()),
        base_lint: base_findings
            .as_ref()
            .map(crate::execution::lint_baseline::reader_base_keys),
    });
    record_wave_plan(&owning_db, job_id, attempt_id, &plan).await;
    cancel.set_runtime_status(attempt_id, plan);

    let db = orch.db.local.clone();
    let cache_db = db.clone();
    let cache_checks = checks.clone();
    let cache_input_hashes = input_hashes;
    let cache_tree_hash = tree_hash.clone();
    let cache_project_id = coords.project_id.clone();
    let cache_job_id = job_id.to_string();
    let cache_commit = sealed_commit.clone();
    let cache_infra_scopes: std::collections::HashMap<
        String,
        crate::execution::cache::InfraScopes,
    > = plans
        .iter()
        .map(|plan| plan.name.clone())
        .zip(
            review_infra_scopes(
                orch,
                &cache_project_id,
                &cache_job_id,
                &cache_commit,
                &coords.repository_path,
                workspace_policy.as_ref(),
                &plans
                    .iter()
                    .map(|plan| review_check_placement_question(cache_checks.get(&plan.name)))
                    .collect::<Vec<_>>(),
            )
            .await,
        )
        .collect();
    let unknown_pins: std::collections::HashSet<String> = plans
        .iter()
        .filter(|plan| review_executor_pin_warning(orch, cache_checks.get(&plan.name)).is_some())
        .map(|plan| plan.name.clone())
        .collect();
    let compile_gate = crate::execution::checks_base_compile::ReviewCompileGate {
        db: owning_db.clone(),
        project: coords.project_id.clone(),
        project_key: coords.project_key.clone(),
        jj: jj.clone(),
        repository: logical_repository.clone(),
        head: sealed_commit.clone(),
        proofs: compile_proofs,
        evidence_lanes: crate::execution::checks_base_compile::evidence_lanes(&checks),
    };
    let mut early_gate = compile_gate.clone();
    early_gate
        .proofs
        .retain(|name, _| !unknown_pins.contains(name));
    let early_holds = early_gate.refresh().await;
    let (held_plans, plans): (Vec<_>, Vec<_>) = plans
        .into_iter()
        .partition(|plan| early_holds.contains_key(&plan.name));
    let cache_unplaceable: std::collections::HashSet<String> = plans
        .iter()
        .filter(|plan| {
            let check = cache_checks.get(&plan.name);
            unknown_pins.contains(&plan.name)
                || orch
                    .fleet
                    .unplaceable_reason(
                        check.and_then(|check| check.executor.as_ref()),
                        &check
                            .map(crate::execution::check_identity::verdict_platforms)
                            .unwrap_or_default(),
                        &check
                            .map(crate::execution::wire::declared_cross_verdict_targets)
                            .unwrap_or_default(),
                    )
                    .is_some()
        })
        .map(|plan| plan.name.clone())
        .collect();
    let same_base_tree = tree_matches_base && held_plans.is_empty();
    let cache_revision = governing_revision.clone();
    let cache_filtered = tokio::task::spawn_blocking(move || {
        let refresh_pins = pending_executor_pin_refreshes(
            &cache_db,
            &cache_project_id,
            &cache_checks,
            crate::execution::cache::HeadVerdictKeys {
                tree_hash: &cache_tree_hash,
                input_hashes: &cache_input_hashes,
                job_id: &cache_job_id,
                commit_sha: &cache_commit,
                base_commit: None,
                base_lint: None,
                earlier_builds: &[],
                governing_revision: &cache_revision,
                expected_toolchain: "",
            },
        );
        let mut cache_unplaceable = cache_unplaceable;
        cache_unplaceable.extend(refresh_pins.iter().cloned());
        let (mut runnable, suppressed) = hold_back_suppressed(
            &cache_db,
            &cache_project_id,
            &cache_tree_hash,
            &cache_job_id,
            &cache_commit,
            plans,
            &cache_input_hashes,
            &cache_infra_scopes,
            &cache_unplaceable,
        );
        runnable.extend(held_plans.into_iter().map(|plan| {
            let input_hash = cache_input_hashes[&plan.name].clone();
            (plan, input_hash)
        }));
        (runnable, suppressed, refresh_pins)
    })
    .await
    .map_err(|error| format!("turn-end cache planning task failed: {error}"))?;
    let (cache_filtered, suppressed, refresh_pins) = cache_filtered;
    if !suppressed.is_empty() {
        log::warn!(
            "turn-end checks for job {}: running none of [{}] \u{2014} infrastructure-suppressed \
             after {} consecutive infrastructure failures",
            short_id(job_id),
            suppressed.join(", "),
            crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND
        );
    }
    let mut to_run = match turn_end_launch(
        cache_filtered,
        same_base_tree,
        workspace_policy.is_some(),
    ) {
        TurnEndLaunch::Launch(plans) => plans,
        TurnEndLaunch::Skip(TurnEndSkip::FullyCached) => {
            log::debug!(
                "turn-end checks for job {}: every applicable check is already cached for this tree; nothing to run",
                short_id(job_id)
            );
            return Ok(TurnEndDisposition::CacheCovered(
                "every applicable check is already cached",
            ));
        }
        TurnEndLaunch::Skip(TurnEndSkip::TreeMatchesBase(names)) => {
            log::info!(
                "turn-end checks for job {}: sealed tree is identical to the base's; \
                 inheriting cached verdicts and running none of [{}]",
                short_id(job_id),
                names.join(", ")
            );
            return Ok(TurnEndDisposition::CacheCovered(
                "sealed tree matches the base tree",
            ));
        }
    };
    let settle_started_at = now_unix_ms();
    let settled = defer_until_node_settles(orch, job_id, attempt_id, cancel).await;
    let settle_ms = now_unix_ms().saturating_sub(settle_started_at);
    if let WaveSettle::Cancelled { waited_ms, reason } = settled {
        log::info!(
            "turn-end checks for job {}: withdrawn after deferring {}s to the node's own work because {}; \
             no machine was ever asked",
            short_id(job_id),
            waited_ms / 1_000,
            reason.describe()
        );
        let carried = match orch.review_deferrals.unreviewed_for(job_id) {
            Some(unreviewed) => format!(
                "; its successor inherits the {}s this job has gone without review",
                unreviewed.as_secs()
            ),
            None => String::new(),
        };
        return Ok(TurnEndDisposition::Cancelled(format!(
            "withdrawn while deferring to the node's own work because {}, before taking admission{carried}",
            reason.describe()
        )));
    }

    let covered_db = db.clone();
    let covered_project = coords.project_id.clone();
    let covered_revision = governing_revision.clone();
    let mut reuse_gate = compile_gate.clone();
    for (plan, _) in &mut to_run {
        if let Some(warning) = review_executor_pin_warning(orch, checks.get(&plan.name)) {
            reuse_gate.proofs.remove(&plan.name);
            plan.reuse_refusal = Some(warning);
        } else if refresh_pins.contains(&plan.name) {
            plan.reuse_refusal =
                Some("the executor name is known again; refreshing the lane".into());
        }
    }
    let refreshed_holds = reuse_gate.refresh().await;
    let covered_lanes = to_run.clone();
    let submit = tokio::task::spawn_blocking(move || {
        lanes_to_submit(&covered_lanes, |plan, input_hash| {
            !refreshed_holds.contains_key(&plan.name)
                && crate::execution::checks::reusable_verdict_for_plan(
                    covered_db.clone(),
                    &covered_project,
                    &covered_revision,
                    plan,
                    input_hash,
                    TURN_END_EFFECTIVE_ENV,
                )
                .is_some()
        })
    })
    .await
    .map_err(|error| format!("turn-end reuse re-check task failed: {error}"))?;
    let reused = to_run.len() - submit.len();
    log::info!(
        "turn-end checks for job {}: launching {} of {} applicable check(s) [{}] over {} changed \
         file(s){}",
        short_id(job_id),
        submit.len(),
        to_run.len(),
        submit
            .iter()
            .map(|&index| to_run[index].0.name.as_str())
            .collect::<Vec<_>>()
            .join(", "),
        changed.len(),
        match reused {
            0 => String::new(),
            n => format!(
                "; {n} answered from verdicts recorded for this tree while the wave planned or \
                 deferred"
            ),
        }
    );

    let log_dir = turn_end_log_dir(orch, job_id);
    prepare_log_dir(&log_dir);

    let gates = GateLanes::of(&to_run, &checks);
    let board = review_wave_board(orch, job_id, &to_run, &gates);
    cancel.set_wave_board(board.clone());
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::check_result_cache_db_change("update", Some(job_id), None, true),
    );

    let mut transport = crate::execution::checks::check_transport(&changed, None);
    if to_run
        .iter()
        .any(|(plan, _)| crate::execution::lint_baseline::subtracts_base_findings(&plan.name))
    {
        transport.extend(
            base_findings
                .as_ref()
                .map(crate::execution::lint_baseline::lint_baseline_env),
        );
    }

    let timeouts: Vec<u32> = to_run
        .iter()
        .map(|(plan, _)| {
            resolve_check_timeout_ms(checks.get(&plan.name), DEFAULT_REVIEW_CHECK_TIMEOUT_MS)
        })
        .collect();
    let checks_tool_id = format!("turn-checks:{job_id}");
    let infra_scopes = review_infra_scopes(
        orch,
        &coords.project_id,
        job_id,
        &sealed_commit,
        &coords.repository_path,
        workspace_policy.as_ref(),
        &to_run
            .iter()
            .map(|(plan, _)| review_check_placement_question(checks.get(&plan.name)))
            .collect::<Vec<_>>(),
    )
    .await;
    let sealed_coordinates: Vec<_> = to_run
        .iter()
        .map(|(_, input_hash)| {
            crate::execution::cache::SealedCheckCoordinate::new(
                &sealed_commit,
                governing_revision.clone(),
                &tree_hash,
                input_hash,
            )
        })
        .collect();
    let recorder = std::sync::Arc::new(ReviewGroupRecorder {
        orch: orch.clone(),
        db: db.clone(),
        project_id: coords.project_id.clone(),
        job_id: job_id.to_string(),
        attempt_id: attempt_id.to_string(),
        evaluated: sealed_commit.clone(),
        governing_revision: governing_revision.clone(),
        tree_hash: tree_hash.clone(),
        plans: to_run.clone(),
        gates,
        sealed_coordinates,
        infra_scopes: infra_scopes.clone(),
        tool_use_id: checks_tool_id.clone(),
        board: board.clone(),
        log_dir,
        steps: ReviewPersistenceSteps::default(),
        outcomes: std::sync::Mutex::new(std::collections::HashMap::new()),
    });
    let cached_indices: Vec<_> = (0..to_run.len()).filter(|i| !submit.contains(i)).collect();
    recorder
        .record(cached_indices, std::collections::HashMap::new(), false)
        .await;
    if submit.is_empty() {
        log::info!(
            "turn-end checks for job {}: every applicable lane already holds a verdict for this \
             tree; taking no admission",
            short_id(job_id)
        );
    } else {
        let issue_id = issue_id_for_job(&owning, job_id).await;
        let project_caches = crate::runs::branch::resolve_automatic_check_project_caches(
            orch,
            &capture,
            attempt_id,
            issue_id.as_deref(),
        )
        .await?;
        let requests: Vec<_> = submit
            .iter()
            .map(|&index| {
                let (plan, input_hash) = &to_run[index];
                let item = PlannedCheckBatchItem {
                    explicit_executor_name: None,
                    sealed_workspace_check: sealed_workspace_check.clone(),
                    recording_plan: Some(
                        crate::execution::checks::CheckAdoptionRecordingPlan::new(
                            plan,
                            &recorder.sealed_coordinates[index],
                            job_id,
                            &checks_tool_id,
                            &[],
                            &CheckProducer::new(CheckConsumer::TurnEnd, attempt_id),
                        ),
                    ),
                    index,
                    name: plan.name.clone(),
                    input_hash: input_hash.clone(),
                    resource_identity: CheckResourceIdentityInput::Configured {
                        name: plan.name.clone(),
                        check: checks
                            .get(&plan.name)
                            .expect("planned check must retain its configured definition")
                            .clone(),
                        memory_class: plan.memory_class,
                    },
                    command: plan.command.clone(),
                    stream_id: crate::runs::batches::checks::check_stream_id(
                        &checks_tool_id,
                        index,
                    ),
                    env: Vec::new(),
                    transport: crate::execution::checks::transport_for_check(
                        &plan.name, &transport,
                    ),
                    verdict_environment_names: plan.verdict_environment_names.clone(),
                    timeout_ms: timeouts[index].into(),
                    executor: checks
                        .get(&plan.name)
                        .and_then(|check| check.executor.clone()),
                    verdict_platforms: checks
                        .get(&plan.name)
                        .map(crate::execution::check_identity::verdict_platforms)
                        .unwrap_or_default(),
                    resource_class: plan.resource_class,
                    infra_scopes: infra_scopes[index].clone(),
                    avoid_executor_ids: Vec::new(),
                };
                PlannedCheckRequest {
                    producer: CheckProducer::new(CheckConsumer::TurnEnd, attempt_id),
                    project_id: coords.project_id.clone(),
                    repository: canonical_repo.clone(),
                    store_dir: store_dir.clone(),
                    sealed_commit: sealed_commit.clone(),
                    requesting_job_id: job_id.to_string(),
                    owner: cairn_common::executor_protocol::CellOwnerRef {
                        project_id: coords.project_id.clone(),
                        project_key: Some(coords.project_key.clone()),
                        issue_number: Some(coords.number),
                        job_id: Some(job_id.to_string()),
                        execution_seq: Some(coords.exec_seq),
                        node_kind: Some(coords.node_segment.clone()),
                    },
                    priority: CellPriority::ReviewCheck,
                    env: Vec::new(),
                    item,
                    run_context: None,
                    status_board: Some(board.for_lane(index)),
                    on_complete: Some(recorder.callback()),
                    seat: cairn_fleet::seat::CheckSeat::Ordinary,
                    publication: None,
                }
            })
            .collect();
        if let WaveLaunchability::Withdrawn(withdrawal) = turn_end_launchability(orch, job_id).await
        {
            log::info!(
                "turn-end checks for job {}: {}; withdrawing {} planned check(s) before submission",
                short_id(job_id),
                withdrawal.describe(),
                submit.len()
            );
            return Ok(TurnEndDisposition::Withdrawn(withdrawal.describe()));
        }
        transition_turn_end_attempt(orch, job_id, attempt_id, "submitted", None)?;
        record_wave_submission(
            &owning,
            job_id,
            attempt_id,
            settle_ms,
            now_unix_ms(),
            budgets.review_wave_ms(),
        )
        .await;
        cancel.mark_wave_submitted();
        tokio::select! {
            biased;
            reason = cancel.cancelled() => {
                log::info!(
                    "turn-end checks for job {}: cancelled mid-suite because {}; abandoning {} check(s)",
                    short_id(job_id),
                    reason.describe(),
                    submit.len()
                );
                let _ = orch
                    .services
                    .emitter
                    .emit("substrate-health-change", serde_json::json!({}));
                return Ok(TurnEndDisposition::Cancelled(format!(
                    "cancelled while the check wave was submitted because {}",
                    reason.describe()
                )));
            }
            submitted = futures_util::future::join_all(
                requests
                    .into_iter()
                    .map(|request| {
                        let index = request.item.index;
                        let gate = &compile_gate;
                        let recorder = &recorder;
                        let project_caches = project_caches.clone();
                        async move {
                            if let Some(held) = crate::execution::checks::submit_turn_end_check_with_compile_gate(
                                orch, request, gate, project_caches,
                            ).await? {
                                recorder.board.transition(index, "unverified", Some(held.output_tail.clone()));
                                recorder.outcomes.lock().unwrap().insert(index, held);
                            }
                            Ok::<(), String>(())
                        }
                    }),
            ) => {
                let refused: Vec<String> =
                    submitted.into_iter().filter_map(Result::err).collect();
                if !refused.is_empty() {
                    return Err(format!(
                        "turn-end check request configuration failed: {}",
                        refused.join("; ")
                    ));
                }
            }
        };
    }
    let missing: Vec<_> = {
        let completed = recorder.outcomes.lock().unwrap();
        (0..to_run.len())
            .filter(|index| !completed.contains_key(index))
            .collect()
    };
    if !missing.is_empty() {
        recorder
            .record_completion_failure(
                &missing,
                "final placement group returned without completing its persistence callback",
            )
            .await;
    }
    let outcomes = {
        let mut completed = recorder.outcomes.lock().unwrap();
        (0..to_run.len())
            .map(|index| {
                completed
                    .remove(&index)
                    .expect("every final group must complete its persistence callback")
            })
            .collect::<Vec<_>>()
    };

    if !submit.is_empty() {
        let recorded: Vec<String> = submit
            .iter()
            .filter_map(|&index| outcomes[index].recorded.as_ref())
            .map(|recorded| recorded.id.clone())
            .collect();
        record_wave_finish(&owning, job_id, attempt_id, now_unix_ms(), &recorded).await;
    }

    let runner_stopping = orch.fleet.runner_stopping_since().is_some();
    let cancelled = cancelled_lanes(&to_run, &outcomes, runner_stopping);
    if !cancelled.is_empty() {
        record_cancelled_lanes(&owning, job_id, attempt_id, &cancelled).await?;
        log::info!(
            "turn-end checks for job {}: {} of {} lane(s) cancelled before a verdict [{}]{}",
            short_id(job_id),
            cancelled.len(),
            to_run.len(),
            cancelled
                .iter()
                .map(|lane| format!("{}: {}", lane.name, lane.cause))
                .collect::<Vec<_>>()
                .join("; "),
            if runner_stopping {
                "; the runner is stopping, so the next boot re-runs this wave"
            } else {
                ""
            }
        );
    }

    let verdicts: Vec<String> = outcomes
        .iter()
        .map(|o| {
            let machine = o
                .recorded
                .as_ref()
                .and_then(|recorded| recorded.executor_id.as_deref())
                .map(|id| format!(", {}", orch.fleet.executor_name_for_text(id)))
                .unwrap_or_default();
            format!(
                "{}={} ({}ms{machine})",
                o.name,
                if o.passed { "pass" } else { "fail" },
                o.duration_ms
            )
        })
        .collect();

    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::check_result_cache_db_change("update", Some(job_id), None, true),
    );

    let checks_uri = checks_uri_for_job(&coords);
    let TurnCheckOutcomeDelivery {
        fingerprint,
        any_genuine_failed,
        delivery,
        wake: effective_wake,
    } = deliver_turn_check_outcomes(
        &owning,
        job_id,
        &checks_uri,
        &tree_hash,
        &sealed_commit,
        &outcomes,
    )
    .await?;

    log::info!(
        "turn-end checks for job {}: completed{} \u{2014} [{}] \u{2192} {}",
        short_id(job_id),
        if any_genuine_failed { " red" } else { "" },
        verdicts.join(", "),
        match effective_wake {
            Some(attention_push::Wake::Passive) => "passive",
            Some(_) => "wake",
            None => "unchanged",
        }
    );

    if delivery == TurnCheckDelivery::Suppress {
        log::info!(
            "turn-end checks for job {}: deduped unchanged check state",
            short_id(job_id)
        );
    } else {
        let TurnCheckDelivery::Deliver(decision) = delivery else {
            unreachable!("suppression handled above")
        };
        log::info!(
            "turn-end checks for job {}: delivery decision {}",
            short_id(job_id),
            decision
        );
        if effective_wake == Some(attention_push::Wake::Wake) {
            if let Err(error) = crate::messages::delivery::nudge_job_for_urgency(
                orch,
                job_id,
                crate::messages::queued::DeliveryUrgency::Steer,
            ) {
                log::warn!(
                    "turn-check failure wake for job {} failed: {}",
                    short_id(job_id),
                    error
                );
            }
        }
    }

    if reports_fresh_infrastructure(&outcomes) {
        if let (Some(issue_id), Some(fingerprint)) = (
            issue_id_for_job(&owning, job_id).await,
            fingerprint.as_deref(),
        ) {
            let operator_key = format!("turn-checks-infrastructure:{checks_uri}");
            match crate::orchestrator::parent_wake::queue_passive_parent_push(
                &owning,
                &issue_id,
                &checks_uri,
                &operator_key,
                fingerprint,
            )
            .await
            {
                Ok(true) => log::info!(
                    "turn-end checks for job {}: queued passive infrastructure signal",
                    short_id(job_id)
                ),
                Ok(false) => log::debug!(
                    "turn-end checks for job {}: infrastructure signal deduped or has no parent route",
                    short_id(job_id)
                ),
                Err(error) => log::warn!(
                    "turn-end checks for job {}: failed to route infrastructure signal: {}",
                    short_id(job_id),
                    error
                ),
            }
        } else {
            log::warn!(
                "turn-end checks for job {}: infrastructure signal fingerprint or parent issue unavailable",
                short_id(job_id)
            );
        }
    }
    if cancelled.is_empty() {
        Ok(TurnEndDisposition::CompletedWithDelivery)
    } else {
        Ok(TurnEndDisposition::LanesCancelled {
            reason: lanes_cancelled_reason(&cancelled, to_run.len(), runner_stopping),
            by_runner_stop: runner_stopping,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
#[doc(hidden)]
pub struct PinBumpLane {
    #[doc(hidden)]
    pub check: String,
    #[doc(hidden)]
    pub platform: String,
}

impl std::fmt::Display for PinBumpLane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} on {}", self.check, self.platform)
    }
}

#[doc(hidden)]
pub fn pin_bump_lanes_owed(
    target_config: Option<&str>,
    changed: &[GraphFileChange],
) -> Result<Vec<PinBumpLane>, String> {
    let Some(text) = target_config else {
        return Ok(Vec::new());
    };
    let (settings, _) = crate::config::project_settings::parse_project_settings(text)?;
    let touched = |pin: &str| {
        changed
            .iter()
            .any(|file| file.path == pin || file.previous_path.as_deref() == Some(pin))
    };
    let lanes: BTreeSet<PinBumpLane> = settings
        .pin_bumps
        .unwrap_or_default()
        .values()
        .filter(|spec| touched(&spec.pin))
        .flat_map(|spec| spec.verdict_lanes())
        .map(|(check, platform)| PinBumpLane { check, platform })
        .collect();
    Ok(lanes.into_iter().collect())
}

async fn file_pin_bump_lanes(
    orch: &Orchestrator,
    db: &std::sync::Arc<LocalDb>,
    job_id: &str,
    coords: &JobCoords,
    capture: &crate::runs::branch::CapturedRevision,
    lanes: Vec<PinBumpLane>,
) {
    use crate::execution::checks::requests::{self, CheckRequestSpec, PIN_BUMP_CADENCE};
    for lane in lanes {
        let platform = cairn_common::wire_vocabulary::PlatformSpec::of(&lane.platform);
        let placement = match crate::execution::check_placement::CheckPlacementOverride::new(
            cairn_common::executor_protocol::ExecutorSelector {
                os: Some(platform.os.to_string()),
                arch: platform.arch.map(str::to_string),
                ..Default::default()
            },
            cairn_common::executor_protocol::CheckSelectorSource::Explicit,
        ) {
            Ok(placement) => placement,
            Err(error) => {
                log::warn!("could not place pinBump lane {lane}: {error}");
                continue;
            }
        };
        if let Err(error) = requests::file_pin_bump_request(
            orch,
            db,
            CheckRequestSpec {
                consumer: CheckConsumer::Requested,
                priority: CellPriority::ReviewCheck,
                project_id: coords.project_id.clone(),
                project_key: coords.project_key.clone(),
                suite: lane.check.clone(),
                revision: Some(capture.commit_id.clone()),
                subject_job_id: job_id.to_string(),
                placement: Some(placement),
                retry: false,
                requester_ref: format!("pinBump wave for {job_id}"),
                requester_job_id: Some(job_id.to_string()),
                cadence: Some(PIN_BUMP_CADENCE),
                selection: cairn_fleet::check_declaration::RequestedSelection::Full,
                paced_origin: false,
            },
            capture.clone(),
        )
        .await
        {
            log::warn!("could not file pinBump lane {lane}: {error}");
        }
    }
}

const TURN_CHECK_FINGERPRINT_VERSION: &str = "turn-check-state-v3";

fn normalized_salient(value: &str) -> Option<String> {
    let normalized = value.replace("\r\n", "\n").replace('\r', "\n");
    let trimmed = normalized.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return None;
    }
    Some(trimmed.to_string())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn review_check_placement_question(
    check: Option<&crate::config::project_settings::CheckCommand>,
) -> crate::execution::checks::CheckPlacementQuestion {
    crate::execution::checks::CheckPlacementQuestion {
        explicit_executor_name: None,
        selector: check.and_then(|check| check.executor.clone()),
        cross_verdict_targets: check
            .map(crate::execution::wire::declared_cross_verdict_targets)
            .unwrap_or_default(),
        verdict_platforms: check
            .map(crate::execution::check_identity::verdict_platforms)
            .unwrap_or_default(),
        compiles_rust: check.is_some_and(|check| {
            crate::execution::checks::CheckPlacementQuestion::command_compiles_rust(&check.command)
        }),
    }
}

fn pending_executor_pin_refreshes(
    db: &std::sync::Arc<LocalDb>,
    project: &str,
    checks: &std::collections::HashMap<String, crate::config::project_settings::CheckCommand>,
    head: crate::execution::cache::HeadVerdictKeys<'_>,
) -> std::collections::HashSet<String> {
    let pinned_inputs: std::collections::HashMap<_, _> = head
        .input_hashes
        .iter()
        .filter(|(name, _)| {
            checks
                .get(*name)
                .and_then(|check| check.executor.as_ref())
                .and_then(|selector| selector.name.as_ref())
                .is_some()
        })
        .map(|(name, input)| (name.clone(), input.clone()))
        .collect();
    if pinned_inputs.is_empty() {
        return std::collections::HashSet::new();
    }
    let head = crate::execution::cache::HeadVerdictKeys {
        input_hashes: &pinned_inputs,
        ..head
    };
    let rows = crate::execution::checks::head_verdicts(
        db.clone(),
        project,
        checks,
        head,
        &std::collections::HashMap::new(),
    );
    match rows {
        Ok(rows) => rows
            .into_iter()
            .filter(|lane| {
                lane.row.failure_kind.as_deref()
                    == Some(CheckFailureKind::UnknownExecutorName.as_str())
            })
            .map(|lane| lane.row.check_name)
            .collect(),
        Err(error) => {
            log::warn!("turn-end checks: cannot read prior executor pin warnings: {error}");
            pinned_inputs.into_keys().collect()
        }
    }
}

fn review_executor_pin_warning(
    orch: &Orchestrator,
    check: Option<&crate::config::project_settings::CheckCommand>,
) -> Option<String> {
    crate::execution::checks::unknown_executor_name_warning(
        &orch.fleet,
        check.and_then(|check| check.executor.as_ref()),
    )
}

pub(crate) async fn review_infra_scopes(
    orch: &Orchestrator,
    project_id: &str,
    job_id: &str,
    commit: &str,
    repository: &str,
    workspace_policy: Option<&crate::config::project_settings::ExecutionProjectPolicy>,
    questions: &[crate::execution::checks::CheckPlacementQuestion],
) -> Vec<crate::execution::cache::InfraScopes> {
    crate::execution::checks::plan_infra_scopes(
        Some(orch),
        crate::execution::checks::InfraScopeInputs {
            project_id,
            job_id,
            commit_sha: commit,
            repository,
            workspace_policy,
            mutation_policy: crate::fleet::MutationPolicy::PureVerdict,
            work_class: crate::fleet::PlacementWorkClass::ReviewChecks,
        },
        questions,
    )
    .await
    .into_iter()
    .map(|scopes| crate::execution::cache::InfraScopes {
        lane_breaker: true,
        ..scopes
    })
    .collect()
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn hold_back_suppressed(
    db: &std::sync::Arc<LocalDb>,
    project_id: &str,
    tree_hash: &str,
    job_id: &str,
    commit: &str,
    plans: Vec<CheckPlan>,
    input_hashes: &std::collections::HashMap<String, String>,
    infra_scopes: &std::collections::HashMap<String, crate::execution::cache::InfraScopes>,
    unplaceable: &std::collections::HashSet<String>,
) -> (Vec<(CheckPlan, String)>, Vec<String>) {
    let mut to_run: Vec<(CheckPlan, String)> = Vec::new();
    let mut suppressed: Vec<String> = Vec::new();
    for plan in plans {
        let input_hash = input_hashes
            .get(&plan.name)
            .expect("every configured check is keyed at the sealed tree")
            .clone();
        if unplaceable.contains(&plan.name) {
            to_run.push((plan, input_hash));
            continue;
        }
        match crate::execution::cache::get_suppressed_check_result(
            db.clone(),
            project_id,
            &plan.name,
            &input_hash,
            &infra_scopes[&plan.name],
        ) {
            Ok(Some(bounded)) => {
                crate::execution::checks::record_suppressed_check(
                    db, tree_hash, job_id, commit, &plan.name, &bounded,
                );
                suppressed.push(plan.name.clone());
            }
            _ => to_run.push((plan, input_hash)),
        }
    }
    (to_run, suppressed)
}

#[doc(hidden)]
pub fn turn_check_fingerprint(tree_hash: &str, outcomes: &[CheckOutcome]) -> Option<String> {
    let tree_hash = normalized_salient(tree_hash)?;
    let canonical: Vec<(String, &str)> = actionable_lanes(outcomes)?
        .into_iter()
        .map(|(name, verdict, _)| (name, verdict))
        .collect();
    let payload =
        serde_json::to_vec(&(TURN_CHECK_FINGERPRINT_VERSION, tree_hash, canonical)).ok()?;
    Some(format!("sha256:{:x}", Sha256::digest(payload)))
}

fn actionable_lanes(
    outcomes: &[CheckOutcome],
) -> Option<Vec<(String, &'static str, &CheckOutcome)>> {
    if outcomes.is_empty() {
        return None;
    }
    let mut lanes = Vec::with_capacity(outcomes.len());
    for outcome in outcomes {
        let name = normalized_salient(&outcome.name)?;
        let verdict = if outcome.passed {
            if outcome.failure_kind.is_some() {
                return None;
            }
            "pass"
        } else if outcome.is_genuine_failure() {
            "fail"
        } else {
            continue;
        };
        lanes.push((name, verdict, outcome));
    }
    lanes.sort_by(|left, right| left.0.cmp(&right.0));
    Some(lanes)
}

const TURN_CHECK_NEWS_VERSION: &str = "turn-check-news-v1";

fn turn_check_news(outcomes: &[CheckOutcome]) -> Option<String> {
    type NewsLane<'a> = (String, &'a str, Option<Vec<(String, String)>>);
    let canonical: Vec<NewsLane<'_>> = actionable_lanes(outcomes)?
        .into_iter()
        .map(|(name, verdict, outcome)| {
            let failing = (verdict == "fail")
                .then(|| crate::execution::checks_base::failing_outcome_tests(outcome))
                .flatten()
                .map(|failures| {
                    let mut tests: Vec<(String, String)> = failures
                        .into_iter()
                        .map(|failure| (failure.name, failure.signature.unwrap_or_default()))
                        .collect();
                    tests.sort();
                    tests.dedup();
                    tests
                });
            (name, verdict, failing)
        })
        .collect();
    let payload = serde_json::to_vec(&(TURN_CHECK_NEWS_VERSION, canonical)).ok()?;
    Some(format!("sha256:{:x}", Sha256::digest(payload)))
}

#[doc(hidden)]
pub fn notice_wake(
    previous: Option<&TurnCheckNotice>,
    notice: &TurnCheckNotice,
) -> attention_push::Wake {
    let changed = match (
        previous.and_then(|previous| previous.news.as_deref()),
        notice.news.as_deref(),
    ) {
        (Some(previous), Some(current)) => previous != current,
        _ => true,
    };
    let recovered = previous.is_some_and(|previous| previous.red);
    if changed && (notice.red || recovered) {
        attention_push::Wake::Wake
    } else {
        attention_push::Wake::Passive
    }
}

#[doc(hidden)]
pub fn reports_fresh_infrastructure(outcomes: &[CheckOutcome]) -> bool {
    outcomes.iter().any(|outcome| {
        !outcome.passed
            && outcome.suppressed_after.is_none()
            && !outcome
                .failure_kind
                .is_some_and(CheckFailureKind::attempted_nothing)
            && outcome
                .failure_kind
                .is_some_and(CheckFailureKind::is_infrastructure)
    })
}

#[doc(hidden)]
pub fn short_id(job_id: &str) -> &str {
    &job_id[..job_id.len().min(8)]
}

pub async fn render_turn_end_checks_section(
    orch: &Orchestrator,
    job_id: &str,
    detail: PlacementDetail,
) -> Option<String> {
    if let Some(retired) = crate::execution::checks_status::node_retirement(orch, job_id).await {
        let statuses = crate::execution::checks_status::node_check_statuses(orch, job_id).await;
        let mut section = format_retired_checks_section(&retired, statuses.as_deref());
        if let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await {
            if let Ok(Some(evidence)) = db
                .query_text(
                    "SELECT a.branch_advance_reason FROM jobs j
                 JOIN turn_end_check_attempts a ON a.id=j.turn_end_check_attempt_id WHERE j.id=?1",
                    (job_id.to_string(),),
                )
                .await
            {
                if !evidence.is_empty() {
                    section.push_str(&evidence);
                    section.push('\n');
                }
            }
        }
        return Some(section);
    }
    let statuses = crate::execution::checks_status::node_check_statuses(orch, job_id).await;
    let live = orch.turn_end_check_runtime_status(job_id).is_some();
    let header = review_progress_header(orch, job_id).await;
    let quiet = move || async move {
        !live
            && !crate::execution::checks_status::has_recorded_wave(orch, job_id).await
            && orch.review_deferrals.unreviewed_for(job_id).is_none()
    };
    let Some(statuses) = statuses else {
        if quiet().await {
            return None;
        }
        return Some(format!(
            "\n### Systematic checks\n\n{header}\n\nCurrent lanes could not be read.\n"
        ));
    };
    if statuses.is_empty() && quiet().await {
        return None;
    }
    let full_account = match detail {
        PlacementDetail::Full => None,
        PlacementDetail::Summary => {
            match cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await {
                Ok(db) => cairn_core_base::jobs::queries::home_uri_for_job(&db, job_id)
                    .await
                    .ok()
                    .flatten()
                    .map(|home| format!("{home}/checks")),
                Err(_) => None,
            }
        }
    };
    let mut section = format_checks_section_under(
        Some(&header),
        &statuses,
        crate::execution::checks_status::WaveCadence::of(orch, job_id),
        full_account.as_deref(),
    )?;
    let failed: Vec<String> = statuses
        .iter()
        .filter(|lane| lane.state == crate::execution::checks_status::NodeCheckState::Failed)
        .map(|lane| lane.name.clone())
        .collect();
    for line in
        crate::orchestrator::base_advance::regenerate::failed_lane_lines(orch, job_id, &failed)
            .await
    {
        section.push_str(&format!("\n⚠️ {line}\n"));
    }
    Some(section)
}

#[doc(hidden)]
pub fn now_unix_ms() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}

fn wave_header(status: &crate::orchestrator::TurnEndCheckRuntimeStatus, now: u64) -> String {
    use cairn_core_base::duration::human_duration;
    let head = &status.plan.head[..status.plan.head.len().min(12)];
    let attempt = &status.attempt_id;
    match status.submitted_at_unix_ms {
        Some(at) => {
            let machine = status
                .board
                .as_ref()
                .and_then(CheckStatusBoard::executor)
                .map(|machine| format!(", on {machine}"))
                .unwrap_or_default();
            let unreported = if status.board.is_some() {
                ""
            } else {
                "\n\nFleet dispatch progress has not yet been reported."
            };
            format!(
                "Review wave for `{head}`: submitted {} ago (attempt `{attempt}`){machine}{unreported}",
                human_duration(now.saturating_sub(at))
            )
        }
        None => format!(
            "Review wave for `{head}`: planned {} ago, not yet submitted (attempt `{attempt}`)",
            human_duration(now.saturating_sub(status.planned_at_unix_ms))
        ),
    }
}

async fn review_progress_header(orch: &Orchestrator, job_id: &str) -> String {
    let runtime = orch.turn_end_check_runtime_status(job_id);
    let mut header = match runtime.as_ref() {
        Some(status) => wave_header(status, now_unix_ms()),
        None => latest_attempt_absence(orch, job_id).await,
    };
    if let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await {
        if let Some(runtime) = runtime.as_ref() {
            match db.query_text(
                "SELECT branch_advance_reason FROM turn_end_check_attempts WHERE id=?1 AND job_id=?2",
                (runtime.attempt_id.clone(), job_id.to_string()),
            ).await {
                Ok(Some(evidence)) if !evidence.is_empty() => {
                    header.push('\n');
                    header.push_str(&evidence);
                }
                Err(error) => header.push_str(&format!("\n\nBranch-advance evidence unreadable: {error}")),
                _ => {}
            }
        }
        if let Some(line) = recorded_wave_timing(&db, job_id)
            .await
            .as_ref()
            .and_then(wave_budget_line)
        {
            header.push_str("\n\n");
            header.push_str(&line);
        }
    }
    if let Some(unreviewed) = orch.review_deferrals.unreviewed_for(job_id) {
        let phase = if !orch.turn_end_checks_in_flight(job_id) {
            ReviewWaitPhase::NoWave
        } else {
            let attempt = match cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await
            {
                Ok(db) => current_turn_end_attempt(&db, job_id).await.ok().flatten(),
                Err(_) => None,
            };
            match attempt.as_ref().map(|attempt| attempt.state.as_str()) {
                Some("deferred") => ReviewWaitPhase::NodeWork,
                Some(_) => ReviewWaitPhase::Preparing,
                None => ReviewWaitPhase::Unknown,
            }
        };
        header.push_str("\n\n");
        header.push_str(&deferral_line(unreviewed.as_millis() as u64, phase));
    }
    header
}

#[derive(Clone, Copy)]
enum ReviewWaitPhase {
    NodeWork,
    Preparing,
    NoWave,
    Unknown,
}

fn deferral_line(unreviewed_ms: u64, phase: ReviewWaitPhase) -> String {
    use cairn_core_base::duration::human_duration;
    let progress = match phase {
        ReviewWaitPhase::NodeWork => "The active wave is deferring to this node's own work.",
        ReviewWaitPhase::Preparing => "A wave is active and preparing to request fleet work.",
        ReviewWaitPhase::Unknown => "A wave is active, but its current wait could not be read.",
        ReviewWaitPhase::NoWave => {
            "No review wave is spawned; this is not an active node-work deferral or a fleet capacity queue."
        }
    };
    format!(
        "Outstanding review wait: {} since node-work deferral began. {progress} \
         The {} ceiling releases node-work deferral; it does not guarantee fleet admission or \
         an available cell. Submitted lanes report their capacity and cell waits separately.",
        human_duration(unreviewed_ms),
        human_duration(WAVE_SETTLE_CEILING_MS)
    )
}

pub async fn turn_end_checks_absence(orch: &Orchestrator, job_id: &str) -> String {
    let header = review_progress_header(orch, job_id).await;
    if orch.turn_end_check_runtime_status(job_id).is_none() {
        if let Err(error) = crate::execution::cache::resolve_job_logical_head(orch, job_id).await {
            return format!(
                "No check results: the node's head could not be resolved ({error}).\n\n{header}"
            );
        }
    }
    header
}

async fn latest_attempt_absence(orch: &Orchestrator, job_id: &str) -> String {
    use cairn_core_base::duration::human_duration;
    if let Some(status) = orch.turn_end_check_runtime_status(job_id) {
        let plan = &status.plan;
        let review_applies = plan.applicable_names.iter().any(|name| {
            plan.checks.get(name).is_some_and(|check| {
                check.when == crate::config::project_settings::CheckWhen::Review
            })
        });
        if !review_applies {
            return "No review checks apply to this tree.".to_string();
        }
    }
    let db = match cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await {
        Ok(db) => db,
        Err(error) => {
            return format!("No check results: the node's database is unreadable ({error}).");
        }
    };
    match current_turn_end_attempt(&db, job_id).await {
        Ok(Some(attempt)) => {
            let age =
                human_duration(now_unix_ms().saturating_sub(attempt.updated_at.max(0) as u64));
            let reason = attempt
                .reason
                .as_deref()
                .map(|reason| format!(", {reason}"))
                .unwrap_or_default();
            if orch.turn_end_checks_in_flight(job_id) {
                format!(
                    "A turn-end wave is in flight (attempt `{}`, {} {age} ago{reason}); its lanes \
                     appear once it has planned.",
                    attempt.id, attempt.state
                )
            } else {
                format!(
                    "No review wave is active. Last turn-end attempt: {} {age} ago{reason}.",
                    attempt.state
                )
            }
        }
        Ok(None) => "No turn-end wave has run for this node yet.".to_string(),
        Err(error) => format!("No check results: the turn-end attempt is unreadable ({error})."),
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn format_checks_section(
    statuses: &[crate::execution::checks_status::NodeCheckStatus],
    cadence: crate::execution::checks_status::WaveCadence,
) -> Option<String> {
    format_checks_section_under(None, statuses, cadence, None)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlacementDetail {
    Full,
    Summary,
}

#[doc(hidden)]
pub fn format_checks_section_under(
    header: Option<&str>,
    statuses: &[crate::execution::checks_status::NodeCheckStatus],
    cadence: crate::execution::checks_status::WaveCadence,
    full_account: Option<&str>,
) -> Option<String> {
    if statuses.is_empty() && header.is_none() {
        return None;
    }
    let mut out = String::from("\n### Systematic checks\n\n");
    if let Some(header) = header {
        out.push_str(header);
        out.push_str("\n\n");
    }
    if statuses.is_empty() {
        out.push_str("No lanes are present in this projection.\n");
    } else {
        push_check_lines(&mut out, statuses, Some(cadence), full_account);
    }
    Some(out)
}

fn format_retired_checks_section(
    retired: &crate::execution::checks_status::RetiredNode,
    statuses: Option<&[crate::execution::checks_status::NodeCheckStatus]>,
) -> String {
    let outcome = &retired.outcome;
    let mut out = String::from("\n### Systematic checks\n\n");
    let Some(head) = retired.head() else {
        out.push_str(&format!(
            "This node was {outcome} before any review wave recorded a plan, so no lanes are \
             on record.\n"
        ));
        return out;
    };
    let head = &head[..head.len().min(12)];
    out.push_str(&format!(
        "This node was {outcome}. Its branch is retired, so these are the lanes its last \
         review wave planned for its head, `{head}`, each with what was recorded for it; \
         nothing will run them again.\n\n"
    ));
    match statuses {
        Some([]) => out.push_str("That wave planned no lanes.\n"),
        Some(statuses) => push_check_lines(&mut out, statuses, None, None),
        None => out.push_str("Its recorded lanes could not be read just now.\n"),
    }
    out
}

fn push_check_lines(
    out: &mut String,
    statuses: &[crate::execution::checks_status::NodeCheckStatus],
    cadence: Option<crate::execution::checks_status::WaveCadence>,
    full_account: Option<&str>,
) {
    use crate::execution::checks_status::{
        format_status_annotation, formatted_failure_names, lane_existence, unverified_words,
        LaneExistence, LaneProgress, NodeCheckState,
    };
    let now = now_unix_ms();
    let mut summarized = false;
    let mut progress_line = |progress: &LaneProgress| match full_account {
        Some(_) => {
            let summary = progress.summary(now);
            summarized |= summary != progress.describe(now);
            summary
        }
        None => progress.describe(now),
    };
    for status in statuses {
        let existence = lane_existence(status, cadence.unwrap_or_default());
        match existence {
            Some(LaneExistence::Died { kind })
                if kind == CheckFailureKind::UnknownExecutorName.as_str() =>
            {
                if let Some(annotation) = format_status_annotation(status) {
                    out.push_str(&format!("- ⚠ {}: {annotation}\n", status.name));
                }
                continue;
            }
            Some(LaneExistence::Died { .. }) => {
                let annotation = format_status_annotation(status)
                    .map(|a| format!(" \u{2014} {a}"))
                    .unwrap_or_default();
                out.push_str(&format!(
                    "- \u{2298} {}: died without a verdict{annotation}{}\n",
                    status.name,
                    status.citation_suffix()
                ));
                if let Some(detail) = status
                    .output_tail
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                {
                    out.push_str("\n```\n");
                    out.push_str(detail.trim_end());
                    out.push_str("\n```\n");
                }
                continue;
            }
            Some(LaneExistence::NoSelectableWork) => {
                out.push_str(&format!(
                    "- {}: not applicable: no selectable work for this diff\n",
                    status.name
                ));
                continue;
            }
            Some(LaneExistence::Breaker { after }) => {
                out.push_str(&format!(
                    "- \u{2298} {}: breaker \u{2014} not run after {after} consecutive \
                     infrastructure failures, no verdict\n",
                    status.name
                ));
                continue;
            }
            _ => {}
        }
        match status.state {
            NodeCheckState::Passed => {
                let annotation = format_status_annotation(status)
                    .map(|a| format!(" ({a})"))
                    .unwrap_or_default();
                out.push_str(&format!(
                    "- \u{2713} {}{annotation}{}\n",
                    status.name,
                    status.citation_suffix()
                ));
            }
            NodeCheckState::Unverified => {
                let words = unverified_words(format_status_annotation(status).as_deref());
                out.push_str(&format!(
                    "- ⚠ {}: {words}{}\n",
                    status.name,
                    status.citation_suffix()
                ));
                if let Some(findings) = &status.lint_findings {
                    for line in findings.lines(status.citation.as_deref()) {
                        out.push_str(&format!("  - {line}\n"));
                    }
                }
            }
            NodeCheckState::Failed => {
                let annotation = format_status_annotation(status)
                    .map(|a| format!(" \u{2014} {a}"))
                    .or_else(|| formatted_failure_names(status).map(|n| format!(" \u{2014} {n}")))
                    .unwrap_or_default();
                out.push_str(&format!(
                    "- \u{2717} {}{annotation}{}\n",
                    status.name,
                    status.citation_suffix()
                ));
                if let Some(attribution) = &status.base_attribution {
                    out.push_str(&format!("  - of these, {}\n", attribution.headline()));
                    for line in attribution.line_texts() {
                        out.push_str(&format!("  - {line}\n"));
                    }
                }
                if let Some(detail) = status
                    .output_tail
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                {
                    out.push_str("\n```\n");
                    out.push_str(detail.trim_end());
                    out.push_str("\n```\n");
                }
            }
            NodeCheckState::Running => {
                match &status.progress {
                    Some(progress) => {
                        out.push_str(&format!("- {}: {}\n", status.name, progress_line(progress)))
                    }
                    None => out.push_str(&format!("- {}: _running\u{2026}_\n", status.name)),
                }
                if let Some(tail) = status
                    .output_tail
                    .as_deref()
                    .filter(|t| !t.trim().is_empty())
                {
                    out.push_str("\n```\n");
                    out.push_str(tail.trim_end());
                    out.push_str("\n```\n");
                }
            }
            NodeCheckState::Pending
                if status.pin_bump_suite.is_some() && status.progress.is_none() =>
            {
                let detail = status
                    .notice
                    .as_deref()
                    .unwrap_or("no verdict recorded at this head");
                out.push_str(&format!("- {}: {detail}\n", status.name));
            }
            NodeCheckState::Pending => match (cadence, existence) {
                (None, _) => out.push_str(&format!(
                    "- {}: {}\n",
                    status.name,
                    status.state.settled_label()
                )),
                (Some(_), Some(LaneExistence::Absent)) => out.push_str(&format!(
                    "- {}: absent \u{2014} no lane has run it on this head\n",
                    status.name
                )),
                (Some(_), _) => match &status.progress {
                    Some(progress) => {
                        out.push_str(&format!("- {}: {}\n", status.name, progress_line(progress)))
                    }
                    None => out.push_str(&format!("- {}: pending\n", status.name)),
                },
            },
            NodeCheckState::NotApplicable
                if status.when == crate::config::project_settings::CheckWhen::Handoff.as_str()
                    && status.notice.is_some() =>
            {
                out.push_str(&format!(
                    "- {}: {}\n",
                    status.name,
                    status.notice.as_deref().unwrap_or_default()
                ));
            }
            NodeCheckState::NotApplicable
                if status.when == crate::config::project_settings::CheckWhen::Main.as_str() =>
            {
                out.push_str(&format!(
                    "- {}: main cadence only, not run on this branch\n",
                    status.name
                ));
            }
            NodeCheckState::NotApplicable => {
                out.push_str(&format!("- {}: not applicable\n", status.name));
            }
            NodeCheckState::Unsupported => {
                let notice = status.notice.as_deref().unwrap_or("needs a newer Cairn");
                out.push_str(&format!("- {}: {notice}\n", status.name));
            }
        }
    }
    if let (true, Some(uri)) = (summarized, full_account) {
        out.push_str(&format!(
            "\nPlacement waits are summarized; each lane's full placement account is at {uri}.\n"
        ));
    }
}

#[doc(hidden)]
pub struct JobCoords {
    #[doc(hidden)]
    pub project_id: String,
    #[doc(hidden)]
    pub repository_path: String,
    #[doc(hidden)]
    pub branch: String,
    #[doc(hidden)]
    pub base_branch: Option<String>,
    #[doc(hidden)]
    pub project_key: String,
    #[doc(hidden)]
    pub number: i32,
    #[doc(hidden)]
    pub exec_seq: i32,
    #[doc(hidden)]
    pub node_segment: String,
    #[doc(hidden)]
    pub parent_segment: Option<String>,
    #[doc(hidden)]
    pub is_workflow: bool,
}

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum TurnEndLaunch {
    Launch(Vec<(CheckPlan, String)>),
    Skip(TurnEndSkip),
}

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum TurnEndSkip {
    FullyCached,
    TreeMatchesBase(Vec<String>),
}

#[doc(hidden)]
pub fn turn_end_launch(
    uncached: Vec<(CheckPlan, String)>,
    tree_matches_base: bool,
    workspace: bool,
) -> TurnEndLaunch {
    if uncached.is_empty() {
        return TurnEndLaunch::Skip(TurnEndSkip::FullyCached);
    }
    if tree_matches_base && !workspace {
        return TurnEndLaunch::Skip(TurnEndSkip::TreeMatchesBase(
            uncached
                .into_iter()
                .map(|(plan, _)| plan.name)
                .collect::<Vec<_>>(),
        ));
    }
    TurnEndLaunch::Launch(uncached)
}

async fn capture_review_head(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    coords: &JobCoords,
    store: PathBuf,
) -> Result<crate::runs::branch::CapturedRevision, crate::runs::branch::RevisionCaptureError> {
    use crate::runs::branch::{
        capture_revision, resolve_own_branch_revision, BranchRefResolutionError, CapturePurpose,
        RevisionCaptureError,
    };
    let revision = resolve_own_branch_revision(orch, &coords.project_id, &coords.branch, job_id)
        .await
        .map_err(|diagnostic| {
            RevisionCaptureError::Resolution(BranchRefResolutionError::Unresolvable {
                requested: coords.branch.clone(),
                diagnostic,
            })
        })?;
    use crate::orchestrator::base_advance::preparation::CarryPolicy;
    let carry = match crate::orchestrator::lifecycle::job_has_handed_off(db, job_id).await {
        Ok(true) => CarryPolicy::WhenPatchChanges,
        Ok(false) => CarryPolicy::Always,
        Err(error) => {
            log::warn!(
                "turn-end checks for job {}: handoff unreadable ({error}); carrying as \
                     before handoff",
                short_id(job_id)
            );
            CarryPolicy::Always
        }
    };
    capture_revision(
        orch,
        revision,
        store,
        CapturePurpose::ReviewWave {
            job_id: job_id.to_string(),
            carry,
        },
    )
    .await
}

#[doc(hidden)]
pub fn checks_uri_for_job(coords: &JobCoords) -> String {
    match (coords.is_workflow, coords.parent_segment.as_deref()) {
        (true, _) => build_node_checks_uri(
            &coords.project_key,
            coords.number,
            coords.exec_seq,
            &coords.node_segment,
        ),
        (false, Some(parent)) => build_task_checks_uri(
            &coords.project_key,
            coords.number,
            coords.exec_seq,
            parent,
            &coords.node_segment,
        ),
        (false, None) => build_node_checks_uri(
            &coords.project_key,
            coords.number,
            coords.exec_seq,
            &coords.node_segment,
        ),
    }
}

pub(crate) async fn resolve_job_coords(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<JobCoords>, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT j.project_id, p.repo_path, j.branch, j.base_branch,
                            p.key, i.number, e.seq, j.uri_segment,
                            parent.uri_segment, j.agent_config_id
                     FROM jobs j
                     JOIN projects p ON p.id = j.project_id
                     JOIN issues i ON i.id = j.issue_id
                     JOIN executions e ON e.id = j.execution_id
                     LEFT JOIN jobs parent ON j.parent_job_id = parent.id
                     WHERE j.id = ?1 LIMIT 1",
                    (job_id.as_str(),),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let Some(branch) = row.opt_text(2)?.filter(|s| !s.is_empty()) else {
                return Ok(None);
            };
            Ok(Some(JobCoords {
                project_id: row.text(0)?,
                repository_path: row.text(1)?,
                branch,
                base_branch: row.opt_text(3)?.filter(|s| !s.is_empty()),
                project_key: row.text(4)?,
                number: row.i64(5)? as i32,
                exec_seq: row.i64(6)? as i32,
                node_segment: row.opt_text(7)?.unwrap_or_default(),
                parent_segment: row.opt_text(8)?,
                is_workflow: crate::execution::jobs::is_workflow_agent_config(
                    row.opt_text(9)?.as_deref(),
                ),
            }))
        })
    })
    .await
    .map_err(|e| format!("failed to resolve job coords: {e}"))
}

#[doc(hidden)]
pub fn turn_end_log_dir(orch: &Orchestrator, job_id: &str) -> PathBuf {
    orch.config_dir.join("turn-checks").join(job_id)
}

#[doc(hidden)]
pub use cairn_checks::board::ReviewDurabilityError;

#[doc(hidden)]
pub async fn turn_end_durability_errors(
    db: &LocalDb,
    job_id: &str,
) -> Result<Vec<ReviewDurabilityError>, String> {
    let job = job_id.to_string();
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, json_extract(plan_json, '$.durabilityErrors')
                     FROM turn_end_check_attempts WHERE job_id=?1
                     ORDER BY created_at, id",
                    (job.as_str(),),
                )
                .await?;
            let mut failures = Vec::new();
            while let Some(row) = rows.next().await? {
                let attempt = row.text(0)?;
                if let Some(json) = row.opt_text(1)? {
                    let mut wave_failures: Vec<ReviewDurabilityError> = serde_json::from_str(&json)
                        .map_err(|error| {
                            cairn_core_base::storage::DbError::Row(format!(
                                "review wave {attempt} has malformed durability errors: {error}"
                            ))
                        })?;
                    for failure in &mut wave_failures {
                        failure.error = format!("wave {attempt}: {}", failure.error);
                    }
                    failures.extend(wave_failures);
                }
            }
            Ok(failures)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn record_review_durability_error(
    db: &LocalDb,
    job_id: &str,
    attempt_id: &str,
    failure: ReviewDurabilityError,
) -> Result<(), String> {
    let json = serde_json::to_string(&failure).expect("durability error serializes");
    db.execute(
        "UPDATE turn_end_check_attempts
         SET plan_json=json_insert(
             json_set(COALESCE(plan_json, '{}'), '$.durabilityErrors',
                 json(COALESCE(json_extract(plan_json, '$.durabilityErrors'), '[]'))),
             '$.durabilityErrors[#]', json(?1))
         WHERE id=?2 AND job_id=?3",
        (json.as_str(), attempt_id, job_id),
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub type ReviewObservationWriter = std::sync::Arc<
    dyn Fn(
            std::sync::Arc<LocalDb>,
            crate::execution::cache::FreshCheckObservationWrite,
        ) -> Result<
            crate::execution::cache::HandleAttachment,
            crate::execution::cache::ObservationWriteError,
        > + Send
        + Sync,
>;
#[doc(hidden)]
pub type ReviewLogWriter = std::sync::Arc<dyn Fn(&Path, &str) -> Result<(), String> + Send + Sync>;

#[doc(hidden)]
pub fn guarded_review_log_write(
    orch: &Orchestrator,
    job_id: &str,
    attempt_id: &str,
    path: &Path,
    output: &str,
    writer: &ReviewLogWriter,
) -> Result<bool, String> {
    orch.with_current_review_log_generation(job_id, attempt_id, || writer(path, output))
        .transpose()
        .map(|written| written.is_some())
}

#[doc(hidden)]
pub type ReviewFaultWriter = std::sync::Arc<
    dyn Fn(
            std::sync::Arc<LocalDb>,
            String,
            String,
            ReviewDurabilityError,
        ) -> futures_util::future::BoxFuture<'static, Result<(), String>>
        + Send
        + Sync,
>;

#[doc(hidden)]
pub struct ReviewPersistenceSteps {
    pub observation: ReviewObservationWriter,
    pub log: ReviewLogWriter,
    pub fact: ReviewFaultWriter,
}

impl Default for ReviewPersistenceSteps {
    fn default() -> Self {
        Self {
            fact: std::sync::Arc::new(|db, job, attempt, failure| {
                Box::pin(async move {
                    record_review_durability_error(&db, &job, &attempt, failure).await
                })
            }),
            observation: std::sync::Arc::new(
                crate::execution::cache::record_fresh_check_observation,
            ),
            log: std::sync::Arc::new(|path, output| {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
                }
                std::fs::write(path, output).map_err(|error| error.to_string())
            }),
        }
    }
}

const PERSISTENCE_TASK_FAILED: &str = "review group persistence task failed: ";

#[doc(hidden)]
pub struct ReviewGroupRecorder {
    pub orch: Orchestrator,
    pub db: std::sync::Arc<LocalDb>,
    pub project_id: String,
    pub job_id: String,
    pub attempt_id: String,
    pub evaluated: String,
    pub governing_revision: cairn_config::project_source::ConfigRevision,
    pub tree_hash: String,
    pub plans: Vec<(CheckPlan, String)>,
    pub gates: GateLanes,
    pub sealed_coordinates: Vec<crate::execution::cache::SealedCheckCoordinate>,
    pub infra_scopes: Vec<crate::execution::cache::InfraScopes>,
    pub tool_use_id: String,
    pub board: CheckStatusBoard,
    pub log_dir: PathBuf,
    pub steps: ReviewPersistenceSteps,
    pub outcomes: std::sync::Mutex<std::collections::HashMap<usize, CheckOutcome>>,
}

impl ReviewGroupRecorder {
    #[doc(hidden)]
    pub fn callback(self: &std::sync::Arc<Self>) -> crate::execution::checks::CheckGroupCompletion {
        let recorder = self.clone();
        std::sync::Arc::new(move |results| {
            let results = results
                .iter()
                .map(|(&index, result)| {
                    let result = match result {
                        Ok(result) => Ok(crate::runs::batches::checks::CheckExecResult {
                            exit_code: result.exit_code,
                            output: result.output.clone(),
                            timed_out: result.timed_out,
                            duration_ms: result.duration_ms,
                            provenance: result.provenance.clone(),
                            unapplied_changes: result.unapplied_changes.clone(),
                            publication: result.publication.clone(),
                        }),
                        Err(error) => Err(error.clone()),
                    };
                    (index, result)
                })
                .collect::<crate::execution::checks::CheckGroupResults>();
            let mut indices = results.keys().copied().collect::<Vec<_>>();
            indices.sort_unstable();
            let recorder = recorder.clone();
            let recovery = recorder.clone();
            let recovery_indices = indices.clone();
            let completion = cairn_common::task::spawn(async move {
                let worker = recorder.clone();
                let worker_indices = indices.clone();
                let task = cairn_common::task::spawn(async move {
                    worker.record(worker_indices, results, true).await;
                });
                if let Err(error) = task.await {
                    recorder
                        .record_completion_failure(&indices, &error.to_string())
                        .await;
                }
            });
            Box::pin(async move {
                if let Err(error) = completion.await {
                    recovery
                        .record_completion_failure(&recovery_indices, &error.to_string())
                        .await;
                }
                recovery.unrecorded(&recovery_indices)
            })
        })
    }

    fn unrecorded(&self, indices: &[usize]) -> crate::execution::checks::CheckGroupUnrecorded {
        let outcomes = self
            .outcomes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        indices
            .iter()
            .copied()
            .filter(|index| {
                outcomes.get(index).is_none_or(|outcome| {
                    outcome.recorded.is_none()
                        && outcome.not_recorded.as_deref().is_some_and(|reason| {
                            reason.starts_with(crate::execution::checks::OBSERVATION_WRITE_FAILED)
                                || reason.starts_with(PERSISTENCE_TASK_FAILED)
                        })
                })
            })
            .collect()
    }

    fn show_fault(&self, failure: &ReviewDurabilityError) {
        let mut visible = failure.clone();
        visible.error = format!("wave {}: {}", self.attempt_id, visible.error);
        self.orch
            .remember_review_durability_error(&self.job_id, visible.clone());
        self.board.record_durability_error(visible);
        log::error!(target: "cairn::review_durability",
            "review wave {}, member {}, {} persistence: {}",
            self.attempt_id, failure.member, failure.step, failure.error);
    }

    #[doc(hidden)]
    pub async fn record_fault(&self, failure: ReviewDurabilityError) {
        self.show_fault(&failure);
        self.persist_fault(failure).await;
    }

    fn start_fault(
        self: &std::sync::Arc<Self>,
        failure: ReviewDurabilityError,
    ) -> (String, tokio::task::JoinHandle<()>) {
        self.show_fault(&failure);
        let member = failure.member.clone();
        let recorder = self.clone();
        (
            member,
            cairn_common::task::spawn(async move { recorder.persist_fault(failure).await }),
        )
    }

    async fn persist_fault(&self, failure: ReviewDurabilityError) {
        let fact_error = (self.steps.fact)(
            self.db.clone(),
            self.job_id.clone(),
            self.attempt_id.clone(),
            failure.clone(),
        )
        .await
        .err();
        if let Some(error) = fact_error {
            let fact_failure = ReviewDurabilityError {
                member: failure.member.clone(),
                step: "fact".into(),
                error: format!("wave {}: {error}", self.attempt_id),
            };
            self.orch
                .remember_review_durability_error(&self.job_id, fact_failure.clone());
            self.board.record_durability_error(fact_failure);
            log::error!(target: "cairn::review_durability",
                "review wave {}, member {}, fact persistence: {}",
                self.attempt_id, failure.member, error);
        }
    }

    async fn record_completion_failure(&self, indices: &[usize], error: &str) {
        for &index in indices {
            if self
                .outcomes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .contains_key(&index)
            {
                continue;
            }
            let member = self.plans[index].0.name.clone();
            self.record_fault(ReviewDurabilityError {
                member: member.clone(),
                step: "completion".into(),
                error: error.into(),
            })
            .await;
            let reason = format!("{PERSISTENCE_TASK_FAILED}{error}");
            self.board
                .transition(index, "unverified", Some(reason.clone()));
            self.outcomes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .entry(index)
                .or_insert(CheckOutcome {
                    left_running: None,
                    consumer_guard: None,
                    cancelled: None,
                    name: member,
                    passed: false,
                    exit_code: None,
                    failure_kind: Some(CheckFailureKind::Infrastructure),
                    parsed: None,
                    output_tail: reason.clone(),
                    cached: false,
                    duration_ms: 0,
                    suppressed_after: None,
                    recorded: None,
                    not_recorded: Some(reason),
                });
        }
        self.orch.invalidate_project_check_results(&self.project_id);
    }

    async fn record(
        self: &std::sync::Arc<Self>,
        indices: Vec<usize>,
        results: crate::execution::checks::CheckGroupResults,
        received: bool,
    ) {
        let received_members = results.len();
        let mut fault_tasks = Vec::new();
        let mut written_logs = 0;
        for (&index, result) in &results {
            let name = &self.plans[index].0.name;
            let output = match result {
                Ok(result) => result.output.clone(),
                Err(crate::execution::checks::CheckExecutionFailure::Substrate(failure)) => {
                    failure.diagnostic().to_string()
                }
                Err(
                    crate::execution::checks::CheckExecutionFailure::Process(error)
                    | crate::execution::checks::CheckExecutionFailure::UnknownExecutorName(error)
                    | crate::execution::checks::CheckExecutionFailure::BaseCompileHeld(error),
                ) => error.clone(),
                Err(error) => format!("{error:?}"),
            };
            let path = self
                .log_dir
                .join(format!("{}.log", sanitize_log_name(name)));
            match guarded_review_log_write(
                &self.orch,
                &self.job_id,
                &self.attempt_id,
                &path,
                &output,
                &self.steps.log,
            ) {
                Ok(true) => written_logs += 1,
                Ok(false) => {}
                Err(error) => fault_tasks.push(self.start_fault(ReviewDurabilityError {
                    member: name.clone(),
                    step: "log".into(),
                    error,
                })),
            }
        }
        let results = std::sync::Mutex::new(results);
        let mut outcomes = Vec::new();
        for &member_index in &indices {
            let mut completed = crate::execution::checks::run_planned_checks_selected(
                self.db.clone(),
                &self.project_id,
                crate::execution::checks::CheckRunCommit {
                    evaluated: &self.evaluated,
                    governing_revision: &self.governing_revision,
                },
                &self.tree_hash,
                &self.job_id,
                &self.plans,
                &self.sealed_coordinates,
                &self.infra_scopes,
                &self.tool_use_id,
                &CheckProducer::new(CheckConsumer::TurnEnd, &self.attempt_id),
                CheckExecMode::Shared,
                Some(&self.orch),
                Some(self.board.clone()),
                TURN_END_EFFECTIVE_ENV,
                received,
                Some(&[member_index]),
                self.steps.observation.as_ref(),
                |index, _, _| {
                    let result = results.lock().unwrap().remove(&index).unwrap_or_else(|| {
                        Err(crate::execution::checks::CheckExecutionFailure::substrate(
                            crate::execution::checks::SubstrateFailureShape::Result,
                            format!("missing review batch outcome for plan index {index}"),
                        ))
                    });
                    std::future::ready(result)
                },
                |_| {},
            )
            .await;
            let outcome = completed
                .pop()
                .expect("one selected member resolves one outcome");
            self.outcomes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(member_index, outcome.clone());
            if let Some(error) = outcome.not_recorded.as_deref().and_then(|reason| {
                reason.strip_prefix(crate::execution::checks::OBSERVATION_WRITE_FAILED)
            }) {
                fault_tasks.push(self.start_fault(ReviewDurabilityError {
                    member: outcome.name.clone(),
                    step: "observation".into(),
                    error: error.into(),
                }));
            }
            outcomes.push(outcome);
        }
        let failed_steps = fault_tasks.len();
        for (member, task) in fault_tasks {
            if let Err(error) = task.await {
                let failure = ReviewDurabilityError {
                    member,
                    step: "fact".into(),
                    error: format!("fact persistence worker failed: {error}"),
                };
                self.show_fault(&failure);
            }
        }
        if received {
            let members = outcomes
                .iter()
                .map(|outcome| outcome.name.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            let observations = outcomes
                .iter()
                .filter_map(|outcome| {
                    outcome
                        .recorded
                        .as_ref()
                        .map(|recorded| format!("{}={}", outcome.name, recorded.id))
                })
                .collect::<Vec<_>>()
                .join(", ");
            log::info!(target: "cairn::review_durability",
                "review wave {} for job {} at {}: group recording complete; members=[{}]; observations=[{}]; logs_written={}/{}; failed_steps={}",
                self.attempt_id, self.job_id, self.evaluated, members, observations,
                written_logs, received_members, failed_steps);
        }
        self.orch.invalidate_project_check_results(&self.project_id);
        let _ = self.orch.services.emitter.emit(
            "db-change",
            crate::notify::check_result_cache_db_change(
                "update",
                None,
                Some(&self.project_id),
                self.gates.any_of(&indices),
            ),
        );
    }
}

fn turn_end_log_path(orch: &Orchestrator, job_id: &str, check_name: &str) -> PathBuf {
    turn_end_log_dir(orch, job_id).join(format!("{}.log", sanitize_log_name(check_name)))
}

#[doc(hidden)]
pub fn sanitize_log_name(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

#[doc(hidden)]
pub fn prepare_log_dir(dir: &Path) {
    if let Err(error) = std::fs::create_dir_all(dir) {
        log::warn!(
            "could not prepare review log directory {}: {error}",
            dir.display()
        );
    }
}

pub(crate) fn read_turn_end_log_tail(
    orch: &Orchestrator,
    job_id: &str,
    check_name: &str,
) -> Option<String> {
    read_log_tail(&turn_end_log_path(orch, job_id, check_name), LOG_TAIL_CHARS)
}

#[doc(hidden)]
pub fn read_log_tail(path: &Path, max_chars: usize) -> Option<String> {
    if max_chars == 0 {
        return None;
    }
    let mut file = std::fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let max_bytes = max_chars.saturating_mul(4) as u64;
    let start = len.saturating_sub(max_bytes);
    file.seek(SeekFrom::Start(start)).ok()?;

    let mut bytes = Vec::with_capacity((len - start) as usize);
    file.read_to_end(&mut bytes).ok()?;
    let content = String::from_utf8_lossy(&bytes);
    let trimmed = content.trim_end();
    if trimmed.is_empty() {
        return None;
    }
    Some(tail(trimmed, max_chars))
}

fn tail(s: &str, max_chars: usize) -> String {
    let count = s.chars().count();
    if count <= max_chars {
        return s.to_string();
    }
    s.chars().skip(count - max_chars).collect()
}
