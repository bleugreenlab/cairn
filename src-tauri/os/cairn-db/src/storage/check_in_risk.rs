//! Turso storage for Check-In risk shadow evaluations, append-only counterfactual
//! outcome witnesses, and versioned joint calibrator specs (tenet #1547).

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::params;

/// Opaque primary key of a `check_in_risk_evaluations` row.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RiskRecordId(pub String);

impl RiskRecordId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Exact commit-pair idempotency key for a Check-In evaluation.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckInRiskKey {
    pub project_id: String,
    pub head_sha: String,
    pub base_commit_sha: String,
}

/// Non-key provenance attached to a Check-In evaluation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckInEvalMeta {
    pub queue_entry_id: Option<String>,
}

/// Target evaluation(s) to attach a verified outcome witness to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OutcomeTarget {
    RecordId(RiskRecordId),
    Key(CheckInRiskKey),
}

/// Lifecycle state of a `check_in_risk_evaluations` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckInEvalStatus {
    Pending,
    Complete,
    Failed,
}

impl CheckInEvalStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Complete => "complete",
            Self::Failed => "failed",
        }
    }

    pub fn parse(s: &str) -> DbResult<Self> {
        match s {
            "pending" => Ok(Self::Pending),
            "complete" => Ok(Self::Complete),
            "failed" => Ok(Self::Failed),
            other => Err(DbError::Row(format!(
                "unknown check_in_risk status: {other}"
            ))),
        }
    }
}

/// Disposition reason for non-training outcomes (excluded from single-PR calibration).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NonTrainingReason {
    MergeConflict,
    Infra,
    Unattributed,
    Flaky,
}

impl NonTrainingReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MergeConflict => "merge_conflict",
            Self::Infra => "infra",
            Self::Unattributed => "unattributed",
            Self::Flaky => "flaky",
        }
    }

    pub fn parse(s: &str) -> DbResult<Self> {
        match s {
            "merge_conflict" => Ok(Self::MergeConflict),
            "infra" => Ok(Self::Infra),
            "unattributed" => Ok(Self::Unattributed),
            "flaky" => Ok(Self::Flaky),
            other => Err(DbError::Row(format!(
                "unknown non_training_reason: {other}"
            ))),
        }
    }
}

/// Typed counterfactual outcome witness attached to a Check-In evaluation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OutcomeWitnessKind {
    TargetedBounce {
        crate_name: String,
        include_tests: bool,
        passed: bool,
    },
    SoloSuite {
        suite: String,
        passed: bool,
        exact_base_verified: bool,
        failure_codes: Vec<String>,
    },
    VerifiedPairwiseCollision {
        partner_record_id: RiskRecordId,
        suite: String,
        survivor_verified_observation_id: String,
    },
    NonTrainingDisposition {
        reason: NonTrainingReason,
    },
}

impl OutcomeWitnessKind {
    pub fn kind_str(&self) -> &'static str {
        match self {
            Self::TargetedBounce { .. } => "targeted_bounce",
            Self::SoloSuite { .. } => "solo_suite",
            Self::VerifiedPairwiseCollision { .. } => "verified_pairwise_collision",
            Self::NonTrainingDisposition { .. } => "non_training_disposition",
        }
    }
}

/// Input payload for `attach_outcome`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifiedOutcome {
    pub target: OutcomeTarget,
    pub witness_ref_id: String,
    pub witness: OutcomeWitnessKind,
    /// `check_result_observations.id` values (TEXT primary keys).
    pub evidence_observation_ids: Vec<String>,
}

/// Result of an idempotent `attach_outcome` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutcomeAttachDisposition {
    Inserted,
    AlreadyAttached,
}

/// Outcome of an idempotent pending-row creation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingEvalInsert {
    pub id: RiskRecordId,
    pub inserted: bool,
}

/// Input fields for creating a `pending` evaluation row.
#[derive(Debug, Clone)]
pub struct NewPendingEvaluation {
    pub key: CheckInRiskKey,
    pub evaluator_profile_id: String,
    pub meta: CheckInEvalMeta,
    pub preparer_version: String,
    pub calibrator_version: String,
    pub answerer_model: String,
    pub scoring_mode: String,
    pub created_at_ms: i64,
}

/// Completed evaluation payload written by the background shadow worker.
#[derive(Debug, Clone)]
pub struct CompletedEvaluationUpdate {
    pub id: RiskRecordId,
    pub calibrator_version: String,
    pub arm0_finding_count: i64,
    pub arm0_findings_json: String,
    pub p_compile: Option<f64>,
    pub p_lint: Option<f64>,
    pub p_test: Option<f64>,
    pub p_joint: Option<f64>,
    pub localized_crates_json: String,
    pub localized_files_json: String,
    pub modified_api_symbols_json: String,
    pub reverse_importer_crates_json: String,
    pub symbol_delta_json: Option<String>,
    pub scored_unit_count: i64,
    pub latency_ms: i64,
    pub cost_usd: Option<f64>,
    pub completed_at_ms: i64,
}

/// Stored row from `check_in_risk_evaluations`.
#[derive(Debug, Clone, PartialEq)]
pub struct CheckInRiskEvaluationRow {
    pub id: RiskRecordId,
    pub project_id: String,
    pub head_sha: String,
    pub base_commit_sha: String,
    pub evaluator_profile_id: String,
    pub queue_entry_id: Option<String>,
    pub status: CheckInEvalStatus,
    pub error_text: Option<String>,
    pub preparer_version: String,
    pub calibrator_version: String,
    pub answerer_model: String,
    pub scoring_mode: String,
    pub shadow_only: bool,
    pub arm0_finding_count: i64,
    pub arm0_findings_json: String,
    pub p_compile: Option<f64>,
    pub p_lint: Option<f64>,
    pub p_test: Option<f64>,
    pub p_joint: Option<f64>,
    pub localized_crates_json: String,
    pub localized_files_json: String,
    pub modified_api_symbols_json: String,
    pub reverse_importer_crates_json: String,
    pub symbol_delta_json: Option<String>,
    pub scored_unit_count: i64,
    pub latency_ms: Option<i64>,
    pub cost_usd: Option<f64>,
    pub created_at_ms: i64,
    pub completed_at_ms: Option<i64>,
}

/// Stored row from `check_in_risk_outcomes`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckInRiskOutcomeRow {
    pub id: String,
    pub project_id: String,
    pub risk_record_id: RiskRecordId,
    pub witness_kind: String,
    pub witness_ref_id: String,
    pub suite: Option<String>,
    pub passed: Option<bool>,
    pub exact_base_verified: Option<bool>,
    pub crate_name: Option<String>,
    pub include_tests: Option<bool>,
    pub partner_record_id: Option<RiskRecordId>,
    pub survivor_verified_observation_id: Option<String>,
    pub non_training_reason: Option<NonTrainingReason>,
    pub failure_codes_json: String,
    pub evidence_observation_ids_json: String,
    pub attached_at_ms: i64,
}

/// Stored row from `check_in_risk_calibrators`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckInRiskCalibratorRow {
    pub calibrator_version: String,
    pub answerer_model: String,
    pub preparer_version: String,
    pub spec_json: String,
    pub created_at_ms: i64,
    pub active: bool,
}

const EVAL_COLUMNS: &str = "id, project_id, head_sha, base_commit_sha, evaluator_profile_id, \
    queue_entry_id, status, error_text, preparer_version, calibrator_version, answerer_model, \
    scoring_mode, shadow_only, arm0_finding_count, arm0_findings_json, p_compile, p_lint, p_test, \
    p_joint, localized_crates_json, localized_files_json, modified_api_symbols_json, \
    reverse_importer_crates_json, symbol_delta_json, scored_unit_count, latency_ms, cost_usd, \
    created_at_ms, completed_at_ms";

fn row_to_eval(row: &crate::turso::Row) -> DbResult<CheckInRiskEvaluationRow> {
    Ok(CheckInRiskEvaluationRow {
        id: RiskRecordId(row.text(0)?),
        project_id: row.text(1)?,
        head_sha: row.text(2)?,
        base_commit_sha: row.text(3)?,
        evaluator_profile_id: row.text(4)?,
        queue_entry_id: row.opt_text(5)?,
        status: CheckInEvalStatus::parse(&row.text(6)?)?,
        error_text: row.opt_text(7)?,
        preparer_version: row.text(8)?,
        calibrator_version: row.text(9)?,
        answerer_model: row.text(10)?,
        scoring_mode: row.text(11)?,
        shadow_only: row.i64(12)? != 0,
        arm0_finding_count: row.i64(13)?,
        arm0_findings_json: row.text(14)?,
        p_compile: row.opt_f64(15)?,
        p_lint: row.opt_f64(16)?,
        p_test: row.opt_f64(17)?,
        p_joint: row.opt_f64(18)?,
        localized_crates_json: row.text(19)?,
        localized_files_json: row.text(20)?,
        modified_api_symbols_json: row.text(21)?,
        reverse_importer_crates_json: row.text(22)?,
        symbol_delta_json: row.opt_text(23)?,
        scored_unit_count: row.i64(24)?,
        latency_ms: row.opt_i64(25)?,
        cost_usd: row.opt_f64(26)?,
        created_at_ms: row.i64(27)?,
        completed_at_ms: row.opt_i64(28)?,
    })
}

const OUTCOME_COLUMNS: &str = "id, project_id, risk_record_id, witness_kind, witness_ref_id, \
    suite, passed, exact_base_verified, crate_name, include_tests, partner_record_id, \
    survivor_verified_observation_id, non_training_reason, failure_codes_json, \
    evidence_observation_ids_json, attached_at_ms";

fn row_to_outcome(row: &crate::turso::Row) -> DbResult<CheckInRiskOutcomeRow> {
    let reason = match row.opt_text(12)? {
        Some(r) => Some(NonTrainingReason::parse(&r)?),
        None => None,
    };
    Ok(CheckInRiskOutcomeRow {
        id: row.text(0)?,
        project_id: row.text(1)?,
        risk_record_id: RiskRecordId(row.text(2)?),
        witness_kind: row.text(3)?,
        witness_ref_id: row.text(4)?,
        suite: row.opt_text(5)?,
        passed: row.opt_i64(6)?.map(|v| v != 0),
        exact_base_verified: row.opt_i64(7)?.map(|v| v != 0),
        crate_name: row.opt_text(8)?,
        include_tests: row.opt_i64(9)?.map(|v| v != 0),
        partner_record_id: row.opt_text(10)?.map(RiskRecordId),
        survivor_verified_observation_id: row.opt_text(11)?,
        non_training_reason: reason,
        failure_codes_json: row.text(13)?,
        evidence_observation_ids_json: row.text(14)?,
        attached_at_ms: row.i64(15)?,
    })
}

/// Idempotently find or insert a `pending` Check-In risk evaluation row keyed by
/// `(project_id, head_sha, base_commit_sha, evaluator_profile_id)`.
///
/// Checks existence inside the write transaction before inserting so duplicate
/// calls never burn rowid allocations.
pub async fn get_or_insert_pending(
    db: &LocalDb,
    new_eval: NewPendingEvaluation,
) -> DbResult<PendingEvalInsert> {
    let existing = db
        .query_opt(
            "SELECT id FROM check_in_risk_evaluations \
             WHERE project_id = ?1 AND head_sha = ?2 AND base_commit_sha = ?3 AND evaluator_profile_id = ?4",
            params![
                new_eval.key.project_id.clone(),
                new_eval.key.head_sha.clone(),
                new_eval.key.base_commit_sha.clone(),
                new_eval.evaluator_profile_id.clone(),
            ],
            |row| row.text(0),
        )
        .await?;
    if let Some(id) = existing {
        return Ok(PendingEvalInsert {
            id: RiskRecordId(id),
            inserted: false,
        });
    }

    let id = Uuid::new_v4().to_string();
    db.write(move |conn| {
        let new_eval = new_eval.clone();
        let id = id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id FROM check_in_risk_evaluations \
                     WHERE project_id = ?1 AND head_sha = ?2 AND base_commit_sha = ?3 AND evaluator_profile_id = ?4",
                    params![
                        new_eval.key.project_id.clone(),
                        new_eval.key.head_sha.clone(),
                        new_eval.key.base_commit_sha.clone(),
                        new_eval.evaluator_profile_id.clone(),
                    ],
                )
                .await?;
            if let Some(row) = rows.next().await? {
                return Ok(PendingEvalInsert {
                    id: RiskRecordId(row.text(0)?),
                    inserted: false,
                });
            }

            conn.execute(
                "INSERT INTO check_in_risk_evaluations (
                    id, project_id, head_sha, base_commit_sha, evaluator_profile_id,
                    queue_entry_id, status, preparer_version, calibrator_version,
                    answerer_model, scoring_mode, shadow_only, created_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending', ?7, ?8, ?9, ?10, 1, ?11)",
                params![
                    id.clone(),
                    new_eval.key.project_id,
                    new_eval.key.head_sha,
                    new_eval.key.base_commit_sha,
                    new_eval.evaluator_profile_id,
                    new_eval.meta.queue_entry_id,
                    new_eval.preparer_version,
                    new_eval.calibrator_version,
                    new_eval.answerer_model,
                    new_eval.scoring_mode,
                    new_eval.created_at_ms,
                ],
            )
            .await?;

            Ok(PendingEvalInsert {
                id: RiskRecordId(id),
                inserted: true,
            })
        })
    })
    .await
}

/// Mark a pending evaluation `complete` with its Arm-0 findings, Rep S scores,
/// localization outputs, and `CheckInSymbolDelta`.
pub async fn mark_evaluation_complete(
    db: &LocalDb,
    update: CompletedEvaluationUpdate,
) -> DbResult<()> {
    db.execute(
        "UPDATE check_in_risk_evaluations SET
            status = 'complete',
            error_text = NULL,
            calibrator_version = ?2,
            arm0_finding_count = ?3,
            arm0_findings_json = ?4,
            p_compile = ?5,
            p_lint = ?6,
            p_test = ?7,
            p_joint = ?8,
            localized_crates_json = ?9,
            localized_files_json = ?10,
            modified_api_symbols_json = ?11,
            reverse_importer_crates_json = ?12,
            symbol_delta_json = ?13,
            scored_unit_count = ?14,
            latency_ms = ?15,
            cost_usd = ?16,
            completed_at_ms = ?17
         WHERE id = ?1",
        params![
            update.id.0,
            update.calibrator_version,
            update.arm0_finding_count,
            update.arm0_findings_json,
            update.p_compile,
            update.p_lint,
            update.p_test,
            update.p_joint,
            update.localized_crates_json,
            update.localized_files_json,
            update.modified_api_symbols_json,
            update.reverse_importer_crates_json,
            update.symbol_delta_json,
            update.scored_unit_count,
            update.latency_ms,
            update.cost_usd,
            update.completed_at_ms,
        ],
    )
    .await?;
    Ok(())
}

/// Mark a pending evaluation `failed` with its diagnostic error message (fail-open).
pub async fn mark_evaluation_failed(
    db: &LocalDb,
    id: &RiskRecordId,
    error_text: &str,
    completed_at_ms: i64,
) -> DbResult<()> {
    db.execute(
        "UPDATE check_in_risk_evaluations
         SET status = 'failed', error_text = ?2, completed_at_ms = ?3
         WHERE id = ?1",
        params![id.0.clone(), error_text.to_string(), completed_at_ms],
    )
    .await?;
    Ok(())
}

/// Fetch one evaluation by primary key.
pub async fn get_evaluation(
    db: &LocalDb,
    id: &RiskRecordId,
) -> DbResult<Option<CheckInRiskEvaluationRow>> {
    db.query_opt(
        format!("SELECT {EVAL_COLUMNS} FROM check_in_risk_evaluations WHERE id = ?1"),
        params![id.0.clone()],
        row_to_eval,
    )
    .await
}

/// Fetch all versioned evaluations for an exact `(project_id, head_sha, base_commit_sha)` key.
pub async fn list_evaluations_by_key(
    db: &LocalDb,
    key: &CheckInRiskKey,
) -> DbResult<Vec<CheckInRiskEvaluationRow>> {
    db.query_all(
        format!(
            "SELECT {EVAL_COLUMNS} FROM check_in_risk_evaluations \
             WHERE project_id = ?1 AND head_sha = ?2 AND base_commit_sha = ?3"
        ),
        params![
            key.project_id.clone(),
            key.head_sha.clone(),
            key.base_commit_sha.clone(),
        ],
        row_to_eval,
    )
    .await
}

/// Fetch evaluations tagged with a specific merge-queue entry provenance id.
pub async fn list_evaluations_by_queue_entry(
    db: &LocalDb,
    queue_entry_id: &str,
) -> DbResult<Vec<CheckInRiskEvaluationRow>> {
    db.query_all(
        format!(
            "SELECT {EVAL_COLUMNS} FROM check_in_risk_evaluations \
             WHERE queue_entry_id = ?1 AND queue_entry_id IS NOT NULL"
        ),
        params![queue_entry_id.to_string()],
        row_to_eval,
    )
    .await
}

/// Append a counterfactual outcome witness idempotently.
///
/// - When `outcome.target` is [`OutcomeTarget::Key`], attaches to every evaluation
///   row matching `(project_id, head_sha, base_commit_sha)`.
/// - When `outcome.witness` is [`OutcomeWitnessKind::VerifiedPairwiseCollision`],
///   writes symmetric witness rows for both `risk_record_id` and `partner_record_id`
///   inside the same transaction.
/// - Returns `Ok(None)` if no target evaluation record exists yet.
pub async fn attach_outcome(
    db: &LocalDb,
    outcome: VerifiedOutcome,
    attached_at_ms: i64,
) -> DbResult<Option<OutcomeAttachDisposition>> {
    let evidence_json = serde_json::to_string(&outcome.evidence_observation_ids)
        .map_err(|e| DbError::Row(format!("serializing evidence_observation_ids: {e}")))?;

    db.write(move |conn| {
        let outcome = outcome.clone();
        let evidence_json = evidence_json.clone();
        Box::pin(async move {
            let targets = resolve_outcome_targets(conn, &outcome.target).await?;
            if targets.is_empty() {
                return Ok(None);
            }

            // Validate pairwise collision symmetry invariants BEFORE inserting any row so
            // missing, cross-project, self-referential, ambiguous multi-profile, or
            // conflictingly reused witness_ref_id targets never leave orphaned or
            // asymmetric witness rows committed.
            let validated_partner_project: Option<String> = match &outcome.witness {
                OutcomeWitnessKind::VerifiedPairwiseCollision {
                    partner_record_id,
                    suite,
                    survivor_verified_observation_id,
                } => {
                    if targets.len() != 1 {
                        return Err(DbError::Row(format!(
                            "VerifiedPairwiseCollision requires a single target evaluation record (matched {})",
                            targets.len()
                        )));
                    }
                    let (ref target_id, ref target_project) = targets[0];
                    if partner_record_id == target_id {
                        return Err(DbError::Row(format!(
                            "VerifiedPairwiseCollision partner_record_id cannot equal target record {}",
                            target_id.0
                        )));
                    }
                    let partner_proj = fetch_eval_project(conn, partner_record_id)
                        .await?
                        .ok_or_else(|| {
                            DbError::Row(format!(
                                "VerifiedPairwiseCollision partner record not found: {}",
                                partner_record_id.0
                            ))
                        })?;
                    if partner_proj != *target_project {
                        return Err(DbError::Row(format!(
                            "VerifiedPairwiseCollision partner {} belongs to project '{}', expected '{}'",
                            partner_record_id.0, partner_proj, target_project
                        )));
                    }

                    // Check existing collision rows on BOTH sides before inserting anything so
                    // reusing a witness_ref_id for a different partner, suite, survivor
                    // observation, or evidence payload fails atomically rather than committing
                    // an asymmetric link or silently discarding updated evidence.
                    if let Some(ex) = fetch_existing_pairwise_collision(
                        conn,
                        target_id,
                        &outcome.witness_ref_id,
                    )
                    .await?
                    {
                        if ex.partner_record_id.as_deref() != Some(partner_record_id.as_str())
                            || ex.suite.as_deref() != Some(suite.as_str())
                            || ex.survivor_verified_observation_id.as_deref()
                                != Some(survivor_verified_observation_id.as_str())
                            || ex.evidence_observation_ids_json != evidence_json
                        {
                            return Err(DbError::Row(format!(
                                "VerifiedPairwiseCollision witness_ref_id '{}' on {} conflicts with existing pair (partner={:?}, suite={:?})",
                                outcome.witness_ref_id, target_id.0, ex.partner_record_id, ex.suite
                            )));
                        }
                    }
                    if let Some(ex) = fetch_existing_pairwise_collision(
                        conn,
                        partner_record_id,
                        &outcome.witness_ref_id,
                    )
                    .await?
                    {
                        if ex.partner_record_id.as_deref() != Some(target_id.as_str())
                            || ex.suite.as_deref() != Some(suite.as_str())
                            || ex.survivor_verified_observation_id.as_deref()
                                != Some(survivor_verified_observation_id.as_str())
                            || ex.evidence_observation_ids_json != evidence_json
                        {
                            return Err(DbError::Row(format!(
                                "VerifiedPairwiseCollision witness_ref_id '{}' on partner {} conflicts with existing pair (partner={:?}, suite={:?})",
                                outcome.witness_ref_id, partner_record_id.0, ex.partner_record_id, ex.suite
                            )));
                        }
                    }

                    Some(partner_proj)
                }
                _ => None,
            };

            let mut any_inserted = false;
            for (risk_record_id, project_id) in targets {
                let inserted = insert_outcome_row(
                    conn,
                    &project_id,
                    &risk_record_id,
                    &outcome.witness_ref_id,
                    &outcome.witness,
                    &evidence_json,
                    attached_at_ms,
                )
                .await?;
                any_inserted |= inserted;

                if let OutcomeWitnessKind::VerifiedPairwiseCollision {
                    ref partner_record_id,
                    ref suite,
                    ref survivor_verified_observation_id,
                } = outcome.witness
                {
                    let partner_proj = validated_partner_project
                        .as_deref()
                        .unwrap_or(project_id.as_str());
                    let symmetric_witness = OutcomeWitnessKind::VerifiedPairwiseCollision {
                        partner_record_id: risk_record_id.clone(),
                        suite: suite.clone(),
                        survivor_verified_observation_id: survivor_verified_observation_id.clone(),
                    };
                    let sym_inserted = insert_outcome_row(
                        conn,
                        partner_proj,
                        partner_record_id,
                        &outcome.witness_ref_id,
                        &symmetric_witness,
                        &evidence_json,
                        attached_at_ms,
                    )
                    .await?;
                    any_inserted |= sym_inserted;
                }
            }

            Ok(Some(if any_inserted {
                OutcomeAttachDisposition::Inserted
            } else {
                OutcomeAttachDisposition::AlreadyAttached
            }))
        })
    })
    .await
}

async fn resolve_outcome_targets(
    conn: &TrackedConnection,
    target: &OutcomeTarget,
) -> DbResult<Vec<(RiskRecordId, String)>> {
    let mut out = Vec::new();
    match target {
        OutcomeTarget::RecordId(id) => {
            if let Some(proj) = fetch_eval_project(conn, id).await? {
                out.push((id.clone(), proj));
            }
        }
        OutcomeTarget::Key(key) => {
            let mut rows = conn
                .query(
                    "SELECT id, project_id FROM check_in_risk_evaluations \
                     WHERE project_id = ?1 AND head_sha = ?2 AND base_commit_sha = ?3",
                    params![
                        key.project_id.clone(),
                        key.head_sha.clone(),
                        key.base_commit_sha.clone(),
                    ],
                )
                .await?;
            while let Some(row) = rows.next().await? {
                out.push((RiskRecordId(row.text(0)?), row.text(1)?));
            }
        }
    }
    Ok(out)
}

async fn fetch_eval_project(
    conn: &TrackedConnection,
    id: &RiskRecordId,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT project_id FROM check_in_risk_evaluations WHERE id = ?1",
            params![id.0.clone()],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(row.text(0)?)),
        None => Ok(None),
    }
}

struct ExistingPairwiseCollision {
    partner_record_id: Option<String>,
    suite: Option<String>,
    survivor_verified_observation_id: Option<String>,
    evidence_observation_ids_json: String,
}

async fn fetch_existing_pairwise_collision(
    conn: &TrackedConnection,
    risk_record_id: &RiskRecordId,
    witness_ref_id: &str,
) -> DbResult<Option<ExistingPairwiseCollision>> {
    let mut rows = conn
        .query(
            "SELECT partner_record_id, suite, survivor_verified_observation_id, evidence_observation_ids_json \
             FROM check_in_risk_outcomes \
             WHERE risk_record_id = ?1 AND witness_kind = 'verified_pairwise_collision' AND witness_ref_id = ?2",
            params![risk_record_id.0.clone(), witness_ref_id.to_string()],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(ExistingPairwiseCollision {
            partner_record_id: row.opt_text(0)?,
            suite: row.opt_text(1)?,
            survivor_verified_observation_id: row.opt_text(2)?,
            evidence_observation_ids_json: row.text(3)?,
        })),
        None => Ok(None),
    }
}

async fn insert_outcome_row(
    conn: &TrackedConnection,
    project_id: &str,
    risk_record_id: &RiskRecordId,
    witness_ref_id: &str,
    witness: &OutcomeWitnessKind,
    evidence_json: &str,
    attached_at_ms: i64,
) -> DbResult<bool> {
    let witness_kind = witness.kind_str();
    let mut existing = conn
        .query(
            "SELECT 1 FROM check_in_risk_outcomes \
             WHERE risk_record_id = ?1 AND witness_kind = ?2 AND witness_ref_id = ?3",
            params![
                risk_record_id.0.clone(),
                witness_kind.to_string(),
                witness_ref_id.to_string(),
            ],
        )
        .await?;
    if existing.next().await?.is_some() {
        return Ok(false);
    }

    let (
        suite,
        passed,
        exact_base_verified,
        crate_name,
        include_tests,
        partner_record_id,
        survivor_obs_id,
        non_training_reason,
        failure_codes_json,
    ) = match witness {
        OutcomeWitnessKind::TargetedBounce {
            crate_name,
            include_tests,
            passed,
        } => (
            None,
            Some(i64::from(*passed)),
            None,
            Some(crate_name.clone()),
            Some(i64::from(*include_tests)),
            None,
            None,
            None,
            "[]".to_string(),
        ),
        OutcomeWitnessKind::SoloSuite {
            suite,
            passed,
            exact_base_verified,
            failure_codes,
        } => {
            let codes_json = serde_json::to_string(failure_codes)
                .map_err(|e| DbError::Row(format!("serializing failure_codes: {e}")))?;
            (
                Some(suite.clone()),
                Some(i64::from(*passed)),
                Some(i64::from(*exact_base_verified)),
                None,
                None,
                None,
                None,
                None,
                codes_json,
            )
        }
        OutcomeWitnessKind::VerifiedPairwiseCollision {
            partner_record_id,
            suite,
            survivor_verified_observation_id,
        } => (
            Some(suite.clone()),
            None,
            None,
            None,
            None,
            Some(partner_record_id.0.clone()),
            Some(survivor_verified_observation_id.clone()),
            None,
            "[]".to_string(),
        ),
        OutcomeWitnessKind::NonTrainingDisposition { reason } => (
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(reason.as_str().to_string()),
            "[]".to_string(),
        ),
    };

    conn.execute(
        "INSERT INTO check_in_risk_outcomes (
            id, project_id, risk_record_id, witness_kind, witness_ref_id,
            suite, passed, exact_base_verified, crate_name, include_tests,
            partner_record_id, survivor_verified_observation_id, non_training_reason,
            failure_codes_json, evidence_observation_ids_json, attached_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
        params![
            Uuid::new_v4().to_string(),
            project_id.to_string(),
            risk_record_id.0.clone(),
            witness_kind.to_string(),
            witness_ref_id.to_string(),
            suite,
            passed,
            exact_base_verified,
            crate_name,
            include_tests,
            partner_record_id,
            survivor_obs_id,
            non_training_reason,
            failure_codes_json,
            evidence_json.to_string(),
            attached_at_ms,
        ],
    )
    .await?;

    Ok(true)
}

/// List all outcome witnesses attached to a single `RiskRecordId`.
pub async fn list_outcomes_for_record(
    db: &LocalDb,
    risk_record_id: &RiskRecordId,
) -> DbResult<Vec<CheckInRiskOutcomeRow>> {
    db.query_all(
        format!("SELECT {OUTCOME_COLUMNS} FROM check_in_risk_outcomes WHERE risk_record_id = ?1"),
        params![risk_record_id.0.clone()],
        row_to_outcome,
    )
    .await
}

/// List verified single-PR training witnesses (`witness_kind = 'solo_suite' AND exact_base_verified = 1`)
/// for a project, excluding pairwise collisions, bounces, and non-training dispositions.
pub async fn list_solo_training_outcomes(
    db: &LocalDb,
    project_id: &str,
) -> DbResult<Vec<CheckInRiskOutcomeRow>> {
    db.query_all(
        format!(
            "SELECT {OUTCOME_COLUMNS} FROM check_in_risk_outcomes \
             WHERE project_id = ?1 AND witness_kind = 'solo_suite' AND exact_base_verified = 1 \
             ORDER BY attached_at_ms DESC"
        ),
        params![project_id.to_string()],
        row_to_outcome,
    )
    .await
}

/// Store or update a versioned joint calibrator spec.
pub async fn upsert_calibrator(db: &LocalDb, row: CheckInRiskCalibratorRow) -> DbResult<()> {
    db.write(move |conn| {
        let row = row.clone();
        Box::pin(async move {
            let mut exists = conn
                .query(
                    "SELECT 1 FROM check_in_risk_calibrators WHERE calibrator_version = ?1",
                    params![row.calibrator_version.clone()],
                )
                .await?;
            if exists.next().await?.is_some() {
                conn.execute(
                    "UPDATE check_in_risk_calibrators
                     SET answerer_model = ?2, preparer_version = ?3, spec_json = ?4,
                         created_at_ms = ?5, active = ?6
                     WHERE calibrator_version = ?1",
                    params![
                        row.calibrator_version,
                        row.answerer_model,
                        row.preparer_version,
                        row.spec_json,
                        row.created_at_ms,
                        i64::from(row.active),
                    ],
                )
                .await?;
            } else {
                conn.execute(
                    "INSERT INTO check_in_risk_calibrators (
                        calibrator_version, answerer_model, preparer_version,
                        spec_json, created_at_ms, active
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        row.calibrator_version,
                        row.answerer_model,
                        row.preparer_version,
                        row.spec_json,
                        row.created_at_ms,
                        i64::from(row.active),
                    ],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

/// Fetch a joint calibrator spec by exact version identifier.
pub async fn get_calibrator(
    db: &LocalDb,
    calibrator_version: &str,
) -> DbResult<Option<CheckInRiskCalibratorRow>> {
    db.query_opt(
        "SELECT calibrator_version, answerer_model, preparer_version, spec_json, created_at_ms, active \
         FROM check_in_risk_calibrators WHERE calibrator_version = ?1",
        params![calibrator_version.to_string()],
        |row| {
            Ok(CheckInRiskCalibratorRow {
                calibrator_version: row.text(0)?,
                answerer_model: row.text(1)?,
                preparer_version: row.text(2)?,
                spec_json: row.text(3)?,
                created_at_ms: row.i64(4)?,
                active: row.i64(5)? != 0,
            })
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{migrated_test_db, plan_has_sort, query_plan, TEST_PROJECT_SQL};
    use crate::turso::Value;

    async fn db_with_project(name: &str) -> LocalDb {
        let db = migrated_test_db(name).await;
        db.execute_script(TEST_PROJECT_SQL).await.unwrap();
        db
    }

    fn sample_pending(profile: &str, head: &str, base: &str) -> NewPendingEvaluation {
        NewPendingEvaluation {
            key: CheckInRiskKey {
                project_id: "project".to_string(),
                head_sha: head.to_string(),
                base_commit_sha: base.to_string(),
            },
            evaluator_profile_id: profile.to_string(),
            meta: CheckInEvalMeta {
                queue_entry_id: Some("mq-entry-1".to_string()),
            },
            preparer_version: "rust-arm0-v1".to_string(),
            calibrator_version: "uncalibrated".to_string(),
            answerer_model: "openrouter/liquid/d1.3-ultra".to_string(),
            scoring_mode: "flagged-files-only".to_string(),
            created_at_ms: 1_700_000_000_000,
        }
    }

    #[tokio::test]
    async fn pending_insert_is_idempotent_and_versions_by_profile() {
        let db = db_with_project("check-in-risk-idempotent.db").await;

        let first = get_or_insert_pending(&db, sample_pending("profile-v1", "head1", "base1"))
            .await
            .unwrap();
        assert!(first.inserted);

        let second = get_or_insert_pending(&db, sample_pending("profile-v1", "head1", "base1"))
            .await
            .unwrap();
        assert!(!second.inserted);
        assert_eq!(first.id, second.id);

        // Swapping evaluator_profile_id inserts a new versioned row without overwriting history.
        let third = get_or_insert_pending(&db, sample_pending("profile-v2", "head1", "base1"))
            .await
            .unwrap();
        assert!(third.inserted);
        assert_ne!(first.id, third.id);

        let rows = list_evaluations_by_key(
            &db,
            &CheckInRiskKey {
                project_id: "project".to_string(),
                head_sha: "head1".to_string(),
                base_commit_sha: "base1".to_string(),
            },
        )
        .await
        .unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| r.shadow_only));

        // Transition one to complete and one to failed.
        mark_evaluation_complete(
            &db,
            CompletedEvaluationUpdate {
                id: first.id.clone(),
                calibrator_version: "uncalibrated".to_string(),
                arm0_finding_count: 3,
                arm0_findings_json: "[{\"code\":\"omission_struct_init\"}]".to_string(),
                p_compile: Some(0.82),
                p_lint: Some(0.15),
                p_test: Some(0.22),
                p_joint: None,
                localized_crates_json: "[]".to_string(),
                localized_files_json: "[]".to_string(),
                modified_api_symbols_json: "[]".to_string(),
                reverse_importer_crates_json: "[]".to_string(),
                symbol_delta_json: Some("{}".to_string()),
                scored_unit_count: 2,
                latency_ms: 840,
                cost_usd: Some(0.0014),
                completed_at_ms: 1_700_000_001_000,
            },
        )
        .await
        .unwrap();
        mark_evaluation_failed(&db, &third.id, "endpoint unreachable", 1_700_000_002_000)
            .await
            .unwrap();

        let done = get_evaluation(&db, &first.id).await.unwrap().unwrap();
        assert_eq!(done.status, CheckInEvalStatus::Complete);
        assert_eq!(done.p_compile, Some(0.82));
        assert_eq!(done.p_joint, None);
        assert_eq!(done.scored_unit_count, 2);

        let failed = get_evaluation(&db, &third.id).await.unwrap().unwrap();
        assert_eq!(failed.status, CheckInEvalStatus::Failed);
        assert_eq!(failed.error_text.as_deref(), Some("endpoint unreachable"));
    }

    #[tokio::test]
    async fn outcomes_are_append_only_idempotent_symmetric_and_training_isolated() {
        let db = db_with_project("check-in-risk-outcomes.db").await;

        let rec_a = get_or_insert_pending(&db, sample_pending("p1", "headA", "base1"))
            .await
            .unwrap()
            .id;
        let rec_b = get_or_insert_pending(&db, sample_pending("p1", "headB", "base1"))
            .await
            .unwrap()
            .id;

        // 1. Solo suite outcome + idempotent retry
        let solo_rust = VerifiedOutcome {
            target: OutcomeTarget::RecordId(rec_a.clone()),
            witness_ref_id: "obs-rust-1".to_string(),
            witness: OutcomeWitnessKind::SoloSuite {
                suite: "rust-tests".to_string(),
                passed: false,
                exact_base_verified: true,
                failure_codes: vec!["E0063".to_string()],
            },
            evidence_observation_ids: vec!["obs-rust-1".to_string()],
        };
        assert_eq!(
            attach_outcome(&db, solo_rust.clone(), 1000).await.unwrap(),
            Some(OutcomeAttachDisposition::Inserted)
        );
        assert_eq!(
            attach_outcome(&db, solo_rust, 1001).await.unwrap(),
            Some(OutcomeAttachDisposition::AlreadyAttached)
        );

        // 2. Second suite on same RiskRecordId accumulates cleanly
        let solo_lint = VerifiedOutcome {
            target: OutcomeTarget::RecordId(rec_a.clone()),
            witness_ref_id: "obs-lint-1".to_string(),
            witness: OutcomeWitnessKind::SoloSuite {
                suite: "rust-lint".to_string(),
                passed: true,
                exact_base_verified: true,
                failure_codes: vec![],
            },
            evidence_observation_ids: vec!["obs-lint-1".to_string()],
        };
        assert_eq!(
            attach_outcome(&db, solo_lint, 1002).await.unwrap(),
            Some(OutcomeAttachDisposition::Inserted)
        );

        // 3. TargetedBounce pass and fail
        for (idx, passed) in [(1, true), (2, false)] {
            let bounce = VerifiedOutcome {
                target: OutcomeTarget::RecordId(rec_a.clone()),
                witness_ref_id: format!("bounce-{idx}"),
                witness: OutcomeWitnessKind::TargetedBounce {
                    crate_name: "alpha".to_string(),
                    include_tests: idx == 2,
                    passed,
                },
                evidence_observation_ids: vec![format!("obs-bounce-{idx}")],
            };
            assert_eq!(
                attach_outcome(&db, bounce, 1003 + idx).await.unwrap(),
                Some(OutcomeAttachDisposition::Inserted)
            );
        }

        // 4. Symmetric VerifiedPairwiseCollision writes to both rec_a and rec_b
        let collision = VerifiedOutcome {
            target: OutcomeTarget::RecordId(rec_a.clone()),
            witness_ref_id: "batch-collision-99".to_string(),
            witness: OutcomeWitnessKind::VerifiedPairwiseCollision {
                partner_record_id: rec_b.clone(),
                suite: "rust-tests".to_string(),
                survivor_verified_observation_id: "obs-survivor-42".to_string(),
            },
            evidence_observation_ids: vec![
                "obs-batch-99".to_string(),
                "obs-survivor-42".to_string(),
            ],
        };
        assert_eq!(
            attach_outcome(&db, collision, 1010).await.unwrap(),
            Some(OutcomeAttachDisposition::Inserted)
        );

        // 5. NonTrainingDisposition on rec_b
        let non_train = VerifiedOutcome {
            target: OutcomeTarget::RecordId(rec_b.clone()),
            witness_ref_id: "disp-flake-1".to_string(),
            witness: OutcomeWitnessKind::NonTrainingDisposition {
                reason: NonTrainingReason::Flaky,
            },
            evidence_observation_ids: vec!["obs-flake-1".to_string()],
        };
        assert_eq!(
            attach_outcome(&db, non_train, 1011).await.unwrap(),
            Some(OutcomeAttachDisposition::Inserted)
        );

        let a_rows = list_outcomes_for_record(&db, &rec_a).await.unwrap();
        assert_eq!(a_rows.len(), 5);
        let b_rows = list_outcomes_for_record(&db, &rec_b).await.unwrap();
        assert_eq!(b_rows.len(), 2);
        assert!(b_rows.iter().any(|r| {
            r.witness_kind == "verified_pairwise_collision"
                && r.partner_record_id.as_ref() == Some(&rec_a)
                && r.survivor_verified_observation_id.as_deref() == Some("obs-survivor-42")
        }));

        // Training query returns ONLY solo_suite with exact_base_verified = 1 (never bounce/collision/non-training).
        let training = list_solo_training_outcomes(&db, "project").await.unwrap();
        assert_eq!(training.len(), 2);
        assert!(training.iter().all(|r| r.witness_kind == "solo_suite"));
    }

    #[tokio::test]
    async fn indexes_used_without_unexpected_sorts() {
        let db = db_with_project("check-in-risk-plans.db").await;

        let plan_key = query_plan(
            &db,
            "SELECT id FROM check_in_risk_evaluations WHERE project_id = ?1 AND head_sha = ?2 AND base_commit_sha = ?3",
            vec![
                Value::Text("project".into()),
                Value::Text("h1".into()),
                Value::Text("b1".into()),
            ],
        )
        .await;
        assert!(
            plan_key.contains("idx_check_in_risk_evals_key")
                || plan_key.contains("sqlite_autoindex_check_in_risk_evaluations"),
            "expected key index in plan: {plan_key}"
        );
        assert!(!plan_has_sort(&plan_key), "unexpected sort: {plan_key}");

        let plan_outcomes = query_plan(
            &db,
            "SELECT id FROM check_in_risk_outcomes WHERE risk_record_id = ?1",
            vec![Value::Text("r1".into())],
        )
        .await;
        assert!(
            plan_outcomes.contains("idx_check_in_risk_outcomes_record")
                || plan_outcomes.contains("sqlite_autoindex_check_in_risk_outcomes"),
            "expected record index in plan: {plan_outcomes}"
        );
        assert!(
            !plan_has_sort(&plan_outcomes),
            "unexpected sort: {plan_outcomes}"
        );
    }

    #[tokio::test]
    async fn pairwise_collision_rejects_missing_cross_project_and_ambiguous_targets_atomically() {
        let db = db_with_project("check-in-risk-pairwise-validation.db").await;
        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) \
             VALUES ('project2', 'default', 'Project2', 'project2', '/tmp/project2', 1, 1)",
            (),
        )
        .await
        .unwrap();

        let rec_a1 = get_or_insert_pending(&db, sample_pending("p1", "headA", "base1"))
            .await
            .unwrap()
            .id;
        let rec_a2 = get_or_insert_pending(&db, sample_pending("p2", "headA", "base1"))
            .await
            .unwrap()
            .id;
        let rec_b = get_or_insert_pending(&db, sample_pending("p1", "headB", "base1"))
            .await
            .unwrap()
            .id;
        let mut other_proj = sample_pending("p1", "headOther", "base1");
        other_proj.key.project_id = "project2".to_string();
        let rec_other_proj = get_or_insert_pending(&db, other_proj).await.unwrap().id;

        // 1. Missing partner leaves zero rows committed.
        let missing = VerifiedOutcome {
            target: OutcomeTarget::RecordId(rec_a1.clone()),
            witness_ref_id: "col-missing".to_string(),
            witness: OutcomeWitnessKind::VerifiedPairwiseCollision {
                partner_record_id: RiskRecordId("does-not-exist".to_string()),
                suite: "rust-tests".to_string(),
                survivor_verified_observation_id: "obs-1".to_string(),
            },
            evidence_observation_ids: vec!["obs-1".to_string()],
        };
        assert!(attach_outcome(&db, missing, 100).await.is_err());
        assert!(list_outcomes_for_record(&db, &rec_a1)
            .await
            .unwrap()
            .is_empty());

        // 2. Cross-project partner is rejected with zero rows committed.
        let cross_proj = VerifiedOutcome {
            target: OutcomeTarget::RecordId(rec_a1.clone()),
            witness_ref_id: "col-cross".to_string(),
            witness: OutcomeWitnessKind::VerifiedPairwiseCollision {
                partner_record_id: rec_other_proj.clone(),
                suite: "rust-tests".to_string(),
                survivor_verified_observation_id: "obs-2".to_string(),
            },
            evidence_observation_ids: vec!["obs-2".to_string()],
        };
        assert!(attach_outcome(&db, cross_proj, 101).await.is_err());
        assert!(list_outcomes_for_record(&db, &rec_a1)
            .await
            .unwrap()
            .is_empty());
        assert!(list_outcomes_for_record(&db, &rec_other_proj)
            .await
            .unwrap()
            .is_empty());

        // 3. Ambiguous multi-profile OutcomeTarget::Key is rejected cleanly.
        let ambiguous = VerifiedOutcome {
            target: OutcomeTarget::Key(CheckInRiskKey {
                project_id: "project".to_string(),
                head_sha: "headA".to_string(),
                base_commit_sha: "base1".to_string(),
            }),
            witness_ref_id: "col-ambig".to_string(),
            witness: OutcomeWitnessKind::VerifiedPairwiseCollision {
                partner_record_id: rec_b.clone(),
                suite: "rust-tests".to_string(),
                survivor_verified_observation_id: "obs-3".to_string(),
            },
            evidence_observation_ids: vec!["obs-3".to_string()],
        };
        assert!(attach_outcome(&db, ambiguous, 102).await.is_err());
        assert!(list_outcomes_for_record(&db, &rec_a1)
            .await
            .unwrap()
            .is_empty());
        assert!(list_outcomes_for_record(&db, &rec_a2)
            .await
            .unwrap()
            .is_empty());
        assert!(list_outcomes_for_record(&db, &rec_b)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn pairwise_collision_rejects_conflicting_witness_ref_reuse_but_allows_identical_retry() {
        let db = db_with_project("check-in-risk-pairwise-reuse.db").await;

        let rec_a = get_or_insert_pending(&db, sample_pending("p1", "headA", "base1"))
            .await
            .unwrap()
            .id;
        let rec_b = get_or_insert_pending(&db, sample_pending("p1", "headB", "base1"))
            .await
            .unwrap()
            .id;
        let rec_c = get_or_insert_pending(&db, sample_pending("p1", "headC", "base1"))
            .await
            .unwrap()
            .id;

        // 1. Attach A <-> B with witness_ref_id W.
        let ab = VerifiedOutcome {
            target: OutcomeTarget::RecordId(rec_a.clone()),
            witness_ref_id: "W".to_string(),
            witness: OutcomeWitnessKind::VerifiedPairwiseCollision {
                partner_record_id: rec_b.clone(),
                suite: "rust-tests".to_string(),
                survivor_verified_observation_id: "obs-surv-1".to_string(),
            },
            evidence_observation_ids: vec!["obs-batch-1".to_string()],
        };
        assert_eq!(
            attach_outcome(&db, ab.clone(), 200).await.unwrap(),
            Some(OutcomeAttachDisposition::Inserted)
        );

        // 2. Identical retry (both A -> B and symmetric B -> A) returns AlreadyAttached.
        assert_eq!(
            attach_outcome(&db, ab, 201).await.unwrap(),
            Some(OutcomeAttachDisposition::AlreadyAttached)
        );
        let ba = VerifiedOutcome {
            target: OutcomeTarget::RecordId(rec_b.clone()),
            witness_ref_id: "W".to_string(),
            witness: OutcomeWitnessKind::VerifiedPairwiseCollision {
                partner_record_id: rec_a.clone(),
                suite: "rust-tests".to_string(),
                survivor_verified_observation_id: "obs-surv-1".to_string(),
            },
            evidence_observation_ids: vec!["obs-batch-1".to_string()],
        };
        assert_eq!(
            attach_outcome(&db, ba, 202).await.unwrap(),
            Some(OutcomeAttachDisposition::AlreadyAttached)
        );

        // 3. Reusing W for A <-> C (or C <-> A) MUST fail atomically and leave C with zero rows
        //    and A still pointing exclusively to B.
        let ac = VerifiedOutcome {
            target: OutcomeTarget::RecordId(rec_a.clone()),
            witness_ref_id: "W".to_string(),
            witness: OutcomeWitnessKind::VerifiedPairwiseCollision {
                partner_record_id: rec_c.clone(),
                suite: "rust-tests".to_string(),
                survivor_verified_observation_id: "obs-surv-1".to_string(),
            },
            evidence_observation_ids: vec!["obs-batch-1".to_string()],
        };
        assert!(attach_outcome(&db, ac, 203).await.is_err());

        let ca = VerifiedOutcome {
            target: OutcomeTarget::RecordId(rec_c.clone()),
            witness_ref_id: "W".to_string(),
            witness: OutcomeWitnessKind::VerifiedPairwiseCollision {
                partner_record_id: rec_a.clone(),
                suite: "rust-tests".to_string(),
                survivor_verified_observation_id: "obs-surv-1".to_string(),
            },
            evidence_observation_ids: vec!["obs-batch-1".to_string()],
        };
        assert!(attach_outcome(&db, ca, 204).await.is_err());

        // 4. Retrying the SAME pair A <-> B (or B <-> A) under W with a changed
        //    evidence_observation_ids payload MUST fail rather than silently returning
        //    AlreadyAttached and discarding the new evidence.
        let ab_changed_evidence = VerifiedOutcome {
            target: OutcomeTarget::RecordId(rec_a.clone()),
            witness_ref_id: "W".to_string(),
            witness: OutcomeWitnessKind::VerifiedPairwiseCollision {
                partner_record_id: rec_b.clone(),
                suite: "rust-tests".to_string(),
                survivor_verified_observation_id: "obs-surv-1".to_string(),
            },
            evidence_observation_ids: vec!["obs-batch-2".to_string()],
        };
        assert!(attach_outcome(&db, ab_changed_evidence, 205).await.is_err());

        let ba_changed_evidence = VerifiedOutcome {
            target: OutcomeTarget::RecordId(rec_b.clone()),
            witness_ref_id: "W".to_string(),
            witness: OutcomeWitnessKind::VerifiedPairwiseCollision {
                partner_record_id: rec_a.clone(),
                suite: "rust-tests".to_string(),
                survivor_verified_observation_id: "obs-surv-1".to_string(),
            },
            evidence_observation_ids: vec!["obs-batch-1".to_string(), "obs-extra".to_string()],
        };
        assert!(attach_outcome(&db, ba_changed_evidence, 206).await.is_err());

        assert!(list_outcomes_for_record(&db, &rec_c)
            .await
            .unwrap()
            .is_empty());
        let a_rows = list_outcomes_for_record(&db, &rec_a).await.unwrap();
        assert_eq!(a_rows.len(), 1);
        assert_eq!(a_rows[0].partner_record_id.as_ref(), Some(&rec_b));
        assert_eq!(a_rows[0].evidence_observation_ids_json, "[\"obs-batch-1\"]");
        let b_rows = list_outcomes_for_record(&db, &rec_b).await.unwrap();
        assert_eq!(b_rows.len(), 1);
        assert_eq!(b_rows[0].partner_record_id.as_ref(), Some(&rec_a));
        assert_eq!(b_rows[0].evidence_observation_ids_json, "[\"obs-batch-1\"]");
    }
}
