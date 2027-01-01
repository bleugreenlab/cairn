use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::preparation::{
    demand_intent, live_branch_owner, load_relationship, prepare_branch, BusyReason,
    ConflictRecord, PreparationPurpose, PreparationRefusal, PreparationRequest, PreparedBranch,
    PreparedExport,
};
use super::{persist_reconcile_item, plan_resolution_carry, CarryPlan, ReconcileItemUpdate};
use crate::orchestrator::conflict_session::{
    self, AssessmentScope, ConflictSession, PendingReplayRequest, ReplayDecision, RestoreProof,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

#[doc(hidden)]
pub const EXPLICIT_REPLAY_BUDGET: Duration = Duration::from_secs(60);

#[doc(hidden)]
pub const EXPLICIT_STEP_MINIMUM: Duration = Duration::from_secs(1);

const REPLAY_ATTEMPTS: u32 = 3;

pub const REPEAT_REFUSED: &str = "repeat_refused";

pub const HEAL_REFUSED: &str = "ancestry_heal_refused";

pub const HEAL_REPEAT_REFUSED: &str = "heal_repeat_refused";

pub async fn request_branch_replay(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    branch: &str,
    expected_fingerprint: Option<&str>,
    take_committed_tip: bool,
    drop_incoming_reason: Option<&str>,
) -> Result<String, String> {
    request_branch_replay_with_withdrawal(
        orch,
        db,
        job_id,
        branch,
        expected_fingerprint,
        take_committed_tip,
        drop_incoming_reason,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn request_branch_replay_with_withdrawal(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    branch: &str,
    expected_fingerprint: Option<&str>,
    take_committed_tip: bool,
    drop_incoming_reason: Option<&str>,
    withdrawal: Option<cairn_core_base::jj::IntegrationWithdrawal>,
) -> Result<String, String> {
    replay(
        orch,
        db,
        &ExplicitReplay {
            job_id,
            branch,
            expected_fingerprint,
            take_committed_tip,
            drop_incoming_reason,
            withdrawal,
            budget: EXPLICIT_REPLAY_BUDGET,
            step_minimum: EXPLICIT_STEP_MINIMUM,
            recovered: None,
            increment_from: None,
        },
    )
    .await
}

pub fn integration_refusal_text(
    refusal: &cairn_core_base::jj::UnverifiedIntegration,
    head: &str,
    carry_fingerprint: Option<&str>,
) -> String {
    let mut payload = serde_json::json!({
        "action": "replay",
        "withdraw_integration": {
            "claims": refusal.claims,
            "expected_head": head,
        }
    });
    if let Some(fingerprint) = carry_fingerprint {
        payload["fingerprint"] = serde_json::json!(fingerprint);
        payload["resolution"] = serde_json::json!("take-committed-tip");
    }
    format!(
        "{refusal}. The branch is unchanged. Withdraw the listed records and replay:\n\n\x60\x60\x60\nwrite({{changes:[{{target:\"cairn:~/rebase\",mode:\"patch\",payload:{payload}}}]}})\n\x60\x60\x60\n\n\
         Review the paths above against the pre-replay head. The replay may restore base changes \
         there. Reapply any intentional differences in a separate commit after the replay."
    )
}

const INTEGRATION_REFUSAL: &str = "unverified_integration";

pub(super) async fn record_integration_refusal(
    db: &LocalDb,
    intent: &str,
    branch: &str,
    head: &str,
    refusal: &cairn_core_base::jj::UnverifiedIntegration,
) -> Result<(), String> {
    let encoded = serde_json::to_string(&(head, refusal)).map_err(|error| error.to_string())?;
    db.execute(
        "INSERT INTO jj_reconcile_items
            (intent_id, bookmark, observed_tip, status, updated_at, failure_kind, outcome_kind, integration_refusal_json)
         VALUES (?1, ?2, ?3, 'completed', unixepoch(), ?4, 'failed', ?5)
         ON CONFLICT(intent_id, bookmark) DO UPDATE SET observed_tip=excluded.observed_tip,
             updated_at=excluded.updated_at, integration_refusal_json=excluded.integration_refusal_json",
        (intent, branch, head, INTEGRATION_REFUSAL, encoded),
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub async fn latest_integration_refusal(
    db: &LocalDb,
    project: &str,
    store: &Path,
    branch: &str,
    head: &str,
) -> Result<Option<cairn_core_base::jj::UnverifiedIntegration>, String> {
    let key = (
        project.to_string(),
        store.to_string_lossy().into_owned(),
        branch.to_string(),
        head.to_string(),
    );
    let encoded = db
        .read(move |conn| {
            let key = key.clone();
            Box::pin(async move {
                let mut result = conn
                    .query(
                        "SELECT i.integration_refusal_json FROM jj_reconcile_items i
                 JOIN jj_reconcile_intents n ON n.id=i.intent_id
                 WHERE n.project_id=?1 AND n.store_path=?2 AND i.bookmark=?3
                   AND i.observed_tip=?4 AND i.integration_refusal_json IS NOT NULL
                   AND json_extract(i.integration_refusal_json,'$[0]')=?4
                 ORDER BY i.updated_at DESC LIMIT 1",
                        key,
                    )
                    .await?;
                result.next().await?.map(|row| row.text(0)).transpose()
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    encoded
        .map(|encoded| {
            serde_json::from_str::<(String, cairn_core_base::jj::UnverifiedIntegration)>(&encoded)
                .map(|(_, refusal)| refusal)
                .map_err(|error| error.to_string())
        })
        .transpose()
}

#[doc(hidden)]
pub struct ExplicitReplay<'a> {
    #[doc(hidden)]
    pub job_id: &'a str,
    #[doc(hidden)]
    pub branch: &'a str,
    #[doc(hidden)]
    pub expected_fingerprint: Option<&'a str>,
    #[doc(hidden)]
    pub take_committed_tip: bool,
    #[doc(hidden)]
    pub drop_incoming_reason: Option<&'a str>,
    #[doc(hidden)]
    pub withdrawal: Option<cairn_core_base::jj::IntegrationWithdrawal>,
    #[doc(hidden)]
    pub budget: Duration,
    #[doc(hidden)]
    pub step_minimum: Duration,
    #[doc(hidden)]
    pub recovered: Option<PendingReplayRequest>,
    #[doc(hidden)]
    pub increment_from: Option<&'a str>,
}

enum Settle {
    Served {
        base_branch: String,
        base_commit: String,
        record: Option<Verdict>,
    },
    Held,
    Closed {
        kind: &'static str,
    },
}

struct Verdict {
    outcome: &'static str,
    failure: Option<&'static str>,
    tip: Option<String>,
}

struct Budget {
    deadline: Instant,
    total: Duration,
    minimum: Duration,
    steps: std::sync::Mutex<Vec<BudgetStep>>,
    coordinate: std::sync::Mutex<Option<(String, String)>>,
    #[cfg(any(test, feature = "test-utils"))]
    elapsed_offset: std::sync::Mutex<Duration>,
}

struct BudgetStep {
    name: &'static str,
    elapsed: Duration,
    paths: Option<usize>,
    deterministic: Duration,
}

impl Budget {
    fn start(total: Duration, minimum: Duration) -> Self {
        Self {
            deadline: Instant::now() + total,
            total,
            minimum,
            steps: Default::default(),
            coordinate: Default::default(),
            #[cfg(any(test, feature = "test-utils"))]
            elapsed_offset: Default::default(),
        }
    }

    fn record(
        &self,
        name: &'static str,
        elapsed: Duration,
        paths: Option<usize>,
        deterministic: bool,
    ) {
        self.steps.lock().unwrap().push(BudgetStep {
            name,
            elapsed,
            paths,
            deterministic: if deterministic {
                elapsed
            } else {
                Duration::ZERO
            },
        });
    }

    fn record_assessment<T>(
        &self,
        name: &'static str,
        paths: usize,
        measured: &conflict_session::StoreAssessment<T>,
        proven: bool,
    ) {
        self.steps.lock().unwrap().push(BudgetStep {
            name,
            elapsed: measured.elapsed,
            paths: Some(paths),
            deterministic: if proven {
                measured.completed_work.unwrap_or_default()
            } else {
                Duration::ZERO
            },
        });
    }

    fn start_attempt(&self) {
        for step in self.steps.lock().unwrap().iter_mut() {
            step.deterministic = Duration::ZERO;
        }
        *self.coordinate.lock().unwrap() = None;
    }

    fn attribution(&self) -> String {
        let steps = self.steps.lock().unwrap();
        let mut details = steps
            .iter()
            .map(|step| {
                let paths = step
                    .paths
                    .map(|n| format!(" of {n} paths"))
                    .unwrap_or_default();
                format!(
                    "{}{paths} used {:.3}s",
                    step.name,
                    step.elapsed.as_secs_f64()
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        let measured = steps.iter().map(|step| step.elapsed).sum::<Duration>();
        let elapsed = (self.deadline - self.total).elapsed();
        let other = elapsed.saturating_sub(measured);
        if other >= Duration::from_millis(1) {
            if !details.is_empty() {
                details.push_str("; ");
            }
            details.push_str(&format!(
                "request setup, coordinate reads and acceptance used {:.3}s",
                other.as_secs_f64()
            ));
        }
        let deterministic = steps
            .iter()
            .map(|step| step.deterministic)
            .sum::<Duration>();
        let retry = if !deterministic.is_zero()
            && deterministic >= self.total.saturating_sub(self.minimum)
        {
            " Retrying with the same branch and base will time out again."
        } else {
            ""
        };
        if details.is_empty() {
            String::new()
        } else {
            format!(
                " Measured pre-rebase steps: {details} of the {:.1}s explicit budget.{retry}",
                self.total.as_secs_f64()
            )
        }
    }

    fn admit(&self, branch: &str, step: &str) -> Result<Duration, String> {
        let left = self.deadline.saturating_duration_since(Instant::now());
        #[cfg(any(test, feature = "test-utils"))]
        let left = left.saturating_sub(*self.elapsed_offset.lock().unwrap());
        if left < self.minimum {
            return Err(format!(
                "Explicit replay of `{branch}` stopped before {step}: its {total:.1}s explicit budget \
                 had {left:.3}s left, less than the {minimum:.3}s the step needs, so the step was \
                 not started. Nothing was installed and `{branch}` is unchanged. No automatic \
                 cooldown was recorded.{attribution}",
                attribution = self.attribution(),
                total = self.total.as_secs_f64(),
                left = left.as_secs_f64(),
                minimum = self.minimum.as_secs_f64(),
            ));
        }
        Ok(left)
    }
}

#[doc(hidden)]
pub async fn replay(
    orch: &Orchestrator,
    db: &LocalDb,
    ask: &ExplicitReplay<'_>,
) -> Result<String, String> {
    let mut receipt = ask.recovered.clone();
    let result = replay_attempt(orch, db, ask, &mut receipt).await;
    let header = match receipt.as_ref() {
        Some(request) => replay_receipt(db, request).await,
        None => "No replay request was minted; replay_request_id, intent id and served time are unavailable.".to_string(),
    };
    match result {
        Ok(answer) => Ok(format!("{header}\n\n{answer}")),
        Err(answer) => Err(format!("{header}\n\n{answer}")),
    }
}

#[doc(hidden)]
pub async fn replay_receipt(db: &LocalDb, request: &PendingReplayRequest) -> String {
    let (intent, bookmark, id) = (
        request.intent_id.clone(),
        request.bookmark.clone(),
        request.id.clone(),
    );
    let row = db
        .read(move |conn| {
            let (intent, bookmark, id) = (intent.clone(), bookmark.clone(), id.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT replay_served_at, replay_result_json FROM jj_reconcile_items
                 WHERE intent_id = ?1 AND bookmark = ?2 AND replay_request_id = ?3",
                        params![intent, bookmark, id],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some((row.opt_i64(0)?, row.opt_text(1)?))),
                    None => Ok(None),
                }
            })
        })
        .await;
    let (outcome, served) = match row {
        Ok(Some((served, result))) => {
            let outcome = if served.is_none() {
                "pending".to_string()
            } else if let Some(result) = result {
                match serde_json::from_str::<serde_json::Value>(&result) {
                    Ok(result) => {
                        let pass = &result["pass"];
                        let failure = pass["failure_kind"].as_str();
                        if failure == Some(cairn_core_base::jj::RECONCILE_TIMEOUT) {
                            "timed out".to_string()
                        } else {
                            pass["outcome_kind"]
                                .as_str()
                                .or(failure)
                                .unwrap_or("unknown")
                                .to_string()
                        }
                    }
                    Err(_) => "unknown (unreadable durable result)".to_string(),
                }
            } else {
                "superseded".to_string()
            };
            (
                outcome,
                served
                    .map(|time| format!("{time} (Unix seconds)"))
                    .unwrap_or_else(|| "not served".to_string()),
            )
        }
        Ok(None) => (
            "superseded (request row replaced or removed)".to_string(),
            "unavailable".to_string(),
        ),
        Err(_) => (
            "unknown (durable receipt could not be read)".to_string(),
            "unavailable".to_string(),
        ),
    };
    format!(
        "replay_request_id: `{}`; intent id: `{}`; outcome: {outcome}; served time: {served}.",
        request.id, request.intent_id
    )
}

async fn replay_attempt(
    orch: &Orchestrator,
    db: &LocalDb,
    ask: &ExplicitReplay<'_>,
    receipt: &mut Option<PendingReplayRequest>,
) -> Result<String, String> {
    let branch = ask.branch;
    let refuse = |text: String| async move {
        if let Some(recovered) = ask.recovered.as_ref() {
            if let Err(error) = conflict_session::close_replay_request(
                db,
                &recovered.id,
                &recovered.bookmark,
                "refused",
                &text,
            )
            .await
            {
                log::warn!("close replay request `{}`: {error}", recovered.id);
            }
        }
        text
    };
    let session = match request_session(db, branch, ask.recovered.as_ref()).await {
        Ok(session) => session,
        Err(error) => return Err(refuse(error).await),
    };
    if let Err(refusal) = refuse_sessionless_artifacts(branch, session.as_ref(), ask) {
        return Err(refuse(refusal).await);
    }
    if let (Some(session), Some(expected)) = (session.as_ref(), ask.expected_fingerprint) {
        let current = session.fingerprint();
        if expected != current {
            return Err(format!(
                "This rebase session has moved on: you named fingerprint `{expected}`, but it is \
                 now `{current}`. Re-read cairn:~/rebase and request the replay again."
            ));
        }
    }

    let mut project = match load_replay_project(db, ask.job_id).await {
        Ok(project) => project,
        Err(error) => return Err(refuse(error).await),
    };
    project.repo_path = match cairn_core_base::projects::crud::resolve_local_repo_path_and_key(
        &orch.db,
        &project.id,
    )
    .await
    {
        Ok((Some(path), _)) => path,
        Ok((None, _)) => {
            return Err(refuse(
                "Clone this team project's repository before requesting replay".to_string(),
            )
            .await)
        }
        Err(error) => return Err(refuse(error.to_string()).await),
    };
    let store =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&project.repo_path));
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let merge_mode = crate::orchestrator::catch_up::mode_for(db, &project.id, &store, branch)
        .await?
        .is_some();
    let budget = Budget::start(ask.budget, ask.step_minimum);
    let base_resolution_started = Instant::now();
    let preamble = match repoint_superseded_base(
        orch,
        db,
        &jj,
        &store,
        &project.id,
        ask,
        session.as_ref(),
        &budget,
    )
    .await
    {
        Ok(preamble) => preamble,
        Err(refusal) => return Err(refuse(refusal).await),
    };
    budget.record(
        "the base resolution (including lock waiting)",
        base_resolution_started.elapsed(),
        None,
        false,
    );
    let with_preamble = |text: String| format!("{preamble}{text}");
    let mut caveats: Vec<String> = Vec::new();
    let mut last_move = String::new();
    let mut marker = ask.recovered.clone();
    let (store_ref, project_ref) = (&store, &project.id);
    let budget_ref = &budget;
    let recovered = ask.recovered.is_some();
    let settle = move |marker: Option<PendingReplayRequest>, how: Settle, answer: String| {
        let store = store_ref.to_path_buf();
        let project_id = project_ref.clone();
        async move {
            if matches!(
                &how,
                Settle::Closed {
                    kind: "budget_exhausted_before_step"
                }
            ) {
                persist_budget_refusal(
                    db,
                    &orch.config_dir,
                    &project_id,
                    &store,
                    ask,
                    budget_ref,
                    merge_mode,
                    &answer,
                )
                .await;
            }
            if let Some(marker) = marker {
                let closed = matches!(how, Settle::Closed { .. });
                settle_marker(db, &project_id, &store, &marker, how, &answer).await;
                if closed && recovered && ask.increment_from.is_none() {
                    note_owner_closed(orch, db, ask.job_id, &marker, &answer);
                }
            }
            answer
        }
    };
    for attempt in 1..=REPLAY_ATTEMPTS {
        budget.start_attempt();
        let mut placed: Option<std::collections::BTreeSet<String>> = None;
        let carry = if ask.take_committed_tip {
            let Some(session) = request_session(db, branch, marker.as_ref()).await? else {
                let answer = with_preamble(format!(
                    "The rebase session this request resolves is no longer open on `{branch}`, \
                     so there is no conflict left for `take-committed-tip` to resolve. Re-read \
                     cairn:~/rebase before requesting again."
                ));
                return Err(settle(
                    marker,
                    Settle::Closed {
                        kind: "session_closed",
                    },
                    answer,
                )
                .await);
            };
            let planned = match plan_take_committed_tip(
                db,
                &orch.config_dir,
                &jj,
                &store,
                &project.id,
                ask,
                session,
                &budget,
                &mut caveats,
            )
            .await
            {
                Ok(planned) => planned,
                Err(PlanStop::Refused(refusal)) => {
                    let answer = with_preamble(refusal);
                    return Err(settle(marker, Settle::Closed { kind: "refused" }, answer).await);
                }
                Err(PlanStop::Answer(answer)) => {
                    let answer = with_preamble(with_caveats(answer, &caveats));
                    return Ok(settle(
                        marker,
                        Settle::Closed {
                            kind: "budget_exhausted_before_step",
                        },
                        answer,
                    )
                    .await);
                }
            };
            *budget.coordinate.lock().unwrap() = Some((
                planned.plan.carry.expected_pre_tip.clone(),
                planned.base.clone(),
            ));
            placed = Some(planned.placed.clone());
            if marker.is_none() {
                marker = Some(
                    accept(
                        db,
                        &project.id,
                        &store,
                        ask,
                        &planned.base_branch,
                        &planned.base,
                        &planned.plan.carry.expected_pre_tip,
                    )
                    .await
                    .map_err(with_preamble)?,
                );
            }
            if receipt.is_none() {
                *receipt = marker.clone();
            }
            Some(planned)
        } else {
            if marker.is_none() {
                let (base_branch, live, head) =
                    literal_coordinates(db, &orch.config_dir, &project.id, &store, ask)
                        .await
                        .map_err(with_preamble)?;
                let base = session_base_ahead(&store, session.as_ref(), &base_branch, &live, &head)
                    .await
                    .unwrap_or(live);
                *budget.coordinate.lock().unwrap() = Some((head.clone(), base.clone()));
                marker = Some(
                    accept(db, &project.id, &store, ask, &base_branch, &base, &head)
                        .await
                        .map_err(with_preamble)?,
                );
            }
            if receipt.is_none() {
                *receipt = marker.clone();
            }
            None
        };

        let compute_budget = match budget.admit(branch, "the rebase, export and ancestry heal") {
            Ok(left) => left,
            Err(answer) => {
                let answer = with_preamble(with_caveats(answer, &caveats));
                return Ok(settle(
                    marker,
                    Settle::Closed {
                        kind: "budget_exhausted_before_step",
                    },
                    answer,
                )
                .await);
            }
        };
        let mut request = PreparationRequest::new(
            project.id.clone(),
            branch,
            Some(ask.job_id.to_string()),
            PreparationPurpose::OwnerCommit,
        );
        request.explicit_replay = true;
        request.compute_budget = Some(compute_budget);
        request.lock_wait = compute_budget;
        request.deadline = Some(budget.deadline);
        request.explicit_cost = Some(super::replay_cost::ExplicitCost {
            started: budget.deadline - budget.total,
            budget: budget.total,
            take_committed_tip: ask.take_committed_tip,
            drop_incoming: ask.drop_incoming_reason.is_some(),
        });
        request.expected_head = ask
            .recovered
            .as_ref()
            .and_then(|recovered| recovered.requested_tip.clone());
        request.integration_withdrawal = ask.withdrawal.clone().map(Box::new);
        if let Some(withdrawal) = &ask.withdrawal {
            request.expected_head = Some(withdrawal.expected_head.clone());
        }
        let mut carry_refusals: Option<String> = None;
        if let Some(planned) = carry {
            if !planned.plan.refused.is_empty() {
                carry_refusals = Some(planned.plan.describe_refusals());
            }
            if planned.exact {
                request.exact_destination = Some(planned.base.clone());
            }
            request.carry_base = Some(planned.base);
            request.carry = Some(Arc::new(planned.plan.carry));
        }

        let preparation_started = Instant::now();
        let outcome = prepare_branch(orch, request).await;
        budget.record(
            "the branch preparation (reservation, capture, rebase, export and ancestry heal)",
            preparation_started.elapsed(),
            None,
            false,
        );
        let (answer, how) = match outcome {
            Ok(prepared) => {
                let answer = landed(db, branch, session.is_some(), &prepared, merge_mode).await;
                let how = Settle::Served {
                    base_branch: prepared.base_branch().to_string(),
                    base_commit: prepared.base_commit.clone(),
                    record: Some(Verdict {
                        outcome: if prepared.advanced && merge_mode {
                            "merged_clean"
                        } else if prepared.advanced {
                            "rebased_clean"
                        } else {
                            "silent"
                        },
                        failure: None,
                        tip: Some(prepared.head_after.clone()),
                    }),
                };
                if prepared.advanced && prepared.pinned_base {
                    let parent = marker.clone();
                    let mut out = preamble.clone();
                    out.push_str(&answer);
                    let answer = settle(marker, how, with_caveats(out, &caveats)).await;
                    let increment = increment_round(
                        orch,
                        db,
                        ask,
                        &store,
                        &project.id,
                        &prepared,
                        parent.as_ref(),
                        &budget,
                    )
                    .await;
                    return Ok(match increment {
                        Some(increment) => format!("{answer}\n\n{increment}"),
                        None => answer,
                    });
                }
                (answer, how)
            }
            Err(PreparationRefusal::Moved { what }) if ask.recovered.is_some() => {
                let answer = with_preamble(format!(
                    "`{branch}` moved since this replay request was accepted ({what}), so nothing \
                     was replayed. Request the replay again from the branch as it is now."
                ));
                return Ok(settle(marker, Settle::Closed { kind: "superseded" }, answer).await);
            }
            Err(PreparationRefusal::Moved { what }) if ask.take_committed_tip => {
                log::info!("explicit replay of `{branch}` (attempt {attempt}) re-plans: {what}");
                last_move = what;
                continue;
            }
            Err(PreparationRefusal::Conflict(conflict))
                if attempt < REPLAY_ATTEMPTS
                    && placed.as_ref().is_some_and(|placed| {
                        conflict.paths.iter().any(|path| !placed.contains(path))
                    }) =>
            {
                last_move = format!(
                    "the merge with `{}` at {} also conflicted in {}",
                    conflict.base_branch,
                    conflict.base_commit,
                    conflict.paths.join(", ")
                );
                log::info!(
                    "explicit replay of `{branch}` (attempt {attempt}) re-plans: {last_move}"
                );
                continue;
            }
            Err(refusal) => {
                let how = match &refusal {
                    PreparationRefusal::RepeatTimeout(_) => Settle::Closed {
                        kind: REPEAT_REFUSED,
                    },
                    PreparationRefusal::RepeatHealRefused(_) => Settle::Closed {
                        kind: HEAL_REPEAT_REFUSED,
                    },
                    PreparationRefusal::HealRefused { conflict, .. } => Settle::Served {
                        base_branch: conflict.base_branch.clone(),
                        base_commit: conflict.base_commit.clone(),
                        record: Some(Verdict {
                            outcome: "failed",
                            failure: Some(HEAL_REFUSED),
                            tip: Some(conflict.head.clone()),
                        }),
                    },
                    PreparationRefusal::Conflict(conflict) => Settle::Served {
                        base_branch: conflict.base_branch.clone(),
                        base_commit: conflict.base_commit.clone(),
                        record: None,
                    },
                    PreparationRefusal::TimedOut {
                        head,
                        base_branch,
                        base_commit,
                        ..
                    } => Settle::Served {
                        base_branch: base_branch.clone(),
                        base_commit: base_commit.clone(),
                        record: Some(Verdict {
                            outcome: "failed",
                            failure: Some(cairn_core_base::jj::RECONCILE_TIMEOUT),
                            tip: Some(head.clone()),
                        }),
                    },
                    PreparationRefusal::Busy(
                        BusyReason::RunBatch(_) | BusyReason::Regenerating(_),
                    ) => Settle::Held,
                    _ => Settle::Closed {
                        kind: "not_attempted",
                    },
                };
                match not_landed(branch, refusal, carry_refusals.as_deref(), ask) {
                    Ok(answer) => (answer, how),
                    Err(refusal) => {
                        let mut refusal = with_preamble(with_caveats(refusal, &caveats));
                        if matches!(how, Settle::Held) {
                            refusal.push_str(
                                "\n\nYour request is recorded. It is served on its own when that \
                                 batch ends, whether it completes or is cancelled, or at the \
                                 orchestrator's next start; you do not need to request it again.",
                            );
                        }
                        return Err(settle(marker, how, refusal).await);
                    }
                }
            }
        };
        let mut out = preamble.clone();
        out.push_str(&answer);
        return Ok(settle(marker, how, with_caveats(out, &caveats)).await);
    }
    let answer = with_preamble(format!(
        "`{branch}` did not settle across {REPLAY_ATTEMPTS} explicit replay attempts (last: \
         {last_move}), so the replay was not installed and `{branch}` is unchanged. Your content \
         resolution still stands; request the replay again once the branch is quiet."
    ));
    Err(settle(
        marker,
        Settle::Closed {
            kind: "not_attempted",
        },
        answer,
    )
    .await)
}

fn note_owner_closed(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    request: &PendingReplayRequest,
    reason: &str,
) {
    let Some(run_id) = crate::messages::delivery::latest_run_for_job(db, job_id) else {
        return;
    };
    let note = format!(
        "Your recorded replay request `{}` for `{}` could not be served when the batch holding \
         the branch ended: {reason}\n\nNothing was replayed. Request it again from \
         cairn:~/rebase.",
        request.id, request.bookmark
    );
    let key = format!("explicit-replay-closed:{}", request.id);
    if let Err(error) = crate::messages::delivery::queue_system_direct_once(
        orch,
        &run_id,
        &note,
        crate::messages::queued::DeliveryUrgency::Passive,
        &key,
    ) {
        log::warn!("note the closed replay request `{}`: {error}", request.id);
    }
}

async fn accept(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    ask: &ExplicitReplay<'_>,
    base_branch: &str,
    base: &str,
    tip: &str,
) -> Result<PendingReplayRequest, String> {
    conflict_session::queue_replay_with_withdrawal(
        db,
        project_id,
        store,
        base_branch,
        base,
        ask.branch,
        Some(tip),
        ask.take_committed_tip,
        ask.drop_incoming_reason,
        ask.withdrawal.as_ref(),
    )
    .await
    .map_err(|error| {
        format!("The replay request could not be recorded, so it was not accepted: {error}")
    })
}

async fn request_session(
    db: &LocalDb,
    branch: &str,
    accepted: Option<&PendingReplayRequest>,
) -> Result<Option<ConflictSession>, String> {
    let Some(accepted) = accepted else {
        return conflict_session::load_active_session(db, branch).await;
    };
    if let Some(session) = conflict_session::load_session_for_request(db, accepted).await? {
        return Ok(Some(session));
    }
    Ok(conflict_session::load_active_session(db, branch)
        .await?
        .filter(|session| session.destination_commit == accepted.destination_commit))
}

async fn session_base_ahead(
    store: &Path,
    session: Option<&ConflictSession>,
    base_branch: &str,
    live: &str,
    head: &str,
) -> Option<String> {
    let session = session?;
    let recorded = session.destination_commit.as_str();
    if session.target_branch != base_branch || recorded == live {
        return None;
    }
    let on_base = cairn_vcs::history::contains(store, recorded, live)
        .await
        .ok()?;
    let landed = cairn_vcs::history::contains(store, recorded, head)
        .await
        .ok()?;
    (on_base && !landed).then(|| recorded.to_string())
}

async fn literal_coordinates(
    db: &LocalDb,
    home: &Path,
    project_id: &str,
    store: &Path,
    ask: &ExplicitReplay<'_>,
) -> Result<(String, String, String), String> {
    let relationship = load_relationship(db, home, project_id, ask.branch, Some(ask.job_id), None)
        .await
        .map_err(|refusal| refusal.to_string())?;
    let resolve = |name: String| async move {
        cairn_vcs::resolve_coordinate(store, &name)
            .await
            .map_err(|error| format!("`{name}` could not be resolved: {error}"))
    };
    let base = resolve(relationship.base_branch.clone()).await?;
    let head = resolve(ask.branch.to_string()).await?;
    Ok((relationship.base_branch, base, head))
}

async fn settle_marker(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    marker: &PendingReplayRequest,
    how: Settle,
    answer: &str,
) {
    let branch = marker.bookmark.as_str();
    match how {
        Settle::Held => {}
        Settle::Closed { kind } => {
            if let Err(error) =
                conflict_session::close_replay_request(db, &marker.id, branch, kind, answer).await
            {
                log::warn!(
                    "close replay request `{}` for `{branch}`: {error}",
                    marker.id
                );
            }
        }
        Settle::Served {
            base_branch,
            base_commit,
            record,
        } => {
            let serving = match demand_intent(
                db,
                project_id,
                store,
                &base_branch,
                &base_commit,
                PreparationPurpose::OwnerCommit,
            )
            .await
            {
                Ok(intent) => intent,
                Err(refusal) => {
                    let reason = format!(
                        "the verdict on `{base_branch}` at {base_commit} could not be recorded \
                         on its coordinate ({refusal}); the request stays pending"
                    );
                    log::warn!("replay request `{}` for `{branch}`: {reason}", marker.id);
                    if let Err(error) =
                        conflict_session::note_replay_request(db, marker, &reason).await
                    {
                        log::warn!("note replay request `{}`: {error}", marker.id);
                    }
                    return;
                }
            };
            if let Some(verdict) = record {
                if let Err(error) = persist_reconcile_item(
                    db,
                    ReconcileItemUpdate {
                        intent_id: &serving,
                        bookmark: branch,
                        observed_tip: verdict.tip.as_deref(),
                        status: "completed",
                        failure_kind: verdict.failure,
                        outcome_kind: Some(verdict.outcome),
                        fingerprint: None,
                        diagnostic: Some(answer),
                    },
                )
                .await
                {
                    log::warn!(
                        "record the verdict of replay request `{}`: {error}",
                        marker.id
                    );
                    return;
                }
            }
            if let Err(error) =
                conflict_session::mark_replay_request_served(db, marker, &serving).await
            {
                log::warn!(
                    "serve replay request `{}` for `{branch}`: {error}",
                    marker.id
                );
            }
        }
    }
}

pub async fn serve_pending_replay_requests(orch: &Orchestrator, only: Option<(&Path, &str)>) {
    let (mut served, mut closed, mut held) = (0usize, 0usize, 0usize);
    for db in orch.db.all_dbs().await {
        let (s, c, h) = serve_in(orch, &db, only, EXPLICIT_REPLAY_BUDGET).await;
        (served, closed, held) = (served + s, closed + c, held + h);
    }
    if served + closed + held > 0 {
        log::info!(
            "explicit replay recovery: {served} served, {closed} closed (superseded, ownerless or \
             malformed), {held} left held"
        );
    }
}

async fn serve_in(
    orch: &Orchestrator,
    db: &LocalDb,
    only: Option<(&Path, &str)>,
    budget: Duration,
) -> (usize, usize, usize) {
    let listed = match conflict_session::list_pending_replay_requests(db).await {
        Ok(listed) => listed,
        Err(error) => {
            log::warn!("explicit replay recovery could not list requests: {error}");
            return (0, 0, 0);
        }
    };
    let only = match only {
        Some((store, bookmark)) => match super::preparation::journal_store_key(store) {
            Ok(key) => Some((key, bookmark)),
            Err(error) => {
                log::warn!("explicit replay recovery of `{bookmark}`: {error}");
                return (0, 0, 0);
            }
        },
        None => None,
    };
    let (mut served, mut closed, mut held) = (0usize, 0usize, 0usize);
    for listed in listed {
        let store_key = match super::preparation::journal_store_key(Path::new(&listed.store_path)) {
            Ok(key) => key,
            Err(error) => {
                log::warn!(
                    "explicit replay recovery of `{}`: {error}; left pending",
                    listed.bookmark
                );
                continue;
            }
        };
        if let Some((key, bookmark)) = &only {
            if listed.bookmark != *bookmark || store_key != *key {
                continue;
            }
        }
        let Some(_claim) = ServingClaim::take(&store_key, &listed.bookmark) else {
            continue;
        };
        match conflict_session::load_pending_replay_request(
            db,
            Path::new(&listed.store_path),
            &listed.bookmark,
        )
        .await
        {
            Ok(Some(current)) if current.id == listed.id => {}
            Ok(_) => continue,
            Err(_) if listed.request.is_err() => {}
            Err(error) => {
                log::warn!("explicit replay recovery of `{}`: {error}", listed.bookmark);
                continue;
            }
        }
        let mut request = match listed.request.clone() {
            Ok(request) => request,
            Err(reason) => {
                close_request(db, &listed.id, &listed.bookmark, "malformed", &reason).await;
                closed += 1;
                continue;
            }
        };
        loop {
            match serve_one(orch, db, &request, budget).await {
                ServeOutcome::Served => served += 1,
                ServeOutcome::Held => {
                    held += 1;
                    break;
                }
                ServeOutcome::Closed => {
                    closed += 1;
                    break;
                }
                ServeOutcome::Skipped => break,
            }
            match conflict_session::load_pending_replay_request(
                db,
                Path::new(&request.store_path),
                &request.bookmark,
            )
            .await
            {
                Ok(Some(child)) if child.parent_request_id.as_deref() == Some(&request.id) => {
                    request = child;
                }
                _ => break,
            }
        }
    }
    (served, closed, held)
}

enum ServeOutcome {
    Served,
    Held,
    Closed,
    Skipped,
}

async fn close_request(db: &LocalDb, id: &str, bookmark: &str, kind: &str, reason: &str) {
    log::info!("explicit replay recovery closed `{id}` for `{bookmark}`: {reason}");
    if let Err(error) = conflict_session::close_replay_request(db, id, bookmark, kind, reason).await
    {
        log::warn!("close replay request `{id}`: {error}");
    }
}

async fn serve_one(
    orch: &Orchestrator,
    db: &LocalDb,
    request: &PendingReplayRequest,
    budget: Duration,
) -> ServeOutcome {
    let close_noted = |kind: &'static str, reason: String, owner: String| async move {
        close_request(db, &request.id, &request.bookmark, kind, &reason).await;
        note_owner_closed(orch, db, &owner, request, &reason);
    };
    let owner = match live_branch_owner(db, &request.project_id, &request.bookmark).await {
        Ok(Some(owner)) => owner,
        Ok(None) => {
            close_request(
                db,
                &request.id,
                &request.bookmark,
                "no_owner",
                &format!("no live job owns `{}` any more", request.bookmark),
            )
            .await;
            return ServeOutcome::Closed;
        }
        Err(error) => {
            log::warn!(
                "explicit replay recovery: owner of `{}`: {error}",
                request.bookmark
            );
            return ServeOutcome::Skipped;
        }
    };
    let store = Path::new(&request.store_path);
    let head = match cairn_vcs::resolve_coordinate(store, &request.bookmark).await {
        Ok(head) => head,
        Err(error) => {
            close_noted(
                "superseded",
                format!("`{}` could not be resolved: {error}", request.bookmark),
                owner,
            )
            .await;
            return ServeOutcome::Closed;
        }
    };
    if request.requested_tip.as_deref() != Some(head.as_str()) {
        let reason = format!(
            "`{}` moved from {} to {head} since this replay request was accepted; nothing was \
             replayed. Request the replay again from the branch as it is now.",
            request.bookmark,
            request
                .requested_tip
                .as_deref()
                .unwrap_or("an unrecorded tip")
        );
        close_noted("superseded", reason, owner).await;
        return ServeOutcome::Closed;
    }
    let landed_base = match request.parent_request_id.as_deref() {
        Some(parent) => conflict_session::replay_request_destination(db, parent)
            .await
            .unwrap_or_else(|error| {
                log::warn!("explicit replay recovery: {error}");
                None
            }),
        None => None,
    };
    let answer = replay(
        orch,
        db,
        &ExplicitReplay {
            job_id: &owner,
            branch: &request.bookmark,
            expected_fingerprint: None,
            take_committed_tip: request.take_committed_tip,
            drop_incoming_reason: request.drop_incoming_reason.as_deref(),
            withdrawal: request.withdrawal.clone(),
            budget,
            step_minimum: EXPLICIT_STEP_MINIMUM,
            recovered: Some(request.clone()),
            increment_from: landed_base.as_deref(),
        },
    )
    .await;
    log::info!(
        "explicit replay recovery of `{}` (request `{}`): {}",
        request.bookmark,
        request.id,
        match &answer {
            Ok(answer) | Err(answer) => answer.lines().next().unwrap_or_default(),
        }
    );
    match conflict_session::replay_request_state(db, request).await {
        Ok(conflict_session::ReplayRequestState::Pending) => ServeOutcome::Held,
        Ok(_) => ServeOutcome::Served,
        Err(error) => {
            log::warn!("replay request `{}` state: {error}", request.id);
            ServeOutcome::Skipped
        }
    }
}

fn serving() -> &'static std::sync::Mutex<std::collections::HashSet<(String, String)>> {
    static SERVING: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashSet<(String, String)>>,
    > = std::sync::OnceLock::new();
    SERVING.get_or_init(Default::default)
}

#[doc(hidden)]
pub struct ServingClaim((String, String));

impl ServingClaim {
    #[doc(hidden)]
    pub fn take(store_key: &str, bookmark: &str) -> Option<Self> {
        let key = (store_key.to_string(), bookmark.to_string());
        let claimed = serving()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key.clone());
        if claimed {
            Some(Self(key))
        } else {
            None
        }
    }
}

impl Drop for ServingClaim {
    fn drop(&mut self) {
        serving()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.0);
    }
}

pub fn on_branch_hold_released(orch: &Orchestrator, job_id: &str) {
    crate::orchestrator::lifecycle::dead_air::forget_head(job_id);
    let (orch, job_id) = (orch.clone(), job_id.to_string());
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        log::warn!("branch hold of job {job_id} released outside a runtime; served at next start");
        return;
    };
    cairn_common::task::spawn_on(&runtime, async move { release_hold(&orch, &job_id).await });
}

pub fn on_branch_hold_released_for_run(orch: &Orchestrator, run_id: &str) {
    let (orch, run_id) = (orch.clone(), run_id.to_string());
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        log::warn!("branch hold of run {run_id} released outside a runtime; served at next start");
        return;
    };
    cairn_common::task::spawn_on(&runtime, async move {
        let db = match cairn_core_base::routing::owning_db_for_run(&orch.db, &run_id).await {
            Ok(db) => db,
            Err(error) => {
                log::warn!("hold release of run {run_id}: {error}");
                return;
            }
        };
        let job = match db
            .query_text("SELECT job_id FROM runs WHERE id = ?1", (run_id.clone(),))
            .await
        {
            Ok(Some(job)) => job,
            Ok(None) => return,
            Err(error) => {
                log::warn!("hold release of run {run_id}: {error}");
                return;
            }
        };
        release_hold(&orch, &job).await;
    });
}

async fn release_hold(orch: &Orchestrator, job_id: &str) {
    let db = match cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await {
        Ok(db) => db,
        Err(error) => {
            log::warn!("hold release of job {job_id}: {error}");
            return;
        }
    };
    let job = job_id.to_string();
    let found = db
        .read(move |conn| {
            let job = job.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT j.branch, p.repo_path, j.project_id FROM jobs j
                         JOIN projects p ON p.id = j.project_id WHERE j.id = ?1",
                        params![job],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some((row.opt_text(0)?, row.opt_text(1)?, row.text(2)?))),
                    None => Ok(None),
                }
            })
        })
        .await;
    let (branch, repo, project_id) = match found {
        Ok(Some((Some(branch), Some(repo), project))) if !branch.is_empty() => {
            (branch, repo, project)
        }
        Ok(_) => return,
        Err(error) => {
            log::warn!("hold release of job {job_id}: {error}");
            return;
        }
    };
    match super::inflight_run_batch_on_branch(&db, job_id, &branch).await {
        Ok(None) => {}
        Ok(Some(_)) => return,
        Err(error) => {
            log::warn!("hold release of `{branch}`: {error}");
            return;
        }
    }
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo));
    // WHY: A served replay carries the review submission only from the head it is recorded at,
    // so the withheld head is published and submitted first.
    if let Err(error) = cairn_platform::stack::off_frame(|| {
        super::publish_released_branch(orch, &db, &project_id, job_id, &store, &branch)
    })
    .await
    {
        log::warn!("hold release of `{branch}` did not publish its head: {error}");
    }
    let (served, closed, held) =
        serve_in(orch, &db, Some((&store, &branch)), EXPLICIT_REPLAY_BUDGET).await;
    if served + closed + held > 0 {
        log::info!(
            "hold release of `{branch}`: {served} served, {closed} closed, {held} still held"
        );
    }
}

fn refuse_sessionless_artifacts(
    branch: &str,
    session: Option<&ConflictSession>,
    ask: &ExplicitReplay<'_>,
) -> Result<(), String> {
    if session.is_some() {
        return Ok(());
    }
    if ask.expected_fingerprint.is_some() {
        return Err(format!(
            "`{branch}` has no open rebase session, so there are no session coordinates for a \
             fingerprint to pin. Request the replay without one."
        ));
    }
    if ask.take_committed_tip {
        return Err(format!(
            "`resolution:\"take-committed-tip\"` restores an open session's CONFLICTING paths \
             from your branch's committed tip, and `{branch}` has no open session, so there \
             is no such set of paths. Request a plain `{{action:\"replay\"}}`: it moves your \
             branch onto the current base without taking content from either side."
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn repoint_superseded_base(
    orch: &Orchestrator,
    db: &LocalDb,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    project_id: &str,
    ask: &ExplicitReplay<'_>,
    session: Option<&ConflictSession>,
    budget: &Budget,
) -> Result<String, String> {
    let branch = ask.branch;
    let lock_wait = budget.admit(branch, "the base resolution")?;
    let session_base = session.map(|session| {
        if session.incoming.base_branch.is_empty() {
            session.target_branch.as_str()
        } else {
            session.incoming.base_branch.as_str()
        }
    });
    let candidates = crate::orchestrator::replay_base::load_base_candidates_for_job(db, ask.job_id)
        .await?
        .with_session_fallback(session_base);
    if candidates.recorded.is_none() {
        return Ok(String::new());
    }
    let guard = orch
        .acquire_jj_store_lock_with_timeout(
            store,
            crate::orchestrator::StoreLockClass::Foreground,
            format!("explicit replay base resolution for {branch}"),
            Some(lock_wait.min(crate::orchestrator::STORE_LOCK_TIMEOUT)),
        )
        .await
        .map_err(|crate::orchestrator::StoreLockTimedOut| {
            format!(
                "The project's version-control store stayed busy for the {:.1}s this explicit \
                 replay had to resolve `{branch}`'s base, so no replay was accepted and `{branch}` \
                 is unchanged. No automatic cooldown was recorded; request it again at once.",
                lock_wait.as_secs_f64()
            )
        })?;
    let (resolved, recoveries) = {
        let _phase = guard.phase(format!("resolve replay destination branch={branch}"));
        let jj = jj.with_operation_budget(cairn_core_base::jj::BACKGROUND_RECONCILE_BUDGET);
        let resolved =
            crate::orchestrator::replay_base::resolve_base(&jj, store, branch, &candidates);
        (resolved, jj.take_recoveries())
    };
    if let Some(fenced) = super::preparation::persist_preparation_recoveries(
        db,
        project_id,
        store,
        branch,
        true,
        "explicit replay's base resolution",
        recoveries,
    )
    .await
    {
        drop(guard);
        crate::orchestrator::branch_recovery::deliver_pending_notices(orch, db).await;
        return Err(fenced);
    }
    let resolved = resolved.map_err(|error| error.to_string())?;
    let Some(superseded) = resolved.superseded.as_deref() else {
        return Ok(String::new());
    };
    crate::orchestrator::replay_base::repoint_recorded_base(
        db,
        &guard,
        ask.job_id,
        &resolved.branch,
    )
    .await?;
    Ok(format!(
        "The base `{superseded}` this branch recorded no longer exists in the store — the usual \
         cause is that its parent merged and the branch was deleted with it. So it is measured \
         against `{}`, {}, and the recorded base has been re-pointed there so the surfaces that \
         read it agree.\n\n",
        resolved.branch,
        resolved.source.describe()
    ))
}

struct PlannedCarry {
    base_branch: String,
    base: String,
    exact: bool,
    placed: std::collections::BTreeSet<String>,
    plan: CarryPlan,
}

enum PlanStop {
    Refused(String),
    Answer(String),
}

#[allow(clippy::too_many_arguments)]
async fn plan_take_committed_tip(
    db: &LocalDb,
    home: &Path,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    project_id: &str,
    ask: &ExplicitReplay<'_>,
    mut session: ConflictSession,
    budget: &Budget,
    caveats: &mut Vec<String>,
) -> Result<PlannedCarry, PlanStop> {
    let branch = ask.branch;
    const ASSESSMENT: &str = "the take-committed-tip assessment";
    let merge_mode = crate::orchestrator::catch_up::mode_for(db, project_id, store, branch)
        .await
        .map_err(PlanStop::Refused)?
        .is_some();
    let placed = placed_scope(merge_mode);
    let left = budget.admit(branch, ASSESSMENT).map_err(PlanStop::Answer)?;
    let scope = AssessmentScope {
        phase: "take-committed-tip assessment",
        branch,
        candidate_paths: session
            .replay_paths(&session.resolution_basis, placed)
            .len(),
    };
    let (assessed_store, assessed_session) = (store.to_path_buf(), session.clone());
    let reason = ask.drop_incoming_reason.map(str::to_string);
    let assessment_paths = scope.candidate_paths;
    let proof = conflict_session::bounded_store_assessment_measured(jj, left, scope, move |jj| {
        Ok(conflict_session::assess_session_tip_exhaustively(
            jj,
            &assessed_store,
            &assessed_session,
            reason.as_deref(),
            placed,
        ))
    })
    .await;
    budget.record_assessment(
        ASSESSMENT,
        assessment_paths,
        &proof,
        matches!(&proof.outcome, Ok(RestoreProof::Assessed(_))),
    );
    #[cfg(any(test, feature = "test-utils"))]
    after_budgeted_assessment(store, budget);
    let proof = proof.outcome.map_err(|error| {
        if cairn_core_base::jj::is_jj_timeout_error(&error) {
            PlanStop::Answer(format!(
                "{}{}",
                timed_out_step(branch, ASSESSMENT, &error),
                budget.attribution()
            ))
        } else {
            PlanStop::Refused(format!(
                "Refusing this replay: whether your committed tip keeps every incoming change \
                 could not be assessed ({error}). Nothing was installed; re-read cairn:~/rebase \
                 and request again."
            ))
        }
    })?;
    if let RestoreProof::Unavailable(why) = &proof {
        if cairn_core_base::jj::is_jj_timeout_error(why) {
            return Err(PlanStop::Answer(format!(
                "{}{}",
                timed_out_step(branch, ASSESSMENT, why),
                budget.attribution()
            )));
        }
    }
    let tip = match &proof {
        RestoreProof::Assessed(assessment) => {
            *budget.coordinate.lock().unwrap() =
                Some((assessment.tip.clone(), session.destination_commit.clone()));
            Some(assessment.tip.clone())
        }
        _ => cairn_core_base::jj::bookmark_commit(jj, store, branch),
    }
    .ok_or_else(|| {
        PlanStop::Refused(format!(
            "`{branch}` did not resolve to a commit in the project store, so there is no \
             committed tip to replay."
        ))
    })?;
    match conflict_session::decide_replay(&proof, ask.drop_incoming_reason) {
        ReplayDecision::Proceed => {}
        ReplayDecision::Refuse(refusal) => return Err(PlanStop::Refused(refusal)),
        ReplayDecision::ProceedOnStatedReason(caveat) => {
            log::warn!(
                "replay request for `{branch}`: proceeding with an unproven take-committed-tip \
                 restore on the requester's stated reason. {caveat}"
            );
            if !caveats.contains(&caveat) {
                caveats.push(caveat);
            }
        }
    }
    if let RestoreProof::Assessed(assessment) = &proof {
        if !assessment.newly_attested.is_empty() {
            let mut stored = session.resolution_basis.clone();
            stored.extend(assessment.attested.clone());
            conflict_session::record_attested_basis(db, &session.intent_id, branch, &stored)
                .await
                .map_err(PlanStop::Refused)?;
            session.resolution_basis = stored;
            let paths: Vec<String> = assessment
                .newly_attested
                .iter()
                .map(|path| format!("`{path}`"))
                .collect();
            caveats.push(format!(
                "Recorded your statement (\"{}\") as the resolution of {} file(s) your branch \
                 deletes or that both sides added, against `{}`: {}. A replay carries each \
                 from that side; cairn:~/rebase lists them.",
                ask.drop_incoming_reason.unwrap_or_default(),
                paths.len(),
                assessment.recorded.theirs,
                paths.join(", ")
            ));
        }
    }

    let relationship = load_relationship(db, home, project_id, branch, Some(ask.job_id), None)
        .await
        .map_err(|refusal| PlanStop::Refused(refusal.to_string()))?;
    let live = cairn_vcs::resolve_coordinate(store, &relationship.base_branch)
        .await
        .map_err(|error| {
            PlanStop::Refused(format!(
                "base `{}` could not be resolved: {error}",
                relationship.base_branch
            ))
        })?;
    let recorded = session.destination_commit.clone();
    let same_base =
        session.target_branch == relationship.base_branch || session.target_branch == recorded;
    let exact = same_base
        && (recorded == live
            || cairn_vcs::history::contains(store, &recorded, &live)
                .await
                .unwrap_or(false));
    let base = if exact { recorded } else { live };
    *budget.coordinate.lock().unwrap() = Some((tip.clone(), base.clone()));
    let mut placed: std::collections::BTreeSet<String> = session
        .replay_paths(&session.resolution_basis, placed_scope(merge_mode))
        .into_iter()
        .collect();
    if merge_mode {
        let paths = session
            .conflicting()
            .map(|file| file.path.clone())
            .collect::<Vec<_>>();
        return Ok(PlannedCarry {
            base_branch: relationship.base_branch,
            base,
            exact,
            placed,
            plan: CarryPlan {
                carry: cairn_core_base::jj::ResolutionCarry::from_tip(&tip, &paths),
                refused: Vec::new(),
            },
        });
    }
    session.replay_requested_tip = Some(tip.clone());

    const CARRY: &str = "the resolution carry plan";
    let left = budget.admit(branch, CARRY).map_err(PlanStop::Answer)?;
    let scope = AssessmentScope {
        phase: "resolution carry plan",
        branch,
        candidate_paths: session
            .replay_paths(
                &session.resolution_basis,
                conflict_session::ReplayScope::Carry,
            )
            .len(),
    };
    let config = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
        db, home, project_id,
    )
    .await
    .map_err(|error| {
        PlanStop::Refused(format!(
            "The project's config source could not be selected, so the base's landing \
                 rules are unknown: {error}. Nothing was installed."
        ))
    })?;
    let (planned_store, planned_base) = (store.to_path_buf(), base.clone());
    let carry_paths = scope.candidate_paths;
    let plan = conflict_session::bounded_store_assessment_measured(jj, left, scope, move |jj| {
        plan_resolution_carry(
            jj,
            &planned_store,
            &session,
            &planned_base,
            &tip,
            &config.source(),
        )
    })
    .await;
    budget.record_assessment(CARRY, carry_paths, &plan, plan.outcome.is_ok());
    let plan = plan.outcome.map_err(|error| {
        if cairn_core_base::jj::is_jj_timeout_error(&error) {
            PlanStop::Answer(format!(
                "{}{}",
                timed_out_step(branch, CARRY, &error),
                budget.attribution()
            ))
        } else {
            PlanStop::Refused(format!(
                "Your committed resolution could not be planned onto `{}` at `{base}`: {error}. \
                 Nothing was installed.",
                relationship.base_branch
            ))
        }
    })?;
    placed.extend(plan.carry.paths.iter().map(|(path, _)| path.clone()));
    placed.extend(plan.refused.iter().map(|(path, _)| path.clone()));
    Ok(PlannedCarry {
        base_branch: relationship.base_branch,
        base,
        exact,
        placed,
        plan,
    })
}

#[allow(clippy::too_many_arguments)]
async fn persist_budget_refusal(
    db: &LocalDb,
    home: &Path,
    project_id: &str,
    store: &Path,
    ask: &ExplicitReplay<'_>,
    budget: &Budget,
    merge_mode: bool,
    answer: &str,
) {
    let coordinate = budget.coordinate.lock().unwrap().clone();
    let relationship =
        load_relationship(db, home, project_id, ask.branch, Some(ask.job_id), None).await;
    let base_branch = relationship
        .as_ref()
        .map(|r| r.base_branch.as_str())
        .unwrap_or("unknown");
    let explicit = super::replay_cost::ExplicitCost {
        started: budget.deadline - budget.total,
        budget: budget.total,
        take_committed_tip: ask.take_committed_tip,
        drop_incoming: ask.drop_incoming_reason.is_some(),
    };
    if let Err(error) = super::replay_cost::record_pre_rebase_refusal(
        db,
        project_id,
        store,
        ask.branch,
        coordinate.as_ref().map(|(head, _)| head.as_str()),
        base_branch,
        coordinate.as_ref().map(|(_, base)| base.as_str()),
        merge_mode,
        &explicit,
        answer,
    )
    .await
    {
        log::warn!(
            "record pre-rebase budget refusal for `{}`: {error}",
            ask.branch
        );
    }
}

fn placed_scope(merge_mode: bool) -> conflict_session::ReplayScope {
    if merge_mode {
        conflict_session::ReplayScope::CatchUpMerge
    } else {
        conflict_session::ReplayScope::Carry
    }
}

#[allow(clippy::too_many_arguments)]
async fn increment_round(
    orch: &Orchestrator,
    db: &LocalDb,
    ask: &ExplicitReplay<'_>,
    store: &Path,
    project_id: &str,
    landed: &PreparedBranch,
    parent: Option<&PendingReplayRequest>,
    budget: &Budget,
) -> Option<String> {
    let branch = ask.branch;
    let base_branch = landed.base_branch();
    let recorded = landed.base_commit.as_str();
    let live = match cairn_vcs::resolve_coordinate(store, base_branch).await {
        Ok(live) => live,
        Err(error) => {
            return Some(format!(
                "Whether `{base_branch}` moved past `{recorded}` could not be read ({error}); \
                 request a plain replay to bring `{branch}` onto it."
            ))
        }
    };
    if live == recorded {
        return None;
    }
    let Some(parent) = parent.filter(|parent| parent.destination_commit != live) else {
        return Some(format!(
            "`{base_branch}` is now `{live}`; request a plain replay to judge its commits since \
             `{recorded}`."
        ));
    };
    let child = match conflict_session::queue_increment_request(
        db,
        project_id,
        store,
        base_branch,
        &live,
        branch,
        &landed.head_after,
        parent,
    )
    .await
    {
        Ok(child) => child,
        Err(error) => {
            return Some(format!(
                "`{base_branch}` is now `{live}`, but the round for its commits since \
                 `{recorded}` could not be recorded ({error}); request a plain replay to judge \
                 them."
            ))
        }
    };
    let lead = format!(
        "`{base_branch}` is now `{live}`, so its commits since `{recorded}` are judged as a \
         following round (request `{}`):",
        child.id
    );
    let admitted = budget.admit(branch, "the following round");
    #[cfg(any(test, feature = "test-utils"))]
    let admitted = if increment_deferred(store) {
        Err(String::new())
    } else {
        admitted
    };
    let Ok(left) = admitted else {
        if ask.recovered.is_none() {
            on_branch_hold_released(orch, ask.job_id);
        }
        return Some(format!(
            "{lead} this request's budget is spent, so it is served next on its own; you do \
             not need to request it. cairn:~/rebase shows its verdict.{}",
            budget.attribution()
        ));
    };
    let answer = Box::pin(replay(
        orch,
        db,
        &ExplicitReplay {
            job_id: ask.job_id,
            branch,
            expected_fingerprint: None,
            take_committed_tip: false,
            drop_incoming_reason: None,
            withdrawal: None,
            budget: left,
            step_minimum: ask.step_minimum,
            recovered: Some(child),
            increment_from: Some(recorded),
        },
    ))
    .await;
    Some(match answer {
        Ok(answer) | Err(answer) => format!("{lead} {answer}"),
    })
}

fn timed_out_step(branch: &str, step: &str, error: &str) -> String {
    format!(
        "Explicit replay of `{branch}` timed out in {step}: {error}. Nothing was installed and \
         `{branch}` is unchanged. This step is not the replay's computation, so no automatic \
         cooldown and no repeat block was recorded. An unchanged branch needs the same time for \
         it again: if it times out again, report it on cairn://p/cairn/t/execution rather than \
         repeating it.\n\n{}",
        super::replay_cost::merge_catch_up_exit()
    )
}

async fn landed(
    db: &LocalDb,
    branch: &str,
    had_session: bool,
    prepared: &PreparedBranch,
    merge_mode: bool,
) -> String {
    let base = prepared.base_branch();
    let on_recorded = if prepared.pinned_base {
        " (your resolution landed on the base it was made against)"
    } else {
        ""
    };
    let mut out = if prepared.advanced && merge_mode {
        format!(
            "Merged `{base}` at `{}` into `{branch}`{on_recorded}: `{}` → `{}`, tree `{}`. No prior branch commit was rewritten. The conflict session is closed. A clean merge is not a green build: re-run your targeted build.",
            prepared.base_commit, prepared.head_before, prepared.head_after, prepared.tree,
        )
    } else if prepared.advanced {
        format!(
            "Replayed `{branch}` onto `{base}` at `{}`{on_recorded}: `{}` → `{}`, tree `{}`. The \
             rebase session is closed. A clean replay is not a green build: re-run your targeted \
             build against the new base.",
            prepared.base_commit, prepared.head_before, prepared.head_after, prepared.tree
        )
    } else {
        if had_session {
            if let Err(error) = conflict_session::close_open_sessions_for_branch(db, branch).await {
                log::warn!("close the absorbed rebase session of `{branch}`: {error}");
            }
        }
        format!(
            "`{branch}` already carries `{base}` at `{}` in its ancestry, so there is nothing to \
             replay. If its pull request still reports a conflict, that is a different problem \
             from a stale base — file it rather than replaying again.",
            prepared.base_commit
        )
    };
    if let PreparedExport::Failed { error, .. } = &prepared.export {
        out.push_str(&format!(
            "\n\n⚠️ The advance is installed in the store but its Git export failed ({error}); \
             the next preparation of this branch re-exports it."
        ));
    }
    for warning in &prepared.warnings {
        out.push_str(&format!("\n\n⚠️ {warning}"));
    }
    out
}

fn not_landed(
    branch: &str,
    refusal: PreparationRefusal,
    carry_refusals: Option<&str>,
    ask: &ExplicitReplay<'_>,
) -> Result<String, String> {
    match refusal {
        PreparationRefusal::Conflict(conflict) => {
            let super::preparation::BaseConflict {
                base_branch,
                base_commit,
                head,
                paths,
                record,
                ..
            } = *conflict;
            let listed = paths.join(", ");
            let held = match record {
                ConflictRecord::Session { reopened: true, .. } => {
                    "cairn:~/rebase now holds the conflict against this base."
                }
                _ => "cairn:~/rebase still holds this conflict.",
            };
            let mut out = if let Some(landed) = ask.increment_from {
                format!(
                    "Resolved against `{landed}`; `{base_branch}` is now `{base_commit}`; these \
                     files conflict with `{base_commit}`'s new commits: {listed}. Nothing of this \
                     round was installed. cairn:~/rebase holds that session against \
                     `{base_commit}`."
                )
            } else if ask.take_committed_tip && !paths.is_empty() {
                format!(
                    "Explicit replay of `{branch}` at `{head}` onto `{base_branch}` at \
                     `{base_commit}` still conflicts: your committed tip does not yet resolve \
                     `{base_commit}` in: {listed}. Nothing was installed and `{branch}` is \
                     unchanged. {held}"
                )
            } else {
                format!(
                    "Explicit replay of `{branch}` at `{head}` onto `{base_branch}` at \
                     `{base_commit}` still conflicts{}. Nothing was installed and `{branch}` is \
                     unchanged. {held}",
                    if paths.is_empty() {
                        String::new()
                    } else {
                        format!(" in {listed}")
                    },
                )
            };
            if let Some(refusals) = carry_refusals {
                out.push_str("\n\n");
                out.push_str(refusals);
            }
            Ok(out)
        }
        PreparationRefusal::TimedOut {
            head,
            base_branch,
            base_commit,
            budget,
            blocker,
        } => Ok(format!(
            "Explicit replay of `{branch}` at `{head}` onto `{base_branch}` at `{base_commit}` \
             exceeded the {:.1}s left of its explicit budget during the rebase, export and \
             ancestry heal. Nothing was installed and `{branch}` is unchanged. No automatic \
             cooldown was recorded. cairn:~/rebase shows what this attempt measured.\n\n{}",
            budget.as_secs_f64(),
            super::replay_cost::timeout_guidance(blocker.as_deref())
        )),
        PreparationRefusal::RepeatTimeout(blocker) => Err(format!(
            "Explicit replay of `{branch}` was not attempted, and `{branch}` is unchanged. {}\n\n{}",
            super::replay_cost::blocked_guidance(&blocker),
            super::replay_cost::merge_catch_up_exit()
        )),
        PreparationRefusal::HealRefused { conflict, refusal } => {
            let super::preparation::BaseConflict {
                base_branch,
                base_commit,
                head,
                ..
            } = *conflict;
            Ok(format!(
                "Explicit replay of `{branch}` at `{head}` onto `{base_branch}` at \
                 `{base_commit}` was not installed. {} Your content resolution stands; `{branch}` \
                 is unchanged. cairn:~/rebase holds this as an ancestry heal refusal. {}\n\n{}",
                conflict_session::heal_refused_finding(&refusal),
                conflict_session::HEAL_REPEAT_RULE,
                super::replay_cost::merge_catch_up_exit()
            ))
        }
        PreparationRefusal::RepeatHealRefused(recorded) => Err(format!(
            "Explicit replay of `{branch}` was not attempted, and `{branch}` is unchanged: an \
             identical replay of `{}` onto `{}` was already refused. {} {}\n\n{}",
            recorded.head,
            recorded.destination,
            conflict_session::heal_refused_finding(&recorded.refusal),
            conflict_session::HEAL_REPEAT_RULE,
            super::replay_cost::merge_catch_up_exit()
        )),
        PreparationRefusal::Busy(BusyReason::RunBatch(batch)) => Err(format!(
            "Replay of `{branch}` is held by {batch}, so no \
             replay was accepted yet. Cancelling that batch ends the hold now: request the \
             replay with `cancel_holding_batch:true`, which cancels it first, or patch \
             `action:\"cancel\"` on the batch's own address, which cairn:~/rebase names."
        )),
        PreparationRefusal::Busy(BusyReason::StoreLock { holder }) => Err(format!(
            "The project's version-control store stayed busy (held by {}) for the rest of this \
             explicit replay's budget, so no replay was accepted and `{branch}` is unchanged. No \
             automatic cooldown was recorded; request it again at once.",
            holder.as_deref().unwrap_or("another operation")
        )),
        PreparationRefusal::Busy(BusyReason::Reservation(holder)) => Err(format!(
            "`{branch}` stayed reserved by {holder} for the rest of this explicit replay's \
             budget, so no replay was accepted and `{branch}` is unchanged. No automatic cooldown \
             was recorded; request it again once that operation finishes."
        )),
        PreparationRefusal::Fenced { refusal } => Err(format!(
            "Explicit replay of `{branch}` was not installed. {refusal}"
        )),
        PreparationRefusal::Busy(BusyReason::LegacyIntent { intent_id, status }) => Err(format!(
            "The background reconcile still owns this base coordinate (intent `{intent_id}` is \
             {status}), so no replay was accepted. Request it again once that intent settles."
        )),
        other => Err(format!(
            "Explicit replay of `{branch}` was not installed: {other}. `{branch}` is unchanged."
        )),
    }
}

fn with_caveats(mut out: String, caveats: &[String]) -> String {
    for caveat in caveats {
        out.push_str("\n\n⚠️ ");
        out.push_str(caveat);
    }
    out
}

struct ReplayProject {
    id: String,
    repo_path: String,
}

async fn load_replay_project(db: &LocalDb, job_id: &str) -> Result<ReplayProject, String> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT p.id, p.repo_path
                     FROM jobs j JOIN projects p ON j.project_id = p.id
                     WHERE j.id = ?1 LIMIT 1",
                    params![job_id],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            Ok(Some(ReplayProject {
                id: row.text(0)?,
                repo_path: row.text(1)?,
            }))
        })
    })
    .await
    .map_err(|error| format!("load replay project: {error}"))?
    .ok_or_else(|| "This node has no project repository to replay against.".to_string())
}

#[cfg(any(test, feature = "test-utils"))]
use std::collections::HashSet;
#[cfg(any(test, feature = "test-utils"))]
use std::path::PathBuf;
#[cfg(any(test, feature = "test-utils"))]
use std::sync::{Mutex, OnceLock};

#[cfg(any(test, feature = "test-utils"))]
fn deferred_increments() -> &'static Mutex<HashSet<PathBuf>> {
    static DEFERRED: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
    DEFERRED.get_or_init(Default::default)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn defer_increments(store: &Path) {
    deferred_increments()
        .lock()
        .unwrap()
        .insert(store.to_path_buf());
}

#[cfg(any(test, feature = "test-utils"))]
fn increment_deferred(store: &Path) -> bool {
    deferred_increments().lock().unwrap().contains(store)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn exhausted_assessments() -> &'static Mutex<HashSet<PathBuf>> {
    static STORES: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
    STORES.get_or_init(Default::default)
}

#[cfg(any(test, feature = "test-utils"))]
fn after_budgeted_assessment(store: &Path, budget: &Budget) {
    if exhausted_assessments().lock().unwrap().contains(store) {
        let mut steps = budget.steps.lock().unwrap();
        let step = steps.last_mut().unwrap();
        step.elapsed = Duration::from_millis(59_900);
        step.deterministic = step.elapsed;
        *budget.elapsed_offset.lock().unwrap() = Duration::from_secs(60);
    }
}
