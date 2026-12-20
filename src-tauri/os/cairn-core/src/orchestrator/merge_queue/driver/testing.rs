//! Scripted ports for driving the merge queue in tests: execution answers
//! from a script the test sets, and promotion, risk and the outcome sink
//! record what they were given.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;
use tokio::sync::watch;

use crate::config::project_settings::LandingRegenerateRule;
use crate::execution::checks::requests::{
    lane_request_id, ExactBaseFiling, MergeQueueBatchSubmission, MergeQueueIsolation,
    MergeQueueLaneStatus, SealedLane,
};
use crate::execution::checks_main::promotion::{
    PromotionDisposition, PromotionError, TargetReceipt,
};
use crate::judgment::check_in_risk::{CheckInEvalMeta, CheckInRiskKey, VerifiedOutcome};
use crate::orchestrator::merge_queue::evidence::ExactBaseEvidence;
use crate::orchestrator::merge_queue::ports::{
    MergeQueueExecution, MergeQueueOutcomeSink, MergeQueuePromotion, MergeQueueRegeneration,
    MergeQueueRisk, QueueOutcome,
};
use crate::orchestrator::merge_queue::seal::{CandidateRegenerator, RegeneratedPaths};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

/// What the scripted ports answer and what they were given.
#[derive(Debug)]
pub struct Script {
    /// Whether `pool_ready` answers ready, per lane key; absent keys use
    /// `ready`.
    pub ready: bool,
    pub busy_lanes: std::collections::BTreeSet<String>,
    pub carry_compatible: bool,
    pub ready_lanes: BTreeMap<String, Result<bool, String>>,
    /// Each submission's batch, lane keys and recovery flag.
    pub submitted: Vec<(String, Vec<String>, bool)>,
    /// Each batch's lanes as `reconcile` reports them.
    pub lanes: BTreeMap<String, BTreeMap<String, MergeQueueLaneStatus>>,
    pub aborted: Vec<(String, String)>,
    /// `(base, lane key)` of each exact-base request.
    pub exact_base_requests: Vec<(String, String)>,
    /// `(base, lane key)` whose exact-base attempts are all spent.
    pub exact_base_exhausted: std::collections::BTreeSet<(String, String)>,
    /// `(base, suite, platform)` → evidence; absent is `Absent`.
    pub exact_base: BTreeMap<(String, String, String), ExactBaseEvidence>,
    pub promoted: Vec<(String, TargetReceipt)>,
    pub outcomes: Vec<(String, QueueOutcome)>,
    pub risk: Vec<VerifiedOutcome>,
    /// What `backstop_wired` answers.
    pub backstop_wired: bool,
}

impl Default for Script {
    fn default() -> Self {
        Self {
            ready: true,
            busy_lanes: Default::default(),
            carry_compatible: false,
            ready_lanes: BTreeMap::new(),
            submitted: Vec::new(),
            lanes: BTreeMap::new(),
            aborted: Vec::new(),
            exact_base_requests: Vec::new(),
            exact_base_exhausted: Default::default(),
            exact_base: BTreeMap::new(),
            promoted: Vec::new(),
            outcomes: Vec::new(),
            risk: Vec::new(),
            backstop_wired: true,
        }
    }
}

pub struct Scripted {
    pub script: Mutex<Script>,
    room: watch::Sender<u64>,
}

impl Scripted {
    pub fn with<T>(&self, f: impl FnOnce(&mut Script) -> T) -> T {
        f(&mut self.script.lock().unwrap_or_else(|p| p.into_inner()))
    }

    /// Settle `batch`'s `lane` in `state` with `observation`.
    pub fn settle(&self, batch: &str, lane: &str, state: &str, observation: Option<&str>) {
        self.with(|script| {
            script.lanes.entry(batch.to_string()).or_default().insert(
                lane.to_string(),
                MergeQueueLaneStatus {
                    request_id: lane_request_id(batch, lane),
                    state: state.to_string(),
                    observation_id: observation.map(str::to_string),
                },
            );
        });
    }

    /// The batches submitted so far, oldest first.
    pub fn submitted(&self) -> Vec<(String, Vec<String>, bool)> {
        self.with(|script| script.submitted.clone())
    }

    pub fn outcomes(&self) -> Vec<(String, QueueOutcome)> {
        self.with(|script| script.outcomes.clone())
    }

    pub fn bump_room(&self) {
        self.room.send_modify(|value| *value += 1);
    }
}

struct Port(Arc<Scripted>);

impl MergeQueueExecution for Port {
    fn open_lanes_compatible<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: &'a str,
        _: &'a str,
        _: &'a str,
        _: &'a [(SealedLane, SealedLane)],
    ) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async { Ok(self.0.with(|script| script.carry_compatible)) })
    }

    fn pool_ready<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: &'a str,
        _: MergeQueueIsolation,
        lanes: &'a [SealedLane],
    ) -> BoxFuture<'a, Result<crate::execution::checks::requests::MergeQueueReadiness, String>>
    {
        Box::pin(async move {
            self.0.with(|script| {
                use crate::execution::checks::requests::MergeQueueReadiness;
                if lanes
                    .iter()
                    .any(|lane| script.busy_lanes.contains(&lane.lane_key))
                {
                    return Ok(MergeQueueReadiness::LaneBusy);
                }
                let mut ready = true;
                for lane in lanes {
                    match script.ready_lanes.get(&lane.lane_key) {
                        Some(Err(error)) => return Err(error.clone()),
                        Some(Ok(answer)) => ready &= *answer,
                        None => ready &= script.ready,
                    }
                }
                Ok(if ready && (!lanes.is_empty() || script.ready) {
                    MergeQueueReadiness::Ready
                } else {
                    MergeQueueReadiness::PlatformUnavailable
                })
            })
        })
    }

    fn submit<'a>(
        &'a self,
        _: &'a Orchestrator,
        submission: MergeQueueBatchSubmission,
    ) -> BoxFuture<'a, Result<BTreeMap<String, String>, String>> {
        Box::pin(async move {
            self.0.with(|script| {
                let keys: Vec<String> = submission
                    .sealed_lanes
                    .iter()
                    .map(|lane| lane.lane_key.clone())
                    .collect();
                script.submitted.push((
                    submission.batch_id.clone(),
                    keys.clone(),
                    submission.recovery,
                ));
                let lanes = script.lanes.entry(submission.batch_id.clone()).or_default();
                let mut filed = BTreeMap::new();
                for key in keys {
                    let id = lane_request_id(&submission.batch_id, &key);
                    lanes.entry(key.clone()).or_insert(MergeQueueLaneStatus {
                        request_id: id.clone(),
                        state: "running".into(),
                        observation_id: None,
                    });
                    filed.insert(key, id);
                }
                Ok(filed)
            })
        })
    }

    fn drain<'a>(
        &'a self,
        _: &'a Orchestrator,
        batch_id: &'a str,
        reason: &'a str,
    ) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async move {
            self.0.with(|script| {
                script
                    .aborted
                    .push((batch_id.to_string(), reason.to_string()));
                for status in script
                    .lanes
                    .entry(batch_id.to_string())
                    .or_default()
                    .values_mut()
                {
                    if status.observation_id.is_none() && status.state == "running" {
                        status.state = "cancelled".into();
                    }
                }
                Ok(true)
            })
        })
    }

    fn reconcile<'a>(
        &'a self,
        _: &'a Orchestrator,
        batch_id: &'a str,
    ) -> BoxFuture<'a, Result<BTreeMap<String, MergeQueueLaneStatus>, String>> {
        Box::pin(async move {
            Ok(self
                .0
                .with(|script| script.lanes.get(batch_id).cloned().unwrap_or_default()))
        })
    }

    fn room_changes(&self, _: &Orchestrator) -> watch::Receiver<u64> {
        self.0.room.subscribe()
    }

    fn request_exact_base<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        base_sha: &'a str,
        lane: &'a SealedLane,
    ) -> BoxFuture<'a, Result<ExactBaseFiling, String>> {
        Box::pin(async move {
            Ok(self.0.with(|script| {
                let key = (base_sha.to_string(), lane.lane_key.clone());
                if script.exact_base_exhausted.contains(&key) {
                    return ExactBaseFiling::Exhausted {
                        attempts: 3,
                        reason: "scripted as exhausted".into(),
                    };
                }
                script.exact_base_requests.push(key);
                ExactBaseFiling::Filed(format!("exact-base:{base_sha}:{}", lane.lane_key))
            }))
        })
    }
}

impl MergeQueuePromotion for Port {
    fn promote<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        observation_id: &'a str,
        receipt: TargetReceipt,
    ) -> BoxFuture<'a, Result<PromotionDisposition, PromotionError>> {
        Box::pin(async move {
            self.0
                .with(|script| script.promoted.push((observation_id.to_string(), receipt)));
            Ok(PromotionDisposition::PromotedFull {
                authoritative_observation_id: observation_id.to_string(),
                already_present: false,
            })
        })
    }

    fn exact_base_evidence<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        base_sha: &'a str,
        suite: &'a str,
        platform: &'a str,
    ) -> BoxFuture<'a, Result<ExactBaseEvidence, String>> {
        Box::pin(async move {
            Ok(self.0.with(|script| {
                script
                    .exact_base
                    .get(&(
                        base_sha.to_string(),
                        suite.to_string(),
                        platform.to_string(),
                    ))
                    .cloned()
                    .unwrap_or(ExactBaseEvidence::Absent)
            }))
        })
    }

    fn backstop_wired(&self, _: &Orchestrator) -> bool {
        self.0.with(|script| script.backstop_wired)
    }
}

impl MergeQueueRisk for Port {
    fn evaluate_check_in<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: CheckInRiskKey,
        _: CheckInEvalMeta,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn attach_outcome<'a>(
        &'a self,
        _: &'a Orchestrator,
        outcome: VerifiedOutcome,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            self.0.with(|script| script.risk.push(outcome));
            Ok(())
        })
    }
}

impl MergeQueueOutcomeSink for Port {
    fn on_queue_outcome<'a>(
        &'a self,
        _: &'a Orchestrator,
        entry_id: &'a str,
        outcome: QueueOutcome,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            self.0
                .with(|script| script.outcomes.push((entry_id.to_string(), outcome)));
            Ok(())
        })
    }
}

struct NoRegeneration;

impl CandidateRegenerator for NoRegeneration {
    fn regenerate(
        &self,
        rule: &LandingRegenerateRule,
        _: &str,
    ) -> Result<RegeneratedPaths, String> {
        Err(format!(
            "no regeneration is scripted ({})",
            rule.paths.join(" ")
        ))
    }
}

impl MergeQueueRegeneration for Port {
    fn regenerator(
        &self,
        _: &Orchestrator,
        _: &str,
    ) -> Result<Box<dyn CandidateRegenerator + Send>, String> {
        Ok(Box::new(NoRegeneration))
    }
}

/// Install the scripted ports on `orch`; ports already installed stay.
pub fn install(orch: &Orchestrator) -> Arc<Scripted> {
    let scripted = Arc::new(Scripted {
        script: Mutex::new(Script::default()),
        room: watch::channel(0).0,
    });
    let _ = orch.set_merge_queue_execution(Arc::new(Port(scripted.clone())));
    let _ = orch.set_merge_queue_promotion(Arc::new(Port(scripted.clone())));
    let _ = orch.set_merge_queue_risk(Arc::new(Port(scripted.clone())));
    let _ = orch.set_merge_queue_outcome_sink(Arc::new(Port(scripted.clone())));
    let _ = orch.set_merge_queue_regeneration(Arc::new(Port(scripted.clone())));
    scripted
}

/// Record a complete, whole-suite `merge_queue` observation of `suite` on
/// linux at `commit`, failing `failed` tests (green when empty), as a
/// lane's run would.
pub async fn record_observation(
    db: &LocalDb,
    project_id: &str,
    id: &str,
    commit: &str,
    suite: &str,
    failed: &[&str],
) {
    let exit_code = if failed.is_empty() { 0 } else { 100 };
    let verdict = if failed.is_empty() {
        "passed"
    } else {
        "failed"
    };
    let mut script = format!(
        "INSERT INTO check_result_observations
           (id, project_id, commit_sha, tree_hash, check_name, input_hash,
            environment_fingerprint, exit_code, verdict, complete, reusable,
            parser_version, result_schema_version, ran_at, duration_ms, job_id,
            cadence, output_tail, executor_id, verdict_platform, public_handle, selection,
            failure_kind, compile_diagnostic_json, verdict_environment_hash)
         VALUES('{id}','{project_id}','{commit}','t-{commit}','{suite}','input','env',{exit_code},
                '{verdict}',1,1,1,1,1,5,'merge-queue:{project_id}','merge_queue','','host','linux',
                'h-{id}','full',NULL,NULL,'venv');
         INSERT INTO check_test_results
           (observation_id, test_id, status, attempt_count, failure_excerpt, flaky)
         VALUES('{id}','ok','passed',1,'',0);"
    );
    for test in failed {
        script.push_str(&format!(
            "INSERT INTO check_test_results
               (observation_id, test_id, status, attempt_count, failure_excerpt, flaky)
             VALUES('{id}','{test}','failed',1,'boom',0);"
        ));
    }
    db.execute_script(script)
        .await
        .expect("the observation is recorded");
}
