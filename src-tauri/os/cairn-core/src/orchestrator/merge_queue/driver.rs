//! The merge queue's effect driver (docs/checks.md, "Driver").
//!
//! [`tick`] does all the work for one project: it reads the queue's rows,
//! does its I/O (git, the fleet, the forge) with no lock held, and writes each
//! state change as one fenced transition carrying the batch's claim
//! generation and its outbox rows. A transition another actor won is logged
//! and re-read on the next tick. Nothing is held between ticks, so the first
//! tick after a restart is the boot: it settles batches a publication left
//! `publishing`, reconciles running lanes, and drains the outbox.
//!
//! [`run`] loops on [`tick`] for one project, woken by check-ins, base
//! advances, room changes in the fleet, the earliest hold, and a heartbeat at
//! which it re-reads the queue's configuration.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use cairn_db::storage::check_in_risk::{OutcomeTarget, OutcomeWitnessKind};
use cairn_db::storage::merge_queue::{
    self as store, BatchAssembly, BatchPurpose, BatchState, BatchTransition, BatchWait,
    EntryDisposition, EntryPrecondition, EntryState, EntryWait, Fenced, NewBatch, NewOutboxItem,
    OutboxItem, Pool, QueueBatch, QueueEntry, RiskTier,
};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use super::check_in::default_tip;
use super::evidence::{lane_verdict, read_observation, ExactBaseEvidence, LaneVerdict};
use super::planner::{self, BlockedOn, Candidate, Dispatch, EntryScope};
use super::policy::{self, PolicyGate};
use super::ports::{self, EjectionKind, QueueOutcome};
use super::recovery::{
    self, ChildVerdict, Hunk, Identities, LaneRef, MemberDiff, RecoveryAction, RecoveryChild,
    RecoveryIncident, RecoveryMember, RecoveryPolicy, RecoveryView, RiskVerdict, Settlement,
};
use super::scope::{classify, CandidateScope, GitTree, ScopeConfig};
use super::screen::{self, CandidateIdentity, MemberScreen, ScreenMember, TextualCandidate};
use super::seal::{self, SealRefusal, SealedCandidate};
use crate::config::project_settings::{MergeQueueSettings, SizingSignal};
use crate::execution::checks::requests::{
    ExactBaseFiling, MergeQueueBatchSubmission, MergeQueueReadiness, SealedLane,
};
use crate::orchestrator::landing::transaction::{self as landing, BatchPublication};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_fleet::check_declaration::RequestedSelection;

#[cfg(any(test, feature = "test-utils"))]
pub mod testing;

/// How many outbox rows one drain pass reads, and the passes one drain
/// makes.
const DRAIN_BATCH: usize = 32;
const DRAIN_PASSES: usize = 8;

/// The breaker bookkeeping one recovery decision owes.
#[derive(Default)]
struct BreakerEffects {
    rounds: u32,
    escalate: bool,
    notices: Vec<NewOutboxItem>,
}
/// The longest a failed delivery waits before its next attempt.
const MAX_REDELIVERY_MS: i64 = 3_600_000;
/// The infrastructure backoff's first step and ceiling.
const BACKOFF_BASE_MS: i64 = 30_000;
const BACKOFF_MAX_MS: i64 = 1_800_000;

// ─── The typed outbox ──────────────────────────────────────────────────────────────────────────────────

/// What an outbox row owes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxKind {
    AcceptedReceipt,
    ConfirmedEjection,
    Escalation,
    RiskOutcome,
    Promote,
    FollowBaseAdvance,
    AbortBatch,
    PlatformWait,
    Notice,
}

impl OutboxKind {
    const ALL: [Self; 9] = [
        Self::AcceptedReceipt,
        Self::ConfirmedEjection,
        Self::Escalation,
        Self::RiskOutcome,
        Self::Promote,
        Self::FollowBaseAdvance,
        Self::AbortBatch,
        Self::PlatformWait,
        Self::Notice,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::AcceptedReceipt => "accepted_receipt",
            Self::ConfirmedEjection => store::CONFIRMED_EJECTION,
            Self::Escalation => store::ESCALATION,
            Self::RiskOutcome => "risk_outcome",
            Self::Promote => "promote",
            Self::FollowBaseAdvance => "follow_base_advance",
            Self::AbortBatch => store::ABORT_BATCH,
            Self::PlatformWait => "platform_wait",
            Self::Notice => "notice",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_str() == text)
    }

    /// A landed batch's follow-ups deliver in phase order: its lanes are
    /// promoted as main's verdict, then the base advance is followed (which
    /// arms main's cadence on those rows), then each head is told.
    pub fn phase(self) -> Option<u8> {
        match self {
            Self::Promote => Some(0),
            Self::FollowBaseAdvance => Some(1),
            Self::AcceptedReceipt | Self::RiskOutcome => Some(2),
            _ => None,
        }
    }
}

/// Every dedupe key, one form per kind.
pub mod keys {
    pub fn accepted(entry_id: &str, batch_id: &str) -> String {
        format!("accepted:{entry_id}:{batch_id}")
    }
    /// `judged_on` is the batch that ejected it, or the tip a queued head
    /// was ejected against.
    pub fn ejected(entry_id: &str, judged_on: &str) -> String {
        format!("ejected:{entry_id}:{judged_on}")
    }
    pub fn escalated(entry_id: &str, incident_id: &str) -> String {
        format!("escalated:{entry_id}:{incident_id}")
    }
    pub fn risk(entry_id: &str, batch_id: &str) -> String {
        format!("risk:{entry_id}:{batch_id}")
    }
    pub fn promote(batch_id: &str, lane: &str) -> String {
        format!("promote:{batch_id}:{lane}")
    }
    pub fn follow(batch_id: &str) -> String {
        format!("follow:{batch_id}")
    }
    pub fn platform_wait(platform: &str, at_ms: i64) -> String {
        format!("platform_wait:platform:{platform}:{at_ms}")
    }
    pub fn stale(entry_id: &str, count: usize) -> String {
        format!("stale:{entry_id}:{count}")
    }
    pub fn unplaceable(lane: &str, hour: i64) -> String {
        format!("unplaceable:{lane}:{hour}")
    }
    pub fn exact_base(base_sha: &str, lane: &str, hour: i64) -> String {
        format!("exact_base:{base_sha}:{lane}:{hour}")
    }
    pub fn incident(incident_id: &str, what: &str) -> String {
        format!("incident:{incident_id}:{what}")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcceptedPayload {
    pub batch_id: String,
    pub entry_id: String,
    pub landed_sha: String,
    pub publication_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EjectionPayload {
    pub entry_id: String,
    pub ejection: EjectionKind,
    pub landed_sha: String,
    pub original_head: String,
    pub incident_ref: Option<String>,
    pub diagnostics: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EscalationPayload {
    #[serde(default)]
    pub terminal: bool,
    pub entry_id: String,
    pub incident_ref: Option<String>,
    pub reason: String,
    pub history: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RiskPayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_id: Option<String>,
    pub entry_id: String,
    /// The witness, except a pairwise collision's, whose partner's record is
    /// resolved at delivery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub witness: Option<OutcomeWitnessKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pairwise_partner: Option<String>,
    pub suite: String,
    pub evidence: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromotePayload {
    pub batch_id: String,
    pub lane: String,
    pub observation_id: String,
    pub base_oid: String,
    pub landed_oid: String,
    pub tree_oid: String,
    pub publication_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FollowPayload {
    pub batch_id: String,
    pub landed_sha: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AbortPayload {
    #[serde(default)]
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoticePayload {
    pub text: String,
}

fn outbox_item(
    kind: OutboxKind,
    dedupe_key: String,
    subject_id: &str,
    payload: &impl Serialize,
) -> NewOutboxItem {
    NewOutboxItem {
        dedupe_key,
        kind: kind.as_str().to_string(),
        subject_id: subject_id.to_string(),
        payload_json: serde_json::to_string(payload).expect("an outbox payload serializes"),
    }
}

// ─── What a tick did ────────────────────────────────────────────────────────────────────────────────────

/// One effect a tick took.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    Assembled {
        batch_id: String,
        members: Vec<String>,
    },
    Held {
        entries: Vec<String>,
        until_ms: i64,
    },
    Waiting {
        entry_id: String,
        wait: EntryWait,
    },
    Submitted {
        batch_id: String,
    },
    Red {
        batch_id: String,
    },
    Published {
        batch_id: String,
        outcome: String,
    },
    Landed {
        batch_id: String,
        landed_sha: String,
    },
    Aborted {
        batch_id: String,
        reason: String,
    },
    Ejected {
        entry_id: String,
        reason: String,
    },
    Recovery {
        batch_id: String,
        action: String,
    },
    Delivered {
        dedupe_key: String,
    },
    Deferred {
        dedupe_key: String,
        error: String,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TickReport {
    pub effects: Vec<Effect>,
    /// The earliest coalescing hold, backoff expiry or renotify time.
    pub next_wake_ms: Option<i64>,
}

impl TickReport {
    fn wake_at(&mut self, at_ms: i64) {
        self.next_wake_ms = Some(self.next_wake_ms.map_or(at_ms, |next| next.min(at_ms)));
    }
}

#[derive(Default)]
struct PlatformWaitGroup {
    entries: BTreeSet<String>,
    lanes: BTreeSet<String>,
}

impl PlatformWaitGroup {
    fn notice(&self, platform: &str, grace: &str) -> String {
        let count = self.entries.len();
        let (entries, verb) = if count == 1 {
            ("entry", "has")
        } else {
            ("entries", "have")
        };
        let lanes = self.lanes.iter().cloned().collect::<Vec<_>>().join(", ");
        format!("Merge queue: {count} queued {entries} {verb} been waiting {grace}+ for a host for {platform} ({lanes}). Read cairn:@/merge-queue for details.")
    }
}

fn duration_ms(duration: &cairn_domain::merge_queue::ConfigDuration, fallback: i64) -> i64 {
    duration
        .seconds()
        .ok()
        .map(|seconds| {
            i64::try_from(seconds)
                .unwrap_or(i64::MAX)
                .saturating_mul(1000)
        })
        .unwrap_or(fallback)
}

// ─── Entry points ────────────────────────────────────────────────────────────────────────────────────────

/// One pass of the driver over `project_id` at `now_ms`.
pub async fn tick(
    orch: &Orchestrator,
    project_id: &str,
    now_ms: i64,
) -> Result<TickReport, String> {
    tick_with_carry_cache(orch, project_id, now_ms, &mut CarryCache::default()).await
}

async fn tick_with_carry_cache(
    orch: &Orchestrator,
    project_id: &str,
    now_ms: i64,
    carry: &mut CarryCache,
) -> Result<TickReport, String> {
    let mut driver = Driver::open(orch, project_id, now_ms).await?;
    let result = driver.tick(carry).await;
    driver.retire_terminal_pins().await;
    result?;
    Ok(driver.report)
}

/// Run `project_id`'s driver until `shutdown`, or until its configuration
/// stops letting it run. Refuses unless [`ports::capabilities`] passes and no
/// other driver of the project runs.
pub async fn run(
    orch: Orchestrator,
    project_id: String,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), String> {
    let (settings, digest) = current_settings(&orch, &project_id).await?;
    ports::capabilities(&orch, &settings).map_err(|missing| {
        let missing: Vec<String> = missing.iter().map(ToString::to_string).collect();
        format!("the merge queue may not run: {}", missing.join("; "))
    })?;
    let _flight = Flight::enter(&orch, &project_id)
        .ok_or_else(|| format!("a merge queue driver already runs for {project_id}"))?;
    let ports_ = orch.merge_queue_ports();
    let check_ins = ports_.check_in_signal(&project_id);
    let base_advances = ports_.base_advance_signal(&project_id);
    let mut room = ports_
        .execution()
        .ok_or("the execution port is not installed")?
        .room_changes(&orch);
    let heartbeat_ms = settings
        .heartbeat
        .seconds()
        .map(|seconds| seconds as i64 * 1000)
        .unwrap_or(60_000);
    let mut digest = digest;
    let mut next_heartbeat = now_ms() + heartbeat_ms;
    let mut carry = CarryCache::default();
    loop {
        let next_wake = match tick_with_carry_cache(&orch, &project_id, now_ms(), &mut carry).await
        {
            Ok(report) => report.next_wake_ms,
            Err(error) => {
                log::warn!("merge queue {project_id}: tick failed: {error}");
                None
            }
        };
        let until = next_wake.map_or(next_heartbeat, |wake| wake.min(next_heartbeat));
        let sleep = std::time::Duration::from_millis((until - now_ms()).max(0) as u64);
        tokio::select! {
            _ = check_ins.notified() => {}
            _ = base_advances.notified() => {}
            _ = room.changed() => {}
            _ = tokio::time::sleep(sleep) => {}
            _ = shutdown.changed() => return Ok(()),
        }
        if *shutdown.borrow() {
            return Ok(());
        }
        if now_ms() >= next_heartbeat {
            next_heartbeat = now_ms() + heartbeat_ms;
            let (settings, now_digest) = current_settings(&orch, &project_id).await?;
            if now_digest != digest {
                digest = now_digest;
                if let Err(missing) = ports::capabilities(&orch, &settings) {
                    let missing: Vec<String> = missing.iter().map(ToString::to_string).collect();
                    log::info!(
                        "merge queue {project_id}: stopping, its configuration changed: {}",
                        missing.join("; ")
                    );
                    return Ok(());
                }
            }
        }
    }
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// The one driver of a project, released when dropped.
struct Flight {
    orch: Orchestrator,
    project_id: String,
}

impl Flight {
    fn enter(orch: &Orchestrator, project_id: &str) -> Option<Self> {
        orch.merge_queue_ports()
            .begin_driver(project_id)
            .then(|| Self {
                orch: orch.clone(),
                project_id: project_id.to_string(),
            })
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        self.orch.merge_queue_ports().end_driver(&self.project_id);
    }
}

/// The project's queue settings at its default tip, and a digest of them
/// with the base-merge policy, which the heartbeat compares.
async fn current_settings(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<(MergeQueueSettings, String), String> {
    let context = ProjectContext::read(orch, project_id).await?;
    let tip = default_tip(orch, project_id).await?;
    let settings = read_settings(context.git_dir.clone(), tip).await?;
    let gate = policy::read_gate(&context.db, project_id).await;
    let digest = format!(
        "{}|{gate:?}",
        serde_json::to_string(&settings).unwrap_or_default()
    );
    Ok((settings, digest))
}

async fn read_settings(git_dir: PathBuf, tip: String) -> Result<MergeQueueSettings, String> {
    tokio::task::spawn_blocking(move || {
        let tree = GitTree::read(&git_dir, &tip)?;
        Ok(ScopeConfig::in_tree(&tree)
            .map(|config| config.queue)
            .unwrap_or_default())
    })
    .await
    .map_err(|error| format!("read the queue's settings: {error}"))?
}

/// The project's queue settings and checks contract at its default tip: what
/// the harness's check-in reads to decide whether the queue is open and which
/// gate lanes the queue runs itself.
pub(crate) async fn config_at_tip(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<ScopeConfig, String> {
    let context = ProjectContext::read(orch, project_id).await?;
    let tip = default_tip(orch, project_id).await?;
    let git_dir = context.git_dir.clone();
    tokio::task::spawn_blocking(move || {
        let tree = GitTree::read(&git_dir, &tip)?;
        Ok(ScopeConfig::in_tree(&tree).unwrap_or_default())
    })
    .await
    .map_err(|error| format!("read the queue's settings: {error}"))?
}

struct ProjectContext {
    db: Arc<LocalDb>,
    repo_path: String,
    git_dir: PathBuf,
    default_branch: String,
}

impl ProjectContext {
    async fn read(orch: &Orchestrator, project_id: &str) -> Result<Self, String> {
        let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
            .await
            .map_err(|error| format!("the project's database is unavailable: {error}"))?;
        let (repo_path, default_branch) = db
            .query_opt(
                "SELECT repo_path, default_branch FROM projects WHERE id = ?1",
                (project_id.to_string(),),
                |row| {
                    use cairn_db::storage::RowExt;
                    Ok((row.text(0)?, row.opt_text(1)?))
                },
            )
            .await
            .map_err(|error| format!("the project is unreadable: {error}"))?
            .ok_or_else(|| format!("project {project_id} does not exist"))?;
        Ok(Self {
            git_dir: PathBuf::from(&repo_path).join(".git"),
            repo_path,
            default_branch: default_branch.unwrap_or_else(|| "main".to_string()),
            db,
        })
    }
}

/// A lane's settled answer.
enum LaneState {
    Open,
    Settled(Option<String>),
}

const OPEN_LANE_STATES: [&str; 4] = ["accepted", "queued", "granted", "running"];

/// What a batch's lanes came to, once every lane settled.
struct Settled {
    observed_candidates: BTreeMap<String, String>,
    verdicts: BTreeMap<String, (Option<String>, LaneVerdict)>,
}

impl Settled {
    fn infrastructure(&self) -> Option<String> {
        self.verdicts
            .iter()
            .find_map(|(lane, (_, verdict))| match verdict {
                LaneVerdict::Infrastructure { reason } => Some(format!("{lane}: {reason}")),
                _ => None,
            })
    }

    fn red(&self) -> Identities {
        self.verdicts
            .values()
            .flat_map(|(_, verdict)| match verdict {
                LaneVerdict::Red { failures } => failures.clone(),
                _ => Identities::new(),
            })
            .collect()
    }
}

fn infrastructure_backoff_ms(consecutive: usize) -> i64 {
    let doublings = consecutive.saturating_sub(1).min(16) as u32;
    BACKOFF_BASE_MS
        .saturating_mul(1_i64 << doublings)
        .min(BACKOFF_MAX_MS)
}

fn redelivery_ms(attempts: i64) -> i64 {
    let doublings = attempts.clamp(0, 16) as u32;
    10_000_i64
        .saturating_mul(1_i64 << doublings)
        .min(MAX_REDELIVERY_MS)
}

fn short(sha: &str) -> &str {
    &sha[..sha.len().min(12)]
}

fn planning_entry(mut entry: QueueEntry, scope: CandidateScope) -> (QueueEntry, EntryScope) {
    if scope.protected_risk && entry.risk_tier == RiskTier::Ordinary {
        entry.risk_tier = RiskTier::High;
        entry.risk_reason = Some(store::PROTECTED_RISK_REASON.into());
    }
    (entry, scope.entry_scope())
}

#[derive(Default)]
struct CarryCache {
    tip: String,
    batches: BTreeMap<String, CarryProof>,
}

#[derive(PartialEq, Eq)]
struct CarryProof {
    candidate: String,
    open: BTreeSet<String>,
}

struct Driver<'a> {
    orch: &'a Orchestrator,
    project_id: &'a str,
    db: Arc<LocalDb>,
    repo_path: String,
    git_dir: PathBuf,
    default_branch: String,
    tip: String,
    settings: MergeQueueSettings,
    now_ms: i64,
    report: TickReport,
}

impl<'a> Driver<'a> {
    async fn open(
        orch: &'a Orchestrator,
        project_id: &'a str,
        now_ms: i64,
    ) -> Result<Self, String> {
        let context = ProjectContext::read(orch, project_id).await?;
        let tip = default_tip(orch, project_id).await?;
        let settings = read_settings(context.git_dir.clone(), tip.clone()).await?;
        Ok(Self {
            orch,
            project_id,
            db: context.db,
            repo_path: context.repo_path,
            git_dir: context.git_dir,
            default_branch: context.default_branch,
            tip,
            settings,
            now_ms,
            report: TickReport::default(),
        })
    }

    fn effect(&mut self, effect: Effect) {
        self.report.effects.push(effect);
    }

    fn identity(&self) -> CandidateIdentity {
        CandidateIdentity {
            name: "Cairn merge queue".into(),
            email: "merge-queue@cairn.invalid".into(),
            timestamp: self.now_ms / 1000,
        }
    }

    fn execution(&self) -> Result<Arc<dyn ports::MergeQueueExecution>, String> {
        self.orch
            .merge_queue_ports()
            .execution()
            .ok_or_else(|| "the execution port is not installed".to_string())
    }

    fn promotion(&self) -> Result<Arc<dyn ports::MergeQueuePromotion>, String> {
        self.orch
            .merge_queue_ports()
            .promotion()
            .ok_or_else(|| "the promotion port is not installed".to_string())
    }

    fn breaker_window_ms(&self) -> i64 {
        self.settings
            .breaker
            .window
            .seconds()
            .map(|seconds| seconds as i64 * 1000)
            .unwrap_or(1_800_000)
    }

    async fn tick(&mut self, carry: &mut CarryCache) -> Result<(), String> {
        // 1b. Publication settlement runs before the policy stop, so a
        // refusal never strands a batch that already landed.
        self.settle_publications().await?;
        if let PolicyGate::Refused(reason) =
            policy::guard(&self.db, self.project_id, self.now_ms).await
        {
            log::info!("merge queue {}: closed: {reason}", self.project_id);
            return self.drain().await;
        }
        self.stale(carry).await?;
        self.adopt_queued().await?;
        self.settle_running().await?;
        self.recover_all().await?;
        self.plan().await?;
        self.drain().await
    }

    async fn live(&self) -> Result<Vec<QueueBatch>, String> {
        store::live_batches(&self.db, self.project_id)
            .await
            .map_err(|error| error.to_string())
    }

    async fn holds_for_main_red_fix(
        &self,
        pool: Pool,
        purpose: BatchPurpose,
    ) -> Result<bool, String> {
        Ok(pool == Pool::M
            && matches!(purpose, BatchPurpose::Ordinary | BatchPurpose::Survivor)
            && self
                .live()
                .await?
                .iter()
                .any(|batch| batch.purpose == BatchPurpose::MainRedFix))
    }

    async fn held(&self, batch_id: &str) -> Result<Vec<QueueEntry>, String> {
        Ok(store::active_entries(&self.db, self.project_id)
            .await
            .map_err(|error| error.to_string())?
            .into_iter()
            .filter(|entry| {
                entry.state == EntryState::Batched
                    && entry.owner_batch_id.as_deref() == Some(batch_id)
            })
            .collect())
    }

    async fn transition(&mut self, transition: BatchTransition) -> Result<bool, String> {
        self.transition_with_cap(transition, None).await
    }

    async fn transition_with_cap(
        &mut self,
        transition: BatchTransition,
        cap: Option<i64>,
    ) -> Result<bool, String> {
        match store::transition_batch_with_cap(&self.db, &transition, cap)
            .await
            .map_err(|error| error.to_string())?
        {
            Fenced::Applied { .. } => Ok(true),
            other => {
                log::info!(
                    "merge queue {}: batch {} → {} did not apply ({other:?}); the next tick \
                     re-reads it",
                    self.project_id,
                    transition.batch_id,
                    transition.to.as_str()
                );
                Ok(false)
            }
        }
    }

    async fn set_wait(
        &mut self,
        entry_id: &str,
        wait: Option<EntryWait>,
        base: Option<&str>,
    ) -> Result<(), String> {
        store::set_entry_wait(&self.db, entry_id, wait, base, self.now_ms)
            .await
            .map_err(|error| error.to_string())?;
        if let Some(wait) = wait {
            self.effect(Effect::Waiting {
                entry_id: entry_id.to_string(),
                wait,
            });
        }
        Ok(())
    }

    async fn enqueue(&mut self, item: NewOutboxItem) -> Result<(), String> {
        store::enqueue_outbox(&self.db, self.project_id, &item, self.now_ms)
            .await
            .map_err(|error| error.to_string())
    }

    async fn notice(
        &mut self,
        dedupe_key: String,
        subject: &str,
        text: String,
    ) -> Result<(), String> {
        let item = outbox_item(
            OutboxKind::Notice,
            dedupe_key,
            subject,
            &NoticePayload { text },
        );
        self.enqueue(item).await
    }

    async fn retire_terminal_pins(&mut self) {
        let batches = match landing::pending_merge_queue_pins(self.orch, &self.repo_path).await {
            Ok(batches) => batches,
            Err(error) => {
                log::warn!("merge queue {}: {error}", self.project_id);
                self.report.wake_at(self.now_ms + 5_000);
                return;
            }
        };
        for id in batches {
            match self.retire_terminal_pin(&id).await {
                Ok(true) => {}
                Ok(false) => self.report.wake_at(self.now_ms + 5_000),
                Err(error) => {
                    log::warn!(
                        "merge queue {}: batch {id}'s pin was not released: {error}",
                        self.project_id
                    );
                    self.report.wake_at(self.now_ms + 5_000);
                }
            }
        }
    }

    async fn retire_terminal_pin(&self, id: &str) -> Result<bool, String> {
        if crate::fleet::purpose::is_regeneration_owner(id) {
            if !self.orch.fleet.orphaned_regeneration_drained(id).await? {
                return Ok(false);
            }
            landing::retire_merge_queue_pin(self.orch, &self.repo_path, id, None).await?;
            return Ok(true);
        }
        let Some(batch) = store::get_batch(&self.db, id)
            .await
            .map_err(|error| error.to_string())?
        else {
            return Ok(true);
        };
        if batch.project_id != self.project_id || !batch.state.is_terminal() {
            return Ok(true);
        }
        if !self
            .execution()?
            .drain(
                self.orch,
                id,
                batch.state_reason.as_deref().unwrap_or("terminal"),
            )
            .await?
        {
            return Ok(false);
        }
        landing::retire_merge_queue_pin(
            self.orch,
            &self.repo_path,
            id,
            batch.candidate_sha.as_deref(),
        )
        .await?;
        Ok(true)
    }

    /// End `batch` aborted with `reason`, requeueing every entry it holds
    /// into `wait`.
    async fn abort_requeue(
        &mut self,
        batch: &QueueBatch,
        reason: &str,
        wait: Option<EntryWait>,
    ) -> Result<Vec<QueueEntry>, String> {
        let held = self.held(&batch.id).await?;
        let applied = self
            .transition(BatchTransition {
                batch_id: batch.id.clone(),
                expected_generation: batch.claim_generation,
                to: BatchState::Aborted,
                wait: None,
                reason: Some(reason.to_string()),
                entries: held
                    .iter()
                    .map(|entry| (entry.id.clone(), EntryDisposition::Requeued))
                    .collect(),
                outbox: Vec::new(),
                incident: None,
                now_ms: self.now_ms,
            })
            .await?;
        if !applied {
            return Ok(Vec::new());
        }
        // The transition cleared each entry's wait; a crash before this only
        // readmits it early.
        if wait.is_some() {
            for entry in &held {
                self.set_wait(&entry.id, wait, None).await?;
            }
        }
        self.effect(Effect::Aborted {
            batch_id: batch.id.clone(),
            reason: reason.to_string(),
        });
        Ok(held)
    }

    // ─── 1b. Publication settlement ──────────────────────────────────────────────────────────────────

    /// A batch waiting `publishing` whose attempt landed is finished here.
    /// A pending attempt is landing recovery's; one that settled not landed
    /// is released by recovery and then stales or republishes as a running
    /// batch with green lanes.
    async fn settle_publications(&mut self) -> Result<(), String> {
        use crate::merge_requests::landing_journal::{publication_settlement, AttemptSettlement};
        for batch in self.live().await? {
            if batch.wait != Some(BatchWait::Publishing) {
                continue;
            }
            let Some(attempt) = batch.publication_ref.clone() else {
                continue;
            };
            if publication_settlement(&self.db, &attempt).await? == AttemptSettlement::Landed {
                let landed = batch.candidate_sha.clone().unwrap_or_default();
                self.finish_landed(&batch, &landed, &attempt).await?;
            }
        }
        Ok(())
    }

    /// Record `batch` landed, owing its follow-ups in phase order, and
    /// deliver them at once.
    async fn finish_landed(
        &mut self,
        batch: &QueueBatch,
        landed_sha: &str,
        publication_id: &str,
    ) -> Result<(), String> {
        let held = self.held(&batch.id).await?;
        let mut outbox = Vec::new();
        let tree_oid = batch.tree_oid.clone().unwrap_or_default();
        let mut suites = Vec::new();
        let mut strict = true;
        for (lane, _, observation) in store::batch_lanes(&self.db, &batch.id)
            .await
            .map_err(|error| error.to_string())?
        {
            let Some(observation) = observation else {
                strict = false;
                continue;
            };
            // A tolerated red (a P0 unblock's inherited failure) is never
            // promoted as main's verdict.
            let verdict = lane_verdict(&self.db, Some(&observation)).await?;
            strict &= verdict == LaneVerdict::StrictGreen;
            if !matches!(
                verdict,
                LaneVerdict::StrictGreen | LaneVerdict::FlakyGreen { .. }
            ) {
                continue;
            }
            if let Some(read) = read_observation(&self.db, &observation).await? {
                suites.push(read.suite.clone());
            }
            outbox.push(outbox_item(
                OutboxKind::Promote,
                keys::promote(&batch.id, &lane),
                &batch.id,
                &PromotePayload {
                    batch_id: batch.id.clone(),
                    lane,
                    observation_id: observation,
                    base_oid: batch.base_sha.clone(),
                    landed_oid: landed_sha.to_string(),
                    tree_oid: tree_oid.clone(),
                    publication_id: publication_id.to_string(),
                },
            ));
        }
        outbox.push(outbox_item(
            OutboxKind::FollowBaseAdvance,
            keys::follow(&batch.id),
            &batch.id,
            &FollowPayload {
                batch_id: batch.id.clone(),
                landed_sha: landed_sha.to_string(),
            },
        ));
        for entry in &held {
            outbox.push(outbox_item(
                OutboxKind::AcceptedReceipt,
                keys::accepted(&entry.id, &batch.id),
                &entry.id,
                &AcceptedPayload {
                    batch_id: batch.id.clone(),
                    entry_id: entry.id.clone(),
                    landed_sha: landed_sha.to_string(),
                    publication_id: publication_id.to_string(),
                },
            ));
        }
        // A head that landed alone was judged on its own suites.
        if let [only] = held.as_slice() {
            outbox.push(outbox_item(
                OutboxKind::RiskOutcome,
                keys::risk(&only.id, &batch.id),
                &only.id,
                &RiskPayload {
                    batch_id: Some(batch.id.clone()),
                    entry_id: only.id.clone(),
                    witness: Some(OutcomeWitnessKind::SoloSuite {
                        suite: suites.first().cloned().unwrap_or_default(),
                        passed: true,
                        exact_base_verified: false,
                        failure_codes: Vec::new(),
                    }),
                    pairwise_partner: None,
                    suite: suites.first().cloned().unwrap_or_default(),
                    evidence: Vec::new(),
                },
            ));
        }
        let cap = if batch.purpose == BatchPurpose::Ordinary && strict {
            Some(self.next_cap(SizingSignal::CleanGreen).await?)
        } else {
            None
        };
        let applied = self
            .transition_with_cap(
                BatchTransition {
                    batch_id: batch.id.clone(),
                    expected_generation: batch.claim_generation,
                    to: BatchState::Landed,
                    wait: None,
                    reason: Some("landed".into()),
                    entries: held
                        .iter()
                        .map(|entry| (entry.id.clone(), EntryDisposition::Landed))
                        .collect(),
                    outbox,
                    incident: None,
                    now_ms: self.now_ms,
                },
                cap,
            )
            .await?;
        if applied {
            self.effect(Effect::Landed {
                batch_id: batch.id.clone(),
                landed_sha: landed_sha.to_string(),
            });
            self.drain().await?;
        }
        Ok(())
    }

    // ─── 2. Stale ──────────────────────────────────────────────────────────────────────────────────────────

    async fn stale(&mut self, carry: &mut CarryCache) -> Result<(), String> {
        let live = self.live().await?;
        if carry.tip != self.tip {
            carry.tip.clone_from(&self.tip);
            carry.batches.clear();
        }
        carry
            .batches
            .retain(|id, _| live.iter().any(|batch| &batch.id == id));
        // A red batch whose survivor landed holds only its suspects, and its
        // remaining contrast (their probes) is judged on its own base, which
        // that landing is expected to have moved. It and its probes finish
        // where they are.
        let mut settling = BTreeSet::new();
        for batch in &live {
            if batch.state != BatchState::VerifyingSurvivors {
                continue;
            }
            let survivor_landed = store::child_batches(&self.db, &batch.id)
                .await
                .map_err(|error| error.to_string())?
                .iter()
                .any(|child| {
                    child.purpose == BatchPurpose::Survivor && child.state == BatchState::Landed
                });
            if survivor_landed {
                settling.insert(batch.id.clone());
            }
        }
        let mut stale: Vec<QueueBatch> = live
            .into_iter()
            .filter(|batch| {
                batch.base_sha != self.tip
                    && batch.wait != Some(BatchWait::Publishing)
                    && !settling.contains(&batch.id)
                    && !batch
                        .parent_batch_id
                        .as_ref()
                        .is_some_and(|parent| settling.contains(parent))
            })
            .collect();
        stale.sort_by_key(|batch| Reverse((batch.created_at_ms, batch.id.clone())));
        let stale_notify = self.settings.stale_notify.max(1) as usize;
        for batch in stale {
            let Some(batch) = store::get_batch(&self.db, &batch.id)
                .await
                .map_err(|error| error.to_string())?
            else {
                continue;
            };
            if batch.pool == Pool::H
                && batch.state == BatchState::Running
                && batch.parent_batch_id.is_none()
            {
                let mut open = BTreeSet::new();
                let mut failed = false;
                for (lane, state) in self.lane_states(&batch).await? {
                    match state {
                        LaneState::Open => {
                            open.insert(lane);
                        }
                        LaneState::Settled(observation) => {
                            failed |= matches!(
                                lane_verdict(&self.db, observation.as_deref()).await?,
                                LaneVerdict::Red { .. } | LaneVerdict::Infrastructure { .. }
                            );
                        }
                    }
                }
                if !failed
                    && !open.is_empty()
                    && self.can_finish_on_old_base(&batch, open, carry).await
                {
                    continue;
                }
            }
            carry.batches.remove(&batch.id);
            for entry in self.abort_requeue(&batch, "stale", None).await? {
                let stale_count = store::requeue_history(&self.db, &entry.id)
                    .await
                    .map_err(|error| error.to_string())?
                    .iter()
                    .filter(|requeue| requeue.batch_reason.as_deref() == Some("stale"))
                    .count();
                if stale_count > 0 && stale_count % stale_notify == 0 {
                    self.notice(
                        keys::stale(&entry.id, stale_count),
                        &entry.id,
                        format!(
                            "Merge queue: {} (issue {}) was requeued {stale_count} times \
                             because the base kept moving under its batch.",
                            entry.branch, entry.issue_id
                        ),
                    )
                    .await?;
                }
            }
        }
        Ok(())
    }

    // ─── 7. Settle ─────────────────────────────────────────────────────────────────────────────────────────

    /// Each lane's state, recording any observation execution has settled.
    async fn lane_states(&self, batch: &QueueBatch) -> Result<BTreeMap<String, LaneState>, String> {
        let recorded = store::batch_lanes(&self.db, &batch.id)
            .await
            .map_err(|error| error.to_string())?;
        let statuses = self.execution()?.reconcile(self.orch, &batch.id).await?;
        let mut states = BTreeMap::new();
        for (lane, _, observation) in recorded {
            let state = match (observation, statuses.get(&lane)) {
                (Some(observation), _) => LaneState::Settled(Some(observation)),
                (None, Some(status)) if OPEN_LANE_STATES.contains(&status.state.as_str()) => {
                    LaneState::Open
                }
                (None, Some(status)) => match &status.observation_id {
                    Some(observation) => {
                        store::settle_lane(&self.db, &batch.id, &lane, observation, self.now_ms)
                            .await
                            .map_err(|error| error.to_string())?;
                        LaneState::Settled(Some(observation.clone()))
                    }
                    None => LaneState::Settled(None),
                },
                (None, None) => LaneState::Settled(None),
            };
            states.insert(lane, state);
        }
        Ok(states)
    }

    /// The batch's verdicts once every lane settled, else `None`.
    async fn settled(&self, batch: &QueueBatch) -> Result<Option<Settled>, String> {
        let mut observed_candidates = BTreeMap::new();
        let mut verdicts = BTreeMap::new();
        for (lane, state) in self.lane_states(batch).await? {
            let LaneState::Settled(observation) = state else {
                return Ok(None);
            };
            let read = match observation.as_deref() {
                Some(id) => read_observation(&self.db, id).await?,
                None => None,
            };
            let verdict = match read {
                Some(read) => {
                    let matches_lane = lane == read.suite
                        || lane == format!("{}@{}", read.suite, read.row.platform);
                    if matches_lane {
                        observed_candidates.insert(lane.clone(), read.row.commit.clone());
                    }
                    read.lane_verdict()
                }
                None => LaneVerdict::Infrastructure {
                    reason: match &observation {
                        Some(id) => format!("observation {id} does not exist"),
                        None => "the lane recorded no observation".into(),
                    },
                },
            };
            verdicts.insert(lane, (observation, verdict));
        }
        Ok(Some(Settled {
            observed_candidates,
            verdicts,
        }))
    }

    async fn can_finish_on_old_base(
        &self,
        batch: &QueueBatch,
        open: BTreeSet<String>,
        carry: &mut CarryCache,
    ) -> bool {
        let Some(original) = batch
            .sealed_json
            .as_deref()
            .and_then(|json| serde_json::from_str::<SealedCandidate>(json).ok())
        else {
            return false;
        };
        let proof = CarryProof {
            candidate: original.candidate_sha.clone(),
            open,
        };
        if carry.batches.get(&batch.id) == Some(&proof) {
            return true;
        }
        match self
            .compare_carried_lanes(batch, &original, &proof.open)
            .await
        {
            Ok(true) => {
                carry.batches.insert(batch.id.clone(), proof);
                true
            }
            Ok(false) => false,
            Err(error) => {
                log::info!(
                    "merge queue {}: could not prove carry for {}: {error}",
                    self.project_id,
                    batch.id
                );
                false
            }
        }
    }

    async fn compare_carried_lanes(
        &self,
        batch: &QueueBatch,
        original: &SealedCandidate,
        open: &BTreeSet<String>,
    ) -> Result<bool, String> {
        let (git_dir, base, tip) = (
            self.git_dir.clone(),
            batch.base_sha.clone(),
            self.tip.clone(),
        );
        let forward = tokio::task::spawn_blocking(move || {
            screen::merge_base(&git_dir, &base, &tip).map(|fork| fork == base)
        })
        .await
        .map_err(|error| error.to_string())??;
        if !forward || original.base != batch.base_sha {
            return Ok(false);
        }
        let mut held = self.held(&batch.id).await?;
        let mut members = Vec::with_capacity(original.members.len());
        for member in &original.members {
            let Some(index) = held
                .iter()
                .position(|entry| entry.id == member.entry_id && entry.head_sha == member.head_sha)
            else {
                return Ok(false);
            };
            members.push(held.swap_remove(index));
        }
        if !held.is_empty() || members.is_empty() {
            return Ok(false);
        }
        let textual = self.screen(&self.tip, &members).await?;
        if textual.included().count() != members.len() {
            return Ok(false);
        }
        let admitted = self.admitted_scope(&self.tip, &textual).await?;
        let replay = self
            .build_seal(textual, admitted)
            .await?
            .map_err(|error| format!("{error:?}"))?;
        let old_lanes = ports::sealed_lanes(&original.scope);
        let new_lanes = ports::sealed_lanes(&replay.scope);
        let mut pairs = Vec::with_capacity(open.len());
        for key in open {
            let (Some(old), Some(new)) = (
                old_lanes.iter().find(|lane| &lane.lane_key == key),
                new_lanes.iter().find(|lane| &lane.lane_key == key),
            ) else {
                return Ok(false);
            };
            pairs.push((old.clone(), new.clone()));
        }
        self.execution()?
            .open_lanes_compatible(
                self.orch,
                self.project_id,
                &batch.id,
                &original.candidate_sha,
                &replay.candidate_sha,
                &pairs,
            )
            .await
    }

    async fn settle_running(&mut self) -> Result<(), String> {
        for batch in self.live().await? {
            if batch.state != BatchState::Running || batch.wait == Some(BatchWait::Publishing) {
                continue;
            }
            let Some(settled) = self.settled(&batch).await? else {
                continue;
            };
            if batch.base_sha != self.tip && batch.parent_batch_id.is_none() {
                self.abort_requeue(&batch, "stale", None).await?;
                continue;
            }
            if batch.purpose == BatchPurpose::RecoveryProbe {
                let (to, reason) = if settled.infrastructure().is_some() {
                    (BatchState::Aborted, "probe:infrastructure")
                } else if settled.red().is_empty() {
                    (BatchState::Aborted, "probe:green")
                } else {
                    (BatchState::Ejected, "probe:red")
                };
                let applied = self
                    .transition(BatchTransition {
                        batch_id: batch.id.clone(),
                        expected_generation: batch.claim_generation,
                        to,
                        wait: None,
                        reason: Some(reason.into()),
                        entries: Vec::new(),
                        outbox: Vec::new(),
                        incident: None,
                        now_ms: self.now_ms,
                    })
                    .await?;
                if applied {
                    self.effect(Effect::Recovery {
                        batch_id: batch.id.clone(),
                        action: reason.into(),
                    });
                }
                continue;
            }
            if let Some(reason) = settled.infrastructure() {
                self.abort_requeue(
                    &batch,
                    &format!("infrastructure:{reason}"),
                    Some(EntryWait::Infrastructure),
                )
                .await?;
                continue;
            }
            if batch.purpose == BatchPurpose::Survivor && settled.red().is_empty() {
                use cairn_merge_queue_core::settlement::{
                    survivor_publication, ObservedLane, Publication,
                };
                let sealed = batch
                    .sealed_json
                    .as_deref()
                    .and_then(|json| serde_json::from_str::<SealedCandidate>(json).ok());
                let missing = LaneVerdict::Infrastructure {
                    reason: "a sealed survivor lane has no observation".into(),
                };
                let lanes = sealed
                    .iter()
                    .flat_map(|candidate| ports::sealed_lanes(&candidate.scope))
                    .map(|lane| ObservedLane {
                        candidate: settled
                            .observed_candidates
                            .get(&lane.lane_key)
                            .map(String::as_str),
                        verdict: settled
                            .verdicts
                            .get(&lane.lane_key)
                            .map_or(&missing, |(_, verdict)| verdict),
                    });
                let candidate = sealed.as_ref().map(|seal| seal.candidate_sha.as_str());
                match survivor_publication(candidate, lanes) {
                    Publication::Publish => self.publish(&batch).await?,
                    Publication::Refuse => {
                        self.abort_requeue(
                            &batch,
                            "refused:survivor lacks candidate-bound green lane evidence",
                            None,
                        )
                        .await?;
                    }
                }
                continue;
            }
            if settled.red().is_empty() {
                self.publish(&batch).await?;
                continue;
            }
            self.effect(Effect::Red {
                batch_id: batch.id.clone(),
            });
            if batch.purpose == BatchPurpose::MainRedFix {
                // A P0 unblock may still land, so it stays running.
                self.recover(&batch).await?;
                continue;
            }
            self.transition(BatchTransition {
                batch_id: batch.id.clone(),
                expected_generation: batch.claim_generation,
                to: BatchState::VerifyingSurvivors,
                wait: None,
                reason: Some("red".into()),
                entries: Vec::new(),
                outbox: Vec::new(),
                incident: None,
                now_ms: self.now_ms,
            })
            .await?;
        }
        Ok(())
    }

    async fn next_cap(&self, signal: SizingSignal) -> Result<i64, String> {
        let persisted = store::batch_cap(&self.db, self.project_id)
            .await
            .map_err(|error| error.to_string())?;
        let sizing = self.settings.sizing;
        Ok(i64::from(sizing.next(sizing.current(persisted), signal)))
    }

    async fn size(&mut self, signal: SizingSignal) -> Result<(), String> {
        let next = self.next_cap(signal).await?;
        store::set_batch_cap(&self.db, self.project_id, next, self.now_ms)
            .await
            .map_err(|error| error.to_string())
    }

    // ─── 8. Publish ──────────────────────────────────────────────────────────────────────────────────────────

    async fn publish(&mut self, batch: &QueueBatch) -> Result<(), String> {
        if batch.base_sha != self.tip
            || self
                .holds_for_main_red_fix(batch.pool, batch.purpose)
                .await?
        {
            return Ok(());
        }
        let Some(sealed) = batch
            .sealed_json
            .as_deref()
            .and_then(|json| serde_json::from_str::<SealedCandidate>(json).ok())
        else {
            self.abort_requeue(batch, "refused:unreadable seal", None)
                .await?;
            return Ok(());
        };
        let outcome =
            landing::land_merge_queue_batch(self.orch, self.project_id, batch, &sealed).await;
        let fresh = store::get_batch(&self.db, &batch.id)
            .await
            .map_err(|error| error.to_string())?;
        let word = match &outcome {
            Ok(BatchPublication::Landed { .. }) => "landed",
            Ok(BatchPublication::Stale(_)) => "stale",
            Ok(BatchPublication::Refused(_)) => "refused",
            Ok(BatchPublication::Unknown { .. }) => "unknown",
            Err(_) => "error",
        };
        self.effect(Effect::Published {
            batch_id: batch.id.clone(),
            outcome: word.into(),
        });
        match outcome {
            Ok(BatchPublication::Landed {
                landed_sha,
                publication_id,
            }) => {
                if let Some(fresh) = fresh {
                    self.finish_landed(&fresh, &landed_sha, &publication_id)
                        .await?;
                }
            }
            // The next tick finds the batch stale.
            Ok(BatchPublication::Stale(_)) => {}
            Ok(BatchPublication::Refused(why)) => {
                if let Some(fresh) = fresh {
                    self.abort_requeue(&fresh, &format!("refused:{why}"), None)
                        .await?;
                }
            }
            // Landing recovery settles it; step 1b then finishes it.
            Ok(BatchPublication::Unknown { .. }) => {}
            Err(error) => log::warn!(
                "merge queue {}: batch {} was not published: {error}",
                self.project_id,
                batch.id
            ),
        }
        Ok(())
    }

    // ─── 3–6. Plan, coalesce, assemble, submit ──────────────────────────────────────────────────────────────────

    /// Whether a queued entry's wait still holds it out of planning,
    /// clearing a wait that no longer does.
    async fn admissible(&mut self, entry: &QueueEntry) -> Result<bool, String> {
        match entry.wait {
            Some(EntryWait::Infrastructure) => {
                let consecutive = store::requeue_history(&self.db, &entry.id)
                    .await
                    .map_err(|error| error.to_string())?
                    .iter()
                    .rev()
                    .take_while(|requeue| {
                        requeue
                            .batch_reason
                            .as_deref()
                            .is_some_and(|reason| reason.starts_with("infrastructure"))
                    })
                    .count();
                let until = entry.wait_since_ms.unwrap_or(self.now_ms)
                    + infrastructure_backoff_ms(consecutive.max(1));
                if self.now_ms < until {
                    self.report.wake_at(until);
                    return Ok(false);
                }
            }
            Some(EntryWait::BaseRed) if entry.wait_base_sha.as_deref() == Some(&self.tip) => {
                return Ok(false);
            }
            _ => {}
        }
        if matches!(
            entry.wait,
            Some(EntryWait::Infrastructure | EntryWait::BaseRed | EntryWait::PolicyBlocked)
        ) {
            self.set_wait(&entry.id, None, None).await?;
        }
        Ok(true)
    }

    /// The scope each entry's head classifies to, classifying any not yet
    /// classified against the tip.
    async fn scopes(
        &mut self,
        entries: &[QueueEntry],
    ) -> Result<Vec<Option<CandidateScope>>, String> {
        let mut scopes = Vec::with_capacity(entries.len());
        for entry in entries {
            if let Some(scope) = entry.scope_json.as_deref().and_then(|json| {
                let value: serde_json::Value = serde_json::from_str(json).ok()?;
                value.get("protectedRisk")?;
                serde_json::from_value::<CandidateScope>(value).ok()
            }) {
                scopes.push(Some(scope));
                continue;
            }
            let (git_dir, tip, head) = (
                self.git_dir.clone(),
                self.tip.clone(),
                entry.head_sha.clone(),
            );
            let classified =
                tokio::task::spawn_blocking(move || -> Result<CandidateScope, String> {
                    let fork = screen::merge_base(&git_dir, &tip, &head)?;
                    let base_config = ScopeConfig::in_tree(&GitTree::read(&git_dir, &tip)?);
                    let head_config = ScopeConfig::in_tree(&GitTree::read(&git_dir, &head)?);
                    classify(
                        &git_dir,
                        &fork,
                        &head,
                        base_config.as_ref(),
                        head_config.as_ref(),
                    )
                })
                .await
                .map_err(|error| format!("classify a head: {error}"))?;
            match classified {
                Ok(scope) => {
                    let json = serde_json::to_string(&scope).map_err(|error| error.to_string())?;
                    store::set_entry_scope(
                        &self.db,
                        &entry.id,
                        &json,
                        scope.protected_risk,
                        self.now_ms,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                    scopes.push(Some(scope));
                }
                Err(error) => {
                    log::info!(
                        "merge queue {}: {} did not classify: {error}",
                        self.project_id,
                        entry.id
                    );
                    self.set_wait(&entry.id, Some(EntryWait::Infrastructure), None)
                        .await?;
                    scopes.push(None);
                }
            }
        }
        Ok(scopes)
    }

    async fn plan(&mut self) -> Result<(), String> {
        let mut queued = Vec::new();
        for entry in store::active_entries(&self.db, self.project_id)
            .await
            .map_err(|error| error.to_string())?
        {
            if entry.state != EntryState::Queued {
                continue;
            }
            self.inherit_incident(&entry).await?;
            if self.admissible(&entry).await? {
                queued.push(entry);
            }
        }
        if queued.is_empty() {
            return Ok(());
        }
        let scopes = self.scopes(&queued).await?;
        let scoped: Vec<(QueueEntry, EntryScope)> = queued
            .into_iter()
            .zip(scopes)
            .filter_map(|(entry, scope)| scope.map(|scope| planning_entry(entry, scope)))
            .collect();
        let mut busy = BTreeSet::new();
        for batch in self.live().await? {
            if let Some(sealed) = batch
                .sealed_json
                .as_deref()
                .and_then(|json| serde_json::from_str::<SealedCandidate>(json).ok())
            {
                busy.extend(sealed.scope.identifier_rules);
            }
        }
        let cap = self.settings.sizing.current(
            store::batch_cap(&self.db, self.project_id)
                .await
                .map_err(|error| error.to_string())?,
        );
        let mut waits = BTreeMap::new();
        self.plan_pool(Pool::H, &scoped, cap, &busy, false, &mut waits)
            .await?;
        let held = self
            .holds_for_main_red_fix(Pool::M, BatchPurpose::Ordinary)
            .await?;
        self.plan_pool(Pool::M, &scoped, cap, &busy, held, &mut waits)
            .await?;
        self.notify_platform_waits(waits).await
    }

    async fn inherit_incident(&mut self, entry: &QueueEntry) -> Result<(), String> {
        let (None, Some(previous)) = (&entry.incident_ref, &entry.reentry_of) else {
            return Ok(());
        };
        let inherited = store::get_entry(&self.db, previous)
            .await
            .map_err(|error| error.to_string())?
            .and_then(|previous| previous.incident_ref);
        if let Some(incident) = inherited {
            store::attach_incident(
                &self.db,
                std::slice::from_ref(&entry.id),
                &incident,
                self.now_ms,
            )
            .await
            .map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    async fn plan_pool(
        &mut self,
        pool: Pool,
        scoped: &[(QueueEntry, EntryScope)],
        cap: u32,
        busy: &BTreeSet<String>,
        held: bool,
        waits: &mut BTreeMap<String, PlatformWaitGroup>,
    ) -> Result<(), String> {
        let in_pool: Vec<&(QueueEntry, EntryScope)> = scoped
            .iter()
            .filter(|(_, scope)| scope.pool() == pool)
            .collect();
        if in_pool.is_empty() {
            return Ok(());
        }
        // Each distinct platform lane asked once.
        let mut ready = BTreeMap::new();
        let execution = self.execution()?;
        for (_, scope) in &in_pool {
            for lane in &scope.platform_lanes {
                let key = lane.lane_key();
                if ready.contains_key(&key) {
                    continue;
                }
                let answer = execution
                    .pool_ready(
                        self.orch,
                        self.project_id,
                        &self.tip,
                        ports::isolation(pool),
                        &[ports::sealed_lane(lane)],
                    )
                    .await;
                let is_ready = match answer {
                    Ok(ready) => ready,
                    Err(error) => {
                        let hour = self.now_ms / 3_600_000;
                        if !held {
                            self.notice(
                                keys::unplaceable(&key, hour),
                                &key,
                                format!("Merge queue: lane {key} cannot be placed: {error}"),
                            )
                            .await?;
                        }
                        MergeQueueReadiness::PlatformUnavailable
                    }
                };
                ready.insert(key, is_ready);
            }
        }
        let projected: Vec<_> = in_pool
            .iter()
            .map(|(entry, _)| planner::project(entry))
            .collect();
        let candidates: Vec<Candidate<'_>> = projected
            .iter()
            .zip(in_pool.iter())
            .map(|(entry, (_, scope))| Candidate {
                entry,
                scope: scope.clone(),
            })
            .collect();
        let is_ready = |lane: &super::scope::ScopedLane| {
            ready.get(&lane.lane_key()) == Some(&MergeQueueReadiness::Ready)
        };
        let plan = planner::plan_next(pool, &candidates, cap, &is_ready, busy);
        let blocked: BTreeMap<_, _> = plan
            .blocked
            .iter()
            .map(|(id, reason)| (id.as_str(), reason))
            .collect();
        let notify_after_ms = duration_ms(&self.settings.platform_wait.notify_after, 300_000);
        for (entry, scope) in &in_pool {
            let unavailable: Vec<_> = scope
                .platform_lanes
                .iter()
                .filter_map(|lane| {
                    let key = lane.lane_key();
                    (ready.get(&key) == Some(&MergeQueueReadiness::PlatformUnavailable))
                        .then_some((lane, key))
                })
                .collect();
            if unavailable.is_empty() {
                let rules_blocked = matches!(
                    blocked.get(entry.id.as_str()),
                    Some(BlockedOn::IdentifierRules { .. })
                ) || (entry.wait == Some(EntryWait::AwaitingPlatform)
                    && !scope.identifier_rules.is_disjoint(busy));
                if rules_blocked {
                    self.set_wait(&entry.id, Some(EntryWait::IdentifierRules), None)
                        .await?;
                } else if entry.wait == Some(EntryWait::AwaitingPlatform) {
                    self.set_wait(&entry.id, None, None).await?;
                }
                continue;
            }
            let since = if entry.wait == Some(EntryWait::AwaitingPlatform) {
                entry.wait_since_ms.unwrap_or(self.now_ms)
            } else {
                self.set_wait(&entry.id, Some(EntryWait::AwaitingPlatform), None)
                    .await?;
                self.now_ms
            };
            if held {
                continue;
            }
            let eligible_at = since.saturating_add(notify_after_ms);
            if self.now_ms < eligible_at {
                self.report.wake_at(eligible_at);
                continue;
            }
            for (lane, key) in unavailable {
                let platform = lane.platform.as_deref().unwrap_or(&key);
                let group = waits.entry(platform.to_string()).or_default();
                group.entries.insert(entry.id.clone());
                group.lanes.insert(key);
            }
        }
        if held {
            return Ok(());
        }
        let Some(admission) = plan.admission else {
            return Ok(());
        };
        let members: Vec<QueueEntry> = admission
            .members
            .iter()
            .filter_map(|id| in_pool.iter().find(|(entry, _)| &entry.id == id))
            .map(|(entry, _)| entry.clone())
            .collect();
        let window = self
            .settings
            .coalesce_window
            .as_ref()
            .and_then(|window| window.seconds().ok())
            .map(std::time::Duration::from_secs);
        let projected: Vec<_> = members.iter().map(planner::project).collect();
        let refs: Vec<_> = projected.iter().collect();
        if let Dispatch::HoldUntil(until) =
            planner::dispatch(&admission, &refs, cap, self.now_ms, window)
        {
            for member in &members {
                self.set_wait(&member.id, Some(EntryWait::Coalescing), None)
                    .await?;
            }
            self.report.wake_at(until);
            self.effect(Effect::Held {
                entries: admission.members.clone(),
                until_ms: until,
            });
            return Ok(());
        }
        self.assemble(pool, admission.purpose, members).await
    }

    async fn notify_platform_waits(
        &mut self,
        waits: BTreeMap<String, PlatformWaitGroup>,
    ) -> Result<(), String> {
        let renotify_ms = duration_ms(&self.settings.platform_wait.renotify, 1_800_000).max(1);
        for (platform, group) in waits {
            let item = outbox_item(
                OutboxKind::PlatformWait,
                keys::platform_wait(&platform, self.now_ms),
                &platform,
                &NoticePayload {
                    text: group
                        .notice(&platform, self.settings.platform_wait.notify_after.0.trim()),
                },
            );
            let at = store::enqueue_platform_wait(
                &self.db,
                self.project_id,
                &item,
                self.now_ms,
                renotify_ms,
            )
            .await
            .map_err(|error| error.to_string())?;
            for id in group.entries {
                store::mark_wait_notified(&self.db, &id, EntryWait::AwaitingPlatform, at)
                    .await
                    .map_err(|error| error.to_string())?;
            }
            self.report.wake_at(at.saturating_add(renotify_ms));
        }
        Ok(())
    }

    async fn assemble(
        &mut self,
        pool: Pool,
        purpose: BatchPurpose,
        members: Vec<QueueEntry>,
    ) -> Result<(), String> {
        let mut kept = Vec::with_capacity(members.len());
        for member in members {
            if !self.base_moved_off(&member).await? {
                kept.push(member);
            }
        }
        let members = kept;
        if members.is_empty() {
            return Ok(());
        }
        let textual = match self.screen(&self.tip.clone(), &members).await {
            Ok(textual) => textual,
            Err(error) => {
                log::info!("merge queue {}: screening failed: {error}", self.project_id);
                for member in &members {
                    self.set_wait(&member.id, Some(EntryWait::Infrastructure), None)
                        .await?;
                }
                return Ok(());
            }
        };
        for screened in &textual.members {
            match screened {
                MemberScreen::BaseConflict { entry_id, paths } => {
                    let Some(entry) = members.iter().find(|m| &m.id == entry_id) else {
                        continue;
                    };
                    self.eject_queued(
                        entry,
                        &format!("merge_conflict:{}", self.tip),
                        EjectionKind::MergeConflict,
                        &self.tip.clone(),
                        format!("conflicts with the base on {}", paths.join(", ")),
                    )
                    .await?;
                }
                MemberScreen::Infrastructure { entry_id, .. } => {
                    self.set_wait(entry_id, Some(EntryWait::Infrastructure), None)
                        .await?;
                }
                MemberScreen::Deferred { .. } | MemberScreen::Included { .. } => {}
            }
        }
        let included: Vec<String> = textual.included().map(str::to_string).collect();
        if included.is_empty() {
            return Ok(());
        }
        let admitted = self.admitted_scope(&self.tip.clone(), &textual).await?;
        let lanes = ports::sealed_lanes(&admitted);
        if !lanes.is_empty() {
            match self
                .execution()?
                .pool_ready(
                    self.orch,
                    self.project_id,
                    &self.tip,
                    ports::isolation(pool),
                    &lanes,
                )
                .await
            {
                Ok(MergeQueueReadiness::Ready) => {}
                Ok(MergeQueueReadiness::LaneBusy | MergeQueueReadiness::PlatformUnavailable) => {
                    for entry_id in &included {
                        self.set_wait(entry_id, Some(EntryWait::AwaitingPlacement), None)
                            .await?;
                    }
                    return Ok(());
                }
                Err(error) => {
                    let hour = self.now_ms / 3_600_000;
                    self.notice(
                        keys::unplaceable("batch", hour),
                        self.project_id,
                        format!("Merge queue: a batch's lanes cannot be placed: {error}"),
                    )
                    .await?;
                    return Ok(());
                }
            }
        }
        let assembly = store::create_batch(
            &self.db,
            &NewBatch {
                project_id: self.project_id.to_string(),
                pool,
                purpose,
                parent_batch_id: None,
                incident_ref: None,
                base_sha: self.tip.clone(),
                entry_ids: included.clone(),
                now_ms: self.now_ms,
            },
        )
        .await
        .map_err(|error| error.to_string())?;
        let BatchAssembly::Created(batch_id) = assembly else {
            log::info!(
                "merge queue {}: no batch assembled ({assembly:?}); the next tick re-plans",
                self.project_id
            );
            return Ok(());
        };
        self.effect(Effect::Assembled {
            batch_id: batch_id.clone(),
            members: included,
        });
        self.seal_and_submit(&batch_id, textual, admitted, None)
            .await
    }

    async fn base_moved_off(&mut self, entry: &QueueEntry) -> Result<bool, String> {
        let Some(verified) = entry
            .precondition
            .as_ref()
            .filter(|precondition| precondition.kind == EntryPrecondition::PinBump)
        else {
            return Ok(false);
        };
        if verified.base_sha == self.tip {
            return Ok(false);
        }
        let (fork, tip) = (verified.base_sha.clone(), self.tip.clone());
        self.eject_queued(
            entry,
            &format!("base_moved:{tip}"),
            EjectionKind::BaseMoved,
            &tip,
            format!(
                "the base moved from {fork} to {tip} after check-in, so the pin verdicts no \
                 longer describe what would land. Rebase the branch onto the base (base advance \
                 does it once the branch is unfrozen), let the pin and contract lanes rerun at \
                 the new head (cached when their inputs are unchanged), and merge again with \
                 precondition pinBump."
            ),
        )
        .await?;
        Ok(true)
    }

    async fn screen(&self, base: &str, members: &[QueueEntry]) -> Result<TextualCandidate, String> {
        let heads: Vec<ScreenMember> = members
            .iter()
            .map(|entry| ScreenMember {
                entry_id: entry.id.clone(),
                head_sha: entry.head_sha.clone(),
            })
            .collect();
        let (git_dir, base, identity) = (self.git_dir.clone(), base.to_string(), self.identity());
        tokio::task::spawn_blocking(move || screen::screen(&git_dir, &base, &heads, &identity))
            .await
            .map_err(|error| format!("screen: {error}"))?
    }

    /// The scope the screened candidate classifies to, which sealing must
    /// keep.
    async fn admitted_scope(
        &self,
        base: &str,
        textual: &TextualCandidate,
    ) -> Result<CandidateScope, String> {
        let (git_dir, base, tip) = (self.git_dir.clone(), base.to_string(), textual.tip.clone());
        tokio::task::spawn_blocking(move || {
            let base_config = ScopeConfig::in_tree(&GitTree::read(&git_dir, &base)?);
            let tip_config = ScopeConfig::in_tree(&GitTree::read(&git_dir, &tip)?);
            classify(
                &git_dir,
                &base,
                &tip,
                base_config.as_ref(),
                tip_config.as_ref(),
            )
        })
        .await
        .map_err(|error| format!("classify the candidate: {error}"))?
    }

    /// Eject a still-queued head on a contrast it carries alone.
    async fn eject_queued(
        &mut self,
        entry: &QueueEntry,
        reason: &str,
        ejection: EjectionKind,
        judged_on: &str,
        diagnostics: String,
    ) -> Result<(), String> {
        let item = outbox_item(
            OutboxKind::ConfirmedEjection,
            keys::ejected(&entry.id, judged_on),
            &entry.id,
            &EjectionPayload {
                entry_id: entry.id.clone(),
                ejection,
                landed_sha: judged_on.to_string(),
                original_head: entry.head_sha.clone(),
                incident_ref: entry.incident_ref.clone(),
                diagnostics,
            },
        );
        if store::eject_queued(
            &self.db,
            &entry.id,
            &entry.head_sha,
            reason,
            &item,
            self.now_ms,
        )
        .await
        .map_err(|error| error.to_string())?
        {
            self.effect(Effect::Ejected {
                entry_id: entry.id.clone(),
                reason: reason.to_string(),
            });
        }
        Ok(())
    }

    async fn build_seal(
        &self,
        textual: TextualCandidate,
        admitted: CandidateScope,
    ) -> Result<Result<SealedCandidate, SealRefusal>, String> {
        let regenerator = self
            .orch
            .merge_queue_ports()
            .regeneration()
            .ok_or_else(|| "the regeneration port is not installed".to_string())
            .and_then(|port| port.regenerator(self.orch, self.project_id));
        Ok(match regenerator {
            Err(error) => Err(SealRefusal::Regeneration {
                rule: Vec::new(),
                error,
            }),
            Ok(regenerator) => {
                let (git_dir, identity) = (self.git_dir.clone(), self.identity());
                tokio::task::spawn_blocking(move || {
                    seal::seal(&git_dir, &textual, &identity, &admitted, &*regenerator)
                })
                .await
                .map_err(|error| format!("seal: {error}"))?
            }
        })
    }

    async fn seal_and_submit(
        &mut self,
        batch_id: &str,
        textual: TextualCandidate,
        admitted: CandidateScope,
        probe_lanes: Option<Vec<LaneRef>>,
    ) -> Result<(), String> {
        let batch = self.batch(batch_id).await?;
        if self
            .holds_for_main_red_fix(batch.pool, batch.purpose)
            .await?
        {
            return Ok(());
        }
        let sealed = self.build_seal(textual, admitted).await?;
        let current = self.batch(batch_id).await?;
        if current.claim_generation != batch.claim_generation || current.state.is_terminal() {
            return Ok(());
        }
        let sealed = match sealed {
            Ok(sealed) => sealed,
            Err(refusal) => return self.seal_refused(&batch, refusal).await,
        };
        landing::pin_merge_queue_candidate(
            self.orch,
            &self.repo_path,
            batch_id,
            &sealed.candidate_sha,
        )
        .await?;
        let fenced = store::seal_candidate(
            &self.db,
            batch_id,
            batch.claim_generation,
            &sealed.candidate_sha,
            &sealed.tree_oid,
            &sealed.sealed_json(),
            self.now_ms,
        )
        .await
        .map_err(|error| error.to_string())?;
        if !matches!(fenced, Fenced::Applied { .. }) {
            log::info!(
                "merge queue {}: batch {batch_id}'s seal did not apply ({fenced:?})",
                self.project_id
            );
            return Ok(());
        }
        self.submit_sealed(batch_id, &sealed, probe_lanes).await
    }

    /// Pin and file a sealed batch's lanes (all of them, or for a probe only
    /// `probe_lanes`, at `Related`), then run it. Lane ids are deterministic,
    /// so filing a batch again joins the rows it already filed.
    async fn submit_sealed(
        &mut self,
        batch_id: &str,
        sealed: &SealedCandidate,
        probe_lanes: Option<Vec<LaneRef>>,
    ) -> Result<(), String> {
        let batch = self.batch(batch_id).await?;
        if batch.state.is_terminal()
            || batch.candidate_sha.as_deref() != Some(sealed.candidate_sha.as_str())
        {
            return Ok(());
        }
        landing::pin_merge_queue_candidate(
            self.orch,
            &self.repo_path,
            batch_id,
            &sealed.candidate_sha,
        )
        .await?;
        let lanes: Vec<SealedLane> = match &probe_lanes {
            None => ports::sealed_lanes(&sealed.scope),
            Some(refs) => sealed
                .scope
                .lanes
                .iter()
                .filter(|lane| refs.iter().any(|r| lane_matches(lane, r)))
                .map(|lane| SealedLane {
                    selection: RequestedSelection::Related,
                    ..ports::sealed_lane(lane)
                })
                .collect(),
        };
        let current = self.batch(batch_id).await?;
        if current.claim_generation != batch.claim_generation || current.state.is_terminal() {
            return Ok(());
        }
        if !lanes.is_empty() {
            let submission = MergeQueueBatchSubmission {
                batch_id: batch_id.to_string(),
                project_id: self.project_id.to_string(),
                candidate_sha: sealed.candidate_sha.clone(),
                tree_oid: sealed.tree_oid.clone(),
                recovery: batch.purpose != BatchPurpose::Ordinary,
                isolation: ports::isolation(batch.pool),
                sealed_lanes: lanes,
            };
            match self.execution()?.submit(self.orch, submission).await {
                Ok(filed) => {
                    for (lane, request) in filed {
                        store::record_lane_request(
                            &self.db,
                            batch_id,
                            &lane,
                            &request,
                            self.now_ms,
                        )
                        .await
                        .map_err(|error| error.to_string())?;
                    }
                }
                Err(error) => {
                    log::info!(
                        "merge queue {}: batch {batch_id} was not filed: {error}",
                        self.project_id
                    );
                    self.abort_requeue(
                        &batch,
                        "infrastructure:submit",
                        Some(EntryWait::Infrastructure),
                    )
                    .await?;
                    return Ok(());
                }
            }
        }
        if self
            .transition(BatchTransition {
                batch_id: batch_id.to_string(),
                expected_generation: batch.claim_generation,
                to: BatchState::Running,
                wait: Some(BatchWait::AwaitingResults),
                reason: None,
                entries: Vec::new(),
                outbox: Vec::new(),
                incident: None,
                now_ms: self.now_ms,
            })
            .await?
        {
            self.effect(Effect::Submitted {
                batch_id: batch_id.to_string(),
            });
        }
        Ok(())
    }

    async fn batch(&self, batch_id: &str) -> Result<QueueBatch, String> {
        store::get_batch(&self.db, batch_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("merge queue batch {batch_id} is gone"))
    }

    /// A candidate that did not seal ends aborted, its members requeued, and
    /// a member whose own commit breaks a bound-identifier rule is ejected.
    async fn seal_refused(
        &mut self,
        batch: &QueueBatch,
        refusal: SealRefusal,
    ) -> Result<(), String> {
        let (kind, wait) = match &refusal {
            SealRefusal::Binding { .. } => ("binding", None),
            SealRefusal::MemberConflict { .. } => ("member_conflict", None),
            SealRefusal::ScopeChanged { .. } => ("scope_changed", None),
            SealRefusal::Regeneration { .. } => ("regeneration", Some(EntryWait::Infrastructure)),
            SealRefusal::RegenerationOutside { .. } => {
                ("regeneration_outside", Some(EntryWait::Infrastructure))
            }
            SealRefusal::BaseConfig => ("base_config", Some(EntryWait::Infrastructure)),
            SealRefusal::Git(_) => ("git", Some(EntryWait::Infrastructure)),
        };
        log::info!(
            "merge queue {}: batch {} did not seal: {refusal:?}",
            self.project_id,
            batch.id
        );
        let requeued = self
            .abort_requeue(batch, &format!("seal:{kind}"), wait)
            .await?;
        match refusal {
            SealRefusal::ScopeChanged { .. } => {
                for entry in &requeued {
                    store::set_entry_scope(&self.db, &entry.id, "{}", false, self.now_ms)
                        .await
                        .map_err(|error| error.to_string())?;
                }
            }
            SealRefusal::Binding { entry_id, error } => {
                if let Some(entry) = store::get_entry(&self.db, &entry_id)
                    .await
                    .map_err(|error| error.to_string())?
                {
                    self.eject_queued(
                        &entry,
                        &format!("binding:{error}"),
                        EjectionKind::CodeFailure,
                        &batch.base_sha,
                        error.clone(),
                    )
                    .await?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// A batch still `queued` at the start of a tick was interrupted between
    /// assembly and running (one driver runs per project, and it assembles,
    /// seals and submits in one pass). A sealed one is filed again, joining
    /// any lanes it already filed; an unsealed one is screened and sealed on
    /// its base again.
    async fn adopt_queued(&mut self) -> Result<(), String> {
        for batch in self.live().await? {
            if batch.state != BatchState::Queued
                || self
                    .holds_for_main_red_fix(batch.pool, batch.purpose)
                    .await?
            {
                continue;
            }
            let probe_lanes = match (&batch.purpose, &batch.parent_batch_id) {
                (BatchPurpose::RecoveryProbe, Some(parent)) => {
                    Some(self.red_lanes(&self.batch(parent).await?).await?)
                }
                _ => None,
            };
            self.effect(Effect::Recovery {
                batch_id: batch.id.clone(),
                action: "adopted".into(),
            });
            if let Some(sealed) = batch
                .sealed_json
                .as_deref()
                .and_then(|json| serde_json::from_str::<SealedCandidate>(json).ok())
            {
                self.submit_sealed(&batch.id, &sealed, probe_lanes).await?;
                continue;
            }
            let mut members = Vec::new();
            for id in store::batch_members(&self.db, &batch.id)
                .await
                .map_err(|error| error.to_string())?
            {
                if let Some(entry) = store::get_entry(&self.db, &id)
                    .await
                    .map_err(|error| error.to_string())?
                {
                    members.push(entry);
                }
            }
            let textual = match self.screen(&batch.base_sha, &members).await {
                Ok(textual) if textual.included().count() == members.len() => textual,
                _ => {
                    self.abort_requeue(
                        &batch,
                        "infrastructure:adopt",
                        Some(EntryWait::Infrastructure),
                    )
                    .await?;
                    continue;
                }
            };
            let admitted = self.admitted_scope(&batch.base_sha, &textual).await?;
            self.seal_and_submit(&batch.id, textual, admitted, probe_lanes)
                .await?;
        }
        Ok(())
    }

    /// The lanes a settled red batch failed.
    async fn red_lanes(&self, batch: &QueueBatch) -> Result<Vec<LaneRef>, String> {
        Ok(match self.settled(batch).await? {
            Some(settled) => settled
                .red()
                .iter()
                .map(LaneRef::of)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
            None => Vec::new(),
        })
    }

    // ─── Recovery ───────────────────────────────────────────────────────────────────────────────────────

    async fn recover_all(&mut self) -> Result<(), String> {
        for batch in self.live().await? {
            if batch.state == BatchState::VerifyingSurvivors {
                self.recover(&batch).await?;
            }
        }
        Ok(())
    }

    /// One recovery step for a red batch, from its rows.
    async fn recover(&mut self, batch: &QueueBatch) -> Result<(), String> {
        let Some(settled) = self.settled(batch).await? else {
            return Ok(());
        };
        let red = settled.red();
        let mut members = Vec::new();
        for entry_id in store::batch_members(&self.db, &batch.id)
            .await
            .map_err(|error| error.to_string())?
        {
            let Some(entry) = store::get_entry(&self.db, &entry_id)
                .await
                .map_err(|error| error.to_string())?
            else {
                continue;
            };
            let diff = self.member_diff(&batch.base_sha, &entry.head_sha).await;
            members.push(RecoveryMember {
                entry_id: entry.id,
                fix_round: entry.fix_round,
                incident_ref: entry.incident_ref,
                diff,
            });
        }
        let signature = recovery::signature(&red);
        let incidents = store::open_incidents(&self.db, self.project_id)
            .await
            .map_err(|error| error.to_string())?;
        let incident = match incidents
            .into_iter()
            .find(|incident| incident.signature_json == signature)
        {
            Some(incident) => incident,
            None => {
                let id = store::open_incident(&self.db, self.project_id, &signature, self.now_ms)
                    .await
                    .map_err(|error| error.to_string())?;
                store::get_incident(&self.db, &id)
                    .await
                    .map_err(|error| error.to_string())?
                    .ok_or("the incident just opened is gone")?
            }
        };
        let mut children = Vec::new();
        let child_rows = store::child_batches(&self.db, &batch.id)
            .await
            .map_err(|error| error.to_string())?;
        for child in &child_rows {
            children.push(RecoveryChild {
                batch_id: child.id.clone(),
                purpose: child.purpose,
                members: store::batch_members(&self.db, &child.id)
                    .await
                    .map_err(|error| error.to_string())?,
                verdict: self.child_verdict(child).await?,
            });
        }
        let mut lane_refs: BTreeSet<LaneRef> = red.iter().map(LaneRef::of).collect();
        if batch.purpose == BatchPurpose::MainRedFix {
            for (observation, _) in settled.verdicts.values() {
                if let Some(read) = match observation {
                    Some(id) => read_observation(&self.db, id).await?,
                    None => None,
                } {
                    lane_refs.insert(LaneRef {
                        suite: read.suite.clone(),
                        platform: read.row.platform.clone(),
                    });
                }
            }
        }
        let promotion = self.promotion()?;
        let mut exact_base = BTreeMap::new();
        for lane in lane_refs {
            match promotion
                .exact_base_evidence(
                    self.orch,
                    self.project_id,
                    &batch.base_sha,
                    &lane.suite,
                    &lane.platform,
                )
                .await
            {
                // An absent base is filed now, so a run whose every attempt
                // was lost is known before recovery judges: it cannot answer,
                // which recovery reads as unusable evidence, never a wait.
                Ok(ExactBaseEvidence::Absent) => {
                    let evidence = match self.request_exact_base(batch, &lane).await? {
                        Some(reason) => ExactBaseEvidence::Unusable { reason },
                        None => ExactBaseEvidence::Absent,
                    };
                    exact_base.insert(lane, evidence);
                }
                Ok(evidence) => {
                    exact_base.insert(lane, evidence);
                }
                Err(error) => {
                    log::info!(
                        "merge queue {}: the base's {} evidence is unavailable, recovery of {} \
                         waits: {error}",
                        self.project_id,
                        lane.suite,
                        batch.id
                    );
                    return Ok(());
                }
            }
        }
        let view = RecoveryView {
            purpose: batch.purpose,
            base_sha: batch.base_sha.clone(),
            members,
            red: red.clone(),
            incident: RecoveryIncident {
                id: incident.id.clone(),
                rounds: incident.rounds,
                window_started_ms: incident.window_started_ms,
            },
            children,
            exact_base,
        };
        let policy = RecoveryPolicy {
            breaker_rounds: self.settings.breaker.rounds,
            breaker_window_ms: self.breaker_window_ms(),
            now_ms: self.now_ms,
        };
        let actions = recovery::step(&view, &policy);
        self.apply(batch, &view, &incident, &child_rows, actions)
            .await
    }

    /// What a member changed against its fork from `base`; empty when git
    /// cannot say, which only narrows attribution.
    async fn member_diff(&self, base: &str, head: &str) -> MemberDiff {
        let (git_dir, base, head) = (self.git_dir.clone(), base.to_string(), head.to_string());
        tokio::task::spawn_blocking(move || -> Result<MemberDiff, String> {
            let fork = screen::merge_base(&git_dir, &base, &head)?;
            let output = screen::run(
                screen::git(&git_dir).args(["diff", "-U0", "--no-color", "-M", &fork, &head]),
                "git diff (recovery)",
            )?;
            if !output.status.success() {
                return Err(String::from_utf8_lossy(&output.stderr).into_owned());
            }
            Ok(parse_diff(&String::from_utf8_lossy(&output.stdout)))
        })
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default()
    }

    async fn child_verdict(&self, child: &QueueBatch) -> Result<ChildVerdict, String> {
        Ok(match child.state {
            BatchState::Landed => ChildVerdict::Landed,
            BatchState::Queued => ChildVerdict::Pending,
            BatchState::Aborted => {
                if child.state_reason.as_deref() == Some("probe:green") {
                    ChildVerdict::Green
                } else {
                    ChildVerdict::Infrastructure
                }
            }
            BatchState::Ejected | BatchState::VerifyingSurvivors => {
                match self.settled(child).await? {
                    Some(settled) => ChildVerdict::Red(settled.red()),
                    None => ChildVerdict::Pending,
                }
            }
            BatchState::Running => {
                if child.wait == Some(BatchWait::Publishing) {
                    ChildVerdict::Green
                } else {
                    match self.settled(child).await? {
                        Some(settled) if settled.infrastructure().is_some() => {
                            ChildVerdict::Infrastructure
                        }
                        Some(settled) if settled.red().is_empty() => ChildVerdict::Green,
                        Some(settled) => ChildVerdict::Red(settled.red()),
                        None => ChildVerdict::Pending,
                    }
                }
            }
        })
    }

    async fn apply(
        &mut self,
        batch: &QueueBatch,
        view: &RecoveryView,
        incident: &store::QueueIncident,
        children: &[QueueBatch],
        actions: Vec<RecoveryAction>,
    ) -> Result<(), String> {
        let mut risks = Vec::new();
        let mut escalations = Vec::new();
        let mut breaker_effects = BreakerEffects::default();
        for action in actions {
            match action {
                RecoveryAction::SetSuspects(suspects) => {
                    let json =
                        serde_json::to_string(&suspects).map_err(|error| error.to_string())?;
                    if incident.suspects_json.as_deref() != Some(json.as_str()) {
                        store::set_incident_suspects(&self.db, &incident.id, &json, self.now_ms)
                            .await
                            .map_err(|error| error.to_string())?;
                    }
                }
                RecoveryAction::RunSurvivor { members } => {
                    self.start_child(batch, BatchPurpose::Survivor, members, None, &incident.id)
                        .await?;
                }
                RecoveryAction::RunProbe { members, lanes } => {
                    self.start_child(
                        batch,
                        BatchPurpose::RecoveryProbe,
                        members,
                        Some(lanes),
                        &incident.id,
                    )
                    .await?;
                }
                // Filed while the evidence was read.
                RecoveryAction::RequestExactBase { lane } => self.effect(Effect::Recovery {
                    batch_id: batch.id.clone(),
                    action: format!("awaiting the base's {} on {}", lane.suite, lane.platform),
                }),
                RecoveryAction::CountRound { .. } => breaker_effects.rounds += 1,
                RecoveryAction::Escalate {
                    reason,
                    history,
                    breaker,
                } => {
                    breaker_effects.notices.push(outbox_item(
                        OutboxKind::Notice,
                        keys::incident(
                            &incident.id,
                            if breaker { "breaker" } else { "unresolved" },
                        ),
                        &incident.id,
                        &NoticePayload {
                            text: format!(
                                "Merge queue escalation on batch {}: {reason}.{}",
                                batch.id,
                                history
                                    .iter()
                                    .map(|step| format!("\n- {step}"))
                                    .collect::<String>()
                            ),
                        },
                    ));
                    breaker_effects.escalate |= breaker;
                    escalations.push((reason, history, breaker));
                }
                RecoveryAction::Risk { entry_id, verdict } => risks.push((entry_id, verdict)),
                RecoveryAction::Settle(settlement) => {
                    self.settle_recovery(
                        batch,
                        view,
                        incident,
                        children,
                        settlement,
                        &risks,
                        &escalations,
                        std::mem::take(&mut breaker_effects),
                    )
                    .await?;
                }
                RecoveryAction::Publish { tolerated } => {
                    self.effect(Effect::Recovery {
                        batch_id: batch.id.clone(),
                        action: format!("publish tolerating {} red lanes", tolerated.len()),
                    });
                    for (entry_id, verdict) in &risks {
                        let item = self.risk_item(entry_id, &batch.id, verdict, &view.red);
                        self.enqueue(item).await?;
                    }
                    self.publish(batch).await?;
                }
                RecoveryAction::Hold => {}
            }
        }
        Ok(())
    }

    fn risk_item(
        &self,
        entry_id: &str,
        batch_id: &str,
        verdict: &RiskVerdict,
        red: &Identities,
    ) -> NewOutboxItem {
        let suite = red
            .iter()
            .next()
            .map(|identity| identity.suite.clone())
            .unwrap_or_default();
        let (witness, pairwise_partner) = match verdict {
            RiskVerdict::SoloSuite {
                passed,
                exact_base_verified,
                failures,
            } => (
                Some(OutcomeWitnessKind::SoloSuite {
                    suite: suite.clone(),
                    passed: *passed,
                    exact_base_verified: *exact_base_verified,
                    failure_codes: failures
                        .iter()
                        .map(|failure| serde_json::to_string(&failure.kind).unwrap_or_default())
                        .collect(),
                }),
                None,
            ),
            RiskVerdict::PairwiseCollision { partner } => (None, Some(partner.clone())),
            RiskVerdict::NonTraining(reason) => (
                Some(OutcomeWitnessKind::NonTrainingDisposition { reason: *reason }),
                None,
            ),
        };
        outbox_item(
            OutboxKind::RiskOutcome,
            keys::risk(entry_id, batch_id),
            entry_id,
            &RiskPayload {
                batch_id: Some(batch_id.to_string()),
                entry_id: entry_id.to_string(),
                witness,
                pairwise_partner,
                suite,
                evidence: Vec::new(),
            },
        )
    }

    /// Start a recovery child of `parent` on its base: a survivor under its
    /// full manifest, or a probe on `lanes` only. Never held by coalescing.
    async fn start_child(
        &mut self,
        parent: &QueueBatch,
        purpose: BatchPurpose,
        members: Vec<String>,
        lanes: Option<Vec<LaneRef>>,
        incident_id: &str,
    ) -> Result<(), String> {
        let mut entries = Vec::new();
        for id in &members {
            if let Some(entry) = store::get_entry(&self.db, id)
                .await
                .map_err(|error| error.to_string())?
            {
                entries.push(entry);
            }
        }
        let textual = match self.screen(&parent.base_sha, &entries).await {
            Ok(textual) if textual.included().count() == entries.len() => textual,
            other => {
                log::info!(
                    "merge queue {}: recovery child of {} did not screen whole: {:?}",
                    self.project_id,
                    parent.id,
                    other.map(|textual| textual.members)
                );
                return Ok(());
            }
        };
        let admitted = self.admitted_scope(&parent.base_sha, &textual).await?;
        let assembly = store::create_batch(
            &self.db,
            &NewBatch {
                project_id: self.project_id.to_string(),
                pool: parent.pool,
                purpose,
                parent_batch_id: Some(parent.id.clone()),
                incident_ref: Some(incident_id.to_string()),
                base_sha: parent.base_sha.clone(),
                entry_ids: members.clone(),
                now_ms: self.now_ms,
            },
        )
        .await
        .map_err(|error| error.to_string())?;
        let BatchAssembly::Created(child) = assembly else {
            log::info!(
                "merge queue {}: recovery child of {} not assembled ({assembly:?})",
                self.project_id,
                parent.id
            );
            return Ok(());
        };
        self.effect(Effect::Recovery {
            batch_id: parent.id.clone(),
            action: format!("{} {}", purpose.as_str(), members.join("+")),
        });
        self.seal_and_submit(&child, textual, admitted, lanes).await
    }

    /// File the exact base's run of `lane`; `Some(reason)` when its attempts
    /// are spent.
    async fn request_exact_base(
        &mut self,
        batch: &QueueBatch,
        lane: &LaneRef,
    ) -> Result<Option<String>, String> {
        let scoped = batch
            .sealed_json
            .as_deref()
            .and_then(|json| serde_json::from_str::<SealedCandidate>(json).ok())
            .and_then(|sealed| {
                sealed
                    .scope
                    .lanes
                    .into_iter()
                    .find(|scoped| lane_matches(scoped, lane))
            });
        let Some(scoped) = scoped else {
            return Ok(None);
        };
        let sealed = SealedLane {
            selection: RequestedSelection::Full,
            ..ports::sealed_lane(&scoped)
        };
        let filed = self
            .execution()?
            .request_exact_base(self.orch, self.project_id, &batch.base_sha, &sealed)
            .await;
        if let Ok(ExactBaseFiling::Exhausted { reason, .. }) = filed {
            return Ok(Some(reason));
        }
        if let Err(error) = filed {
            let hour = self.now_ms / 3_600_000;
            self.notice(
                keys::exact_base(&batch.base_sha, &sealed.lane_key, hour),
                &batch.id,
                format!(
                    "Merge queue: batch {} waits for the base {}'s own {} run, which could not \
                     be filed: {error}",
                    batch.id,
                    short(&batch.base_sha),
                    sealed.lane_key
                ),
            )
            .await?;
        }
        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
    async fn settle_recovery(
        &mut self,
        batch: &QueueBatch,
        view: &RecoveryView,
        incident: &store::QueueIncident,
        children: &[QueueBatch],
        settlement: Settlement,
        risks: &[(String, RiskVerdict)],
        escalations: &[(String, Vec<String>, bool)],
        breaker: BreakerEffects,
    ) -> Result<(), String> {
        let held = self.held(&batch.id).await?;
        let witness = children
            .iter()
            .rev()
            .find(|child| {
                child.purpose == BatchPurpose::Survivor && child.state == BatchState::Landed
            })
            .and_then(|child| child.candidate_sha.clone())
            .unwrap_or_else(|| batch.base_sha.clone());
        let persisted_cap =
            if settlement.unresolved_interaction && batch.purpose == BatchPurpose::Ordinary {
                store::batch_cap(&self.db, self.project_id)
                    .await
                    .map_err(|error| error.to_string())?
            } else {
                None
            };
        use cairn_merge_queue_core::settlement::{step_settlement, Disposition, SettlementNotice};
        let step = step_settlement(
            held.iter().map(|entry| entry.id.as_str()),
            &settlement,
            batch.purpose,
            view.members.len(),
            persisted_cap,
            self.settings.sizing,
            (breaker.escalate, escalations),
        );
        let mut outbox = Vec::new();
        for notice in &step.notices {
            match notice {
                SettlementNotice::Confirmed(ejection) => {
                    let entry = held
                        .iter()
                        .find(|entry| entry.id == ejection.entry_id)
                        .expect("a confirmed ejection names a held entry");
                    let diagnostics = ejection
                        .failures
                        .iter()
                        .map(|failure| {
                            format!(
                                "{} on {}: {:?}",
                                failure.suite, failure.platform, failure.kind
                            )
                        })
                        .collect::<Vec<_>>()
                        .join("; ");
                    outbox.push(outbox_item(
                        OutboxKind::ConfirmedEjection,
                        keys::ejected(&entry.id, &batch.id),
                        &entry.id,
                        &EjectionPayload {
                            entry_id: entry.id.clone(),
                            ejection: ejection.kind,
                            landed_sha: witness.clone(),
                            original_head: entry.head_sha.clone(),
                            incident_ref: Some(incident.id.clone()),
                            diagnostics,
                        },
                    ));
                }
                SettlementNotice::Escalate {
                    entry_id,
                    terminal,
                    reason,
                    history,
                } => {
                    let key = keys::escalated(entry_id, &incident.id);
                    let key = if *terminal {
                        format!("{key}:terminal")
                    } else {
                        key
                    };
                    outbox.push(outbox_item(
                        OutboxKind::Escalation,
                        key,
                        entry_id,
                        &EscalationPayload {
                            terminal: *terminal,
                            entry_id: entry_id.to_string(),
                            incident_ref: Some(incident.id.clone()),
                            reason: reason.clone(),
                            history: history.to_vec(),
                        },
                    ));
                }
            }
        }
        for (entry_id, verdict) in risks {
            outbox.push(self.risk_item(entry_id, &batch.id, verdict, &view.red));
        }
        outbox.extend(breaker.notices);
        let ejected_ids: Vec<String> = step.attached.iter().map(|id| id.to_string()).collect();
        // The breaker's count, escalation and the ejected entries' incident
        // commit with the decision, so a lost or replayed decision charges
        // nothing twice.
        let incident_update = store::IncidentUpdate {
            incident_id: incident.id.clone(),
            rounds: breaker.rounds,
            window_ms: self.breaker_window_ms(),
            escalate: step.incident_escalated,
            attach: ejected_ids.clone(),
        };
        let to = if step.batch_ejected {
            BatchState::Ejected
        } else {
            BatchState::Aborted
        };
        let applied = self
            .transition_with_cap(
                BatchTransition {
                    batch_id: batch.id.clone(),
                    expected_generation: batch.claim_generation,
                    to,
                    wait: None,
                    reason: Some(step.reason.clone()),
                    entries: step
                        .entries
                        .iter()
                        .map(|(id, disposition)| {
                            let disposition = match disposition {
                                Disposition::Park => EntryDisposition::Escalated,
                                Disposition::Eject => EntryDisposition::Ejected,
                                Disposition::Requeue => EntryDisposition::Requeued,
                            };
                            (id.to_string(), disposition)
                        })
                        .collect(),
                    outbox,
                    incident: Some(incident_update),
                    now_ms: self.now_ms,
                },
                step.cap,
            )
            .await?;
        if !applied {
            return Ok(());
        }
        if !ejected_ids.is_empty() {
            for entry_id in &ejected_ids {
                self.effect(Effect::Ejected {
                    entry_id: entry_id.clone(),
                    reason: step.reason.clone(),
                });
            }
            if step.shrink_after_fence {
                self.size(SizingSignal::DeterministicRed).await?;
            }
        }
        for (entry_id, wait, base) in step.waits {
            self.set_wait(entry_id, Some(wait), base).await?;
        }
        // A probe still running proves nothing once its parent settled.
        for child in children {
            if child.purpose == BatchPurpose::RecoveryProbe && !child.state.is_terminal() {
                let child = self.batch(&child.id).await?;
                self.abort_requeue(&child, "recovery", None).await?;
            }
        }
        self.effect(Effect::Recovery {
            batch_id: batch.id.clone(),
            action: settlement.reason,
        });
        Ok(())
    }

    // ─── 9. Drain ──────────────────────────────────────────────────────────────────────────────────────────

    /// Deliver the project's due outbox rows. A landing follow-up is not
    /// eligible while an earlier-phase follow-up of the same batch is
    /// undelivered; passes repeat while they deliver, so a phase another pass
    /// unblocked goes out in the same tick.
    async fn drain(&mut self) -> Result<(), String> {
        let phases: Vec<(&str, i64)> = OutboxKind::ALL
            .iter()
            .filter_map(|kind| Some((kind.as_str(), i64::from(kind.phase()?))))
            .collect();
        for _ in 0..DRAIN_PASSES {
            let due =
                store::due_outbox_for(&self.db, self.project_id, self.now_ms, DRAIN_BATCH, &phases)
                    .await
                    .map_err(|error| error.to_string())?;
            let mut delivered = false;
            for item in due {
                let Some(kind) = OutboxKind::parse(&item.kind) else {
                    log::warn!(
                        "merge queue {}: outbox row {} has unknown kind {}",
                        self.project_id,
                        item.dedupe_key,
                        item.kind
                    );
                    self.defer(&item, "unknown kind").await?;
                    continue;
                };
                match self.deliver(kind, &item).await {
                    Ok(()) => {
                        store::mark_outbox_delivered(&self.db, item.id, self.now_ms)
                            .await
                            .map_err(|error| error.to_string())?;
                        self.effect(Effect::Delivered {
                            dedupe_key: item.dedupe_key.clone(),
                        });
                        delivered = true;
                    }
                    Err(error) => self.defer(&item, &error).await?,
                }
            }
            if !delivered {
                break;
            }
        }
        Ok(())
    }

    async fn defer(&mut self, item: &OutboxItem, error: &str) -> Result<(), String> {
        store::defer_outbox(
            &self.db,
            item.id,
            error,
            self.now_ms + redelivery_ms(item.attempts),
        )
        .await
        .map_err(|error| error.to_string())?;
        self.effect(Effect::Deferred {
            dedupe_key: item.dedupe_key.clone(),
            error: error.to_string(),
        });
        Ok(())
    }

    async fn deliver(&self, kind: OutboxKind, item: &OutboxItem) -> Result<(), String> {
        fn payload<T: serde::de::DeserializeOwned>(item: &OutboxItem) -> Result<T, String> {
            serde_json::from_str(&item.payload_json)
                .map_err(|error| format!("unreadable {} payload: {error}", item.kind))
        }
        let sink = || {
            self.orch
                .merge_queue_ports()
                .outcome_sink()
                .ok_or_else(|| "the outcome sink is not installed".to_string())
        };
        match kind {
            OutboxKind::AcceptedReceipt => {
                let p: AcceptedPayload = payload(item)?;
                let outcome = QueueOutcome::AcceptedLandingReceipt {
                    landed_sha: p.landed_sha,
                    batch_id: p.batch_id,
                    publication_id: p.publication_id,
                };
                sink()?
                    .on_queue_outcome(self.orch, &p.entry_id, outcome)
                    .await
            }
            OutboxKind::ConfirmedEjection => {
                let p: EjectionPayload = payload(item)?;
                let outcome = QueueOutcome::ConfirmedEjection {
                    ejection: p.ejection,
                    landed_sha: p.landed_sha,
                    original_head: p.original_head,
                    incident_ref: p.incident_ref,
                    diagnostics: p.diagnostics,
                };
                sink()?
                    .on_queue_outcome(self.orch, &p.entry_id, outcome)
                    .await
            }
            OutboxKind::Escalation => {
                let p: EscalationPayload = payload(item)?;
                let outcome = QueueOutcome::Escalation {
                    terminal: p.terminal,
                    incident_ref: p.incident_ref,
                    reason: p.reason,
                    history: p.history,
                };
                sink()?
                    .on_queue_outcome(self.orch, &p.entry_id, outcome)
                    .await
            }
            OutboxKind::RiskOutcome => {
                let p: RiskPayload = payload(item)?;
                if let Err(error) = self.deliver_risk(p).await {
                    // Fail open: the ledger is shadow evidence, never routing.
                    log::info!(
                        "merge queue {}: risk outcome {} not attached: {error}",
                        self.project_id,
                        item.dedupe_key
                    );
                }
                Ok(())
            }
            OutboxKind::Promote => {
                use crate::execution::checks_main::promotion::TargetReceipt;
                let p: PromotePayload = payload(item)?;
                let receipt = TargetReceipt {
                    base_oid: p.base_oid,
                    landed_oid: p.landed_oid,
                    tree_oid: p.tree_oid,
                    publication_id: p.publication_id,
                };
                match self
                    .promotion()?
                    .promote(self.orch, self.project_id, &p.observation_id, receipt)
                    .await
                {
                    Ok(_) => Ok(()),
                    Err(error) if !error.is_rejection() => Err(error.to_string()),
                    Err(refusal) => {
                        log::info!(
                            "merge queue {}: lane {} of batch {} is not main's verdict: \
                             {refusal:?}",
                            self.project_id,
                            p.lane,
                            p.batch_id
                        );
                        Ok(())
                    }
                }
            }
            OutboxKind::FollowBaseAdvance => {
                let p: FollowPayload = payload(item)?;
                let label = format!("merge queue batch {}", p.batch_id);
                crate::orchestrator::base_advance::follow_base_advance(
                    self.orch,
                    &self.db,
                    &crate::orchestrator::base_advance::BaseAdvance {
                        project_id: self.project_id,
                        base_branch: &self.default_branch,
                        repo_path: &self.repo_path,
                        merged_branch: None,
                        label: &label,
                    },
                )
                .await
            }
            OutboxKind::AbortBatch => {
                let p: AbortPayload = payload(item).unwrap_or(AbortPayload {
                    reason: "abort".into(),
                });
                self.execution()?
                    .drain(self.orch, &item.subject_id, &p.reason)
                    .await
                    .map(drop)
            }
            OutboxKind::PlatformWait | OutboxKind::Notice => {
                let p: NoticePayload = payload(item)?;
                self.post_notice(&p.text).await
            }
        }
    }

    async fn deliver_risk(&self, p: RiskPayload) -> Result<(), String> {
        use cairn_db::storage::check_in_risk::{list_evaluations_by_queue_entry, RiskRecordId};
        let risk = self
            .orch
            .merge_queue_ports()
            .risk()
            .ok_or("the risk port is not installed")?;
        let record = |entry: String| async move {
            list_evaluations_by_queue_entry(&self.db, &entry)
                .await
                .map_err(|error| error.to_string())
                .map(|rows| rows.into_iter().last().map(|row| row.id))
        };
        let Some(target) = record(p.entry_id.clone()).await? else {
            return Err(format!("{} has no risk evaluation", p.entry_id));
        };
        let witness = match (p.witness, p.pairwise_partner) {
            (Some(witness), _) => witness,
            (None, Some(partner)) => {
                let Some(partner_record_id) = record(partner.clone()).await? else {
                    return Err(format!("partner {partner} has no risk evaluation"));
                };
                OutcomeWitnessKind::VerifiedPairwiseCollision {
                    partner_record_id: RiskRecordId(partner_record_id.0),
                    suite: p.suite.clone(),
                    survivor_verified_observation_id: p
                        .evidence
                        .first()
                        .cloned()
                        .unwrap_or_default(),
                }
            }
            (None, None) => return Err("the outcome names no witness".into()),
        };
        let outcome = crate::judgment::check_in_risk::VerifiedOutcome {
            target: OutcomeTarget::RecordId(target),
            witness_ref_id: p.batch_id.unwrap_or_default(),
            witness,
            evidence_observation_ids: p.evidence,
        };
        risk.attach_outcome(self.orch, outcome).await
    }

    /// Post a notice to the project's `mergeQueue.noticeThread`, named by
    /// its slug or its thread URI.
    async fn post_notice(&self, text: &str) -> Result<(), String> {
        let Some(thread) = self.settings.notice_thread.as_deref() else {
            log::info!("merge queue {} (no notice thread): {text}", self.project_id);
            return Ok(());
        };
        let slug = match thread.strip_prefix("cairn://p/") {
            Some(rest) => rest.split_once('/').map_or(rest, |(_, slug)| slug),
            None => thread,
        };
        let thread_id = cairn_core_base::threads::address::thread_id_in_project(
            &self.db,
            self.project_id,
            &cairn_uri::ThreadHome::top(slug),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("the notice thread {thread} does not exist"))?;
        let reporter = crate::messages::reporters::MERGE_QUEUE;
        crate::messages::delivery::append_thread_message(
            self.orch,
            &self.db,
            &thread_id,
            crate::messages::delivery::ThreadSender::System {
                name: reporter.name,
                uri: reporter.uri,
            },
            text,
            reporter.urgency,
        )
        .await
        .map(drop)
    }
}

/// Whether a sealed lane is the one a failure names.
fn lane_matches(lane: &super::scope::ScopedLane, named: &LaneRef) -> bool {
    lane.suite == named.suite
        && lane
            .platform
            .as_deref()
            .is_none_or(|platform| platform.eq_ignore_ascii_case(&named.platform))
}

/// The changed paths and new-side line ranges of a `git diff -U0`.
fn parse_diff(text: &str) -> MemberDiff {
    let mut diff = MemberDiff::default();
    let mut current: Option<String> = None;
    for line in text.lines() {
        if let Some(path) = line.strip_prefix("+++ b/") {
            diff.paths.insert(path.to_string());
            current = Some(path.to_string());
        } else if let Some(path) = line.strip_prefix("--- a/") {
            diff.paths.insert(path.to_string());
        } else if line.starts_with("+++ /dev/null") {
            current = None;
        } else if let (Some(path), Some(hunk)) = (&current, line.strip_prefix("@@ ")) {
            let Some(new) = hunk.split_whitespace().find(|part| part.starts_with('+')) else {
                continue;
            };
            let new = &new[1..];
            let (start, count) = match new.split_once(',') {
                Some((start, count)) => (start.parse().unwrap_or(0), count.parse().unwrap_or(1)),
                None => (new.parse().unwrap_or(0), 1),
            };
            let count: u32 = count;
            let start: u32 = start;
            diff.hunks.push(Hunk {
                path: path.clone(),
                start,
                end: start + count.saturating_sub(1),
            });
        }
    }
    diff
}

#[cfg(test)]
mod tests;
