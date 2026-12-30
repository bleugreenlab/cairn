use std::collections::BTreeMap;
use std::sync::OnceLock;
use std::time::Duration;

use cairn_attention::push::Wake;
use cairn_attention::wakes::{Candidate, NewReceipt, Reached, Reason, ReceiptWrite};
use cairn_db::turso::params;
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use cairn_common::adjustment::Adjustment;

use crate::orchestrator::build_change::BuildChange;
use crate::orchestrator::Orchestrator;
use crate::runs::branch::{commit_revision, not_reachable_on_main, CommitRefusal};
use cairn_core_base::storage::{RowExt, WakeMatch, WakeWindow};

use super::store::{fact_clause_ref, list_subscriptions_for_job, subscribe_one_shot};
use super::types::*;

pub const RUNNER_BOOTED: &str = "runner_booted";

pub const REBUILD_WAKE_KEY_PREFIX: &str = "rebuild-wake:";

pub const REBUILD_WAKE_SOURCE: &str = "rebuild_wake";

pub const NO_FACT_ROW: i64 = 0;

pub fn rebuild_wake_key(subscription_id: &str) -> String {
    format!("{REBUILD_WAKE_KEY_PREFIX}{subscription_id}")
}

const BOOT_DELIVERY_SPACING: Duration = Duration::from_secs(3);

const FIRING_WINDOW: WakeWindow = WakeWindow {
    settle_ms: 0,
    max_window_ms: 60_000,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunnerBoot {
    pub booted_at: i64,
    pub version: String,
    pub build_id: String,
    pub source_commit: Option<String>,
    pub build_change: Option<BuildChange>,
}

static CURRENT_BOOT: OnceLock<RunnerBoot> = OnceLock::new();

pub fn record_current_boot(boot: RunnerBoot) {
    if CURRENT_BOOT.set(boot).is_err() {
        log::warn!("runner boot already recorded for this process; ignoring a second record");
    }
}

pub fn current_boot() -> Option<&'static RunnerBoot> {
    CURRENT_BOOT.get()
}

pub const REBUILD_CONTAINS_FORMS: &str = "a commit on main by its full id, a prefix of it (the 12-character id Cairn prints, or longer), a branch or a node URI naming it, or an issue URI (cairn://p/<project>/<number>), which waits for the issue's merge";

const CONTAINS_LOCATION: &str = "subscribe.contains";

const RESOLVED_TARGET: &str =
    "a rebuild wake stores its commit as the full id its revision named on main when subscribed";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RebuildTarget {
    Commit(String),
    Issue { project: String, number: i32 },
}

impl RebuildTarget {
    pub fn from_stored(raw: &str) -> Result<Self, String> {
        let raw = raw.trim();
        if raw.len() == 40 && raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Ok(Self::Commit(raw.to_ascii_lowercase()));
        }
        Self::issue(raw).ok_or_else(|| {
            format!("a stored rebuild clause names a full commit id or an issue URI; got '{raw}'")
        })
    }

    fn issue(raw: &str) -> Option<Self> {
        match cairn_uri::parse_uri(raw) {
            Some(cairn_uri::CairnResource::Issue { project, number }) => Some(Self::Issue {
                project: cairn_uri::canonical_project(&project),
                number,
            }),
            _ => None,
        }
    }

    pub fn canonical(&self) -> String {
        match self {
            Self::Commit(commit) => commit.clone(),
            Self::Issue { project, number } => format!("cairn://p/{project}/{number}"),
        }
    }

    fn store_project(&self, subscriber_project: &str) -> String {
        match self {
            Self::Issue { project, .. } => project.clone(),
            Self::Commit(_) => cairn_uri::canonical_project(subscriber_project),
        }
    }
}

impl std::fmt::Display for RebuildTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.canonical())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RebuildClause {
    pub target: RebuildTarget,
    pub project: String,
}

impl RebuildClause {
    pub fn new(target: RebuildTarget, subscriber_project: &str) -> Self {
        let project = target.store_project(subscriber_project);
        Self { target, project }
    }

    pub fn clause_ref(&self) -> Result<String, String> {
        fact_clause_ref(&BTreeMap::from([
            ("fact".to_string(), Value::String(RUNNER_BOOTED.to_string())),
            (
                "contains".to_string(),
                Value::String(self.target.canonical()),
            ),
            ("project".to_string(), Value::String(self.project.clone())),
        ]))
    }

    pub fn from_subscription(subscription: &WakeSubscription) -> Option<Self> {
        if subscription.source_kind != SOURCE_KIND_FACT
            || subscription.fact_kinds.as_deref() != Some(&[RUNNER_BOOTED.to_string()][..])
        {
            return None;
        }
        let clause: BTreeMap<String, Value> =
            serde_json::from_str(subscription.source_ref.as_deref()?).ok()?;
        if clause.get("fact").and_then(Value::as_str) != Some(RUNNER_BOOTED) {
            return None;
        }
        let target = RebuildTarget::from_stored(clause.get("contains")?.as_str()?).ok()?;
        let project = clause.get("project")?.as_str()?.to_string();
        Some(Self { target, project })
    }
}

pub trait Containment: Send + Sync {
    fn contains<'a>(
        &'a self,
        project: &'a str,
        target_commit: &'a str,
        boot_commit: &'a str,
    ) -> BoxFuture<'a, Result<bool, String>>;

    fn resolve_commit<'a>(
        &'a self,
        _project: &'a str,
        revision: &'a str,
    ) -> BoxFuture<'a, Result<String, CommitRefusal>> {
        let refusal = CommitRefusal::Unresolvable(format!(
            "this store answers ancestry only and resolves no revision ('{revision}')"
        ));
        Box::pin(async move { Err(refusal) })
    }
}

pub struct StoreContainment {
    orch: Orchestrator,
}

impl StoreContainment {
    pub fn new(orch: &Orchestrator) -> Self {
        Self { orch: orch.clone() }
    }
}

impl Containment for StoreContainment {
    fn contains<'a>(
        &'a self,
        project: &'a str,
        target_commit: &'a str,
        boot_commit: &'a str,
    ) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async move {
            let db = self.orch.db.for_project(project).await;
            let project_id = cairn_core_base::run_context::project_id_by_key(&db, project).await?;
            let store =
                crate::runs::branch::resolve_for_project_read(&self.orch, &project_id, "main")
                    .await?
                    .repository_path;
            cairn_vcs::history::contains(&store, target_commit, boot_commit)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn resolve_commit<'a>(
        &'a self,
        project: &'a str,
        revision: &'a str,
    ) -> BoxFuture<'a, Result<String, CommitRefusal>> {
        Box::pin(async move {
            let db = self.orch.db.for_project(project).await;
            let project_id = cairn_core_base::run_context::project_id_by_key(&db, project)
                .await
                .map_err(CommitRefusal::Unresolvable)?;
            crate::runs::branch::resolve_project_commit(&self.orch, &project_id, revision).await
        })
    }
}

pub async fn resolve_rebuild_clause(
    containment: &dyn Containment,
    raw: &str,
    subscriber_project: &str,
) -> Result<(RebuildClause, Option<Adjustment>), String> {
    let entry = raw.trim();
    if entry.is_empty() {
        return Err(format!(
            "a rebuild wake requires contains: {REBUILD_CONTAINS_FORMS}"
        ));
    }
    if let Some(target) = RebuildTarget::issue(entry) {
        return Ok((RebuildClause::new(target, subscriber_project), None));
    }
    let project = cairn_uri::canonical_project(subscriber_project);
    let commit = containment
        .resolve_commit(&project, &commit_revision(entry))
        .await
        .map_err(|refusal| refusal.describe("rebuild wake", CONTAINS_LOCATION, entry))?;
    let main = containment
        .resolve_commit(&project, "main")
        .await
        .map_err(|refusal| {
            let why = match refusal {
                CommitRefusal::Unresolvable(why) => why,
                CommitRefusal::Ambiguous { total, .. } => format!("it names {total} commits"),
            };
            format!("rebuild wake `{CONTAINS_LOCATION}` `{entry}` could not be checked against main, which {project}'s store could not resolve: {why}")
        })?;
    match containment.contains(&project, &commit, &main).await {
        Ok(true) => {}
        Ok(false) => {
            return Err(format!(
                "rebuild wake refuses unlanded target `{CONTAINS_LOCATION}` `{entry}`: {}; a rebuild builds main, so a rebuild wake can wait only for a landed commit (for unmerged work, wait on its issue URI)",
                not_reachable_on_main(&commit, &main)
            ))
        }
        Err(why) => {
            return Err(format!(
                "rebuild wake `{CONTAINS_LOCATION}` `{entry}`: whether commit {commit} is reachable on main could not be read ({why})"
            ))
        }
    }
    let adjustment = (commit != entry).then(|| {
        Adjustment::new(
            CONTAINS_LOCATION,
            format!("`{entry}`"),
            format!("`{commit}`"),
            RESOLVED_TARGET,
        )
    });
    Ok((
        RebuildClause::new(RebuildTarget::Commit(commit), subscriber_project),
        adjustment,
    ))
}

pub async fn address_rebuild_clause(
    orch: &Orchestrator,
    containment: &dyn Containment,
    job_id: &str,
    raw: &str,
    subscriber_project: &str,
) -> Result<RebuildClause, String> {
    let entry = raw.trim();
    if entry.is_empty() {
        return Err(format!(
            "a rebuild wake is named by its contains: {REBUILD_CONTAINS_FORMS}"
        ));
    }
    if let Some(target) = RebuildTarget::issue(entry) {
        return Ok(RebuildClause::new(target, subscriber_project));
    }
    let revision = commit_revision(entry);
    if revision.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        let mut owned: Vec<RebuildClause> = list_subscriptions_for_job(&orch.db.local, job_id)
            .await?
            .iter()
            .filter(|subscription| subscription.state != WakeSubscriptionState::Unsubscribed)
            .filter_map(RebuildClause::from_subscription)
            .filter(|clause| {
                matches!(&clause.target, RebuildTarget::Commit(commit) if commit.starts_with(&revision))
            })
            .collect();
        owned.dedup();
        match owned.len() {
            0 if revision.len() == 40 => {
                return Ok(RebuildClause::new(
                    RebuildTarget::Commit(revision),
                    subscriber_project,
                ))
            }
            0 => {}
            1 => return Ok(owned.remove(0)),
            several => {
                let listed = owned
                    .iter()
                    .map(|clause| format!("`{}`", clause.target))
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(format!(
                    "rebuild wake `contains` `{entry}` begins {several} of your rebuild wakes' commits: {listed}; name one with more characters"
                ));
            }
        }
    }
    let project = cairn_uri::canonical_project(subscriber_project);
    let commit = containment
        .resolve_commit(&project, &revision)
        .await
        .map_err(|refusal| refusal.describe("rebuild wake", "contains", entry))?;
    Ok(RebuildClause::new(
        RebuildTarget::Commit(commit),
        subscriber_project,
    ))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum BootContainment {
    Contains { boot_commit: String },
    NotContained { boot_commit: String },
    Unstamped,
    Unanswered(String),
}

pub const UNSTAMPED_BUILD_CAUSE: &str =
    "The running build was made outside Cairn's stamped paths, so it records no source commit";

pub const STAMPED_BOOT_SOURCE: &str =
    "a Cairn rebuild request or a hand build with `bun scripts/manual-rebuild.ts`";

pub fn unstamped_build_wait() -> String {
    format!("{UNSTAMPED_BUILD_CAUSE}; this waits for the next stamped boot, which comes from {STAMPED_BOOT_SOURCE}.")
}

pub(crate) async fn boot_containment(
    boot: &RunnerBoot,
    containment: &dyn Containment,
    project: &str,
    target_commit: &str,
) -> BootContainment {
    let Some(boot_commit) = boot.source_commit.as_deref() else {
        return BootContainment::Unstamped;
    };
    match containment
        .contains(project, target_commit, boot_commit)
        .await
    {
        Ok(true) => BootContainment::Contains {
            boot_commit: boot_commit.to_string(),
        },
        Ok(false) => BootContainment::NotContained {
            boot_commit: boot_commit.to_string(),
        },
        Err(error) => BootContainment::Unanswered(error),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RebuildWait {
    UnknownBootCommit,
    IssueNotMerged,
    NotContained { boot_commit: String },
    AncestryUnavailable(String),
}

impl RebuildWait {
    fn describe(&self) -> String {
        match self {
            Self::UnknownBootCommit => unstamped_build_wait(),
            Self::IssueNotMerged => "the issue has not merged yet; it resolves to its merge commit when it does".to_string(),
            Self::NotContained { boot_commit } => format!("the running build ({}) does not contain it yet", short(boot_commit)),
            Self::AncestryUnavailable(error) => format!("the store could not answer whether the running build contains it ({error}); the next boot asks again"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RebuildEvaluation {
    Fired,
    AlreadyFired,
    Waiting(RebuildWait),
}

fn short(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

pub(super) async fn issue_merge_commit(
    orch: &Orchestrator,
    project: &str,
    number: i32,
) -> Result<Option<String>, String> {
    orch.db
        .for_project(project)
        .await
        .query_opt_text(
            "SELECT mr.merged_commit FROM merge_requests mr
               JOIN issues i ON i.id = mr.issue_id
               JOIN projects p ON p.id = i.project_id
              WHERE lower(p.key) = lower(?1) AND i.number = ?2
                AND mr.status = 'merged' AND mr.merged_commit IS NOT NULL
              ORDER BY COALESCE(mr.merged_at, mr.updated_at) DESC
              LIMIT 1",
            params![project, i64::from(number)],
        )
        .await
        .map_err(|error| format!("could not read {project}/{number}'s merge: {error}"))
}

pub(super) async fn issue_exists(
    orch: &Orchestrator,
    project: &str,
    number: i32,
) -> Result<bool, String> {
    orch.db
        .for_project(project)
        .await
        .query_opt_i64(
            "SELECT 1 FROM issues i JOIN projects p ON p.id = i.project_id
              WHERE lower(p.key) = lower(?1) AND i.number = ?2 LIMIT 1",
            params![project, i64::from(number)],
        )
        .await
        .map(|row| row.is_some())
        .map_err(|error| format!("could not read {project}/{number}: {error}"))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RebuildFiring {
    pub target: String,
    pub target_commit: String,
    pub boot_commit: String,
    pub booted_at: i64,
    pub version: String,
    pub build_id: String,
    pub at_subscribe: bool,
}

impl RebuildFiring {
    pub fn render(&self) -> String {
        let booted =
            crate::clock::stamp(self.booted_at).unwrap_or_else(|| self.booted_at.to_string());
        let target = if self.target == self.target_commit {
            format!("`{}`", self.target_commit)
        } else {
            format!("{} (merged as `{}`)", self.target, self.target_commit)
        };
        let headline = if self.at_subscribe {
            format!(
                "[Rebuild] The runner's current boot already contains {target}, so this wake fired at once instead of waiting for another rebuild."
            )
        } else {
            format!("[Rebuild] The runner booted with a build that contains {target}.")
        };
        format!(
            "{headline}\n\n- Booted: {booted}\n- Version: {}\n- Build: {}\n- Source commit: `{}`\n\nThe subscription is spent; subscribe again to wait for a later commit.",
            self.version, self.build_id, self.boot_commit
        )
    }
}

pub fn render_rebuild_firing(fact_json: &str) -> Option<String> {
    serde_json::from_str::<RebuildFiring>(fact_json)
        .ok()
        .map(|firing| firing.render())
}

async fn judge(
    orch: &Orchestrator,
    boot: &RunnerBoot,
    containment: &dyn Containment,
    clause: &RebuildClause,
    at_subscribe: bool,
) -> Result<Result<RebuildFiring, RebuildWait>, String> {
    if boot.source_commit.is_none() {
        return Ok(Err(RebuildWait::UnknownBootCommit));
    }
    let target_commit = match &clause.target {
        RebuildTarget::Commit(commit) => commit.clone(),
        RebuildTarget::Issue { project, number } => {
            match issue_merge_commit(orch, project, *number).await? {
                Some(commit) => commit,
                None => return Ok(Err(RebuildWait::IssueNotMerged)),
            }
        }
    };
    match boot_containment(boot, containment, &clause.project, &target_commit).await {
        BootContainment::Contains { boot_commit } => Ok(Ok(RebuildFiring {
            target: clause.target.canonical(),
            target_commit,
            boot_commit,
            booted_at: boot.booted_at,
            version: boot.version.clone(),
            build_id: boot.build_id.clone(),
            at_subscribe,
        })),
        BootContainment::NotContained { boot_commit } => {
            Ok(Err(RebuildWait::NotContained { boot_commit }))
        }
        BootContainment::Unstamped => Ok(Err(RebuildWait::UnknownBootCommit)),
        BootContainment::Unanswered(error) => Ok(Err(RebuildWait::AncestryUnavailable(error))),
    }
}

async fn subscriber_project(orch: &Orchestrator, job_id: &str) -> Option<(String, String)> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .ok()?;
    db.query_opt(
        "SELECT p.id, p.key FROM jobs j JOIN projects p ON p.id = j.project_id WHERE j.id = ?1",
        params![job_id],
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
    .ok()
    .flatten()
}

async fn boot_notice_fact(
    orch: &Orchestrator,
    boot: &RunnerBoot,
    project_id: &str,
    project_key: &str,
    mint: bool,
) -> Option<i64> {
    let change = boot.build_change.as_ref()?;
    let identity = crate::orchestrator::build_change::notice_identity(change, project_id);
    let find = || async {
        orch.db
            .local
            .query_opt_i64(
                "SELECT id FROM fact_log WHERE source = ?1 AND identity = ?2 LIMIT 1",
                params![crate::project_notice::PROJECT_NOTICE, identity.as_str()],
            )
            .await
            .ok()
            .flatten()
    };
    if let Some(id) = find().await {
        return Some(id);
    }
    if !mint {
        return None;
    }
    match crate::orchestrator::build_change::announce_project(orch, change, project_id, project_key)
        .await
    {
        Ok(Some(id)) => Some(id),
        Ok(None) => find().await,
        Err(error) => {
            log::warn!("could not tell {project_key} about the rebuild: {error}");
            None
        }
    }
}

async fn fire(
    orch: &Orchestrator,
    boot: &RunnerBoot,
    subscription: &WakeSubscription,
    firing: &RebuildFiring,
    not_before_ms: Option<i64>,
    mint_notice: bool,
) -> Result<RebuildEvaluation, String> {
    let db = &orch.db.local;
    let recipient =
        cairn_attention::wakes::stable_recipient_for_job(db, &subscription.job_id).await?;
    let project = subscriber_project(orch, &subscription.job_id).await;
    let notice_row = match &project {
        Some((id, key)) => boot_notice_fact(orch, boot, id, key, mint_notice).await,
        None => None,
    };
    let muted = subscription.state == WakeSubscriptionState::Muted;
    let level = if muted { Wake::Passive } else { Wake::Wake };
    let candidate = Candidate {
        recipient,
        level,
        reasons: vec![Reached {
            reason: Reason::Subscription {
                id: subscription.id.clone(),
                muted,
            },
            level,
        }],
    };
    let project_id = project.map(|(id, _)| id);
    let matched = WakeMatch {
        recipient_key: candidate.recipient.key(),
        source: if notice_row.is_some() {
            crate::project_notice::PROJECT_NOTICE.to_string()
        } else {
            REBUILD_WAKE_SOURCE.to_string()
        },
        clause_ref: subscription.source_ref.clone().unwrap_or_default(),
        level: level.as_str().to_string(),
        project_id: project_id.clone(),
        row_id: notice_row.unwrap_or(NO_FACT_ROW),
        at_ms: chrono::Utc::now().timestamp_millis(),
    };
    let fact_key = rebuild_wake_key(&subscription.id);
    let fact_json = serde_json::to_string(firing).map_err(|error| error.to_string())?;
    let subscription_id = subscription.id.clone();
    let written = db
        .write(move |conn| {
            let (subscription_id, fact_key, fact_json, candidate, project_id, matched) = (
                subscription_id.clone(),
                fact_key.clone(),
                fact_json.clone(),
                candidate.clone(),
                project_id.clone(),
                matched.clone(),
            );
            Box::pin(async move {
                let spent = conn
                    .execute(
                        "DELETE FROM wake_subscriptions WHERE id = ?1 AND one_shot = 1",
                        params![subscription_id.as_str()],
                    )
                    .await?;
                if spent == 0 {
                    return Ok(None);
                }
                let new = NewReceipt {
                    fact_key: &fact_key,
                    candidate: &candidate,
                    project_id: project_id.as_deref(),
                    fact_row_id: notice_row,
                    fact_json: Some(&fact_json),
                };
                let (write, _) = cairn_attention::wakes::queue_receipt_conn(
                    conn,
                    &new,
                    &matched,
                    FIRING_WINDOW,
                    not_before_ms,
                )
                .await?;
                Ok(Some(write))
            })
        })
        .await
        .map_err(|error| format!("could not fire rebuild wake {}: {error}", subscription.id))?;
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "wake_subscriptions", "action": "delete"}),
    );
    Ok(match written {
        Some(ReceiptWrite::Inserted(_)) => {
            orch.fact_log.notify.notify_one();
            RebuildEvaluation::Fired
        }
        Some(_) | None => RebuildEvaluation::AlreadyFired,
    })
}

pub async fn evaluate_rebuild_subscription(
    orch: &Orchestrator,
    boot: &RunnerBoot,
    containment: &dyn Containment,
    subscription: &WakeSubscription,
    clause: &RebuildClause,
    at_subscribe: bool,
    not_before_ms: Option<i64>,
) -> Result<RebuildEvaluation, String> {
    match judge(orch, boot, containment, clause, at_subscribe).await? {
        Ok(firing) => {
            fire(
                orch,
                boot,
                subscription,
                &firing,
                not_before_ms,
                !at_subscribe,
            )
            .await
        }
        Err(wait) => Ok(RebuildEvaluation::Waiting(wait)),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RebuildSubscribeOutcome {
    FiredNow,
    Waiting(RebuildWait),
    NoBootRecorded,
}

impl RebuildSubscribeOutcome {
    pub fn describe(&self, clause: &RebuildClause) -> String {
        let target = clause.target.canonical();
        match self {
            Self::FiredNow => format!(
                "The runner's current boot already contains {target}; the rebuild wake fired now and is queued for turn end"
            ),
            Self::Waiting(wait @ RebuildWait::UnknownBootCommit) => format!(
                "Subscribed to a rebuild containing {target}. {} End your turn; it fires once, at the first runner boot whose source commit contains it",
                wait.describe()
            ),
            Self::Waiting(wait) => format!(
                "Subscribed to a rebuild containing {target}: {}. End your turn; it fires once, at the first runner boot whose source commit contains it",
                wait.describe()
            ),
            Self::NoBootRecorded => format!(
                "Subscribed to a rebuild containing {target}. This host recorded no runner boot, so the next runner boot decides"
            ),
        }
    }
}

pub async fn subscribe_rebuild_once(
    orch: &Orchestrator,
    subscriber_job_id: &str,
    clause: &RebuildClause,
    created_by: &str,
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
) -> Result<RebuildSubscribeOutcome, String> {
    if let RebuildTarget::Issue { project, number } = &clause.target {
        if !issue_exists(orch, project, *number).await? {
            return Err(format!(
                "no issue {} exists to wait for",
                clause.target.canonical()
            ));
        }
    }
    let clause_ref = clause.clause_ref()?;
    let subscription = subscribe_one_shot(
        &orch.db.local,
        subscriber_job_id,
        SOURCE_KIND_FACT,
        Some(&clause_ref),
        Some(&[RUNNER_BOOTED.to_string()]),
        created_by,
    )
    .await?;
    let Some(boot) = boot else {
        return Ok(RebuildSubscribeOutcome::NoBootRecorded);
    };
    Ok(
        match evaluate_rebuild_subscription(
            orch,
            boot,
            containment,
            &subscription,
            clause,
            true,
            None,
        )
        .await?
        {
            RebuildEvaluation::Fired | RebuildEvaluation::AlreadyFired => {
                RebuildSubscribeOutcome::FiredNow
            }
            RebuildEvaluation::Waiting(wait) => RebuildSubscribeOutcome::Waiting(wait),
        },
    )
}

async fn pending_rebuild_subscriptions(
    orch: &Orchestrator,
) -> Result<Vec<WakeSubscription>, String> {
    orch.db
        .local
        .query_all(
            "SELECT id, job_id, source_kind, source_ref, fact_kinds_json, state,
                    mute_until_kind, mute_until_ref, created_by, created_at, updated_at,
                    one_shot, match_phrase
               FROM wake_subscriptions
              WHERE source_kind = ?1 AND fact_kinds_json = ?2
                AND one_shot = 1 AND state != 'unsubscribed'
              ORDER BY created_at ASC, id ASC",
            params![
                SOURCE_KIND_FACT,
                fact_kinds_json(Some(&[RUNNER_BOOTED.to_string()]))
            ],
            subscription_from_row,
        )
        .await
        .map_err(|error| format!("could not list rebuild wakes: {error}"))
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct RebuildPass {
    pub fired: usize,
    pub waiting: usize,
    pub failures: usize,
}

pub async fn evaluate_rebuild_wakes(
    orch: &Orchestrator,
    boot: &RunnerBoot,
    containment: &dyn Containment,
    spacing: Duration,
) -> Result<RebuildPass, String> {
    let mut pass = RebuildPass::default();
    if boot.source_commit.is_none() {
        pass.waiting = pending_rebuild_subscriptions(orch).await?.len();
        return Ok(pass);
    }
    let start_ms = chrono::Utc::now().timestamp_millis();
    let spacing_ms = i64::try_from(spacing.as_millis()).unwrap_or(i64::MAX);
    for subscription in pending_rebuild_subscriptions(orch).await? {
        let Some(clause) = RebuildClause::from_subscription(&subscription) else {
            log::warn!(
                "rebuild wake {} has a clause this runner cannot read; leaving it",
                subscription.id
            );
            pass.failures += 1;
            continue;
        };
        let paced = i64::try_from(pass.fired).unwrap_or(i64::MAX);
        let not_before = start_ms.saturating_add(spacing_ms.saturating_mul(paced));
        match evaluate_rebuild_subscription(
            orch,
            boot,
            containment,
            &subscription,
            &clause,
            false,
            Some(not_before),
        )
        .await
        {
            Ok(RebuildEvaluation::Fired) => pass.fired += 1,
            Ok(RebuildEvaluation::AlreadyFired) => {}
            Ok(RebuildEvaluation::Waiting(wait)) => {
                if let RebuildWait::AncestryUnavailable(error) = &wait {
                    log::info!(
                        "rebuild wake {} on {}: {error}",
                        subscription.id,
                        clause.target
                    );
                }
                pass.waiting += 1;
            }
            Err(error) => {
                log::warn!(
                    "rebuild wake {} on {}: {error}",
                    subscription.id,
                    clause.target
                );
                pass.failures += 1;
            }
        }
    }
    Ok(pass)
}

pub async fn evaluate_pending_rebuild_wakes(orch: &Orchestrator) {
    let Some(boot) = current_boot() else {
        return;
    };
    match evaluate_rebuild_wakes(
        orch,
        boot,
        &StoreContainment::new(orch),
        BOOT_DELIVERY_SPACING,
    )
    .await
    {
        Ok(pass) => log::info!(
            "rebuild wakes for boot source_commit={}: {} fired, {} waiting, {} failed",
            boot.source_commit.as_deref().unwrap_or("unknown"),
            pass.fired,
            pass.waiting,
            pass.failures
        ),
        Err(error) => log::warn!("rebuild wakes were not evaluated this boot: {error}"),
    }
}

pub fn describe_rebuild_subscription(subscription: &WakeSubscription) -> Option<String> {
    let clause = RebuildClause::from_subscription(subscription)?;
    let state = match subscription.state {
        WakeSubscriptionState::Active => "waiting",
        WakeSubscriptionState::Muted => "waiting, muted (fires passively)",
        WakeSubscriptionState::Unsubscribed => "unsubscribed",
    };
    Some(format!(
        "- `{}` rebuild contains `{}` (store: {}) — {state}; one-shot, fires at the first runner boot whose source commit contains it",
        subscription.state.as_str(),
        clause.target.canonical(),
        clause.project
    ))
}
