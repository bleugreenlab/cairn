mod evaluate;

pub use evaluate::*;

use crate::runtime::BoxFuture;
use crate::wakes::measurement_host::MeasurementRuntime;
use crate::wakes::store::{fact_clause_ref, list_subscriptions_for_job};
use crate::wakes::types::*;
use cairn_common::adjustment::Adjustment;
use cairn_domain::commit_refusal::{commit_revision, not_reachable_on_main, CommitRefusal};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::OnceLock;

pub const RUNNER_BOOTED: &str = "runner_booted";

pub const REBUILD_WAKE_KEY_PREFIX: &str = "rebuild-wake:";

pub const REBUILD_WAKE_SOURCE: &str = "rebuild_wake";

pub const NO_FACT_ROW: i64 = 0;

pub fn rebuild_wake_key(subscription_id: &str) -> String {
    format!("{REBUILD_WAKE_KEY_PREFIX}{subscription_id}")
}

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
    runtime: &MeasurementRuntime,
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
        let mut owned: Vec<RebuildClause> = list_subscriptions_for_job(&runtime.private_db, job_id)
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
pub enum BootContainment {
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

pub async fn boot_containment(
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuildChange {
    pub from_version: String,
    pub from_build_id: String,
    pub to_version: String,
    pub to_build_id: String,
    pub booted_at: i64,
}

pub fn notice_identity(change: &BuildChange, project_id: &str) -> String {
    format!(
        "build-change:{}:{}:{project_id}",
        change.from_build_id, change.to_build_id
    )
}
