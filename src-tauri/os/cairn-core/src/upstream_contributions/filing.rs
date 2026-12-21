//! Filing an execution that stewards an existing upstream pull request
//! (`execution.contribution`).
//!
//! Every refusal is decided before anything is written, names its remedy and
//! says that nothing was filed. A filing that passes them reads the PR once on
//! GitHub, records it as an `upstream_contributions` row, files the
//! `upstream_contribution` request's `adopt` act for the operator, and starts
//! the execution held on that request's `done`: the round's branch exists only
//! once the operator has accepted the adoption.
//!
//! The row's `filing_issue_id` names the PR's steward. A filing reserves the
//! PR for the execution it is about to start, in the same transaction that
//! checks no round of the PR is live on any issue, its own included; the
//! reservation refuses every other filing, from any issue, until that
//! execution exists. The transaction that inserts the execution moves the
//! steward to the filing's issue, and refuses the insert when the reservation
//! is no longer the execution's (it expired and another filing took it over),
//! so only the reservation's holder ever starts a round. A filing that fails
//! drops its own reservation, and the steward never moved. A filing refused
//! by an earlier round's pending settlement finishes that settlement and
//! claims once more (`refresh::claim_for_filing`).

use std::future::Future;
use std::path::Path;

use cairn_common::ids;
use cairn_common::protocol::CallbackRequest;
use cairn_db::storage::upstream_contributions as store;

use super::github::{self, ReadError, UpstreamPr};
use super::refresh::ClaimOutcome;
use crate::execution::filing::{ExecutionFiling, StartedExecution};
use crate::execution::recipe::LaunchPlacement;
use crate::github::cli::{OriginRepo, UpstreamRepo};
use crate::models::{BranchTarget, Continuity, ContributionTarget, LaunchCustomization};
use crate::operator_requests::{Filer, OperatorOrigin};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

const NOTHING_FILED: &str = "Nothing was filed.";

/// The forms `execution.contribution` takes, for refusals and affordances.
pub const CONTRIBUTION_FORMS: &str = "`owner/name#N`, the PR's URL, `#N` or `N`";

/// The pull request a filer named. A project has one recorded upstream, so a
/// bare number has one meaning: that upstream's PR.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContributionRef {
    /// `owner/name` when the filer wrote one, checked against the upstream.
    pub repository: Option<String>,
    pub number: i64,
}

impl ContributionRef {
    /// Parse `owner/name#N`, a GitHub PR URL, `#N`, `N`, or a positive integer.
    /// The error is the sentence after the key's name.
    pub fn parse(value: &serde_json::Value) -> Result<Self, String> {
        let refused = || format!("must name a pull request as {CONTRIBUTION_FORMS}");
        match value {
            serde_json::Value::Number(number) => number
                .as_i64()
                .filter(|number| *number > 0)
                .map(|number| ContributionRef {
                    repository: None,
                    number,
                })
                .ok_or_else(refused),
            serde_json::Value::String(text) => Self::parse_text(text.trim()).ok_or_else(refused),
            _ => Err(refused()),
        }
    }

    fn parse_text(text: &str) -> Option<Self> {
        let number = |raw: &str| raw.parse::<i64>().ok().filter(|number| *number > 0);
        let repository = |owner: &str, name: &str| {
            let part = |part: &str| {
                !part.is_empty()
                    && !part.contains(|c: char| c.is_whitespace() || c == '#' || c == '/')
            };
            (part(owner) && part(name)).then(|| format!("{owner}/{name}"))
        };
        let unschemed = text
            .strip_prefix("https://")
            .or_else(|| text.strip_prefix("http://"))
            .unwrap_or(text);
        let unschemed = unschemed.strip_prefix("www.").unwrap_or(unschemed);
        if let Some(path) = unschemed.strip_prefix("github.com/") {
            let path = path.split(['?', '#']).next().unwrap_or_default();
            let segments: Vec<&str> = path.split('/').collect();
            return match segments.as_slice() {
                [owner, name, "pull" | "pulls", n, ..] => Some(ContributionRef {
                    repository: Some(repository(owner, name)?),
                    number: number(n)?,
                }),
                _ => None,
            };
        }
        if let Some((repo, n)) = text.rsplit_once('#') {
            let repo = repo.trim();
            let repository = match repo {
                "" => None,
                _ => {
                    let (owner, name) = repo.split_once('/')?;
                    Some(repository(owner, name)?)
                }
            };
            return Some(ContributionRef {
                repository,
                number: number(n.trim())?,
            });
        }
        Some(ContributionRef {
            repository: None,
            number: number(text)?,
        })
    }
}

/// The launch options `contribution` cannot be combined with.
pub fn refuse_launch_options(
    branch: Option<BranchTarget>,
    continuity: Option<&Continuity>,
) -> Result<(), String> {
    if branch == Some(BranchTarget::Base) {
        return Err(format!(
            "`contribution` cannot be combined with `branch: base`: a stewarded PR's work lands on \
             its own head branch through the operator-accepted `update` act. Drop `branch`. \
             {NOTHING_FILED}"
        ));
    }
    if let Some(Continuity::From(coordinate)) = continuity {
        return Err(format!(
            "`contribution` cannot be combined with the continuity coordinate `{coordinate}`: \
             each round starts at the fork tip the operator's adopt acceptance fixes. Use \
             `continuity: auto` to continue, or `clean` to re-adopt the PR's current tip. \
             {NOTHING_FILED}"
        ));
    }
    Ok(())
}

/// The project facts filing checks a PR against.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Followed {
    pub project_key: String,
    pub upstream: Option<String>,
    pub default_branch: Option<String>,
    pub tracking: bool,
}

impl Followed {
    /// The upstream and its followed default branch, or why there is none.
    pub(crate) fn require(&self) -> Result<(&str, &str), String> {
        let key = &self.project_key;
        let Some(upstream) = self.upstream.as_deref() else {
            return Err(format!(
                "Project {key} records no upstream repository, so `contribution` names nothing. \
                 Cairn records an upstream when the project's checkout is a fork, and only the \
                 operator turns upstream tracking on, in the app's project settings. \
                 {NOTHING_FILED}"
            ));
        };
        if !self.tracking {
            return Err(format!(
                "Project {key} does not follow its upstream {upstream}: upstream tracking is \
                 off. Only the operator turns it on, in the app's project settings. \
                 {NOTHING_FILED}"
            ));
        }
        let Some(branch) = self.default_branch.as_deref() else {
            return Err(format!(
                "Cairn has not observed {upstream}'s default branch yet; upstream tracking \
                 records it on its next check, after which filing again is safe. {NOTHING_FILED}"
            ));
        };
        Ok((upstream, branch))
    }
}

/// A named repository must be the upstream.
pub(crate) fn refuse_other_repository(
    named: &ContributionRef,
    upstream: &str,
) -> Result<(), String> {
    match named.repository.as_deref() {
        Some(repository) if !repository.eq_ignore_ascii_case(upstream) => Err(format!(
            "{repository}#{n} is not on this project's upstream {upstream}; Cairn stewards only \
             pull requests open on {upstream}. Name `{upstream}#N`, or just `#N`. {NOTHING_FILED}",
            n = named.number
        )),
        _ => Ok(()),
    }
}

/// What GitHub reported must be an open PR into the followed branch whose head
/// is origin.
pub(crate) fn refuse_pr(
    upstream: &str,
    default_branch: &str,
    origin: &str,
    pr: &UpstreamPr,
) -> Result<(), String> {
    let name = format!("{upstream}#{}", pr.number);
    if pr.state != "open" {
        return Err(format!(
            "{name} is {}, not open, so there is nothing to steward. {NOTHING_FILED}",
            pr.state
        ));
    }
    if !pr.base_repository.eq_ignore_ascii_case(upstream) || pr.base_ref != default_branch {
        return Err(format!(
            "{name} targets {}:{}, not {upstream}:{default_branch}, the upstream branch this \
             project follows; Cairn stewards only pull requests into it. {NOTHING_FILED}",
            pr.base_repository, pr.base_ref
        ));
    }
    let head = pr
        .head_repository
        .as_deref()
        .unwrap_or("a deleted repository");
    if !head.eq_ignore_ascii_case(origin) {
        return Err(format!(
            "Cairn can push only to origin ({origin}); this PR's head is {head}. {NOTHING_FILED}"
        ));
    }
    Ok(())
}

/// A PR checked on GitHub and ready to file, or to preview.
#[derive(Debug, Clone)]
pub struct CheckedContribution {
    pub project_id: String,
    /// Names the existing row when an earlier filing recorded the PR, else a
    /// fresh id the filing's import uses.
    pub target: ContributionTarget,
    pub title: String,
    pub head_sha: String,
    origin_owner: String,
}

impl CheckedContribution {
    /// One sentence saying what is adopted: the PR, its head at its commit,
    /// and its base.
    pub fn adopting(&self) -> String {
        format!(
            "Adopting {} '{}': head {}:{} at {}, base {}:{}; waiting for the operator's adopt \
             acceptance.",
            self.target.display(),
            self.title,
            self.origin_owner,
            self.target.head_ref,
            short(&self.head_sha),
            self.target.upstream_full_name,
            self.target.base_ref
        )
    }

    /// [`Self::adopting`] for a preview, which writes nothing.
    pub fn would_adopt(&self) -> String {
        format!(
            "Would adopt {} '{}': head {}:{} at {}, base {}:{}; the execution would wait for the \
             operator's adopt acceptance. Each round accepts its current fork tip and authorizes merge catch-up for \
             its new bookmark. Nothing was written.",
            self.target.display(),
            self.title,
            self.origin_owner,
            self.target.head_ref,
            short(&self.head_sha),
            self.target.upstream_full_name,
            self.target.base_ref
        )
    }
}

fn short(sha: &str) -> &str {
    &sha[..sha.len().min(12)]
}

/// Check a named PR for filing on issue `issue` (`None` while the issue is
/// still being created). Reads the project and makes one GitHub read; writes
/// nothing, so a preview runs exactly this.
pub async fn check(
    orch: &Orchestrator,
    project_key: &str,
    issue: Option<i32>,
    named: &ContributionRef,
    branch: Option<BranchTarget>,
    continuity: Option<&Continuity>,
) -> Result<CheckedContribution, String> {
    refuse_launch_options(branch, continuity)?;
    let db = orch.db.for_project(project_key).await;
    let project_id = db
        .query_opt_text(
            "SELECT id FROM projects WHERE key = ?1 COLLATE NOCASE",
            (cairn_uri::canonical_project(project_key),),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Project {project_key} not found. {NOTHING_FILED}"))?;
    let project = cairn_core_base::projects::crud::get_db(&db, &project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Project {project_key} not found. {NOTHING_FILED}"))?;
    let followed = Followed {
        project_key: project.key.clone(),
        upstream: project.upstream_full_name.clone(),
        default_branch: project.upstream_default_branch.clone(),
        tracking: project.upstream_tracking,
    };
    let (upstream, default_branch) = followed.require()?;
    refuse_other_repository(named, upstream)?;
    let existing = store::find_by_pr(&db, &project_id, upstream, named.number)
        .await
        .map_err(|error| error.to_string())?;
    let issue_id = match issue {
        Some(number) => db
            .query_opt_text(
                "SELECT id FROM issues WHERE project_id = ?1 AND number = ?2",
                (project_id.clone(), i64::from(number)),
            )
            .await
            .map_err(|error| error.to_string())?,
        None => None,
    };
    if let Some(row) = &existing {
        let round = store::live_round(&db, &row.id)
            .await
            .map_err(|error| error.to_string())?;
        if let Some(round) = round {
            return Err(round_is_live(
                &format!("{upstream}#{}", named.number),
                &round,
                issue_id.as_deref(),
            ));
        }
    }
    let upstream_repo =
        UpstreamRepo::new(upstream).map_err(|error| format!("{error}. {NOTHING_FILED}"))?;
    let origin = OriginRepo::of_checkout(Path::new(&project.repo_path)).map_err(|error| {
        format!(
            "Cairn could not name this project's origin repository ({error}), and it can push \
             only to origin. {NOTHING_FILED}"
        )
    })?;
    let pr = github::read_pr(&upstream_repo, named.number)
        .await
        .map_err(|error| match error {
            ReadError::NotFound => format!(
                "{}. Name an open pull request on {upstream}. {NOTHING_FILED}",
                error.sentence(upstream, named.number)
            ),
            unreachable => unreachable.sentence(upstream, named.number),
        })?;
    refuse_pr(upstream, default_branch, &origin.full_name(), &pr)?;
    let origin_name = origin.full_name();
    let origin_owner = origin_name
        .split_once('/')
        .map(|(owner, _)| owner.to_string())
        .unwrap_or_else(|| origin_name.clone());
    Ok(CheckedContribution {
        project_id,
        target: ContributionTarget {
            contribution_id: existing
                .map(|row| row.id)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
            upstream_full_name: upstream.to_string(),
            pr_number: pr.number,
            head_repository: origin_name,
            head_ref: pr.head_ref.clone(),
            base_ref: pr.base_ref.clone(),
        },
        title: pr.title,
        head_sha: pr.head_sha,
        origin_owner,
    })
}

/// The refusal for a filing of `pr` from `issue_id` while `round` is live:
/// a PR has one live round at a time, whichever issue files the next.
fn round_is_live(pr: &str, round: &store::LiveRound, issue_id: Option<&str>) -> String {
    let execution = cairn_uri::build_issue_execution_uri(
        &round.project_key,
        round.issue_number as i32,
        round.execution_seq as i32,
    );
    let status = &round.status;
    if issue_id == Some(round.issue_id.as_str()) {
        return format!(
            "{pr} already has a live round on this issue: {execution} is {status}. File the next \
             round once it ends, or stop it first. {NOTHING_FILED}"
        );
    }
    let other = cairn_uri::build_issue_uri(&round.project_key, round.issue_number as i32);
    format!(
        "{pr} is already stewarded by {other}, which has a live execution on it ({execution}, \
         {status}). File the next round there, or stop that execution first. {NOTHING_FILED}"
    )
}

pub(crate) async fn remembered_for_issue(
    db: &LocalDb,
    issue_id: &str,
) -> cairn_core_base::storage::DbResult<Option<ContributionRef>> {
    let issue_id = issue_id.to_owned();
    db.read(move |conn| Box::pin(async move { remembered_conn(conn, &issue_id).await }))
        .await
}

pub(crate) async fn remembered_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    issue_id: &str,
) -> cairn_core_base::storage::DbResult<Option<ContributionRef>> {
    use cairn_core_base::storage::RowExt;

    // A durable steward row can stand in for its offloaded snapshot. Compare
    // sequences so an older, still-local round cannot hide the newer one.
    let mut rows = conn
        .query(
            "SELECT e.snapshot, NULL AS upstream, NULL AS pr, e.seq, 1 AS from_snapshot,
                    0 AS observed, e.id
               FROM executions e
              WHERE e.issue_id = ?1 AND json_type(e.snapshot, '$.contribution') <> 'null'
             UNION ALL
             SELECT NULL, c.upstream_full_name, c.pr_number, e.seq, 0,
                    c.created_at_ms, c.id
               FROM upstream_contributions c
               LEFT JOIN executions e ON e.id = c.steward_execution_id
              WHERE c.filing_issue_id = ?1
              ORDER BY seq DESC, from_snapshot DESC, observed DESC, id DESC LIMIT 1",
            (issue_id.to_string(),),
        )
        .await?;
    match rows.next().await? {
        Some(row) => match row.opt_text(0)? {
            Some(snapshot) => remembered_in(&snapshot)
                .map_err(|error| cairn_core_base::storage::DbError::internal(error.to_string())),
            None => Ok(Some(ContributionRef {
                repository: Some(row.text(1)?),
                number: row.i64(2)?,
            })),
        },
        None => Ok(None),
    }
}

fn remembered_in(snapshot: &str) -> Result<Option<ContributionRef>, serde_json::Error> {
    #[derive(serde::Deserialize)]
    struct Stewardship {
        contribution: Option<ContributionTarget>,
    }

    Ok(serde_json::from_str::<Stewardship>(snapshot)?
        .contribution
        .map(|target| ContributionRef {
            repository: Some(target.upstream_full_name),
            number: target.pr_number,
        }))
}

pub(crate) fn plain_launch_refusal() -> cairn_core_base::storage::DbError {
    cairn_core_base::storage::DbError::internal(
        "This issue stewards an upstream pull request. Start a stewarding round with Build instead. Automatic starts cannot file the operator's adoption request. Nothing was filed.",
    )
}

pub(crate) async fn admit_plain_launch(db: &LocalDb, issue_id: &str) -> Result<(), String> {
    if remembered_for_issue(db, issue_id)
        .await
        .map_err(|error| error.to_string())?
        .is_some()
    {
        return Err(plain_launch_refusal().to_string());
    }
    Ok(())
}

/// Resolve and validate a contribution before an executions append can write
/// a parent, reserve the PR, or file an adoption request.
#[allow(clippy::too_many_arguments)]
pub async fn prepare_round(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
    explicit: Option<ContributionRef>,
    recipe_id: &str,
    customization: Option<crate::models::LaunchCustomization>,
    branch: Option<BranchTarget>,
    continuity: Option<Continuity>,
) -> Result<Option<CheckedContribution>, String> {
    let db = orch.db.for_project(project_key).await;
    let (project_id, issue_id, _) =
        crate::execution::filing::resolve_project_and_issue(&db, project_key, number).await?;
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &project_id)
        .await
        .map_err(|error| error.to_string())?;
    let named = match explicit {
        Some(named) => Some(named),
        None => remembered_for_issue(&db, &issue_id)
            .await
            .map_err(|error| error.to_string())?,
    };
    let Some(named) = named else {
        return Ok(None);
    };
    refuse_launch_options(branch, continuity.as_ref())?;
    crate::execution::recipe::check_issue_launch(
        orch,
        Some(&issue_id),
        recipe_id,
        &project_id,
        customization,
        branch,
        continuity.clone(),
        Some(super::UpstreamKind::Steward),
    )
    .await?;
    check(
        orch,
        project_key,
        Some(number),
        &named,
        branch,
        continuity.as_ref(),
    )
    .await
    .map(Some)
}

/// Check caller-authored gates before claiming a PR. The insert repeats
/// admission against its transaction, including gates filed concurrently.
pub async fn check_round_after(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
    after: &[crate::routes::TriggerClause],
) -> Result<(), String> {
    use crate::execution::gates::authoring;

    let predicates = authoring::canonical_predicates(after, "after")?;
    if predicates.is_empty() {
        return Ok(());
    }
    let db = orch.db.for_project(project_key).await;
    let (project_id, issue_id, _) =
        crate::execution::filing::resolve_project_and_issue(&db, project_key, number).await?;
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &project_id)
        .await
        .map_err(|error| error.to_string())?;
    let satisfied = authoring::already_satisfied(orch, &predicates).await;
    let own_db = db.clone();
    let dbs = orch.db.clone();
    db.read(move |conn| {
        Box::pin(async move {
            authoring::refuse_cycles_conn(
                conn,
                &dbs,
                &own_db,
                &issue_id,
                None,
                &predicates,
                &satisfied,
            )
            .await
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// Why the composer cannot start a stewardship round.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ComposerRefusal {
    /// The invoke carries no operator authority. Only the operator files a
    /// round's adoption request without a run.
    NotOperator,
    /// The round itself cannot start; the sentence says why and what to do.
    Refused(String),
}

impl ComposerRefusal {
    pub fn message(&self) -> String {
        match self {
            Self::NotOperator => format!(
                "Only the operator starts a stewardship round from the composer: the Cairn \
                 desktop app, or a signed-in owner or admin. {NOTHING_FILED}"
            ),
            Self::Refused(why) => why.clone(),
        }
    }
}

impl From<String> for ComposerRefusal {
    fn from(why: String) -> Self {
        Self::Refused(why)
    }
}

/// A stewardship round the composer checked, with the operator who starts it.
pub struct ComposerRound {
    checked: CheckedContribution,
    operator: OperatorOrigin,
}

impl ComposerRound {
    pub fn checked(&self) -> &CheckedContribution {
        &self.checked
    }
}

impl std::fmt::Debug for ComposerRound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ComposerRound")
            .field("checked", &self.checked)
            .finish_non_exhaustive()
    }
}

/// The composer's check of a launch on an issue that stewards an upstream PR,
/// before any seed validation or launch can write: `None` for an issue that
/// stewards nothing, which launches as it always has; otherwise the PR checked
/// on GitHub and ready to file. The composer's own refusals come first, then
/// the operator, then the one GitHub read.
///
/// `operator` resolves the invoke's operator (`None` for a caller without
/// operator authority). It is called only once the issue is known to steward
/// a PR, so resolving it can never fail an ordinary launch.
#[allow(clippy::too_many_arguments)]
pub async fn prepare_composer_round(
    orch: &Orchestrator,
    operator: impl FnOnce() -> Result<Option<OperatorOrigin>, String>,
    project_id: &str,
    issue_id: &str,
    recipe_id: Option<&str>,
    customization: Option<LaunchCustomization>,
    branch: Option<BranchTarget>,
    seeded: bool,
) -> Result<Option<ComposerRound>, ComposerRefusal> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let Some(named) = remembered_for_issue(&db, issue_id)
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    if seeded {
        return Err(format!(
            "Seeded nodes cannot start a stewardship round: the round waits for its adoption to \
             be accepted before any node runs. Start Build without seeded nodes. {NOTHING_FILED}"
        )
        .into());
    }
    let recipe_id =
        recipe_id.ok_or("Select Build to configure a stewardship round.".to_string())?;
    if branch == Some(BranchTarget::Base) {
        return Err(
            "A stewardship round cannot commit to the base branch. Choose New branch."
                .to_string()
                .into(),
        );
    }
    crate::execution::recipe::check_issue_launch(
        orch,
        Some(issue_id),
        recipe_id,
        project_id,
        customization,
        branch,
        None,
        Some(super::UpstreamKind::Steward),
    )
    .await
    .map_err(|error| match error.as_str() {
        cairn_workflow::branch_target::CONTRIBUTION_RECIPE_REFUSAL =>
            "This recipe needs a builder feeding a terminal PR step. Select Build or restore those steps in the composer.".into(),
        crate::execution::review_verdicts::NO_VERDICT_RECIPE =>
            "This recipe needs a review that follows the builder on its branch and produces a verdict. Select Build or restore its review and verdict steps in the composer.".into(),
        _ => error,
    })?;
    if let Some(upstream) = named.repository.as_deref() {
        let contribution = store::find_by_pr(&db, project_id, upstream, named.number)
            .await
            .map_err(|error| error.to_string())?;
        if let Some(contribution) = contribution {
            if let Some(round) = store::live_round(&db, &contribution.id)
                .await
                .map_err(|error| error.to_string())?
            {
                return Err(format!(
                    "{upstream}#{} already has a live round: {}/{} execution {} is {}. Open that issue in Cairn and stop the execution, or wait for it to finish. Nothing was filed.",
                    named.number, round.project_key, round.issue_number, round.execution_seq, round.status,
                ).into());
            }
        }
    }
    let operator = operator()?.ok_or(ComposerRefusal::NotOperator)?;
    let (key, number) = issue_address(&db, issue_id).await?;
    let checked = check(orch, &key, Some(number), &named, branch, None)
        .await
        .map_err(ComposerRefusal::Refused)?;
    Ok(Some(ComposerRound { checked, operator }))
}

/// An issue's project key and number.
async fn issue_address(db: &LocalDb, issue_id: &str) -> Result<(String, i32), String> {
    let issue_id = issue_id.to_string();
    db.read(move |conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            use cairn_core_base::storage::RowExt;
            let mut rows = conn
                .query(
                    "SELECT p.key, i.number FROM issues i JOIN projects p ON p.id = i.project_id
                      WHERE i.id = ?1",
                    (issue_id,),
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(Some((row.text(0)?, row.i64(1)? as i32))),
                None => Ok(None),
            }
        })
    })
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| format!("The issue no longer exists. {NOTHING_FILED}"))
}

/// File the round the composer prepared ([`prepare_composer_round`]) for the
/// operator who started it: the same claim, frozen `adopt` and held launch an
/// agent's filing makes, with the operator as the adoption's filer. The issue,
/// its number and the recipe are resolved here from `issue_id`, never from
/// caller text. The launched execution is held with no jobs until the
/// operator accepts the adoption.
pub async fn file_composer_round(
    orch: &Orchestrator,
    round: ComposerRound,
    issue_id: &str,
    recipe_id: &str,
    customization: Option<LaunchCustomization>,
    placement: LaunchPlacement,
) -> Result<crate::models::Execution, ComposerRefusal> {
    let ComposerRound { checked, operator } = round;
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &checked.project_id)
        .await
        .map_err(|error| error.to_string())?;
    let (key, number) = issue_address(&db, issue_id).await?;
    let mut filing = crate::execution::filing::resolve_filing(
        orch,
        &key,
        number,
        Some(recipe_id),
        crate::execution::recipe_resolution::ResolutionCreator::desktop(),
        None,
    )
    .await?;
    filing.principal = Some(crate::execution::gates::cancellation::Actor {
        kind: "operator".into(),
        id: None,
    });
    let started = file_after_claim_as(
        orch,
        Filer::Operator {
            origin: &operator,
            from: crate::operator_requests::OperatorSource::Issue(issue_id),
        },
        &key,
        number,
        checked,
        filing,
        None,
        customization,
        crate::execution::recipe::LaunchIntent::NewAttempt,
        Vec::new(),
        async { Ok(()) },
        None,
        placement,
    )
    .await?;
    Ok(started.execution)
}

/// A named contribution on an issue filing, with the run filing it: its
/// `adopt` act is filed for that run.
#[derive(Debug, Clone)]
pub struct ContributionFiling {
    pub named: ContributionRef,
    pub filer: CallbackRequest,
}

/// Whether `recipe_id` can steward a PR: a builder node followed by a terminal
/// PR node, which the `update` act replaces, and a review that writes the
/// verdict every `update` is gated on. Writes nothing.
pub async fn check_recipe(
    orch: &Orchestrator,
    project_id: &str,
    recipe_id: &str,
) -> Result<(), String> {
    let mut snapshot =
        crate::execution::recipe::snapshot_for_launch(orch, project_id, recipe_id).await?;
    crate::execution::branch_target::prune_for_contribution(&mut snapshot)?;
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    crate::execution::review_verdicts::require_verdict_node(&db, &snapshot).await
}

/// The execution a contribution filing starts: its id, minted before the
/// `adopt` request that names it, and the PR it stewards.
#[derive(Debug, Clone)]
pub struct ContributionLaunch {
    execution_id: String,
    target: ContributionTarget,
    adopt_gate: Vec<crate::routes::TriggerClause>,
}

impl ContributionLaunch {
    pub(crate) fn into_parts(
        self,
    ) -> (
        String,
        ContributionTarget,
        Vec<crate::routes::TriggerClause>,
    ) {
        (self.execution_id, self.target, self.adopt_gate)
    }
}

/// The `after` clause holding an execution until `request_uri` is done.
fn adopted_gate(request_uri: &str) -> Result<Vec<crate::routes::TriggerClause>, String> {
    crate::execution::gates::authoring::parse_authored_after(
        Some(&serde_json::json!([
            {"fact": "request", "request": request_uri, "outcome": "done"}
        ])),
        "after",
        &mut Vec::new(),
    )
}

/// Reserve `pr` for its filing issue and `execution_id` through `claim`, then
/// run `launch`, which starts that execution on the reserved row. The
/// launch's insert settles the reservation, making the filing issue the
/// steward, and is refused if the reservation is no longer its own. A launch
/// that fails drops the reservation if this filing still holds it, leaving
/// the steward as it was.
async fn launch_claimed<T, Fut>(
    db: &LocalDb,
    pr: &store::ImportedPr,
    execution_id: &str,
    claim: impl Future<Output = Result<ClaimOutcome, String>>,
    launch: impl FnOnce(store::ContributionRow) -> Fut,
) -> Result<T, String>
where
    Fut: Future<Output = Result<T, String>>,
{
    let name = format!("{}#{}", pr.upstream_full_name, pr.pr_number);
    let (claim, unfinished) = match claim
        .await
        .map_err(|error| format!("{name} could not be recorded ({error}). {NOTHING_FILED}"))?
    {
        ClaimOutcome::Claimed { claim, unfinished } => (claim, unfinished),
        ClaimOutcome::FilingIssueResolved { status } => {
            return Err(format!(
                "{name} settled upstream before it reopened, and Cairn has now resolved this \
                 issue {status} for that earlier round, so an execution filed on it would never \
                 start. File a new issue with `execution.contribution` to steward the reopened \
                 PR. {NOTHING_FILED}"
            ));
        }
    };
    let row = match claim {
        store::Claim::Reserved { row } => *row,
        store::Claim::Live { round } => {
            return Err(round_is_live(&name, &round, Some(&pr.filing_issue_id)));
        }
        store::Claim::Held {
            execution_id: held,
            issue_id,
            ..
        } if issue_id.as_deref() == Some(pr.filing_issue_id.as_str()) => {
            return Err(format!(
                "Another filing of {name} from this issue is starting its execution {held} now. \
                 Read this issue's executions once that filing finishes, and file again only if \
                 no round of {name} is live. {NOTHING_FILED}"
            ));
        }
        store::Claim::Held {
            project_key,
            issue_number,
            ..
        } => {
            let other = match (project_key, issue_number) {
                (Some(key), Some(number)) => cairn_uri::build_issue_uri(&key, number as i32),
                _ => "another issue".to_string(),
            };
            return Err(format!(
                "Another filing of {name}, from {other}, is starting its execution now. Read \
                 which issue stewards it once that filing finishes, then file again if this \
                 issue should. {NOTHING_FILED}"
            ));
        }
        store::Claim::Settling {
            project_key,
            issue_number,
            ..
        } => {
            let steward = match (project_key, issue_number) {
                (Some(key), Some(number)) => cairn_uri::build_issue_uri(&key, number as i32),
                _ => "its earlier steward".to_string(),
            };
            return Err(match unfinished {
                Some(error) => format!(
                    "{name} settled upstream before it reopened, and Cairn could not finish \
                     resolving {steward} for that settlement ({error}). File again; the next \
                     filing retries it. {NOTHING_FILED}"
                ),
                None => format!(
                    "{name} settled upstream before it reopened, and Cairn is finishing \
                     {steward}'s settlement now; file again. {NOTHING_FILED}"
                ),
            });
        }
    };
    let id = row.id.clone();
    let error = match launch(row).await {
        Ok(launched) => return Ok(launched),
        Err(error) => error,
    };
    Err(match store::release_claim(db, &id, execution_id).await {
        Ok(_) => format!("{error} {name}'s steward is as it was before this filing."),
        Err(release) => format!(
            "{error} Cairn could not drop this filing's reservation of {name} ({release}); \
             filing it again is refused for ten minutes."
        ),
    })
}

/// File `checked` on issue `number`: reserve the PR, file the `adopt` act, and
/// start the execution held on its `done`. A launch that fails withdraws the
/// request it filed and hands the PR back to the steward it had.
#[allow(clippy::too_many_arguments)]
pub async fn file(
    orch: &Orchestrator,
    filer: &CallbackRequest,
    project_key: &str,
    number: i32,
    checked: CheckedContribution,
    filing: ExecutionFiling,
    continuity: Option<Continuity>,
    overrides: Option<crate::models::LaunchDeltas>,
    intent: crate::execution::recipe::LaunchIntent,
    after: Vec<crate::routes::TriggerClause>,
) -> Result<StartedExecution, String> {
    file_after_claim(
        orch,
        filer,
        project_key,
        number,
        checked,
        filing,
        continuity,
        overrides,
        intent,
        after,
        async { Ok(()) },
    )
    .await
}

/// Run the append adapter's optional parent update only after the PR claim
/// succeeds. A claim refusal must not reparent the issue.
#[allow(clippy::too_many_arguments)]
pub async fn file_after_claim(
    orch: &Orchestrator,
    filer: &CallbackRequest,
    project_key: &str,
    number: i32,
    checked: CheckedContribution,
    filing: ExecutionFiling,
    continuity: Option<Continuity>,
    overrides: Option<crate::models::LaunchDeltas>,
    intent: crate::execution::recipe::LaunchIntent,
    after: Vec<crate::routes::TriggerClause>,
    before_start: impl Future<Output = Result<(), String>>,
) -> Result<StartedExecution, String> {
    file_after_claim_as(
        orch,
        Filer::Run(filer),
        project_key,
        number,
        checked,
        filing,
        continuity,
        overrides.map(LaunchCustomization::Deltas),
        intent,
        after,
        before_start,
        Some("external"),
        LaunchPlacement::default(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn file_after_claim_as(
    orch: &Orchestrator,
    filer: Filer<'_>,
    project_key: &str,
    number: i32,
    checked: CheckedContribution,
    filing: ExecutionFiling,
    continuity: Option<Continuity>,
    customization: Option<LaunchCustomization>,
    intent: crate::execution::recipe::LaunchIntent,
    after: Vec<crate::routes::TriggerClause>,
    before_start: impl Future<Output = Result<(), String>>,
    initiated_via: Option<&str>,
    placement: LaunchPlacement,
) -> Result<StartedExecution, String> {
    let db = orch.db.for_project(project_key).await;
    let issue_id = db
        .query_opt_text(
            "SELECT i.id FROM issues i JOIN projects p ON p.id = i.project_id
              WHERE p.key = ?1 COLLATE NOCASE AND i.number = ?2",
            (cairn_uri::canonical_project(project_key), i64::from(number)),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Issue {project_key}/{number} not found. {NOTHING_FILED}"))?;
    let pr = store::ImportedPr {
        id: checked.target.contribution_id.clone(),
        project_id: checked.project_id.clone(),
        upstream_full_name: checked.target.upstream_full_name.clone(),
        pr_number: checked.target.pr_number,
        head_repository: checked.target.head_repository.clone(),
        head_ref: checked.target.head_ref.clone(),
        base_ref: checked.target.base_ref.clone(),
        head_sha: checked.head_sha.clone(),
        state: store::ContributionState::Open,
        filing_issue_id: issue_id.clone(),
        observed_at_ms: chrono::Utc::now().timestamp_millis(),
    };
    let execution_id = ids::mint_child(&issue_id);
    let claim = super::refresh::claim_for_filing(orch, &db, &pr, &execution_id);
    let mut started = launch_claimed(&db, &pr, &execution_id, claim, |row| async {
        before_start.await?;
        let mut target = checked.target.clone();
        target.contribution_id = row.id;
        adopt_and_start(
            orch,
            filer,
            project_key,
            number,
            execution_id.clone(),
            target,
            filing,
            continuity,
            customization,
            intent,
            after,
            initiated_via,
            placement,
        )
        .await
    })
    .await?;
    let sentence = checked.adopting();
    started.account = format!("{sentence}\n{}", started.account);
    started.filing = format!("{sentence}\n{}", started.filing);
    Ok(started)
}

/// File the round's `adopt` act and start the execution held on its `done`.
/// A start that fails withdraws the request: a run's filing as its own
/// withdrawal, an operator's as exactly the one contribution it made.
#[allow(clippy::too_many_arguments)]
async fn adopt_and_start(
    orch: &Orchestrator,
    filer: Filer<'_>,
    project_key: &str,
    number: i32,
    execution_id: String,
    target: ContributionTarget,
    filing: ExecutionFiling,
    continuity: Option<Continuity>,
    customization: Option<LaunchCustomization>,
    intent: crate::execution::recipe::LaunchIntent,
    after: Vec<crate::routes::TriggerClause>,
    initiated_via: Option<&str>,
    placement: LaunchPlacement,
) -> Result<StartedExecution, String> {
    let adopt = crate::operator_requests::upstream_contribution::file_adopt(
        orch,
        filer,
        &target,
        &execution_id,
    )
    .await
    .map_err(|error| {
        format!(
            "The adopt request for {} could not be filed: {error}. No execution was filed, and \
             filing again is safe.",
            target.display()
        )
    })?;
    let uri = adopt.request.uri.clone();
    let started = match adopted_gate(&uri) {
        Ok(adopt_gate) => {
            crate::execution::filing::start_execution_placed(
                orch,
                project_key,
                number,
                filing,
                None,
                continuity,
                customization,
                intent,
                after,
                Some(
                    ContributionLaunch {
                        execution_id,
                        target,
                        adopt_gate,
                    }
                    .into(),
                ),
                initiated_via,
                placement,
            )
            .await
        }
        Err(error) => Err(error),
    };
    let error = match started {
        Ok(started) => return Ok(started),
        Err(error) => error,
    };
    let withdrawn = match filer {
        Filer::Run(request) => {
            crate::operator_requests::withdraw(orch, request, &adopt.request.id).await
        }
        Filer::Operator { origin, .. } => {
            crate::operator_requests::withdraw_operator_filing(orch, origin, &adopt).await
        }
    };
    let withdrawn = match withdrawn {
        Ok(_) => format!("The adopt request {uri} was withdrawn."),
        Err(withdraw) => format!(
            "The adopt request {uri} could not be withdrawn ({withdraw}); withdraw it before \
             filing again."
        ),
    };
    Err(format!("{error} {withdrawn}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn parsed(value: serde_json::Value) -> Result<ContributionRef, String> {
        ContributionRef::parse(&value)
    }

    fn named(repository: Option<&str>, number: i64) -> ContributionRef {
        ContributionRef {
            repository: repository.map(str::to_string),
            number,
        }
    }

    #[test]
    fn every_form_names_one_pull_request() {
        for (value, expected) in [
            (json!("jundot/omlx#5780"), named(Some("jundot/omlx"), 5780)),
            (
                json!("https://github.com/jundot/omlx/pull/5780"),
                named(Some("jundot/omlx"), 5780),
            ),
            (
                json!("https://github.com/jundot/omlx/pull/5780/files?w=1#diff"),
                named(Some("jundot/omlx"), 5780),
            ),
            (
                json!("github.com/jundot/omlx/pull/5780"),
                named(Some("jundot/omlx"), 5780),
            ),
            (json!("#5780"), named(None, 5780)),
            (json!(" 5780 "), named(None, 5780)),
            (json!(5780), named(None, 5780)),
        ] {
            assert_eq!(parsed(value.clone()), Ok(expected), "{value}");
        }
        for value in [
            json!(""),
            json!("#"),
            json!("#0"),
            json!(-3),
            json!("omlx#5780"),
            json!("a/b/c#1"),
            json!("https://github.com/jundot/omlx/issues/5780"),
            json!("perf/x"),
            json!(true),
            json!({"number": 1}),
        ] {
            let refusal = parsed(value.clone()).unwrap_err();
            assert!(refusal.contains("`owner/name#N`"), "{value}: {refusal}");
        }
    }

    #[test]
    fn contribution_refuses_base_and_a_coordinate() {
        let base = refuse_launch_options(Some(BranchTarget::Base), None).unwrap_err();
        assert!(
            base.contains("branch: base") && base.contains(NOTHING_FILED),
            "{base}"
        );
        let coordinate =
            refuse_launch_options(None, Some(&Continuity::From("agent/x".into()))).unwrap_err();
        assert!(coordinate.contains("`continuity: auto`"), "{coordinate}");
        assert!(coordinate.contains(NOTHING_FILED), "{coordinate}");
        assert!(refuse_launch_options(Some(BranchTarget::New), Some(&Continuity::Auto)).is_ok());
        assert!(refuse_launch_options(None, Some(&Continuity::Clean)).is_ok());
    }

    #[test]
    fn an_unfollowed_upstream_is_refused_with_where_tracking_is_set() {
        let followed = |upstream: Option<&str>, branch: Option<&str>, tracking| Followed {
            project_key: "omlx".into(),
            upstream: upstream.map(str::to_string),
            default_branch: branch.map(str::to_string),
            tracking,
        };
        let none = followed(None, None, false).require().unwrap_err();
        assert!(none.contains("records no upstream"), "{none}");
        let off = followed(Some("jundot/omlx"), Some("main"), false)
            .require()
            .unwrap_err();
        assert!(
            off.contains("Only the operator") && off.contains("project settings"),
            "{off}"
        );
        for refusal in [none, off] {
            assert!(refusal.contains(NOTHING_FILED), "{refusal}");
        }
        assert_eq!(
            followed(Some("jundot/omlx"), Some("main"), true).require(),
            Ok(("jundot/omlx", "main"))
        );
    }

    #[test]
    fn a_repository_other_than_the_upstream_is_refused() {
        let other =
            refuse_other_repository(&named(Some("else/omlx"), 5), "jundot/omlx").unwrap_err();
        assert!(
            other.contains("`jundot/omlx#N`") && other.contains(NOTHING_FILED),
            "{other}"
        );
        assert!(refuse_other_repository(&named(Some("JunDot/omlx"), 5), "jundot/omlx").is_ok());
        assert!(refuse_other_repository(&named(None, 5), "jundot/omlx").is_ok());
    }

    fn pr(state: &str, base: (&str, &str), head: Option<&str>) -> UpstreamPr {
        UpstreamPr {
            number: 5780,
            title: "Prefill".into(),
            url: "https://github.com/jundot/omlx/pull/5780".into(),
            state: state.into(),
            draft: false,
            merge_commit_sha: None,
            settled_at: None,
            base_repository: base.0.into(),
            base_ref: base.1.into(),
            head_repository: head.map(str::to_string),
            head_ref: "perf/x".into(),
            head_sha: "a".repeat(40),
            body: String::new(),
        }
    }

    #[test]
    fn github_facts_refuse_a_pr_cairn_cannot_steward() {
        let check = |pr: UpstreamPr| refuse_pr("jundot/omlx", "main", "bleugreen/omlx", &pr);
        let upstream = ("jundot/omlx", "main");
        assert!(check(pr("open", upstream, Some("bleugreen/omlx"))).is_ok());
        let closed = check(pr("merged", upstream, Some("bleugreen/omlx"))).unwrap_err();
        assert!(closed.contains("is merged, not open"), "{closed}");
        let base = check(pr("open", ("jundot/omlx", "dev"), Some("bleugreen/omlx"))).unwrap_err();
        assert!(base.contains("jundot/omlx:dev"), "{base}");
        let head = check(pr("open", upstream, Some("someone/omlx"))).unwrap_err();
        assert!(
            head.contains(
                "Cairn can push only to origin (bleugreen/omlx); this PR's head is someone/omlx"
            ),
            "{head}"
        );
        let deleted = check(pr("open", upstream, None)).unwrap_err();
        assert!(deleted.contains("a deleted repository"), "{deleted}");
        for refusal in [closed, base, head, deleted] {
            assert!(refusal.contains(NOTHING_FILED), "{refusal}");
        }
    }

    #[test]
    fn the_reply_says_what_was_adopted() {
        let checked = CheckedContribution {
            project_id: "p".into(),
            target: ContributionTarget {
                contribution_id: "c".into(),
                upstream_full_name: "jundot/omlx".into(),
                pr_number: 5780,
                head_repository: "bleugreen/omlx".into(),
                head_ref: "perf/x".into(),
                base_ref: "main".into(),
            },
            title: "Prefill".into(),
            head_sha: "0123456789abcdef".repeat(2),
            origin_owner: "bleugreen".into(),
        };
        assert_eq!(
            checked.adopting(),
            "Adopting jundot/omlx#5780 'Prefill': head bleugreen:perf/x at 0123456789ab, base \
             jundot/omlx:main; waiting for the operator's adopt acceptance."
        );
        assert!(checked.would_adopt().contains("Nothing was written"));
    }

    #[test]
    fn a_later_round_remembers_the_pr_from_the_earlier_snapshot() {
        let snapshot = json!({
            "contribution": {
                "contributionId": "c", "upstreamFullName": "jundot/omlx", "prNumber": 5780,
                "headRepository": "bleugreen/omlx", "headRef": "perf/x", "baseRef": "main"
            }
        });
        assert_eq!(
            remembered_in(&snapshot.to_string()).unwrap(),
            Some(named(Some("jundot/omlx"), 5780))
        );
        assert_eq!(remembered_in("{}").unwrap(), None);
        assert!(remembered_in(r#"{"contribution":{}}"#).is_err());
    }

    /// A project with issues 1 (`issue-a`), 2 and 3, and PR 5780 recorded as
    /// stewarded by issue 1 between its rounds: no execution is live on it.
    async fn stewarded() -> (tempfile::TempDir, std::sync::Arc<LocalDb>) {
        let root = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(root.path().join("filing.db"))
            .await
            .unwrap();
        for statement in [
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('workspace','W',1,1)",
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) \
             VALUES('project','workspace','P','project','/tmp/filing',1,1)",
            "INSERT INTO threads(id,project_id,name,created_at,updated_at) \
             VALUES('thread','project','t',1,1)",
            "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,\
             updated_at) VALUES('issue-a','project',1,'A','active','thread',1,1),\
             ('issue-b','project',2,'B','active','thread',1,1),\
             ('issue-c','project',3,'C','active','thread',1,1)",
        ] {
            db.execute(statement, ()).await.unwrap();
        }
        let first = store::claim(&db, &filed_from("issue-a"), "execution-a")
            .await
            .unwrap();
        assert!(matches!(first, store::Claim::Reserved { .. }), "{first:?}");
        assert!(store::settle_claim(&db, "row", "execution-a")
            .await
            .unwrap());
        (root, std::sync::Arc::new(db))
    }

    #[tokio::test]
    async fn a_durable_steward_survives_its_snapshot_being_offloaded() {
        let (_root, db) = stewarded().await;
        db.execute_script(
            r#"INSERT INTO executions(id, recipe_id, issue_id, status, started_at, seq, lifecycle, snapshot)
                 VALUES ('previous', 'build', 'issue-a', 'complete', 1, 1, 'superseded',
                         '{"contribution":{"contributionId":"previous","upstreamFullName":"jundot/omlx","prNumber":1,"headRepository":"bleugreen/omlx","headRef":"perf/x","baseRef":"main"}}'),
                        ('execution-a', 'build', 'issue-a', 'complete', 1, 2, 'canonical', NULL);"#,
        )
        .await
        .unwrap();
        assert_eq!(
            remembered_for_issue(&db, "issue-a").await.unwrap(),
            Some(named(Some("jundot/omlx"), 5780))
        );
    }

    fn filed_from(issue_id: &str) -> store::ImportedPr {
        store::ImportedPr {
            id: "row".into(),
            project_id: "project".into(),
            upstream_full_name: "jundot/omlx".into(),
            pr_number: 5780,
            head_repository: "bleugreen/omlx".into(),
            head_ref: "perf/x".into(),
            base_ref: "main".into(),
            head_sha: "a".repeat(40),
            state: store::ContributionState::Open,
            filing_issue_id: issue_id.into(),
            observed_at_ms: 1,
        }
    }

    /// [`launch_claimed`] on the store's own claim, which finishes nothing.
    async fn under_claim<T, Fut>(
        db: &LocalDb,
        pr: &store::ImportedPr,
        execution_id: &str,
        launch: impl FnOnce(store::ContributionRow) -> Fut,
    ) -> Result<T, String>
    where
        Fut: Future<Output = Result<T, String>>,
    {
        let claim = async {
            store::claim(db, pr, execution_id)
                .await
                .map(|claim| ClaimOutcome::Claimed {
                    claim,
                    unfinished: None,
                })
                .map_err(|error| error.to_string())
        };
        launch_claimed(db, pr, execution_id, claim, launch).await
    }

    /// The `filing_issue_id` column as stored.
    async fn steward(db: &LocalDb) -> Option<String> {
        store::get(db, "row")
            .await
            .unwrap()
            .unwrap()
            .filing_issue_id
    }

    /// The steward a refresh resolves against.
    async fn committed(db: &LocalDb) -> Option<String> {
        store::committed_steward(db, "row").await.unwrap()
    }

    /// Start the execution `execution_id` on `issue`, stewarding the PR, as
    /// the launch's insert does: the reservation settles in the transaction
    /// that inserts the execution, or the insert is refused.
    async fn start(db: &LocalDb, issue: &str, execution_id: &str, seq: i64) -> Result<(), String> {
        let (issue, execution_id) = (issue.to_string(), execution_id.to_string());
        db.write(move |conn| {
            let (issue, execution_id) = (issue.clone(), execution_id.clone());
            Box::pin(async move {
                store::settle_claim_conn(conn, "row", &execution_id).await?;
                conn.execute(
                    "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,\
                     seq,snapshot) VALUES(?1,'recipe',?2,'project','running',1,?3,?4)",
                    (
                        execution_id,
                        issue,
                        seq,
                        json!({"contribution": {"contributionId": "row"}}).to_string(),
                    ),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .map_err(|error| error.to_string())
    }

    async fn execution_exists(db: &LocalDb, execution_id: &str) -> bool {
        db.query_opt_i64(
            "SELECT COUNT(*) FROM executions WHERE id=?1",
            (execution_id.to_string(),),
        )
        .await
        .unwrap()
            == Some(1)
    }

    async fn live_executions(db: &LocalDb) -> Option<i64> {
        db.query_opt_i64(
            "SELECT COUNT(*) FROM executions WHERE status='running' AND snapshot LIKE ?1",
            ("%\"contributionId\":\"row\"%".to_string(),),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_filing_that_fails_after_its_claim_leaves_the_steward_as_it_was() {
        let (_root, db) = stewarded().await;
        let failed = under_claim(&db, &filed_from("issue-b"), "execution-b", |_| async {
            Err::<(), _>("The adopt request could not be filed.".to_string())
        })
        .await
        .unwrap_err();
        assert!(
            failed.contains("steward is as it was before this filing"),
            "{failed}"
        );
        assert_eq!(steward(&db).await.as_deref(), Some("issue-a"));
        assert_eq!(committed(&db).await.as_deref(), Some("issue-a"));
        // The failed filing's reservation is gone: the steward's own next
        // round files at once.
        under_claim(&db, &filed_from("issue-a"), "execution-a2", |_| async {
            start(&db, "issue-a", "execution-a2", 2).await
        })
        .await
        .unwrap();
        assert_eq!(steward(&db).await.as_deref(), Some("issue-a"));
    }

    #[tokio::test]
    async fn a_reservation_refuses_a_later_filing_until_its_execution_exists() {
        let (_root, db) = stewarded().await;
        let db = &*db;
        under_claim(db, &filed_from("issue-b"), "execution-b", |_| async {
            // Issue 3 files after issue 2's claim, before its execution exists.
            let refused = under_claim(db, &filed_from("issue-c"), "execution-c", |_| async {
                Ok::<_, String>(())
            })
            .await
            .unwrap_err();
            assert!(
                refused.contains("Another filing of jundot/omlx#5780, from cairn://")
                    && refused.contains("/2, is starting its execution now")
                    && refused.contains(NOTHING_FILED),
                "{refused}"
            );
            // A provisional reservation is never the steward a refresh reads.
            assert_eq!(committed(db).await.as_deref(), Some("issue-a"));
            start(db, "issue-b", "execution-b", 2).await?;
            // Once its execution exists, it is.
            assert_eq!(committed(db).await.as_deref(), Some("issue-b"));
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(steward(db).await.as_deref(), Some("issue-b"));
        let live = under_claim(db, &filed_from("issue-c"), "execution-c", |_| async {
            Ok::<_, String>(())
        })
        .await
        .unwrap_err();
        assert!(
            live.contains("already stewarded by cairn://")
                && live.contains("/2, which has")
                && live.contains("/2/executions/2, running"),
            "{live}"
        );
        assert_eq!(live_executions(db).await, Some(1));
    }

    #[tokio::test]
    async fn an_issue_runs_one_round_of_a_pr_at_a_time() {
        let (_root, db) = stewarded().await;
        let db = &*db;
        under_claim(db, &filed_from("issue-a"), "execution-a2", |_| async {
            start(db, "issue-a", "execution-a2", 2).await
        })
        .await
        .unwrap();
        // The steward's own second filing, while its round is live, names
        // that round and starts nothing.
        let refused = under_claim(db, &filed_from("issue-a"), "execution-a3", |_| async {
            start(db, "issue-a", "execution-a3", 3).await
        })
        .await
        .unwrap_err();
        assert!(
            refused.contains("already has a live round on this issue: cairn://")
                && refused.contains("/1/executions/2 is running")
                && refused.contains(NOTHING_FILED),
            "{refused}"
        );
        assert_eq!(live_executions(db).await, Some(1));
        // Once that round has ended, the issue's next round files. The launch
        // that starts it supersedes the ended round, as an issue keeps one
        // canonical execution.
        db.execute(
            "UPDATE executions SET status='completed', lifecycle='superseded' \
             WHERE id='execution-a2'",
            (),
        )
        .await
        .unwrap();
        under_claim(db, &filed_from("issue-a"), "execution-a3", |_| async {
            start(db, "issue-a", "execution-a3", 3).await
        })
        .await
        .unwrap();
        assert_eq!(steward(db).await.as_deref(), Some("issue-a"));
        assert_eq!(live_executions(db).await, Some(1));
    }

    /// Issue 2's launch stalls past its reservation's lifetime, issue 3 takes
    /// the PR over and starts its round, and then issue 2's launch resumes: its
    /// insert is refused, so exactly one round is live and it is issue 3's.
    #[tokio::test]
    async fn a_filing_whose_expired_reservation_was_taken_over_cannot_start() {
        let (_root, db) = stewarded().await;
        let db = &*db;
        let refused = under_claim(db, &filed_from("issue-b"), "execution-b", |_| async {
            let mut late = filed_from("issue-c");
            late.observed_at_ms = 1 + store::RESERVATION_TTL_MS;
            under_claim(db, &late, "execution-c", |_| async {
                start(db, "issue-c", "execution-c", 3).await
            })
            .await
            .unwrap();
            start(db, "issue-b", "execution-b", 2).await
        })
        .await
        .unwrap_err();
        assert!(refused.contains(store::RESERVATION_LOST), "{refused}");
        assert!(!execution_exists(db, "execution-b").await);
        assert!(execution_exists(db, "execution-c").await);
        assert_eq!(live_executions(db).await, Some(1));
        assert_eq!(steward(db).await.as_deref(), Some("issue-c"));
        assert_eq!(committed(db).await.as_deref(), Some("issue-c"));
    }

    /// A filing passes the open-issue check and reserves, and then its issue
    /// resolves before the launch (another finisher applying an earlier
    /// round's settlement on it): the launch's insert is refused, so no
    /// execution exists, the round stays where it was, the reservation is
    /// dropped and another issue files at once.
    #[tokio::test]
    async fn a_filing_whose_issue_resolves_before_its_launch_starts_nothing() {
        let (_root, db) = stewarded().await;
        let db = &*db;
        let refused = under_claim(db, &filed_from("issue-a"), "execution-a2", |_| async {
            db.execute(
                "UPDATE issues SET status='done', done_at=2 WHERE id='issue-a'",
                (),
            )
            .await
            .map_err(|error| error.to_string())?;
            start(db, "issue-a", "execution-a2", 2).await
        })
        .await
        .unwrap_err();
        assert!(
            refused.contains(store::RESERVED_ISSUE_RESOLVED)
                && refused.contains("steward is as it was before this filing"),
            "{refused}"
        );
        assert!(!execution_exists(db, "execution-a2").await);
        let row = store::get(db, "row").await.unwrap().unwrap();
        assert_eq!(row.filing_issue_id.as_deref(), Some("issue-a"));
        // Within the reservation's lifetime: only a release reads Lost.
        assert_eq!(
            store::round_standing(db, "row", "execution-a2", 2)
                .await
                .unwrap(),
            store::RoundStanding::Lost
        );
        under_claim(db, &filed_from("issue-b"), "execution-b", |_| async {
            start(db, "issue-b", "execution-b", 2).await
        })
        .await
        .unwrap();
        assert_eq!(committed(db).await.as_deref(), Some("issue-b"));
    }

    /// File `execution_id` from `issue` as one of two concurrent filings. Both
    /// cross `claimed` once their claim has returned, a reserving filing inside
    /// its launch and a refused one after its refusal, so neither execution
    /// is inserted until both claims are decided: the loser meets the
    /// winner's reservation, never its live round.
    async fn file_concurrently(
        db: &LocalDb,
        claimed: &tokio::sync::Barrier,
        issue: &str,
        execution_id: &str,
        seq: i64,
    ) -> Result<(), String> {
        let launched = std::sync::atomic::AtomicBool::new(false);
        let filed = under_claim(db, &filed_from(issue), execution_id, |_| async {
            launched.store(true, std::sync::atomic::Ordering::SeqCst);
            claimed.wait().await;
            start(db, issue, execution_id, seq).await
        })
        .await;
        if !launched.load(std::sync::atomic::Ordering::SeqCst) {
            claimed.wait().await;
        }
        filed
    }

    /// Two filings from one issue each claim before either starts. Only the
    /// claim's refusal of a held reservation keeps the second from reserving;
    /// without it the insert-time check would refuse the first instead, with
    /// a different message.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn of_two_simultaneous_filings_from_one_issue_one_starts() {
        let (_root, db) = stewarded().await;
        let claimed = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let filings = [2_i64, 3_i64].map(|seq| {
            let (db, claimed) = (db.clone(), claimed.clone());
            cairn_common::task::spawn(async move {
                let execution_id = format!("execution-b{seq}");
                let filed = file_concurrently(&db, &claimed, "issue-b", &execution_id, seq).await;
                filed.map(|()| execution_id)
            })
        });
        let mut started = Vec::new();
        let mut refused = Vec::new();
        for filing in filings {
            match filing.await.unwrap() {
                Ok(execution) => started.push(execution),
                Err(refusal) => refused.push(refusal),
            }
        }
        assert_eq!((started.len(), refused.len()), (1, 1), "{refused:?}");
        let held = format!(
            "Another filing of jundot/omlx#5780 from this issue is starting its execution {} now",
            started[0]
        );
        assert!(
            refused[0].contains(&held) && refused[0].contains(NOTHING_FILED),
            "{}",
            refused[0]
        );
        assert_eq!(steward(&db).await.as_deref(), Some("issue-b"));
        assert_eq!(live_executions(&db).await, Some(1));
    }

    /// As above, from two issues: the loser is refused naming the winner's
    /// issue, which becomes the steward.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn of_two_simultaneous_filings_from_different_issues_one_starts() {
        let (_root, db) = stewarded().await;
        let claimed = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let filings = [("issue-b", 2_i64), ("issue-c", 3_i64)].map(|(issue, seq)| {
            let (db, claimed) = (db.clone(), claimed.clone());
            cairn_common::task::spawn(async move {
                let execution_id = format!("execution-{issue}");
                let filed = file_concurrently(&db, &claimed, issue, &execution_id, seq).await;
                filed.map(|()| (issue, seq))
            })
        });
        let mut started = Vec::new();
        let mut refused = Vec::new();
        for filing in filings {
            match filing.await.unwrap() {
                Ok(winner) => started.push(winner),
                Err(refusal) => refused.push(refusal),
            }
        }
        assert_eq!((started.len(), refused.len()), (1, 1), "{refused:?}");
        let (winner, number) = started[0];
        let held = format!("/{number}, is starting its execution now");
        assert!(
            refused[0].contains("Another filing of jundot/omlx#5780, from cairn://")
                && refused[0].contains(&held)
                && refused[0].contains(NOTHING_FILED),
            "{}",
            refused[0]
        );
        assert_eq!(steward(&db).await.as_deref(), Some(winner));
        assert_eq!(live_executions(&db).await, Some(1));
    }

    #[tokio::test]
    async fn only_the_filing_holding_a_reservation_drops_or_settles_it() {
        let (_root, db) = stewarded().await;
        let claimed = store::claim(&db, &filed_from("issue-b"), "execution-b")
            .await
            .unwrap();
        assert!(
            matches!(claimed, store::Claim::Reserved { .. }),
            "{claimed:?}"
        );
        // Issue 2's filing died before its execution existed; past the
        // reservation's lifetime issue 3 reserves the PR.
        let mut late = filed_from("issue-c");
        late.observed_at_ms = 1 + store::RESERVATION_TTL_MS;
        let claimed = store::claim(&db, &late, "execution-c").await.unwrap();
        assert!(
            matches!(claimed, store::Claim::Reserved { .. }),
            "{claimed:?}"
        );
        assert!(!store::release_claim(&db, "row", "execution-b")
            .await
            .unwrap());
        assert!(!store::settle_claim(&db, "row", "execution-b")
            .await
            .unwrap());
        assert_eq!(steward(&db).await.as_deref(), Some("issue-a"));
        assert!(store::settle_claim(&db, "row", "execution-c")
            .await
            .unwrap());
        assert_eq!(steward(&db).await.as_deref(), Some("issue-c"));
    }
}
