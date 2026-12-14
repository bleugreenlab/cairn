//! The `upstream_contribution` operator request: the operator's acts on an
//! upstream pull request whose head branch lives on the fork (cairn/9036).
//!
//! `adopt` starts a round's agent branch at the PR's fork tip and acts only
//! inside Cairn: its consumer verifies the tip it fetched into
//! `refs/cairn/contribution-observed/<id>` against GitHub and the acceptance,
//! and journals the act; preparation imports the agent's own ref from there.
//! `update` fast-forwards the PR's head branch on origin to the round's head,
//! refused unless the branch is still exactly at the accepted tip, with the
//! operator's git credential.
//!
//! Nothing an agent files names a ref, a head or a PR. The frozen target
//! ([`Filing`]) is built by Cairn from the filing run's execution (`update`)
//! or from the execution filing names (`adopt`), and every fact the card
//! shows is read live: the PR on GitHub, origin's tip by `ls-remote` or a
//! fetch, and the round's head from the store.

pub(crate) mod adopt;
pub(crate) mod update;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::{
    ContributionAct, FileOperatorRequest, OperatorRequest, RequestAcceptance, RequestKind,
    UpstreamContributionAct,
};
use cairn_db::storage::upstream_contributions as rows;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::registry::{ActorFacts, ConsumerReport, ExecutorTarget, RequestConsumer};
use super::AcceptedRequestContext;
use crate::github::cli::{OriginRepo, UpstreamRepo};
use crate::models::ContributionTarget;
use crate::orchestrator::Orchestrator;
use crate::storage::LocalDb;
use crate::upstream_contributions::github::{self, ReadError, UpstreamPr};

pub const KIND: &str = "upstream_contribution";
pub const ACTOR: &str = "github.contribution";

/// The credential an act runs on, as the journal records it. Cairn cannot
/// verify which account a git credential belongs to, so none is named.
pub(crate) const CREDENTIAL: &str = "operator git credential via checkout config, remote origin";

/// The same credential, as the card words it.
pub(crate) const CREDENTIAL_CARD: &str =
    "this Mac's git credential for origin (account not verified by Cairn)";

pub(crate) const VISIBILITY: &str = "This push updates a pull request upstream's reviewers see.";

const NOT_STEWARD: &str = "upstream_contribution is filed only by the job of an execution that \
     stewards an upstream PR (filed with `execution.contribution`); nothing was filed";

/// What a request is about, frozen at filing as its stored target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Filing {
    pub act: ContributionAct,
    pub project_id: String,
    /// The round: the execution an `adopt` starts, or whose head an `update`
    /// pushes.
    pub execution_id: String,
    pub contribution: ContributionTarget,
    /// `update` only: the job's bookmark whose head is pushed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

impl Filing {
    /// The PR's head branch on origin as a full ref.
    pub(crate) fn head_ref(&self) -> String {
        format!("refs/heads/{}", self.contribution.head_ref)
    }
}

/// The one stored encoding of a filing: the store, the digest's `target` and
/// the coalescing key all name the same bytes.
pub(crate) fn encode(filing: &Filing) -> Result<String, String> {
    serde_json::to_string(filing)
        .map_err(|error| format!("upstream_contribution filing is unencodable: {error}"))
}

pub(crate) fn decode(target: Option<&str>) -> Result<Filing, String> {
    let target = target.ok_or("upstream_contribution request has no frozen filing")?;
    let filing: Filing = serde_json::from_str(target)
        .map_err(|error| format!("upstream_contribution filing is unreadable: {error}"))?;
    if encode(&filing)? != target {
        return Err("upstream_contribution filing is not in canonical form".into());
    }
    Ok(filing)
}

/// One open card per act and round: a second `update` from the same round
/// joins the first.
pub(crate) fn coalescing_key(filing: &Filing) -> String {
    format!("{KIND}:{}:{}", filing.act.as_str(), filing.execution_id)
}

/// File this round's `adopt` act on behalf of the run filing the execution.
/// The execution need not exist yet: everything the facts read is in the
/// filing and the `upstream_contributions` row.
pub(crate) async fn file_adopt(
    orch: &Orchestrator,
    request: &CallbackRequest,
    contribution: &ContributionTarget,
    execution_id: &str,
) -> Result<OperatorRequest, String> {
    // Every project's rows live in the local database today; the row names
    // its project, which is what routes everything after it.
    let row = rows::get(&orch.db.local, &contribution.contribution_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| {
            format!(
                "{} has no upstream contribution record",
                contribution.display()
            )
        })?;
    let filing = Filing {
        act: ContributionAct::Adopt,
        project_id: row.project_id,
        execution_id: execution_id.to_string(),
        contribution: contribution.clone(),
        branch: None,
    };
    let input = FileOperatorRequest {
        kind: RequestKind::UpstreamContribution,
        target: None,
        act: Some(ContributionAct::Adopt),
        rationale: format!(
            "Adopt {} for this round: start its agent branch at the fork tip of `{}` on {} and \
             merge upstream's default branch into it. Each round needs its own acceptance because \
             it fixes this execution's fork tip and authorizes catch-up on its new bookmark. \
             Nothing is pushed.",
            contribution.display(),
            contribution.head_ref,
            contribution.head_repository
        ),
        waiting: vec![],
        requirements: Default::default(),
    };
    super::file_frozen(orch, request, input, encode(&filing)?)
        .await
        .map(|filed| filed.request)
}

/// The frozen target of an agent's `update` filing, from its own run: the
/// job's execution must steward a PR, and the job must be that execution's
/// own (not a sub-agent task). The payload names no ref, head or PR.
pub(crate) async fn freeze_update(
    orch: &Orchestrator,
    request: &CallbackRequest,
    filed_target: bool,
    act: Option<ContributionAct>,
) -> Result<String, String> {
    if filed_target {
        return Err(
            "upstream_contribution takes no target: the PR, ref and head come from the filing \
             run's execution; nothing was filed"
                .into(),
        );
    }
    match act {
        Some(ContributionAct::Update) => {}
        Some(ContributionAct::Adopt) => {
            return Err(
                "`adopt` is filed by Cairn when an execution names a PR with \
                 `execution.contribution`; a job files only act:\"update\"; nothing was filed"
                    .into(),
            )
        }
        None => {
            return Err("upstream_contribution requires act:\"update\"; nothing was filed".into())
        }
    }
    let agent = crate::mcp::handlers::run_context::authenticated_agent(&orch.db, request).await?;
    let job = crate::jobs::queries::get_job(&orch.db.local, &agent.job_id)
        .await
        .map_err(|error| error.to_string())?;
    let execution_id = match (&job.execution_id, &job.parent_job_id) {
        (Some(execution), None) => execution.clone(),
        _ => return Err(NOT_STEWARD.into()),
    };
    let snapshot = crate::jobs::queries::load_execution_snapshot(&orch.db.local, &execution_id)
        .await
        .map_err(|error| error.to_string())?;
    let contribution = snapshot.contribution.ok_or(NOT_STEWARD)?;
    let branch = job
        .branch
        .filter(|branch| !branch.trim().is_empty())
        .ok_or("this job has no branch whose head could be pushed; nothing was filed")?;
    // The early refusal: nothing is filed for a head the latest review has not
    // approved. Facts and recheck bind the head and run the same gate again.
    let db = crate::execution::routing::owning_db_for_project(&orch.db, &job.project_id)
        .await
        .map_err(|error| error.to_string())?;
    let store = store_for(orch, &db, &job.project_id).await?;
    let (read_store, read_branch) = (store.clone(), branch.clone());
    let targets = blocking("store read", move || {
        cairn_vcs::local_bookmark_targets(&read_store, &read_branch)
    })
    .await?;
    let [head] = targets.as_slice() else {
        return Err(format!(
            "this round's branch `{branch}` is absent or conflicted in the store; nothing was \
             filed"
        ));
    };
    crate::execution::review_verdicts::require_approval(
        &db,
        &store,
        &execution_id,
        &job.project_id,
        &branch,
        head,
    )
    .await
    .map_err(|why| format!("{why} Nothing was filed."))?;
    encode(&Filing {
        act: ContributionAct::Update,
        project_id: job.project_id,
        execution_id,
        contribution,
        branch: Some(branch),
    })
}

/// The project as every act reads it.
pub(crate) struct Repo {
    /// The project's key, for the `cairn://p/<key>/...` addresses facts name.
    pub key: String,
    pub checkout: PathBuf,
    pub store: PathBuf,
    pub upstream: String,
    pub upstream_default: String,
    pub origin: String,
}

/// The database holding the project's contribution rows.
pub(crate) async fn db(orch: &Orchestrator, filing: &Filing) -> Result<Arc<LocalDb>, String> {
    crate::execution::routing::owning_db_for_project(&orch.db, &filing.project_id)
        .await
        .map_err(|error| error.to_string())
}

async fn project(db: &LocalDb, project_id: &str) -> Result<crate::db_records::DbProject, String> {
    crate::projects::crud::get_db(db, project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "the project this request belongs to no longer exists".to_string())
}

/// The project's store, without the upstream and origin reads [`repo`] makes.
pub(crate) async fn store_for(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
) -> Result<PathBuf, String> {
    let project = project(db, project_id).await?;
    Ok(crate::jj::project_store_dir(
        &orch.config_dir,
        Path::new(&project.repo_path),
    ))
}

pub(crate) async fn repo(orch: &Orchestrator, filing: &Filing) -> Result<Repo, String> {
    let db = db(orch, filing).await?;
    let project = project(&db, &filing.project_id).await?;
    let upstream = project
        .upstream_full_name
        .ok_or("this project no longer records an upstream repository")?;
    let upstream_default = project
        .upstream_default_branch
        .ok_or("this project records no upstream default branch")?;
    if upstream != filing.contribution.upstream_full_name {
        return Err(format!(
            "this project's upstream is now {upstream}, not {}",
            filing.contribution.upstream_full_name
        ));
    }
    let checkout = PathBuf::from(&project.repo_path);
    let store = crate::jj::project_store_dir(&orch.config_dir, &checkout);
    let read = checkout.clone();
    let origin = blocking("origin lookup", move || {
        OriginRepo::of_checkout(&read).map(|origin| origin.full_name())
    })
    .await?;
    Ok(Repo {
        key: project.key,
        checkout,
        store,
        upstream,
        upstream_default,
        origin,
    })
}

pub(crate) async fn blocking<T: Send + 'static>(
    what: &str,
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| format!("the {what} worker failed: {error}"))?
}

/// The PR as GitHub reports it now. A GitHub that does not answer is no fault
/// of the request: the card says it can be accepted once GitHub answers.
pub(crate) async fn read_pr(repo: &Repo, filing: &Filing) -> Result<UpstreamPr, String> {
    let upstream = UpstreamRepo::new(&repo.upstream)?;
    github::read_pr(&upstream, filing.contribution.pr_number)
        .await
        .map_err(|error| match error {
            ReadError::Unreachable(why) => format!(
                "GitHub could not be read for {} ({why}); the card can be accepted once \
                 GitHub answers",
                filing.contribution.display()
            ),
            ReadError::NotFound => format!(
                "{} no longer exists on GitHub",
                filing.contribution.display()
            ),
        })
}

/// Why GitHub's PR cannot be acted on now, when it cannot.
pub(crate) fn pr_refusal(pr: &UpstreamPr, filing: &Filing, repo: &Repo) -> Option<String> {
    let display = filing.contribution.display();
    if pr.state != "open" {
        return Some(format!(
            "{display} is {} on GitHub; there is nothing to {}",
            pr.state,
            match filing.act {
                ContributionAct::Adopt => "adopt",
                ContributionAct::Update => "push",
            }
        ));
    }
    if pr.base_repository != repo.upstream || pr.base_ref != repo.upstream_default {
        return Some(format!(
            "{display} now targets {}:{}, not {}:{}",
            pr.base_repository, pr.base_ref, repo.upstream, repo.upstream_default
        ));
    }
    match pr.head_repository.as_deref() {
        Some(head) if head.eq_ignore_ascii_case(&repo.origin) => {}
        head => {
            return Some(format!(
                "Cairn can push only to origin ({}); this PR's head is {}",
                repo.origin,
                head.unwrap_or("a deleted repository")
            ))
        }
    }
    if pr.head_ref != filing.contribution.head_ref {
        return Some(format!(
            "{display}'s head branch is now `{}`, not `{}`",
            pr.head_ref, filing.contribution.head_ref
        ));
    }
    None
}

/// The PR as the card shows it.
pub(crate) fn pr_document(pr: &UpstreamPr, upstream: &str) -> Value {
    json!({
        "repository": upstream,
        "number": pr.number,
        "url": pr.url,
        "title": pr.title,
        "state": pr.state,
        "base": pr.base_ref,
        "headRepository": pr.head_repository,
    })
}

/// Fetch the PR's head branch from origin into the contribution's
/// observation ref, under the repository's fetch lock.
pub(crate) async fn fetch_tip(
    orch: &Orchestrator,
    repo: &Repo,
    filing: &Filing,
) -> Result<Option<String>, String> {
    let store = repo.store.clone();
    let id = filing.contribution.contribution_id.clone();
    let branch = filing.contribution.head_ref.clone();
    crate::orchestrator::base_branch_sync::with_fetch_lock(orch, &repo.store, || {
        blocking("fork fetch", move || {
            crate::jj::fetch_contribution_observation(&store, &id, &branch)
        })
    })
    .await
}

/// `git <args>` in the backing checkout, which holds every object the store
/// does. Trimmed stdout.
pub(crate) fn git(checkout: &Path, args: &[&str]) -> Result<String, String> {
    let output = cairn_platform::env::git()
        .args(args)
        .current_dir(checkout)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .map_err(|error| format!("git {}: {error}", args.join(" ")))?;
    if !output.status.success() {
        return Err(format!(
            "git {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

pub(crate) fn is_ancestor(checkout: &Path, ancestor: &str, descendant: &str) -> bool {
    cairn_platform::env::git()
        .args(["merge-base", "--is-ancestor", ancestor, descendant])
        .current_dir(checkout)
        .status()
        .is_ok_and(|status| status.success())
}

pub(crate) fn short(sha: &str) -> &str {
    sha.get(..12).unwrap_or(sha)
}

/// The filing and act an acceptance froze, checked against each other.
pub(crate) fn frozen(
    acceptance: &RequestAcceptance,
) -> Result<(Filing, &UpstreamContributionAct), String> {
    if acceptance.kind != RequestKind::UpstreamContribution || acceptance.actor_id != ACTOR {
        return Err("wrong physical actor or kind for upstream_contribution".into());
    }
    let act = acceptance
        .upstream_contribution
        .as_ref()
        .ok_or("upstream_contribution requires the act it binds")?;
    let filing = decode(acceptance.target.as_deref())?;
    if act.act != filing.act
        || act.upstream_full_name != filing.contribution.upstream_full_name
        || act.pr_number != filing.contribution.pr_number
        || act.head_ref != filing.head_ref()
    {
        return Err("The accepted act differs from the request's frozen filing".into());
    }
    Ok((filing, act))
}

/// The newest head Cairn put on the PR's branch or saw there: the last
/// settled act's, else the row's (recorded at import). An `unconfirmed`
/// update counts: origin took that push, though GitHub had not yet shown it.
pub(crate) fn last_known_head(
    row: &rows::ContributionRow,
    acts: &[rows::ContributionActRow],
) -> Option<String> {
    acts.iter()
        .rev()
        .filter(|act| rows::reached_origin(act.outcome.as_deref()))
        .find_map(|act| act.new_head.clone())
        .or_else(|| row.last_known_head_sha.clone())
        .or_else(|| row.imported_head_sha.clone())
}

/// Journal a settled act as `outcome` (`done`, or `unconfirmed` for a push
/// GitHub has not yet shown). Recorded only once the act took effect: an
/// attempt that fails reopens the same request, and the journal keeps one row
/// per request.
pub(crate) async fn journal(
    db: &LocalDb,
    acceptance: &RequestAcceptance,
    filing: &Filing,
    old_head: Option<String>,
    new_head: Option<String>,
    outcome: &str,
) -> Result<(), String> {
    let request_id = acceptance
        .request_ids
        .first()
        .ok_or("the acceptance names no request")?;
    rows::record_act(
        db,
        &rows::ContributionActRow {
            id: uuid::Uuid::new_v4().to_string(),
            contribution_id: filing.contribution.contribution_id.clone(),
            request_id: request_id.clone(),
            acceptance_id: Some(acceptance.attempt_id.clone()),
            execution_id: Some(filing.execution_id.clone()),
            act: filing.act.as_str().to_string(),
            old_head,
            new_head,
            outcome: None,
            credential: Some(CREDENTIAL.to_string()),
            observed_github_actor: None,
            at_ms: chrono::Utc::now().timestamp_millis(),
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    rows::settle_act(db, request_id, outcome, None)
        .await
        .map_err(|error| error.to_string())
}

pub(crate) fn install(orch: &Orchestrator) -> Result<(), String> {
    orch.operator_requests
        .register(Arc::new(UpstreamContributionConsumer::default()))
}

#[derive(Default)]
struct UpstreamContributionConsumer {
    /// One act at a time: two pushes or two adoptions never interleave.
    gate: Arc<tokio::sync::Mutex<()>>,
}

#[async_trait]
impl RequestConsumer for UpstreamContributionConsumer {
    fn kind(&self) -> &'static str {
        KIND
    }

    fn actor(&self) -> &'static str {
        ACTOR
    }

    async fn exclusion(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        Some(self.gate.clone().lock_owned().await)
    }

    async fn availability(&self, _orch: &Orchestrator) -> Result<(), String> {
        Ok(())
    }

    async fn facts(
        &self,
        orch: &Orchestrator,
        _request_id: Option<&str>,
        target: Option<&str>,
    ) -> Result<ActorFacts, String> {
        let filing = decode(target)?;
        match filing.act {
            ContributionAct::Adopt => adopt::facts(orch, &filing).await,
            ContributionAct::Update => update::facts(orch, &filing).await,
        }
    }

    /// At acceptance and again at claim: the PR, its head repository and
    /// origin's tip still stand as accepted. A difference re-presents the
    /// card and nothing acts.
    async fn validate_snapshot(
        &self,
        orch: &Orchestrator,
        acceptance: &RequestAcceptance,
    ) -> Result<(), String> {
        let (filing, act) = frozen(acceptance)?;
        match filing.act {
            ContributionAct::Adopt => adopt::recheck(orch, &filing, act).await,
            ContributionAct::Update => update::recheck(orch, &filing, act).await,
        }
    }

    async fn contains_commits(
        &self,
        _orch: &Orchestrator,
        _candidate: &str,
        _required: &[String],
    ) -> Result<(), String> {
        Err("upstream_contribution has no commit requirements".into())
    }

    async fn executor_target(
        &self,
        _orch: &Orchestrator,
        _uri: &str,
    ) -> Result<ExecutorTarget, String> {
        Err("upstream_contribution acts in the orchestrator, on no executor".into())
    }

    async fn verify_report(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
        report: ConsumerReport,
    ) -> Result<ConsumerReport, String> {
        let (filing, act) = frozen(context.acceptance())?;
        match filing.act {
            ContributionAct::Adopt => adopt::verify(orch, context, &filing, act, report).await,
            ContributionAct::Update => update::verify(orch, context, &filing, act, report).await,
        }
    }

    async fn dispatch(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
    ) -> Result<(), String> {
        let (filing, act) = frozen(context.acceptance())?;
        let act = act.clone();
        let report = match filing.act {
            ContributionAct::Adopt => adopt::dispatch(orch, &filing, &act).await,
            ContributionAct::Update => update::dispatch(orch, &filing, &act).await,
        };
        let reopened = report.outcome != cairn_common::requests::RequestAttemptOutcome::Done;
        let receipt = format!(
            "{}:{}",
            filing.act.as_str(),
            context.acceptance().attempt_id
        );
        context.report(orch, &receipt, report).await?;
        // A settled failure reopened the card: publish what stands now.
        if reopened {
            for id in &context.acceptance().request_ids {
                if let Err(error) = super::refresh_facts(orch, id).await {
                    log::debug!(
                        "upstream_contribution {id}: reopened facts not republished: {error}"
                    );
                }
            }
        }
        Ok(())
    }
}

/// A report that settles the attempt: `Done`, or a failure that reopens the
/// card with `why`.
pub(crate) fn settled(
    outcome: cairn_common::requests::RequestAttemptOutcome,
    document: Value,
) -> ConsumerReport {
    ConsumerReport {
        outcome,
        document,
        settled: true,
        built_commit: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filing(act: ContributionAct) -> Filing {
        Filing {
            act,
            project_id: "p".into(),
            execution_id: "e".into(),
            contribution: ContributionTarget {
                contribution_id: "c".into(),
                upstream_full_name: "jundot/omlx".into(),
                pr_number: 5780,
                head_repository: "bleugreen/omlx".into(),
                head_ref: "perf/x".into(),
                base_ref: "main".into(),
            },
            branch: None,
        }
    }

    fn repo() -> Repo {
        Repo {
            key: "omlx".into(),
            checkout: PathBuf::new(),
            store: PathBuf::new(),
            upstream: "jundot/omlx".into(),
            upstream_default: "main".into(),
            origin: "bleugreen/omlx".into(),
        }
    }

    fn pr() -> UpstreamPr {
        UpstreamPr {
            number: 5780,
            title: "Prefill".into(),
            url: "https://github.com/jundot/omlx/pull/5780".into(),
            state: "open".into(),
            draft: false,
            merge_commit_sha: None,
            settled_at: None,
            base_repository: "jundot/omlx".into(),
            base_ref: "main".into(),
            head_repository: Some("bleugreen/omlx".into()),
            head_ref: "perf/x".into(),
            head_sha: "a".repeat(40),
        }
    }

    #[test]
    fn a_filing_round_trips_only_in_its_canonical_form() {
        let encoded = encode(&filing(ContributionAct::Update)).unwrap();
        assert_eq!(
            decode(Some(&encoded)).unwrap(),
            filing(ContributionAct::Update)
        );
        assert!(decode(Some(&format!(" {encoded}"))).is_err());
        assert!(decode(None).is_err());
        assert_ne!(
            coalescing_key(&filing(ContributionAct::Adopt)),
            coalescing_key(&filing(ContributionAct::Update))
        );
    }

    /// A PR Cairn cannot act on is refused with the reason, and a head
    /// repository other than origin names both repositories.
    #[test]
    fn the_pr_is_refused_unless_open_on_upstream_with_its_head_on_origin() {
        let (filing, repo) = (filing(ContributionAct::Update), repo());
        assert_eq!(pr_refusal(&pr(), &filing, &repo), None);
        let mut merged = pr();
        merged.state = "merged".into();
        assert!(pr_refusal(&merged, &filing, &repo)
            .unwrap()
            .contains("merged"));
        let mut retargeted = pr();
        retargeted.base_ref = "dev".into();
        assert!(pr_refusal(&retargeted, &filing, &repo)
            .unwrap()
            .contains("dev"));
        let mut foreign = pr();
        foreign.head_repository = Some("someone/omlx".into());
        let why = pr_refusal(&foreign, &filing, &repo).unwrap();
        assert!(
            why.contains("bleugreen/omlx") && why.contains("someone/omlx"),
            "{why}"
        );
        let mut deleted = pr();
        deleted.head_repository = None;
        assert!(pr_refusal(&deleted, &filing, &repo).is_some());
        let mut renamed = pr();
        renamed.head_ref = "perf/y".into();
        assert!(pr_refusal(&renamed, &filing, &repo).is_some());
    }

    #[test]
    fn the_last_known_head_is_the_newest_done_act_then_the_import() {
        let row = rows::ContributionRow {
            id: "c".into(),
            project_id: "p".into(),
            upstream_full_name: "jundot/omlx".into(),
            pr_number: Some(5780),
            head_repository: "bleugreen/omlx".into(),
            head_ref: "perf/x".into(),
            base_ref: "main".into(),
            base_sha_at_open: None,
            provenance: "imported".into(),
            opened_by_request_id: None,
            opened_acceptance_id: None,
            imported_head_sha: Some("i".into()),
            imported_verified_at_ms: None,
            filing_issue_id: None,
            state: rows::ContributionState::Open,
            state_observed_at_ms: 0,
            merged_sha: None,
            last_known_head_sha: None,
            last_update_request_id: None,
            created_at_ms: 0,
        };
        let act = |new: &str, outcome: Option<&str>| rows::ContributionActRow {
            id: new.into(),
            contribution_id: "c".into(),
            request_id: new.into(),
            acceptance_id: None,
            execution_id: None,
            act: "adopt".into(),
            old_head: None,
            new_head: Some(new.into()),
            outcome: outcome.map(str::to_string),
            credential: None,
            observed_github_actor: None,
            at_ms: 0,
        };
        assert_eq!(last_known_head(&row, &[]).as_deref(), Some("i"));
        let acts = [act("a", Some("done")), act("b", None)];
        assert_eq!(last_known_head(&row, &acts).as_deref(), Some("a"));
        // Origin took an unconfirmed push: a tip there is not a hand push.
        let acts = [act("a", Some("done")), act("u", Some("unconfirmed"))];
        assert_eq!(last_known_head(&row, &acts).as_deref(), Some("u"));
    }
}
