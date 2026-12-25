#[doc(hidden)]
pub mod adopt;
pub(crate) mod comment;
pub(crate) mod dependency;
#[doc(hidden)]
pub mod open;
pub mod parked;
pub(crate) mod prose;
pub mod supply;
#[doc(hidden)]
pub mod update;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::{
    ContributionAct, ContributionDraft, FileOperatorRequest, FiledOperatorRequest, ReplyTarget,
    RequestAcceptance, RequestKind, UpstreamContributionAct,
};
use cairn_db::storage::upstream_contributions as rows;
use serde_json::{json, Value};

use super::registry::{ActorFacts, ConsumerReport, ExecutorTarget, RequestConsumer};
use super::AcceptedRequestContext;
use crate::github::cli::{OriginRepo, UpstreamRepo};
use crate::models::ContributionTarget;
use crate::orchestrator::Orchestrator;
use crate::upstream_contributions::github::{self, ReadError, UpstreamPr};
use cairn_core_base::storage::LocalDb;

pub use crate::models::contribution_filing::KIND;
pub const ACTOR: &str = "github.contribution";

#[doc(hidden)]
pub const CREDENTIAL: &str = "operator git credential via checkout config, remote origin";

pub(crate) const CREDENTIAL_CARD: &str =
    "this Mac's git credential for origin (account not verified by Cairn)";

pub(crate) const VISIBILITY: &str = "This push updates a pull request upstream's reviewers see.";

const NOT_STEWARD: &str = "upstream_contribution is filed only by the job of an execution that \
     stewards an upstream PR (filed with `execution.contribution`); nothing was filed";

use crate::models::contribution_filing as stored;

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct Filing {
    pub act: ContributionAct,
    pub project_id: String,
    pub execution_id: String,
    pub contribution: ContributionTarget,
    pub branch: Option<String>,
    pub reply: Option<ReplyTarget>,
}

impl Filing {
    pub fn head_ref(&self) -> String {
        format!("refs/heads/{}", self.contribution.head_ref)
    }

    fn stored(&self) -> stored::ContributionFiling {
        stored::ContributionFiling {
            act: self.act,
            project_id: self.project_id.clone(),
            execution_id: self.execution_id.clone(),
            contribution: Some(self.contribution.clone()),
            branch: self.branch.clone(),
            reply: self.reply.clone(),
            open: None,
        }
    }
}

#[doc(hidden)]
pub fn encode(filing: &Filing) -> Result<String, String> {
    stored::encode(&filing.stored())
}

pub(crate) fn decode_any(target: Option<&str>) -> Result<stored::ContributionFiling, String> {
    stored::decode(target)
}

#[doc(hidden)]
pub fn decode(target: Option<&str>) -> Result<Filing, String> {
    let filing = stored::decode(target)?;
    match (filing.act, filing.contribution) {
        (
            ContributionAct::Adopt | ContributionAct::Update | ContributionAct::Comment,
            Some(contribution),
        ) => Ok(Filing {
            act: filing.act,
            project_id: filing.project_id,
            execution_id: filing.execution_id,
            contribution,
            branch: filing.branch,
            reply: filing.reply,
        }),
        _ => Err("this upstream_contribution filing names no pull request".into()),
    }
}

#[cfg(test)]
pub(crate) fn coalescing_key(filing: &Filing) -> String {
    stored::coalescing_key(&filing.stored())
}

#[doc(hidden)]
pub async fn file_adopt(
    orch: &Orchestrator,
    filer: super::Filer<'_>,
    contribution: &ContributionTarget,
    execution_id: &str,
) -> Result<FiledOperatorRequest, String> {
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
        reply: None,
    };
    let input = FileOperatorRequest {
        kind: RequestKind::UpstreamContribution,
        target: None,
        act: Some(ContributionAct::Adopt),
        draft: None,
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
    super::file_frozen(orch, filer, input, encode(&filing)?).await
}

pub(crate) const DRAFT_KEYS: [&str; 3] = ["title", "body", "inReplyTo"];

pub(crate) fn lift_filing(filing: &mut serde_json::Value) -> Result<(), String> {
    let Some(object) = filing.as_object_mut() else {
        return Ok(());
    };
    if object.get("kind").and_then(serde_json::Value::as_str) != Some(KIND) {
        return Ok(());
    }
    let mut draft = serde_json::Map::new();
    for key in DRAFT_KEYS {
        if let Some(value) = object.remove(key) {
            draft.insert(key.to_string(), value);
        }
    }
    if !draft.is_empty() {
        if object.contains_key("draft") {
            return Err(
                "name title, body and inReplyTo at the top level, not under `draft`".into(),
            );
        }
        object.insert("draft".into(), serde_json::Value::Object(draft));
    }
    Ok(())
}

fn nonblank(text: &Option<String>) -> bool {
    text.as_deref().is_some_and(|text| !text.trim().is_empty())
}

fn edits(draft: Option<&ContributionDraft>) -> bool {
    draft.is_some_and(|draft| nonblank(&draft.title) || nonblank(&draft.body))
}

fn refuse_draft(act: ContributionAct, draft: Option<&ContributionDraft>) -> Result<(), String> {
    let Some(draft) = draft else {
        return match act {
            ContributionAct::Comment => Err(
                "act:\"comment\" requires `inReplyTo` (the GitHub address of the comment it \
                 answers, as the activity message gives it) and the reply's `body`; nothing was \
                 filed"
                    .into(),
            ),
            _ => Ok(()),
        };
    };
    match act {
        ContributionAct::Update if draft.in_reply_to.is_some() => Err(
            "`inReplyTo` belongs to act:\"comment\"; an update edits the PR's `title` and \
             `body`; nothing was filed"
                .into(),
        ),
        ContributionAct::Comment if draft.title.is_some() => {
            Err("a comment has no `title`; nothing was filed".into())
        }
        ContributionAct::Comment if draft.in_reply_to.is_none() || !nonblank(&draft.body) => Err(
            "act:\"comment\" requires `inReplyTo` and a nonblank `body`; nothing was filed".into(),
        ),
        _ => Ok(()),
    }
}

pub(crate) async fn freeze(
    orch: &Orchestrator,
    request: &CallbackRequest,
    filed_target: bool,
    act: Option<ContributionAct>,
    draft: Option<&ContributionDraft>,
) -> Result<String, String> {
    if filed_target {
        return Err(
            "upstream_contribution takes no target: the PR, ref and head come from the filing \
             run's execution; nothing was filed"
                .into(),
        );
    }
    let act =
        match act {
            Some(act @ (ContributionAct::Update | ContributionAct::Comment)) => act,
            Some(ContributionAct::Open) => {
                return Err(
                    "`open` is filed by Cairn from a cut job's PR step and never by an agent; \
                 nothing was filed"
                        .into(),
                )
            }
            Some(ContributionAct::Adopt) => {
                return Err(
                    "`adopt` is filed by Cairn when an execution names a PR with \
                 `execution.contribution`; a job files only act:\"update\"; nothing was filed"
                        .into(),
                )
            }
            None => return Err(
                "upstream_contribution requires act:\"update\" or act:\"comment\"; nothing was \
                 filed"
                    .into(),
            ),
        };
    refuse_draft(act, draft)?;
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request).await?;
    let job = cairn_core_base::jobs::queries::get_job(&orch.db.local, &agent.job_id)
        .await
        .map_err(|error| error.to_string())?;
    let execution_id = match (&job.execution_id, &job.parent_job_id) {
        (Some(execution), None) => execution.clone(),
        _ => return Err(NOT_STEWARD.into()),
    };
    let snapshot =
        cairn_core_base::jobs::queries::load_execution_snapshot(&orch.db.local, &execution_id)
            .await
            .map_err(|error| error.to_string())?;
    let contribution = snapshot.contribution.ok_or(NOT_STEWARD)?;
    if act == ContributionAct::Comment {
        let url = draft
            .and_then(|draft| draft.in_reply_to.as_deref())
            .unwrap_or_default();
        let reply = comment::parse_reply_url(
            url,
            &contribution.upstream_full_name,
            contribution.pr_number,
        )?;
        let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &job.project_id)
            .await
            .map_err(|error| error.to_string())?;
        comment::recorded(&db, &contribution.contribution_id, &reply, url).await?;
        return encode(&Filing {
            act,
            project_id: job.project_id,
            execution_id,
            contribution,
            branch: None,
            reply: Some(reply),
        });
    }
    let branch = job
        .branch
        .filter(|branch| !branch.trim().is_empty())
        .ok_or("this job has no branch whose head could be pushed; nothing was filed")?;
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &job.project_id)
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
    if !edits(draft) {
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
    }
    encode(&Filing {
        act: ContributionAct::Update,
        project_id: job.project_id,
        execution_id,
        contribution,
        branch: Some(branch),
        reply: None,
    })
}

pub(crate) async fn filing_facts(
    orch: &Orchestrator,
    target: &str,
    draft: Option<&ContributionDraft>,
) -> Result<cairn_common::requests::ActorFacts, String> {
    let filing = decode(Some(target))?;
    let written = prose::pending(draft);
    let facts = match filing.act {
        ContributionAct::Update => update::facts_from(orch, &written, true, &filing).await,
        ContributionAct::Comment => comment::facts_from(orch, &written, &filing).await,
        ContributionAct::Adopt | ContributionAct::Open => {
            return Err("an agent files only act:\"update\" or act:\"comment\"".into())
        }
    };
    facts.map_err(|why| format!("{why}; nothing was filed"))
}

pub(crate) fn refuse_unready(act: &UpstreamContributionAct) -> Result<(), String> {
    let Some(body) = &act.body else {
        return Ok(());
    };
    match act.act {
        ContributionAct::Comment if !comment::says_something(&body.segments) => Err(
            "The reply is empty: the agent's draft is gone and nothing is written on the card; \
             nothing was accepted"
                .into(),
        ),
        ContributionAct::Comment => Ok(()),
        _ => prose::refuse_unwritten(body, "editing the pull request"),
    }
}

pub(crate) async fn record_draft(
    orch: &Orchestrator,
    filed: &FiledOperatorRequest,
    draft: &ContributionDraft,
) -> Result<(), String> {
    let scrub = |text: &Option<String>| {
        let mut text = text.as_deref().unwrap_or_default().trim().to_string();
        crate::security::Sanitizer::exact().text_in_place(&mut text);
        text
    };
    let canonical = filed
        .request
        .member_request_ids
        .first()
        .cloned()
        .unwrap_or_else(|| filed.request.id.clone());
    cairn_db::storage::upstream_contribution_open::record_draft(
        &orch.db.local,
        &cairn_db::storage::upstream_contribution_open::Draft {
            id: uuid::Uuid::new_v4().to_string(),
            request_id: canonical,
            contribution_id: filed.contribution_id.clone(),
            title: scrub(&draft.title),
            body: scrub(&draft.body),
            created_at: chrono::Utc::now().timestamp(),
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    if let Err(error) = super::refresh_facts(orch, &filed.request.id).await {
        log::warn!(
            "upstream_contribution {}: the draft is recorded but the card's facts were not \
             republished: {error}",
            filed.request.id
        );
    }
    Ok(())
}

pub(crate) struct Repo {
    pub key: String,
    pub checkout: PathBuf,
    pub store: PathBuf,
    pub upstream: String,
    pub upstream_default: String,
    pub origin: String,
}

pub(crate) async fn db(orch: &Orchestrator, filing: &Filing) -> Result<Arc<LocalDb>, String> {
    cairn_core_base::routing::owning_db_for_project(&orch.db, &filing.project_id)
        .await
        .map_err(|error| error.to_string())
}

async fn project(db: &LocalDb, project_id: &str) -> Result<crate::db_records::DbProject, String> {
    cairn_core_base::projects::crud::get_db(db, project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "the project this request belongs to no longer exists".to_string())
}

pub(crate) async fn store_for(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
) -> Result<PathBuf, String> {
    let project = project(db, project_id).await?;
    Ok(cairn_core_base::jj::project_store_dir(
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
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &checkout);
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

pub(crate) fn pr_refusal(pr: &UpstreamPr, filing: &Filing, repo: &Repo) -> Option<String> {
    let display = filing.contribution.display();
    if pr.state != "open" {
        return Some(format!(
            "{display} is {} on GitHub; there is nothing to {}",
            pr.state,
            match filing.act {
                ContributionAct::Adopt => "adopt",
                ContributionAct::Update | ContributionAct::Open => "push",
                ContributionAct::Comment => "reply to",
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
            cairn_core_base::jj::fetch_contribution_observation(&store, &id, &branch)
        })
    })
    .await
}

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

#[doc(hidden)]
pub fn frozen(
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
        || act.in_reply_to != filing.reply
    {
        return Err("The accepted act differs from the request's frozen filing".into());
    }
    Ok((filing, act))
}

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

#[derive(Debug, Default)]
pub(crate) struct Recorded {
    pub title_sha256: Option<String>,
    pub body_sha256: Option<String>,
    pub observed_github_actor: Option<String>,
}

pub(crate) async fn journal(
    db: &LocalDb,
    acceptance: &RequestAcceptance,
    filing: &Filing,
    old_head: Option<String>,
    new_head: Option<String>,
    outcome: &str,
    recorded: Recorded,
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
            title_sha256: recorded.title_sha256,
            body_sha256: recorded.body_sha256,
            in_reply_to: filing.reply.as_ref().map(ReplyTarget::key),
            outcome: None,
            credential: Some(
                match filing.act {
                    ContributionAct::Comment => comment::CREDENTIAL,
                    _ => CREDENTIAL,
                }
                .to_string(),
            ),
            observed_github_actor: None,
            at_ms: chrono::Utc::now().timestamp_millis(),
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    rows::settle_act(
        db,
        request_id,
        outcome,
        recorded.observed_github_actor.as_deref(),
    )
    .await
    .map_err(|error| error.to_string())
}

pub(crate) fn install(orch: &Orchestrator) -> Result<(), String> {
    orch.operator_requests
        .register(Arc::new(UpstreamContributionConsumer::default()))
}

#[derive(Default)]
struct UpstreamContributionConsumer {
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
        request_id: Option<&str>,
        target: Option<&str>,
    ) -> Result<ActorFacts, String> {
        let stored = decode_any(target)?;
        if stored.act == ContributionAct::Open {
            return open::facts(orch, request_id, &stored).await;
        }
        let filing = decode(target)?;
        match filing.act {
            ContributionAct::Adopt => adopt::facts(orch, &filing).await,
            ContributionAct::Comment => comment::facts(orch, request_id, &filing).await,
            _ => update::facts(orch, request_id, &filing).await,
        }
    }

    async fn validate_snapshot(
        &self,
        orch: &Orchestrator,
        acceptance: &RequestAcceptance,
    ) -> Result<(), String> {
        if acceptance.upstream_contribution_open.is_some() {
            return open::recheck(orch, acceptance).await;
        }
        let (filing, act) = frozen(acceptance)?;
        match filing.act {
            ContributionAct::Adopt => adopt::recheck(orch, &filing, act).await,
            ContributionAct::Comment => comment::recheck(orch, acceptance, &filing, act).await,
            _ => update::recheck(orch, acceptance, &filing, act).await,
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
        if context.acceptance().upstream_contribution_open.is_some() {
            return open::verify(orch, context, report).await;
        }
        let (filing, act) = frozen(context.acceptance())?;
        match filing.act {
            ContributionAct::Adopt => adopt::verify(orch, context, &filing, act, report).await,
            ContributionAct::Comment => comment::verify(orch, context, &filing, act, report).await,
            _ => update::verify(orch, context, &filing, act, report).await,
        }
    }

    async fn dispatch(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
    ) -> Result<(), String> {
        let (act_name, report) = if context.acceptance().upstream_contribution_open.is_some() {
            (
                ContributionAct::Open,
                open::dispatch(orch, context.acceptance()).await,
            )
        } else {
            let (filing, act) = frozen(context.acceptance())?;
            let act = act.clone();
            let acceptance = context.acceptance();
            let report = match filing.act {
                ContributionAct::Adopt => adopt::dispatch(orch, &filing, &act).await,
                ContributionAct::Comment => {
                    comment::dispatch(orch, acceptance, &filing, &act).await
                }
                _ => update::dispatch(orch, acceptance, &filing, &act).await,
            };
            (filing.act, report)
        };
        let reopened = report.outcome != cairn_common::requests::RequestAttemptOutcome::Done;
        let receipt = format!("{}:{}", act_name.as_str(), context.acceptance().attempt_id);
        context.report(orch, &receipt, report).await?;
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

#[doc(hidden)]
pub fn settled(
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
            branch: (act == ContributionAct::Update).then(|| "agent/x".into()),
            reply: None,
        }
    }

    #[test]
    fn flat_draft_keys_lift_only_on_a_contribution_filing() {
        let mut filing = json!({"kind": "upstream_contribution", "act": "comment",
            "inReplyTo": "u", "body": "b", "rationale": "r"});
        lift_filing(&mut filing).unwrap();
        assert_eq!(filing["draft"], json!({"inReplyTo": "u", "body": "b"}));
        assert!(filing.get("body").is_none());
        let mut other = json!({"kind": "rebuild", "title": "t", "rationale": "r"});
        lift_filing(&mut other).unwrap();
        assert_eq!(other["title"], "t");
        let mut both = json!({"kind": "upstream_contribution", "title": "t", "draft": {}});
        assert!(lift_filing(&mut both).is_err());
    }

    #[test]
    fn a_draft_fits_only_its_act() {
        let draft =
            |title: Option<&str>, body: Option<&str>, reply: Option<&str>| ContributionDraft {
                title: title.map(str::to_string),
                body: body.map(str::to_string),
                in_reply_to: reply.map(str::to_string),
            };
        assert!(refuse_draft(ContributionAct::Update, None).is_ok());
        assert!(refuse_draft(ContributionAct::Comment, None).is_err());
        assert!(refuse_draft(ContributionAct::Update, Some(&draft(Some("t"), None, None))).is_ok());
        assert!(refuse_draft(
            ContributionAct::Update,
            Some(&draft(None, Some("b"), Some("u")))
        )
        .is_err());
        assert!(refuse_draft(
            ContributionAct::Comment,
            Some(&draft(None, Some("b"), Some("u")))
        )
        .is_ok());
        assert!(refuse_draft(
            ContributionAct::Comment,
            Some(&draft(None, Some(" "), Some("u")))
        )
        .is_err());
        assert!(refuse_draft(
            ContributionAct::Comment,
            Some(&draft(Some("t"), Some("b"), Some("u")))
        )
        .is_err());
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
            body: String::new(),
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
            title_sha256: None,
            body_sha256: None,
            in_reply_to: None,
            outcome: outcome.map(str::to_string),
            credential: None,
            observed_github_actor: None,
            at_ms: 0,
        };
        assert_eq!(last_known_head(&row, &[]).as_deref(), Some("i"));
        let acts = [act("a", Some("done")), act("b", None)];
        assert_eq!(last_known_head(&row, &acts).as_deref(), Some("a"));
        let acts = [act("a", Some("done")), act("u", Some("unconfirmed"))];
        assert_eq!(last_known_head(&row, &acts).as_deref(), Some("u"));
    }
}
