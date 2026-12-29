use std::collections::HashSet;
use std::future::Future;
use std::sync::{Mutex, OnceLock};

use cairn_common::requests::{
    ActorFacts, ContributionAct, DependencyStanding, OperatorRequest, RequestKind, RequestState,
};
use cairn_db::storage::upstream_contribution_open::{self as records, StackChoiceRow};
use cairn_db::storage::upstream_contributions::{self as rows, ContributionState};
use cairn_vcs::jj::StoreGit;

use super::blocking;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::contribution_filing as stored;
use cairn_core_base::storage::LocalDb;

#[doc(hidden)]
pub trait Replay: Sync {
    fn replay(
        &self,
        orch: &Orchestrator,
        db: &LocalDb,
        job_id: &str,
        branch: &str,
    ) -> impl Future<Output = Result<String, String>> + Send;
}

pub(crate) struct BranchReplay;

impl Replay for BranchReplay {
    async fn replay(
        &self,
        orch: &Orchestrator,
        db: &LocalDb,
        job_id: &str,
        branch: &str,
    ) -> Result<String, String> {
        cairn_core::internal::orchestrator::base_advance::request_branch_replay(
            orch, db, job_id, branch, None, false, None,
        )
        .await
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum Landing {
    Unreachable,
    Contains,
    Replayed,
}

struct InFlight(String);

fn in_flight() -> &'static Mutex<HashSet<String>> {
    static SET: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    SET.get_or_init(Default::default)
}

impl InFlight {
    fn enter(key: String) -> Option<Self> {
        in_flight()
            .lock()
            .unwrap()
            .insert(key.clone())
            .then_some(Self(key))
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        in_flight().lock().unwrap().remove(&self.0);
    }
}

pub(crate) async fn reconcile_parked(orch: &Orchestrator) {
    reconcile(orch, &BranchReplay, None).await;
}

pub(crate) async fn reconcile_dependents(orch: &Orchestrator, dependency_id: &str) {
    reconcile(orch, &BranchReplay, Some(dependency_id)).await;
}

#[doc(hidden)]
pub async fn reconcile<R: Replay>(orch: &Orchestrator, replay: &R, only: Option<&str>) {
    let waiting = match records::waiting_stack_choices(&orch.db.local).await {
        Ok(waiting) => waiting,
        Err(error) => {
            log::warn!("Parked contribution cards not listed: {error}");
            return;
        }
    };
    for row in waiting {
        if let Err(error) = reconcile_one(orch, replay, &row, only).await {
            log::warn!("Parked contribution card {}: {error}", row.request_id);
        }
    }
}

fn shown_closed(request: &OperatorRequest) -> bool {
    request
        .facts
        .as_ref()
        .and_then(|facts| serde_json::from_value::<ActorFacts>(facts.document.clone()).ok())
        .and_then(|facts| facts.upstream_contribution_open)
        .and_then(|open| open.stack)
        .is_some_and(|stack| stack.standing == DependencyStanding::Closed)
}

async fn landing(
    store: std::path::PathBuf,
    base_ref: String,
    merged_sha: String,
    onto_head: String,
    branch: String,
) -> Result<Landing, String> {
    blocking("stack landing read", move || {
        let Some(tip) = cairn_core_base::jj::remote_bookmark_target(
            &store,
            cairn_core_base::jj::READ_ONLY_REMOTE,
            &base_ref,
        )?
        else {
            return Ok(Landing::Unreachable);
        };
        let git = StoreGit::of(&store)?;
        if !git.has_commit(&merged_sha)? || !git.is_ancestor(&merged_sha, &tip)? {
            return Ok(Landing::Unreachable);
        }
        let head = match cairn_vcs::local_bookmark_targets(&store, &branch)?.as_slice() {
            [head] => head.clone(),
            _ => {
                return Err(format!(
                    "the cut branch `{branch}` is absent or conflicted in the store"
                ))
            }
        };
        classify(&git, &tip, &merged_sha, &onto_head, &head)
    })
    .await
}

#[doc(hidden)]
pub fn classify(
    git: &StoreGit,
    tip: &str,
    merged_sha: &str,
    onto_head: &str,
    head: &str,
) -> Result<Landing, String> {
    let carries_merge = git.is_ancestor(merged_sha, head)?;
    let dependency_in_upstream = git.is_ancestor(onto_head, tip)?;
    let carries_dependency = git.is_ancestor(onto_head, head)?;
    Ok(
        if carries_merge && (dependency_in_upstream || !carries_dependency) {
            Landing::Replayed
        } else {
            Landing::Contains
        },
    )
}

async fn reconcile_one<R: Replay>(
    orch: &Orchestrator,
    replay: &R,
    row: &StackChoiceRow,
    only: Option<&str>,
) -> Result<(), String> {
    let Some(request) = cairn_db::storage::requests::get_request(&orch.db.local, &row.request_id)
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(());
    };
    if request.kind != RequestKind::UpstreamContribution || request.state != RequestState::Open {
        return Ok(());
    }
    let filing = stored::decode(request.target.as_deref())?;
    let (ContributionAct::Open, Some(open), Some(branch)) =
        (filing.act, filing.open.as_ref(), filing.branch.as_ref())
    else {
        return Ok(());
    };
    let (repo, db) = super::open::project_repo(orch, &filing).await?;
    let Some(onto) =
        cairn_core::execution::contribution_branch::stacked_unsettled(&db, &filing.execution_id)
            .await?
    else {
        return Ok(());
    };
    if only.is_some_and(|id| id != onto.contribution_id) {
        return Ok(());
    }
    let dependency = rows::get(&db, &onto.contribution_id)
        .await
        .map_err(|error| error.to_string())?;
    let merged_sha = match dependency {
        None => return refresh_closed(orch, &request, &row.request_id).await,
        Some(dependency) if dependency.state == ContributionState::Closed => {
            return refresh_closed(orch, &request, &row.request_id).await
        }
        Some(dependency) if dependency.state == ContributionState::Merged => {
            match dependency.merged_sha {
                Some(sha) => sha,
                None => return Ok(()),
            }
        }
        Some(_) => return Ok(()),
    };
    let observe = || {
        landing(
            repo.store.clone(),
            open.base_ref.clone(),
            merged_sha.clone(),
            onto.head.clone(),
            branch.clone(),
        )
    };
    let mut state = observe().await?;
    if state == Landing::Contains {
        let Some(_flight) = InFlight::enter(format!("{}:{}", row.request_id, onto.head)) else {
            return Ok(());
        };
        records::release_stack_replay(
            &orch.db.local,
            &row.request_id,
            chrono::Utc::now().timestamp_millis(),
        )
        .await
        .map_err(|error| error.to_string())?;
        replay
            .replay(orch, &db, &open.job_id, branch)
            .await
            .map_err(|why| format!("replay onto upstream did not land: {why}"))?;
        state = observe().await?;
    }
    if state != Landing::Replayed {
        return Ok(());
    }
    let policy = super::open::policy(orch, &db, &filing.project_id, &repo.store)
        .await?
        .unwrap_or_default();
    let (store, read_branch) = (repo.store.clone(), branch.clone());
    let head = blocking(
        "store read",
        move || match cairn_vcs::local_bookmark_targets(&store, &read_branch)?.as_slice() {
            [head] => Ok(head.clone()),
            _ => Err(format!(
                "the cut branch `{read_branch}` is absent or conflicted in the store"
            )),
        },
    )
    .await?;
    crate::cut::file_contribution_checks(
        orch,
        &filing.project_id,
        &repo.key,
        &open.job_id,
        &filing.execution_id,
        &head,
        &policy,
    )
    .await?;
    records::clear_stack_choice(
        &orch.db.local,
        &row.request_id,
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map_err(|error| error.to_string())?;
    if let Err(error) =
        super::dependency::release_alone_ref(&repo.store, &filing.execution_id).await
    {
        log::warn!(
            "cut-alone ref of {} not released: {error}",
            filing.execution_id
        );
    }
    cairn_core::operator_requests::refresh_facts(orch, &row.request_id).await
}

async fn refresh_closed(
    orch: &Orchestrator,
    request: &OperatorRequest,
    request_id: &str,
) -> Result<(), String> {
    if shown_closed(request) {
        return Ok(());
    }
    cairn_core::operator_requests::refresh_facts(orch, request_id).await
}
