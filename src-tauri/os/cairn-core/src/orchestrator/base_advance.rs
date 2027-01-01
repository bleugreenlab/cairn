use cairn_fleet::handle::RelayAuthorityFleetInternal as _;
use cairn_fleet::handle::ResidencyRoutesFleetExt as _;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use crate::messages::delivery::{
    latest_run_for_job, queue_system_direct, queue_system_direct_once,
};
use crate::messages::queued::DeliveryUrgency;
use crate::models::ExecutionSnapshot;
use crate::orchestrator::conflict_session::{record_marker_state, MarkerState};
use crate::orchestrator::Orchestrator;
use cairn_common::executor_protocol::{ResidencyOperation, ResidencyResult};
use cairn_core_base::jj::RECONCILE_TIMEOUT;
use cairn_core_base::routing::{owning_db_for_job, owning_db_for_project};
use cairn_core_base::services::terminal_checkout::{CheckoutHoldCause, TerminalCheckoutHold};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::db_records::LIVE_JOB_PREDICATE;
use cairn_db::turso::params;

pub mod preparation;
pub mod regenerate;
pub mod replay_comparisons;
pub mod replay_cost;
#[doc(hidden)]
pub mod replay_requests;
#[doc(hidden)]
pub mod retirement;

pub use replay_requests::{
    integration_refusal_text, latest_integration_refusal, on_branch_hold_released,
    on_branch_hold_released_for_run, request_branch_replay, request_branch_replay_with_withdrawal,
    serve_pending_replay_requests, HEAL_REFUSED, HEAL_REPEAT_REFUSED, REPEAT_REFUSED,
};

pub(crate) struct BranchOwner {
    pub(crate) project_id: String,
    pub(crate) db: Arc<LocalDb>,
    managed: bool,
}

impl BranchOwner {
    async fn publication_claims(
        &self,
        store: &Path,
        branch: &str,
    ) -> Result<Option<Vec<cairn_core_base::jj::AcceptedAdvanceDrops>>, String> {
        if !self.managed {
            return Ok(None);
        }
        let claims =
            preparation::accepted_drop_claims(&self.db, &self.project_id, store, branch).await?;
        let seals = crate::orchestrator::landing::head_seal::replaceable_seals(
            &self.db,
            &self.project_id,
            branch,
        )
        .await?;
        Ok(Some(
            claims
                .into_iter()
                .map(
                    |(head_after, dropped_commit_ids)| cairn_core_base::jj::AcceptedAdvanceDrops {
                        head_after,
                        dropped_commit_ids,
                    },
                )
                .chain(seals)
                .collect(),
        ))
    }
}

#[doc(hidden)]
pub const BRANCH_NAMED_BY_A_JOB_SQL: &str =
    "SELECT EXISTS(SELECT 1 FROM jobs j WHERE j.project_id = ?1 AND j.branch = ?2)";

pub(crate) async fn branch_owner(
    orch: &Orchestrator,
    store: &Path,
    branch: &str,
) -> Result<Option<BranchOwner>, String> {
    let store_key = preparation::journal_store_key(store)?;
    let mut candidates: Vec<(String, bool, bool)> = Vec::new();
    for db in orch.db.all_dbs().await {
        let projects: Vec<String> = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn.query(
                        "SELECT id FROM projects WHERE repo_path IS NOT NULL AND repo_path <> ''",
                        (),
                    ).await?;
                    let mut projects = Vec::new();
                    while let Some(row) = rows.next().await? {
                        projects.push(row.text(0)?);
                    }
                    Ok(projects)
                })
            })
            .await
            .map_err(|error| format!("resolve the project owning `{branch}`: {error}"))?;
        for project_id in projects {
            let Some(repo_path) = load_project_repo_path(&orch.db, &project_id).await? else {
                continue;
            };
            let candidate =
                cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
            let candidate = match std::fs::canonicalize(&candidate) {
                Ok(path) => path.to_string_lossy().into_owned(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(format!(
                        "resolve publication store {}: {error}",
                        candidate.display()
                    ))
                }
            };
            if candidate != store_key {
                continue;
            }
            let is_default = load_project_default_branch(&db, &orch.config_dir, &project_id)
                .await?
                .as_deref()
                == Some(branch);
            let named = db
                .query_one(
                    BRANCH_NAMED_BY_A_JOB_SQL,
                    (project_id.clone(), branch.to_string()),
                    |row| row.i64(0),
                )
                .await
                .map_err(|error| format!("resolve the owner of `{branch}`: {error}"))?
                != 0;
            candidates.push((project_id, is_default, named));
        }
    }
    let naming: BTreeSet<&str> = candidates
        .iter()
        .filter(|(_, is_default, named)| *is_default || *named)
        .map(|(id, ..)| id.as_str())
        .collect();
    let pool: BTreeSet<&str> = if naming.is_empty() {
        candidates.iter().map(|(id, ..)| id.as_str()).collect()
    } else {
        naming
    };
    let project_id = match pool.iter().collect::<Vec<_>>().as_slice() {
        [] => return Ok(None),
        [only] => only.to_string(),
        many => {
            return Err(format!(
                "`{branch}` is claimed by more than one project on the store {} ({}); its \
                 publication authority is ambiguous",
                store.display(),
                many.iter()
                    .map(|id| format!("`{id}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
        }
    };
    let managed = !candidates.iter().any(|(_, is_default, _)| *is_default)
        && candidates
            .iter()
            .any(|(id, _, named)| *id == project_id && *named);
    let db = owning_db_for_project(&orch.db, &project_id)
        .await
        .map_err(|error| error.to_string())?;
    Ok(Some(BranchOwner {
        project_id,
        db,
        managed,
    }))
}

#[doc(hidden)]
pub async fn managed_publication_claims(
    orch: &Orchestrator,
    store: &Path,
    branch: &str,
) -> Result<Option<Vec<cairn_core_base::jj::AcceptedAdvanceDrops>>, String> {
    match branch_owner(orch, store, branch).await? {
        Some(owner) => owner.publication_claims(store, branch).await,
        None => Ok(None),
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ManagedPublicationError {
    #[error("{0}")]
    Waiting(String),
    #[error("{0}")]
    Failed(String),
}

impl From<String> for ManagedPublicationError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

impl From<super::store_lock::BranchAdmissionRefusal> for ManagedPublicationError {
    fn from(error: super::store_lock::BranchAdmissionRefusal) -> Self {
        use super::store_lock::BranchAdmissionRefusal::*;
        match error {
            InFlightBatch { .. } | Regenerating { .. } => Self::Waiting(error.to_string()),
            _ => Self::Failed(error.to_string()),
        }
    }
}

pub async fn publish_managed_branch_from_host(
    orch: &Orchestrator,
    store: &Path,
    branch: &str,
) -> Result<Option<String>, String> {
    publish_managed_branch_head(
        orch,
        store,
        branch,
        crate::orchestrator::BatchAdmission::None,
    )
    .await
}

pub async fn publish_managed_branch(
    orch: &Orchestrator,
    store: &Path,
    branch: &str,
    admission: crate::orchestrator::BatchAdmission<'_>,
) -> Result<(), String> {
    publish_managed_branch_head(orch, store, branch, admission)
        .await
        .map(|_| ())
}

pub async fn publish_managed_branch_head(
    orch: &Orchestrator,
    store: &Path,
    branch: &str,
    admission: crate::orchestrator::BatchAdmission<'_>,
) -> Result<Option<String>, String> {
    publish_managed_branch_head_typed(orch, store, branch, admission)
        .await
        .map_err(|error| error.to_string())
}

pub async fn publish_managed_branch_head_typed(
    orch: &Orchestrator,
    store: &Path,
    branch: &str,
    admission: crate::orchestrator::BatchAdmission<'_>,
) -> Result<Option<String>, ManagedPublicationError> {
    crate::orchestrator::base_branch_sync::refuse_if_behind_origin(orch, store, branch).await?;
    let reservation = orch
        .reserve_branches(
            store,
            &[branch],
            "publish managed branch",
            crate::orchestrator::STORE_LOCK_TIMEOUT,
        )
        .await
        .map_err(|error| error.to_string())?;
    let owner = branch_owner(orch, store, branch).await?.ok_or_else(|| {
        format!(
            "`{branch}` was not published: no project owns the store {}, so there is no \
             acceptance journal to admit its publication against",
            store.display()
        )
    })?;
    let has_origin = load_project_repo_path(&orch.db, &owner.project_id)
        .await?
        .is_some_and(|repo| cairn_core_base::git::has_remote(Path::new(&repo)));
    if !has_origin {
        log::info!("publish `{branch}`: no `origin` remote; nothing to publish");
        crate::runs::batches::held::settle_unpublished(&orch.db.local, &owner.project_id, branch)
            .await;
        return Ok(None);
    }
    if let Some(head) = published_as_retiring_head(&owner, store, branch).await? {
        crate::runs::batches::held::settle_unpublished(&orch.db.local, &owner.project_id, branch)
            .await;
        return Ok(Some(head));
    }
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let publisher = Publisher {
        orch,
        jj: &jj,
        store,
        branch,
        owner: &owner,
        reservation: &reservation,
        admission,
    };
    let published = publisher.publish().await?;
    crate::runs::batches::held::settle_unpublished(&orch.db.local, &owner.project_id, branch).await;
    let observation = orch.base_branch_sync.observe();
    crate::orchestrator::base_branch_sync::record_publication(
        orch,
        store,
        branch,
        &published,
        observation,
    )
    .await;
    Ok(Some(published))
}

// WHY: pushing the branch's own head over the empty commit that retired it would let the lost merge
// land again.
async fn published_as_retiring_head(
    owner: &BranchOwner,
    store: &Path,
    branch: &str,
) -> Result<Option<String>, String> {
    let state = local_branch_state(store, branch).await?;
    let (Some(head), Some(origin)) = (state.bookmark, state.origin) else {
        return Ok(None);
    };
    if head == origin {
        return Ok(None);
    }
    let seals =
        crate::orchestrator::landing::head_seal::recorded(&owner.db, &owner.project_id, branch)
            .await?;
    Ok(seals
        .iter()
        .any(|seal| {
            seal.sealed_head == origin && seal.source_head == head && seal.retires_head.is_some()
        })
        .then_some(head))
}

pub(crate) async fn publish_carried_branch(
    orch: &Orchestrator,
    project_id: &str,
    owner_job_id: &str,
    store: &Path,
    branch: &str,
    admission: crate::orchestrator::BatchAdmission<'_>,
) -> Result<bool, String> {
    use cairn_core_base::merge_requests::queries::{
        publication_requirement_for_managed_branch, PublicationRequirement,
    };
    let db = owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    match publication_requirement_for_managed_branch(&db, owner_job_id, project_id, branch).await {
        PublicationRequirement::DeferredUntilPublication => Ok(false),
        PublicationRequirement::RequiredForOpenPr => {
            publish_managed_branch(orch, store, branch, admission).await?;
            Ok(true)
        }
    }
}

// WHY: A hold refuses origin pushes as well as branch moves, so a head installed under one is
// owed to its open pull request when the last hold ends, whatever ended it.
#[doc(hidden)]
pub async fn publish_released_branch(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    job_id: &str,
    store: &Path,
    branch: &str,
) -> Result<(), String> {
    use crate::runs::branch::PublicationAuthority;
    if !cairn_core_base::jj::is_jj_dir(store)
        || regenerate::holding(db, project_id, branch).await?.is_some()
    {
        return Ok(());
    }
    // WHY: A successor execution shares the branch with the finished job before it,
    // whose authority reads frozen or retired; the newest owner is the one the carry served.
    let owner = preparation::live_branch_owner(db, project_id, branch).await?;
    let owner = owner.as_deref().unwrap_or(job_id);
    match crate::runs::branch::publication_authority(&orch.db, owner, None, Some(branch)).await {
        PublicationAuthority::Authorized => {}
        PublicationAuthority::Retired(reason) => {
            log::info!("hold release of `{branch}` publishes nothing: {reason}");
            return Ok(());
        }
        PublicationAuthority::Unsettled(unsettled) => return Err(unsettled.to_string()),
        PublicationAuthority::Unknown(error) => return Err(error),
    }
    let state = local_branch_state(store, branch).await?;
    let Some(head) = state.bookmark else {
        return Ok(());
    };
    let on_origin = state.origin.as_deref() == Some(head.as_str());
    let published = on_origin
        || publish_carried_branch(
            orch,
            project_id,
            owner,
            store,
            branch,
            crate::orchestrator::BatchAdmission::None,
        )
        .await?;
    if !on_origin && local_branch_state(store, branch).await?.bookmark.as_ref() != Some(&head) {
        return Ok(());
    }
    crate::merge_requests::submission::follow_automatic_commits(
        orch, db, project_id, owner, store, branch, &head, published,
    )
    .await
}

async fn local_branch_state(
    store: &Path,
    branch: &str,
) -> Result<cairn_core_base::jj::LocalBranchState, String> {
    let (store, branch) = (store.to_path_buf(), branch.to_string());
    tokio::task::spawn_blocking(move || {
        cairn_core_base::jj::read_local_branch_state(&store, &branch)
    })
    .await
    .map_err(|error| format!("the branch read worker failed: {error}"))?
}

pub async fn recovery_fence_db(orch: &Orchestrator, store: &Path) -> Arc<LocalDb> {
    let path = store.to_string_lossy().into_owned();
    for db in orch.db.all_dbs().await {
        if db
            .query_opt_i64(
                "SELECT 1 FROM jj_branch_recoveries WHERE store_path = ?1 LIMIT 1",
                params![path.as_str()],
            )
            .await
            .ok()
            .flatten()
            .is_some()
        {
            return db;
        }
    }
    Arc::clone(&orch.db.local)
}

#[derive(Debug, Clone)]
struct PublicationPoint {
    head: String,
    origin: Option<String>,
}

enum OriginMove {
    Taken(String),
    Lease(Option<String>),
}

struct Publisher<'a> {
    orch: &'a Orchestrator,
    jj: &'a cairn_core_base::jj::JjEnv,
    store: &'a Path,
    branch: &'a str,
    owner: &'a BranchOwner,
    reservation: &'a crate::orchestrator::BranchReservation,
    admission: crate::orchestrator::BatchAdmission<'a>,
}

impl Publisher<'_> {
    async fn publish(&self) -> Result<String, ManagedPublicationError> {
        let branch = self.branch;
        let mut point = self.read_point().await?;
        if point.origin.as_deref() == Some(point.head.as_str()) {
            return Ok(point.head);
        }
        let mut recovered = false;
        loop {
            let accepted = self.owner.publication_claims(self.store, branch).await?;
            match self.send(&point, accepted).await {
                Ok((heads, readback)) => {
                    self.record(heads, readback, &point.head).await;
                    return Ok(point.head);
                }
                Err(cairn_core_base::jj::LeasedPushError::TargetMoved { observed, .. })
                    if !recovered =>
                {
                    recovered = true;
                    log::warn!(
                        "publish `{branch}`: origin's copy is {}, not the {} the store recorded; \
                         fetching it and judging it once",
                        observed.as_deref().unwrap_or("<absent>"),
                        point.origin.as_deref().unwrap_or("<absent>")
                    );
                    match self.absorb_origin_move(&point.head).await? {
                        OriginMove::Taken(tip) => return Ok(tip),
                        OriginMove::Lease(origin) => point.origin = origin,
                    }
                }
                Err(cairn_core_base::jj::LeasedPushError::Unknown(error)) => {
                    if let Err(mark) = mark_publication_unconfirmed(
                        self.orch,
                        &self.owner.db,
                        &self.owner.project_id,
                        branch,
                    )
                    .await
                    {
                        log::error!("downgrade the cached verdict of `{branch}`: {mark}");
                    }
                    return Err(format!(
                        "`{branch}` at {} may or may not have reached origin ({error}). The store \
                         recorded nothing; its next publication re-sends the same head under the \
                         same lease, and origin already holding it counts as accepted",
                        point.head
                    )
                    .into());
                }
                Err(error) => return Err(format!("`{branch}` was not published: {error}").into()),
            }
        }
    }

    async fn admitted_guard(
        &self,
        purpose: String,
    ) -> Result<crate::orchestrator::JjStoreGuard, ManagedPublicationError> {
        let guard = self
            .orch
            .acquire_jj_store_lock(
                self.store,
                crate::orchestrator::StoreLockClass::Foreground,
                purpose,
            )
            .await;
        guard
            .branch_write_permit(
                &self.owner.db,
                self.reservation,
                &self.owner.project_id,
                self.branch,
                self.admission,
            )
            .await
            .map(drop)?;
        Ok(guard)
    }

    async fn read_point(&self) -> Result<PublicationPoint, ManagedPublicationError> {
        let branch = self.branch;
        let guard = self
            .admitted_guard(format!("read the publication point of {branch}"))
            .await?;
        let fence_db = recovery_fence_db(self.orch, self.store).await;
        crate::orchestrator::branch_recovery::refuse_if_fenced(
            &fence_db,
            self.store,
            &[branch],
            &format!("Publishing `{branch}`"),
        )
        .await?;
        let (store, name) = (self.store.to_path_buf(), branch.to_string());
        let state = tokio::task::spawn_blocking(move || {
            cairn_core_base::jj::read_local_branch_state(&store, &name)
        })
        .await
        .map_err(|error| format!("the branch read worker failed: {error}"))??;
        let head = state.bookmark.ok_or_else(|| {
            format!("`{branch}` was not published: the store has no bookmark of that name")
        })?;
        if state.origin.as_deref() != Some(head.as_str())
            && cairn_core_base::jj::declared_origin_authority(self.store).contains(branch)
        {
            return Err(format!(
                "`{branch}` was not published: origin is authoritative at {}, not the local store bookmark at {head}",
                state.origin.as_deref().unwrap_or("<absent>")
            )
            .into());
        }
        crate::merge_requests::accepted_head::synchronize_accepted_branch_head(
            self.orch,
            &self.owner.db,
            &self.owner.project_id,
            branch,
            &head,
        )
        .await
        .map_err(|error| {
            format!("record `{branch}`'s current PR head before publication: {error}")
        })?;
        drop(guard);
        Ok(PublicationPoint {
            head,
            origin: state.origin,
        })
    }

    async fn send(
        &self,
        point: &PublicationPoint,
        accepted: Option<Vec<cairn_core_base::jj::AcceptedAdvanceDrops>>,
    ) -> Result<
        (cairn_core_base::jj::AcceptedHeads, Result<bool, String>),
        cairn_core_base::jj::LeasedPushError,
    > {
        let (jj, store, branch, point) = (
            self.jj.clone(),
            self.store.to_path_buf(),
            self.branch.to_string(),
            point.clone(),
        );
        tokio::task::spawn_blocking(
            move || -> Result<
                (cairn_core_base::jj::AcceptedHeads, Result<bool, String>),
                cairn_core_base::jj::LeasedPushError,
            > {
                let heads = cairn_core_base::jj::push_managed_branch_unrecorded(
                    &jj,
                    &store,
                    &branch,
                    point.origin.as_deref(),
                    &point.head,
                    accepted.as_deref(),
                )?;
                let readback = cairn_core_base::jj::readback_leased_push_exact(&jj, &store, &heads);
                Ok((heads, readback))
            },
        )
        .await
        .unwrap_or_else(|error| {
            Err(cairn_core_base::jj::LeasedPushError::Unknown(format!(
                "the push worker did not finish: {error}"
            )))
        })
    }

    async fn record(
        &self,
        heads: cairn_core_base::jj::AcceptedHeads,
        readback: Result<bool, String>,
        head: &str,
    ) {
        let branch = self.branch;
        let mut unconfirmed: Vec<String> = Vec::new();
        match self
            .admitted_guard(format!("record the publication of {branch}"))
            .await
        {
            Ok(guard) => {
                // WHY: No await until it returns, so a caller that stops awaiting cannot release
                // the guard while the record still writes.
                let (jj, store) = (self.jj, self.store);
                let recorded = cairn_core_base::jj::in_place_blocking(|| {
                    cairn_core_base::jj::record_leased_push(jj, store, &heads)
                });
                let exact = match &readback {
                    Ok(exact) => *exact,
                    Err(error) => {
                        unconfirmed.push(error.clone());
                        false
                    }
                };
                match recorded {
                    Ok(()) if exact && self.owner.managed => {
                        if let Err(error) = preparation::record_publication_checkpoint(
                            &self.owner.db,
                            &self.orch.config_dir,
                            &guard,
                            self.reservation,
                            &self.owner.project_id,
                            self.store,
                            branch,
                            head,
                        )
                        .await
                        {
                            log::warn!(
                                "`{branch}` was published at {head}, but its journal checkpoint \
                                 was not recorded: {error}"
                            );
                        }
                    }
                    Ok(()) => {}
                    Err(error) => unconfirmed.push(error),
                }
                drop(guard);
            }
            Err(refusal) => {
                unconfirmed.extend(readback.err());
                unconfirmed.push(refusal.to_string());
            }
        }
        if !unconfirmed.is_empty() {
            log::warn!(
                "`{branch}` was published (origin accepted it), but the publication is not yet \
                 confirmed and recorded in the store: {}. Nothing is rolled back; the branch's \
                 next publication finds origin's copy and records it",
                unconfirmed.join("; ")
            );
        }
    }

    async fn absorb_origin_move(&self, head: &str) -> Result<OriginMove, ManagedPublicationError> {
        let branch = self.branch;
        let (fetch_store, fetch_branch) = (self.store.to_path_buf(), branch.to_string());
        let observed =
            crate::orchestrator::base_branch_sync::with_fetch_lock(self.orch, self.store, || {
                tokio::task::spawn_blocking(move || {
                    cairn_core_base::jj::fetch_origin_observation(&fetch_store, &fetch_branch)
                })
            })
            .await
            .map_err(|error| format!("the origin fetch worker failed: {error}"))??;
        let Some(observed) = observed else {
            return Ok(OriginMove::Lease(None));
        };
        enum Judged {
            FastForward(Result<cairn_core_base::jj::OriginFastForward, String>),
            Unmanaged,
            Recorded(Result<(), String>),
        }
        let judged = {
            let guard = self
                .orch
                .acquire_jj_store_lock(
                    self.store,
                    crate::orchestrator::StoreLockClass::Foreground,
                    format!("judge origin's copy of {branch}"),
                )
                .await;
            let permit = guard
                .branch_write_permit(
                    &self.owner.db,
                    self.reservation,
                    &self.owner.project_id,
                    branch,
                    self.admission,
                )
                .await?;
            let ahead = observed != head && self.is_ancestor(head, &observed).await?;
            let (jj, store, seen) = (self.jj, self.store, observed.as_str());
            if ahead {
                let taken = cairn_core_base::jj::in_place_blocking(|| {
                    let _admitted = &permit;
                    cairn_core_base::jj::fast_forward_branch_from_origin(jj, store, branch, seen)
                });
                if let Ok(
                    cairn_core_base::jj::OriginFastForward::Advanced { to, .. }
                    | cairn_core_base::jj::OriginFastForward::Settled { to, .. },
                ) = &taken
                {
                    crate::merge_requests::accepted_head::synchronize_accepted_branch_head(
                        self.orch,
                        &self.owner.db,
                        &self.owner.project_id,
                        branch,
                        to,
                    )
                    .await
                    .map_err(|error| {
                        format!(
                            "origin was taken, but recording `{branch}`'s PR head failed: {error}"
                        )
                    })?;
                }
                Judged::FastForward(taken)
            } else if !(observed == head || self.is_ancestor(&observed, head).await?)
                && !self.owner.managed
            {
                Judged::Unmanaged
            } else {
                Judged::Recorded(cairn_core_base::jj::in_place_blocking(|| {
                    let _admitted = &permit;
                    cairn_core_base::jj::record_origin_observation(jj, store, branch, seen, head)
                }))
            }
        };
        match judged {
            Judged::FastForward(taken) => match taken? {
                cairn_core_base::jj::OriginFastForward::Advanced { to, .. }
                | cairn_core_base::jj::OriginFastForward::Settled { to, .. } => {
                    Ok(OriginMove::Taken(to))
                }
                other => Err(format!(
                    "`{branch}` was not published: origin's copy {observed} descends from its \
                     head {head}, but taking it answered {other:?}"
                )
                .into()),
            },
            Judged::Unmanaged => {
                forget_origin_observation(self.store, branch);
                Err(format!(
                    "`{branch}` was not published: origin's copy is {observed}, which its head \
                     {head} does not contain, and origin's copy is rewritten only for a branch a \
                     project manages"
                )
                .into())
            }
            Judged::Recorded(recorded) => {
                forget_origin_observation(self.store, branch);
                recorded?;
                Ok(OriginMove::Lease(Some(observed)))
            }
        }
    }

    async fn is_ancestor(&self, ancestor: &str, descendant: &str) -> Result<bool, String> {
        let (store, ancestor, descendant) = (
            self.store.to_path_buf(),
            ancestor.to_string(),
            descendant.to_string(),
        );
        tokio::task::spawn_blocking(move || {
            let git_dir = cairn_core_base::jj::store_git_dir(&store)
                .ok_or_else(|| format!("resolve the backing repository of {}", store.display()))?;
            let output = cairn_platform::env::git()
                .args([
                    "--git-dir=.",
                    "merge-base",
                    "--is-ancestor",
                    ancestor.as_str(),
                    descendant.as_str(),
                ])
                .current_dir(&git_dir)
                .output()
                .map_err(|error| format!("git merge-base --is-ancestor: {error}"))?;
            match output.status.code() {
                Some(0) => Ok(true),
                Some(1) => Ok(false),
                _ => Err(format!(
                    "git merge-base --is-ancestor {ancestor} {descendant}: {}",
                    String::from_utf8_lossy(&output.stderr).trim()
                )),
            }
        })
        .await
        .map_err(|error| format!("the ancestry worker failed: {error}"))?
    }
}

fn forget_origin_observation(store: &Path, branch: &str) {
    let Some(git_dir) = cairn_core_base::jj::store_git_dir(store) else {
        return;
    };
    let observation = cairn_core_base::jj::origin_observation_ref(branch);
    let _ = cairn_platform::env::git()
        .args(["--git-dir=.", "update-ref", "-d", observation.as_str()])
        .current_dir(&git_dir)
        .output();
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct ReplayBaseline {
    pub(crate) fork: String,
    pub(crate) basis: crate::orchestrator::conflict_session::ResolutionBasis,
}

impl ReplayBaseline {
    #[doc(hidden)]
    pub fn fork_only(fork: &str) -> Self {
        Self {
            fork: fork.to_string(),
            basis: Default::default(),
        }
    }

    pub(crate) fn resolved_against(&self, path: &str) -> Option<&str> {
        self.basis.get(path).map(|side| side.theirs.as_str())
    }

    pub(crate) fn baseline_for(&self, path: &str) -> &str {
        self.resolved_against(path).unwrap_or(&self.fork)
    }

    pub(crate) fn verified(self, jj: &cairn_core_base::jj::JjEnv, store: &Path, tip: &str) -> Self {
        let mut by_side: BTreeMap<(&str, &str), Vec<String>> = BTreeMap::new();
        for (path, side) in &self.basis {
            by_side
                .entry((side.base.as_str(), side.theirs.as_str()))
                .or_default()
                .push(path.clone());
        }
        let held: BTreeSet<String> = by_side
            .into_iter()
            .flat_map(|((base, theirs), paths)| {
                cairn_core_base::jj::assess_paths(jj, store, base, tip, theirs, &paths)
            })
            .filter(|assessment| {
                assessment.verdict == cairn_core_base::jj::RestoreVerdict::Lossless
            })
            .map(|assessment| assessment.path)
            .collect();
        Self {
            basis: self
                .basis
                .into_iter()
                .filter(|(path, _)| held.contains(path))
                .collect(),
            fork: self.fork,
        }
    }
}

#[doc(hidden)]
pub struct StructuralMergePlan {
    tip: String,
    destination: String,
    #[doc(hidden)]
    pub paths: Vec<String>,
    #[doc(hidden)]
    pub edits: Vec<crate::orchestrator::landing::bind::FileEdit>,
}

#[doc(hidden)]
pub fn prepare_structural_merge(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    diagnostic: &cairn_core_base::jj::ConflictDiagnostic,
    baseline: &ReplayBaseline,
    rules: &crate::orchestrator::landing::MergeRules,
    regenerated: &dyn Fn(&str) -> bool,
) -> Result<Option<StructuralMergePlan>, String> {
    if diagnostic.condition == cairn_core_base::jj::ConflictCondition::BaseDrift {
        return Ok(None);
    }
    let paths: Vec<String> = diagnostic
        .conflicting_paths()
        .into_iter()
        .filter(|path| !regenerated(path))
        .collect();
    if paths.is_empty() || paths.iter().any(|path| rules.kind_for(path).is_none()) {
        return Ok(None);
    }
    let (Some(fork), Some(ours), Some(theirs)) = (
        diagnostic.base.as_deref(),
        diagnostic.ours.as_deref(),
        diagnostic.theirs.as_deref(),
    ) else {
        return Ok(None);
    };
    let mut edits = Vec::new();
    for path in &paths {
        let base = baseline.resolved_against(path).unwrap_or(fork);
        for (path, sides) in cairn_core_base::jj::read_sides_for_paths(
            jj,
            store,
            base,
            ours,
            theirs,
            std::slice::from_ref(path),
        ) {
            let sides = sides?;
            let (
                cairn_core_base::jj::FileContent::Text(base_text),
                cairn_core_base::jj::FileContent::Text(ours_text),
                cairn_core_base::jj::FileContent::Text(theirs_text),
            ) = (&sides.base, &sides.ours, &sides.theirs)
            else {
                return Ok(None);
            };
            let Some(content) = rules.proven_merge(&path, base_text, ours_text, theirs_text) else {
                return Ok(None);
            };
            edits.push(crate::orchestrator::landing::bind::FileEdit::Rewrite { path, content });
        }
    }
    Ok(Some(StructuralMergePlan {
        tip: ours.to_string(),
        destination: theirs.to_string(),
        paths,
        edits,
    }))
}

fn settle_conflicted_carry(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    rules: &crate::orchestrator::landing::MergeRules,
    session: &crate::orchestrator::conflict_session::ConflictSession,
    baseline: &ReplayBaseline,
    sides: [&str; 3],
    path: &str,
) -> Result<Result<String, String>, String> {
    let destination = sides[2];
    let mut texts = Vec::with_capacity(3);
    for (index, revision) in sides.into_iter().enumerate() {
        match cairn_core_base::jj::text_at_revision(jj, store, revision, path) {
            Ok(Some(text)) => texts.push(text),
            Ok(None) if index == 0 && baseline.resolved_against(path).is_none() => {
                let theirs = session.theirs.as_deref().unwrap_or(destination);
                return Ok(Err(
                    crate::orchestrator::conflict_session::both_added_remedy(theirs),
                ));
            }
            Ok(None) => {
                return Ok(Err(format!(
                    "this file is absent at `{revision}`, so there is no version there to carry \
                     your resolution through"
                )))
            }
            Err(error) if cairn_core_base::jj::is_jj_timeout_error(&error) => return Err(error),
            Err(error) => {
                return Ok(Err(format!(
                    "its version at `{revision}` could not be read ({error})"
                )))
            }
        }
    }
    if rules.kind_for(path).is_none() {
        return Ok(Err(match baseline.resolved_against(path) {
            Some(theirs) => {
                format!("`{destination}` changed the region you resolved against `{theirs}`")
            }
            None => "your branch has not resolved this file against any base yet".to_string(),
        }));
    }
    Ok(rules
        .proven_merge(path, &texts[0], &texts[1], &texts[2])
        .ok_or_else(|| {
            format!(
                "`{destination}` changed the region you resolved in a way its declared \
                 structural merge could not settle"
            )
        }))
}

// WHY: jobs.base_commit is deliberately not consulted: it is archival, a branch can have several
// job rows holding different generations of it, and a fork read from an older one attributes the
// base's own increments to the branch.
fn branch_fork_point(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    pre_tip: &str,
    dest: &str,
) -> Option<String> {
    cairn_core_base::jj::revset_commit(jj, store, &format!("heads(::{pre_tip} & ::{dest})"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplayComparison {
    Unchanged,
    RegenerableOnly,
    Changed { gained_paths: Vec<String> },
    Unreadable { reason: String },
}

impl ReplayComparison {
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Unchanged => "replay: comparison unchanged".to_string(),
            Self::RegenerableOnly => {
                "replay: comparison changed only in declared regenerable paths".to_string()
            }
            Self::Changed { gained_paths } if gained_paths.is_empty() => {
                "replay: comparison changed".to_string()
            }
            Self::Changed { gained_paths } => format!(
                "replay: comparison changed, adding {} to the branch's patch",
                name_paths(gained_paths)
            ),
            Self::Unreadable { reason } => format!("replay: comparison unreadable ({reason})"),
        }
    }

    #[doc(hidden)]
    pub fn gained_paths(&self) -> &[String] {
        match self {
            Self::Changed { gained_paths } => gained_paths,
            Self::Unchanged | Self::RegenerableOnly | Self::Unreadable { .. } => &[],
        }
    }
}

const NAMED_PATHS: usize = 10;

pub(crate) fn name_paths(paths: &[String]) -> String {
    let mut named = paths
        .iter()
        .take(NAMED_PATHS)
        .map(|path| format!("`{path}`"))
        .collect::<Vec<_>>()
        .join(", ");
    if paths.len() > NAMED_PATHS {
        named.push_str(&format!(" and {} more", paths.len() - NAMED_PATHS));
    }
    named
}

fn patch_section_path(header: &str) -> Option<&str> {
    let half = header.len() / 2;
    let before = header.get(..half)?.strip_prefix("a/")?;
    let after = header.get(half + 1..)?.strip_prefix("b/")?;
    (before == after).then_some(before)
}

// WHY: git C-quotes a path holding a control character, quote, backslash or non-ASCII byte.
fn unquote_git_path(quoted: &str) -> Option<String> {
    let mut bytes = quoted.strip_prefix('"')?.strip_suffix('"')?.bytes();
    let mut out = Vec::new();
    while let Some(byte) = bytes.next() {
        if byte != b'\\' {
            out.push(byte);
            continue;
        }
        out.push(match bytes.next()? {
            b'a' => 0x07,
            b'b' => 0x08,
            b't' => b'\t',
            b'n' => b'\n',
            b'v' => 0x0b,
            b'f' => 0x0c,
            b'r' => b'\r',
            first @ b'0'..=b'3' => {
                let mut value = first - b'0';
                for _ in 0..2 {
                    let digit = bytes.next()?.checked_sub(b'0').filter(|digit| *digit < 8)?;
                    value = value * 8 + digit;
                }
                value
            }
            literal => literal,
        });
    }
    Some(String::from_utf8_lossy(&out).into_owned())
}

fn patch_paths(patch: &str) -> impl Iterator<Item = String> + '_ {
    patch
        .lines()
        .filter_map(|line| line.strip_prefix("diff --git "))
        .map(|header| {
            patch_section_path(header)
                .map(str::to_string)
                .or_else(|| {
                    unquote_git_path(header.get(..header.len() / 2)?)?
                        .strip_prefix("a/")
                        .map(str::to_string)
                })
                .unwrap_or_else(|| header.to_string())
        })
}

#[doc(hidden)]
pub fn gained_patch_paths(before: &str, after: &str, covers: impl Fn(&str) -> bool) -> Vec<String> {
    let before: BTreeSet<String> = patch_paths(before).collect();
    patch_paths(after)
        .filter(|path| !before.contains(path) && !covers(path))
        .collect()
}

#[doc(hidden)]
pub fn patch_outside(patch: &str, covers: impl Fn(&str) -> bool) -> String {
    let mut kept = String::with_capacity(patch.len());
    let mut keep = true;
    for line in patch.split_inclusive('\n') {
        if let Some(header) = line.strip_prefix("diff --git ") {
            keep = !patch_section_path(header.trim_end_matches('\n')).is_some_and(&covers);
        }
        if keep {
            kept.push_str(line);
        }
    }
    kept
}

#[doc(hidden)]
pub fn read_replayed_patch(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    before: Option<&String>,
    after: Option<&String>,
    dest: &str,
    rules: impl FnOnce() -> crate::orchestrator::landing::RegenerateRules,
) -> (ReplayComparison, Option<String>) {
    let (Some(before), Some(after)) = (before, after) else {
        return (
            ReplayComparison::Unreadable {
                reason: "missing before or after tip".to_string(),
            },
            None,
        );
    };
    let result = (|| {
        let before = cairn_core_base::jj::own_patch_against(jj, store, before, dest)?;
        let after = cairn_core_base::jj::own_patch_against(jj, store, after, dest)?;
        if before.patch == after.patch {
            return Ok::<_, String>((ReplayComparison::Unchanged, before.base));
        }
        let rules = rules();
        let outside = |patch: &str| patch_outside(patch, |path| rules.covers(path));
        let comparison = if !rules.is_empty() && outside(&before.patch) == outside(&after.patch) {
            ReplayComparison::RegenerableOnly
        } else {
            ReplayComparison::Changed {
                gained_paths: gained_patch_paths(&before.patch, &after.patch, |path| {
                    rules.covers(path)
                }),
            }
        };
        Ok((comparison, before.base))
    })();
    match result {
        Ok((comparison, fork)) => (comparison, Some(fork)),
        Err(reason) => {
            log::warn!("replayed patch comparison {before} -> {after} unreadable: {reason}");
            (ReplayComparison::Unreadable { reason }, None)
        }
    }
}

#[doc(hidden)]
pub async fn compare_replayed_patch_bounded(
    jj: cairn_core_base::jj::JjEnv,
    store: std::path::PathBuf,
    before: String,
    after: String,
    dest: String,
    config: Option<std::sync::Arc<cairn_core_base::project_source_context::ProjectSourceContext>>,
    budget: std::time::Duration,
) -> ReplayComparison {
    read_replayed_patch_bounded(jj, store, before, after, dest, config, budget)
        .await
        .0
}

pub(crate) async fn read_replayed_patch_bounded(
    jj: cairn_core_base::jj::JjEnv,
    store: std::path::PathBuf,
    before: String,
    after: String,
    dest: String,
    config: Option<std::sync::Arc<cairn_core_base::project_source_context::ProjectSourceContext>>,
    budget: std::time::Duration,
) -> (ReplayComparison, Option<String>) {
    let jj = jj.with_operation_budget(budget);
    match tokio::time::timeout(
        budget,
        tokio::task::spawn_blocking(move || {
            read_replayed_patch(&jj, &store, Some(&before), Some(&after), &dest, || {
                config
                    .map(|config| preparation::regenerate_rules_at(&config, &jj, &store, &dest))
                    .unwrap_or_default()
            })
        }),
    )
    .await
    {
        Ok(Ok(read)) => read,
        Ok(Err(error)) => (
            ReplayComparison::Unreadable {
                reason: format!("comparison worker failed: {error}"),
            },
            None,
        ),
        Err(_) => (
            ReplayComparison::Unreadable {
                reason: format!("comparison timed out after {}ms", budget.as_millis()),
            },
            None,
        ),
    }
}

#[doc(hidden)]
pub struct CarryPlan {
    #[doc(hidden)]
    pub carry: cairn_core_base::jj::ResolutionCarry,
    #[doc(hidden)]
    pub refused: Vec<(String, String)>,
}

impl CarryPlan {
    #[doc(hidden)]
    pub fn describe_refusals(&self) -> String {
        let mut out = String::from(
            "Your committed resolution was not carried onto the new base for these file(s), so \
             they were left to the merge — which is why this replay did not land:\n",
        );
        for (path, why) in &self.refused {
            out.push_str(&format!("- `{path}`: {why}\n"));
        }
        out.push_str(
            "Resolve them against the new base (cairn:~/rebase now shows both sides) and request \
             the replay again. Every other conflicting file kept your resolution.",
        );
        out
    }
}

#[doc(hidden)]
pub fn plan_resolution_carry(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    session: &crate::orchestrator::conflict_session::ConflictSession,
    destination: &str,
    live_tip: &str,
    config: &crate::config::project_source::ProjectConfigSource<'_>,
) -> Result<CarryPlan, String> {
    use cairn_core_base::jj::{Carried, CarriedContent};

    let committed = session
        .replay_requested_tip
        .clone()
        .unwrap_or_else(|| live_tip.to_string());
    let fork = branch_fork_point(jj, store, &committed, destination).ok_or_else(|| {
        format!("the fork point of `{committed}` and `{destination}` did not resolve")
    })?;
    let baseline = ReplayBaseline {
        fork,
        basis: session.resolution_basis_at(jj, store, &committed)?,
    };
    let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for path in session.replay_paths(
        &baseline.basis,
        crate::orchestrator::conflict_session::ReplayScope::Carry,
    ) {
        groups
            .entry(baseline.baseline_for(&path).to_string())
            .or_default()
            .push(path);
    }
    let rules = crate::orchestrator::landing::merge_rules_at(config, jj, store, destination);
    let mut carried = Vec::new();
    let mut refused = Vec::new();
    for (resolved_against, paths) in groups {
        for (path, outcome) in cairn_core_base::jj::carry_paths(
            jj,
            store,
            &resolved_against,
            &committed,
            destination,
            &paths,
        ) {
            match outcome {
                Ok(Carried::Unchanged) => carried.push((path, CarriedContent::FromTip)),
                Ok(Carried::Merged(text)) => carried.push((path, CarriedContent::Text(text))),
                Ok(Carried::Conflicted { .. }) => match settle_conflicted_carry(
                    jj,
                    store,
                    &rules,
                    session,
                    &baseline,
                    [&resolved_against, &committed, destination],
                    &path,
                )? {
                    Ok(merged) => carried.push((path, CarriedContent::Text(merged))),
                    Err(why) => refused.push((path, why)),
                },
                Ok(Carried::DeletionOutpaced) => {
                    let attested = baseline
                        .basis
                        .get(&path)
                        .and_then(|side| side.attested.clone());
                    let deletion = crate::orchestrator::conflict_session::OutpacedDeletion {
                        commits: cairn_core_base::jj::commits_changing_path(
                            jj,
                            store,
                            &resolved_against,
                            destination,
                            &path,
                        ),
                        from: resolved_against.clone(),
                        attested,
                        to: destination.to_string(),
                    };
                    let why = format!(
                        "{}{}",
                        crate::orchestrator::conflict_session::describe_outpaced_deletion(
                            &deletion
                        ),
                        crate::orchestrator::conflict_session::deletion_remedy(destination)
                    );
                    refused.push((path, why));
                }
                Ok(Carried::Unjudged(why)) | Err(why) => refused.push((path, why)),
            }
        }
    }
    jj.merge_deadline().check("resolution carry plan")?;
    Ok(CarryPlan {
        carry: cairn_core_base::jj::ResolutionCarry {
            expected_pre_tip: committed,
            paths: carried,
        },
        refused,
    })
}

fn replay_baseline_at(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    branch: &str,
    session: Option<&crate::orchestrator::conflict_session::ConflictSession>,
    pre_tip: &str,
    dest: &str,
) -> Result<Option<ReplayBaseline>, String> {
    let ctx = format!("resolution basis assessment of `{branch}` at {pre_tip}");
    let fork = branch_fork_point(jj, store, pre_tip, dest);
    jj.merge_deadline().check(&ctx)?;
    let Some(fork) = fork else {
        return Ok(None);
    };
    let basis =
        match session.map(|session| (session, session.resolution_basis_at(jj, store, pre_tip))) {
            None => Default::default(),
            Some((_, Ok(basis))) => basis,
            Some((_, Err(error))) if cairn_core_base::jj::is_jj_timeout_error(&error) => {
                return Err(format!("{ctx}: {error}"));
            }
            Some((session, Err(error))) => {
                log::warn!("{ctx} unreadable; measuring from the session's stored basis: {error}");
                session
                    .without_superseded(jj, store, session.resolution_basis.clone())
                    .map_err(|error| format!("{ctx}: {error}"))?
            }
        };
    let baseline = ReplayBaseline { fork, basis }.verified(jj, store, pre_tip);
    jj.merge_deadline().check(&ctx)?;
    Ok(Some(baseline))
}

#[doc(hidden)]
pub const ROLLED_BACK_CONFLICT: &str = "rolled_back_conflict";

fn replay_is_explicit(label: &str) -> bool {
    label.starts_with("replay requested for ")
        || label.starts_with("resolved replay requested for ")
}

#[doc(hidden)]
pub fn quarantine_blocks_automatic_replay(
    quarantine: &ReconcileQuarantine,
    current_tip: Option<&str>,
    label: &str,
) -> bool {
    if quarantine.failure_kind == RECONCILE_TIMEOUT {
        return !replay_is_explicit(label)
            && quarantine.observed_tip() == current_tip.unwrap_or("missing")
            && chrono::Utc::now().timestamp() < quarantine.retry_at();
    }
    quarantine.failure_kind != "ambiguous_divergence"
        && quarantine.observed_tip() == current_tip.unwrap_or("missing")
        && ((quarantine.failure_kind != ROLLED_BACK_CONFLICT
            && quarantine.failure_kind != crate::orchestrator::catch_up::MERGE_CONFLICT_QUARANTINE)
            || !replay_is_explicit(label))
}

#[doc(hidden)]
pub async fn mark_publication_unconfirmed(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<(), String> {
    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let project_id = project_id.to_string();
        let branch = branch.to_string();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "UPDATE merge_requests
                     SET github_mergeable = 'UNKNOWN', github_fetched_at = NULL, updated_at = ?3
                     WHERE project_id = ?1 AND source_branch = ?2
                       AND status NOT IN ('merged', 'closed')
                       AND (github_state IS NULL OR lower(github_state) NOT IN ('merged', 'closed'))
                     RETURNING id",
                    params![project_id.as_str(), branch.as_str(), now],
                )
                .await?;
            let mut ids = Vec::new();
            while let Some(row) = rows.next().await? {
                ids.push(row.text(0)?);
            }
            drop(rows);
            for id in &ids {
                let _ = cairn_db::stored_status::notifications::pr_row_summarized(conn, id).await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("invalidate stale pull-request verdict for `{branch}`: {error}"))?;
    for job_id in merge_request_jobs_for_branch(db, project_id, branch).await {
        orch.invalidate_pr_refresh(&job_id, "source-head-unpublished");
    }
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::merge_request_db_change_ids("update", None, None, None, project_id, None),
    );
    Ok(())
}

async fn merge_request_jobs_for_branch(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Vec<String> {
    let project_id = project_id.to_string();
    let branch = branch.to_string();
    db.read(|conn| {
        let project_id = project_id.clone();
        let branch = branch.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT job_id FROM merge_requests
                      WHERE project_id = ?1 AND source_branch = ?2
                        AND status NOT IN ('merged', 'closed')",
                    params![project_id.as_str(), branch.as_str()],
                )
                .await?;
            let mut jobs = Vec::new();
            while let Some(row) = rows.next().await? {
                if let Some(job_id) = row.opt_text(0)? {
                    jobs.push(job_id);
                }
            }
            Ok(jobs)
        })
    })
    .await
    .unwrap_or_default()
}

pub(crate) const HOLD_CLAUSE_LEAD: &str = "run batch `";
pub(crate) const HOLD_CLAUSE_RELEASE: &str =
    ", which carries a commit_msg and may commit to this branch; cancel it with ";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InflightRunBatch {
    pub job_id: String,
    pub holder: Option<String>,
    pub request_id: String,
    pub number: Option<crate::runs::batches::detached::BatchNumber>,
    pub label: Option<String>,
    pub parked_at_ms: i64,
    pub detached_because: Option<String>,
    pub progress: Option<crate::runs::batches::detached::BatchProgress>,
}

impl InflightRunBatch {
    pub fn describe(&self) -> String {
        self.describe_at(chrono::Utc::now().timestamp_millis())
    }

    #[doc(hidden)]
    pub fn describe_at(&self, now_ms: i64) -> String {
        let label = self
            .label
            .as_deref()
            .map(|label| format!(" (\"{label}\")"))
            .unwrap_or_default();
        let (batch, owner) = match self.cancel_uri() {
            Some(uri) => (uri, String::new()),
            None => (
                self.handle_without_home(),
                format!(" on job `{}`", self.job_id),
            ),
        };
        let parked = crate::clock::stamp_millis(self.parked_at_ms)
            .map(|stamp| match self.detached_because.as_deref() {
                Some(crate::runs::batches::detached::INLINE_CAPTURE) => {
                    format!(", granted a machine at {stamp}; its call is waiting inline")
                }
                Some(reason) => format!(
                    ", running detached since {stamp} because {reason}, so no call is waiting for it"
                ),
                None => format!(", recorded since {stamp}"),
            })
            .unwrap_or_default();
        let progress = self
            .progress
            .as_ref()
            .map(|progress| format!("; {}", progress.describe(now_ms)))
            .unwrap_or_default();
        format!("{HOLD_CLAUSE_LEAD}{batch}`{label}{owner}{parked}{progress}")
    }

    fn handle_without_home(&self) -> String {
        self.number.map_or_else(
            || format!("cairn:@/requests/{}", self.request_id),
            crate::runs::batches::detached::BatchNumber::path,
        )
    }

    pub fn hold_clause(&self) -> String {
        format!(
            "{}{HOLD_CLAUSE_RELEASE}{}",
            self.describe(),
            cancel_action(self)
        )
    }

    #[doc(hidden)]
    pub fn cancel_uri(&self) -> Option<String> {
        self.holder.as_deref().map(|holder| {
            crate::runs::batches::detached::batch_uri_under(holder, self.number, &self.request_id)
        })
    }
    pub fn with_live_progress(mut self, orch: &crate::orchestrator::Orchestrator) -> Self {
        self.progress = crate::runs::batches::detached::live_progress(orch, &self.request_id);
        self
    }

    async fn resolve_holder(mut self, db: &LocalDb) -> Self {
        self.holder = cairn_core_base::jobs::queries::home_uri_for_job(db, &self.job_id)
            .await
            .ok()
            .flatten();
        self.number = crate::runs::batches::detached::number_of_batch(db, &self.request_id)
            .await
            .ok()
            .flatten();
        self
    }
}

#[doc(hidden)]
pub fn run_batch_from_wait(
    job_id: String,
    condition_json: &str,
    created_at: i64,
) -> Option<InflightRunBatch> {
    let condition: crate::runs::durable_suspend::Condition =
        serde_json::from_str(condition_json).ok()?;
    if !condition.holds_branch() {
        return None;
    }
    match condition {
        crate::runs::durable_suspend::Condition::RunBatch {
            request_id, label, ..
        } => Some(InflightRunBatch {
            job_id,
            holder: None,
            request_id,
            number: None,
            label,
            parked_at_ms: created_at,
            detached_because: None,
            progress: None,
        }),
        _ => None,
    }
}

fn run_batch_from_detached(
    row: &cairn_db::turso::Row,
) -> Result<Option<InflightRunBatch>, cairn_core_base::storage::DbError> {
    if !crate::runs::durable_suspend::run_batch_holds_branch(row.i64(5)? != 0, false) {
        return Ok(None);
    }
    Ok(Some(InflightRunBatch {
        job_id: row.text(0)?,
        holder: None,
        request_id: row.text(1)?,
        number: None,
        label: row.opt_text(2)?,
        parked_at_ms: row.get::<i64>(3)?,
        detached_because: row.opt_text(4)?,
        progress: None,
    }))
}

pub async fn inflight_run_batch_on_branch(
    db: &LocalDb,
    job_id: &str,
    branch: &str,
) -> Result<Option<InflightRunBatch>, String> {
    let project_id = db
        .query_text(
            "SELECT project_id FROM jobs WHERE id = ?1",
            (job_id.to_string(),),
        )
        .await
        .map_err(|error| format!("inspect in-flight run batches on `{branch}`: {error}"))?;
    let Some(project_id) = project_id else {
        return Ok(None);
    };
    inflight_run_batch_except(db, &project_id, branch, Some(job_id), None).await
}

#[doc(hidden)]
pub async fn inflight_run_batch_except(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    prefer_job: Option<&str>,
    exempt: Option<(&str, &str)>,
) -> Result<Option<InflightRunBatch>, String> {
    inflight_run_batch_for_landing(db, project_id, branch, prefer_job, exempt, None).await
}

pub(crate) async fn inflight_run_batch_for_landing(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    prefer_job: Option<&str>,
    exempt: Option<(&str, &str)>,
    landing_issue: Option<&str>,
) -> Result<Option<InflightRunBatch>, String> {
    let landing_issue = landing_issue.map(str::to_string);
    let exempt = exempt.map(|(job, request)| (job.to_string(), request.to_string()));
    let (project_id, branch) = (project_id.to_string(), branch.to_string());
    let prefer_job = prefer_job.unwrap_or_default().to_string();
    let sql = format!(
        "SELECT w.job_id, w.condition_json,
                COALESCE((SELECT json_extract(p.settlement_json, '$.granted_ms')
                            FROM run_batch_detached p
                           WHERE p.request_id = json_extract(w.condition_json, '$.request_id')),
                         w.created_at),
                (SELECT p.reason FROM run_batch_detached p
                  WHERE p.request_id = json_extract(w.condition_json, '$.request_id'))
           FROM agent_waits w
           JOIN jobs j ON j.id = w.job_id
          WHERE j.project_id = ?1
            AND j.branch = ?2
            AND (?4 IS NULL OR j.issue_id IS NULL OR j.issue_id != ?4)
            AND w.state IN ('pending', 'resolving')
            AND NOT EXISTS (
                SELECT 1 FROM run_batch_detached p
                 WHERE p.request_id = json_extract(w.condition_json, '$.request_id')
                   AND p.published_ms IS NOT NULL)
            AND NOT EXISTS (
                SELECT 1 FROM run_batch_detached p
                 WHERE p.request_id = json_extract(w.condition_json, '$.request_id')
                   AND p.state <> 'running')
            AND {LIVE_JOB_PREDICATE}
          ORDER BY (w.job_id = ?3) DESC, w.created_at"
    );
    let detached_sql = format!(
        "SELECT d.job_id, d.request_id, d.label,
                COALESCE(json_extract(d.settlement_json, '$.granted_ms'), d.created_ms),
                d.reason, d.commits
           FROM run_batch_detached d
           JOIN jobs j ON j.id = d.job_id
          WHERE j.project_id = ?1
            AND j.branch = ?2
            AND (?4 IS NULL OR j.issue_id IS NULL OR j.issue_id != ?4)
            AND d.state = 'running'
            AND d.published_ms IS NULL
            AND {LIVE_JOB_PREDICATE}
          ORDER BY (d.job_id = ?3) DESC, d.created_ms"
    );
    let found = db
        .read(|conn| {
            let (project_id, branch, prefer_job, sql, detached_sql) = (
                project_id.clone(),
                branch.clone(),
                prefer_job.clone(),
                sql.clone(),
                detached_sql.clone(),
            );
            let exempt = exempt.clone();
            let landing_issue = landing_issue.clone();
            let is_exempt = move |batch: &InflightRunBatch| {
                exempt.as_ref().is_some_and(|(job, request)| {
                    batch.job_id == *job && batch.request_id == *request
                })
            };
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        &sql,
                        params![
                            project_id.as_str(),
                            branch.as_str(),
                            prefer_job.as_str(),
                            landing_issue.as_deref()
                        ],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    if let Some(mut batch) =
                        run_batch_from_wait(row.text(0)?, &row.text(1)?, row.get::<i64>(2)?)
                    {
                        batch.detached_because = row.opt_text(3)?;
                        if is_exempt(&batch) {
                            continue;
                        }
                        return Ok(Some(batch));
                    }
                }
                drop(rows);
                let mut rows = conn
                    .query(
                        &detached_sql,
                        params![
                            project_id.as_str(),
                            branch.as_str(),
                            prefer_job.as_str(),
                            landing_issue.as_deref()
                        ],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    let Some(batch) = run_batch_from_detached(&row)? else {
                        continue;
                    };
                    if is_exempt(&batch) {
                        continue;
                    }
                    return Ok(Some(batch));
                }
                Ok(None)
            })
        })
        .await
        .map_err(|error| format!("inspect in-flight run batches on `{branch}`: {error}"))?;
    Ok(match found {
        Some(batch) => Some(batch.resolve_holder(db).await),
        None => None,
    })
}

pub async fn shares_live_branch(db: &LocalDb, job_id: &str, other: &str) -> Result<bool, String> {
    let sql = format!(
        "SELECT EXISTS(
           SELECT 1 FROM jobs j JOIN jobs o ON o.project_id = j.project_id AND o.branch = j.branch
            WHERE j.id = ?1 AND o.id = ?2 AND j.branch IS NOT NULL AND {LIVE_JOB_PREDICATE})"
    );
    db.query_one(sql, params![job_id.to_string(), other.to_string()], |row| {
        Ok(row.i64(0)? != 0)
    })
    .await
    .map_err(|error| format!("read whether two jobs share a branch: {error}"))
}

pub fn mutation_boundary_hold(
    batch: &Result<Option<InflightRunBatch>, String>,
    terminals: &[TerminalCheckoutHold],
) -> String {
    let batch = batch_boundary_hold(batch);
    match terminal_checkout_hold(terminals) {
        Some(terminals) => format!("{batch} {terminals}"),
        None => batch,
    }
}

pub fn terminal_checkout_hold(holds: &[TerminalCheckoutHold]) -> Option<String> {
    if holds.is_empty() {
        return None;
    }
    Some(
        holds
            .iter()
            .map(|hold| {
                let head = short_commit(&hold.head);
                let at = hold.checkout.as_deref().map_or_else(
                    || "an earlier commit".to_string(),
                    |at| format!("`{}`", short_commit(at)),
                );
                match &hold.cause {
                    CheckoutHoldCause::Command(held_by) => format!(
                        "The branch is at `{head}`, but a terminal checkout on it stays at {at}, \
                         held by {held_by}: a base advance does not rewrite a tree under a \
                         running command. It moves when that command ends, and the terminal's \
                         output then says `checkout advanced`. Until then, a command sent to that \
                         terminal aligns the checkout to the branch first, and a run batch in \
                         that job's home moves it as the batch enters, under whatever is still \
                         running there."
                    ),
                    CheckoutHoldCause::Contended(diagnostic) => format!(
                        "The branch is at `{head}`, but a terminal checkout on it stays at {at}: \
                         its executor waited out a lock it shares with other work on the machine \
                         and moved nothing ({diagnostic}). A retry is pending: Cairn tries the \
                         refresh again, backing off to every 30 seconds, and the terminal's \
                         output says `checkout advanced` when it moves. A command sent to that \
                         terminal tries to align the checkout first, and a run batch in that \
                         job's home moves it as the batch enters."
                    ),
                }
            })
            .collect::<Vec<_>>()
            .join(" "),
    )
}

fn batch_boundary_hold(batch: &Result<Option<InflightRunBatch>, String>) -> String {
    match batch {
        Ok(Some(batch)) => format!(
            "It is held by {}. \
             The hold ends when that batch finishes or is cancelled by its owning node or \
             the operator; or when the operator stops the node, which stops every run \
             under it. Ending a turn does not release it: a suspended batch outlives the turn \
             that started it. To cancel it and request the replay in one step: \
             `write({{changes:[{{target:\"cairn:~/rebase\",mode:\"patch\",payload:{{action:\"replay\",cancel_holding_batch:true}}}}]}})`. \
             Nothing revisits it on a timer: after that, the branch is carried onto its base at \
             its next commit, requested check or run, or merge, or when the replay is requested \
             again.",
            batch.hold_clause()
        ),
        Ok(None) => "No committing run batch holds this branch, on this node or any other \
                     that shares it. A batch without a commit_msg runs on its own captured \
                     tree and does not hold the branch. The branch is carried onto its base \
                     at its next commit, requested check or run, or merge, or when the replay \
                     is requested again."
            .to_string(),
        Err(error) => {
            format!("Whether a run batch on this branch still holds it is unknown: {error}.")
        }
    }
}

pub fn cancel_action(batch: &InflightRunBatch) -> String {
    match batch.cancel_uri() {
        Some(uri) => format!(
            "`write({{changes:[{{target:\"{uri}\",mode:\"patch\",payload:{{action:\"cancel\"}}}}]}})`"
        ),
        None => format!(
            "an `action:\"cancel\"` patch on `{}` under job `{}`'s home",
            batch.handle_without_home(),
            batch.job_id
        ),
    }
}

#[derive(Debug)]
struct MergedJob {
    id: String,
    project_id: String,
    branch: Option<String>,
    base_branch: Option<String>,
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct ReconcileQuarantine {
    #[doc(hidden)]
    pub failure_kind: String,
    #[doc(hidden)]
    pub fingerprint: String,
    #[doc(hidden)]
    pub strike_count: i64,
    #[doc(hidden)]
    pub updated_at: i64,
}

impl ReconcileQuarantine {
    fn is_merge_catch_up(&self) -> bool {
        self.failure_kind == crate::orchestrator::catch_up::MERGE_CONFLICT_QUARANTINE
            || self.failure_kind == cairn_core_base::jj::MERGE_CATCH_UP_REFUSED
    }

    fn observed_dest(&self) -> Option<&str> {
        self.is_merge_catch_up()
            .then(|| self.fingerprint.split_once(':').map(|(_, dest)| dest))
            .flatten()
    }

    #[doc(hidden)]
    pub fn observed_tip(&self) -> &str {
        if self.failure_kind == RECONCILE_TIMEOUT || self.is_merge_catch_up() {
            self.fingerprint
                .split_once(':')
                .map_or(self.fingerprint.as_str(), |(tip, _)| tip)
        } else {
            &self.fingerprint
        }
    }

    #[doc(hidden)]
    pub fn retry_at(&self) -> i64 {
        self.updated_at
            .saturating_add(timeout_backoff_seconds(self.strike_count))
    }
}

#[doc(hidden)]
pub fn timeout_backoff_seconds(strikes: i64) -> i64 {
    (300_i64 * (1_i64 << strikes.saturating_sub(1).clamp(0, 4))).min(3600)
}

#[doc(hidden)]
pub async fn load_reconcile_quarantine(
    db: &LocalDb,
    project_id: &str,
    store_path: &Path,
    bookmark: &str,
) -> Result<Option<ReconcileQuarantine>, String> {
    let project_id = project_id.to_string();
    let store_path = store_path.to_string_lossy().into_owned();
    let bookmark = bookmark.to_string();
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT failure_kind, fingerprint, last_diagnostic, strike_count, updated_at
                     FROM jj_reconcile_quarantines
                     WHERE project_id = ?1 AND store_path = ?2 AND bookmark = ?3",
                    params![project_id, store_path, bookmark],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            Ok(Some(ReconcileQuarantine {
                failure_kind: row.text(0)?,
                fingerprint: row.text(1)?,
                strike_count: row.i64(3)?,
                updated_at: row.i64(4)?,
            }))
        })
    })
    .await
    .map_err(|error| format!("load reconcile quarantine: {error}"))
}

#[doc(hidden)]
pub async fn record_reconcile_timeout(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    branch: &str,
    tip: &str,
    destination: &str,
    error: &str,
) -> Result<String, String> {
    let project_id = project_id.to_string();
    let store = store.to_string_lossy().into_owned();
    let branch = branch.to_string();
    let tip = tip.to_string();
    let destination = destination.to_string();
    let error = error.to_string();
    db.write(move |conn| {
        let project_id = project_id.clone();
        let store = store.clone();
        let branch = branch.clone();
        let tip = tip.clone();
        let destination = destination.clone();
        let error = error.clone();
        Box::pin(async move {
            let mut rows = conn.query(
                "SELECT failure_kind, fingerprint, strike_count FROM jj_reconcile_quarantines
                 WHERE project_id = ?1 AND store_path = ?2 AND bookmark = ?3",
                params![project_id.as_str(), store.as_str(), branch.as_str()],
            ).await?;
            let strikes = match rows.next().await? {
                Some(row) if row.text(0)? == RECONCILE_TIMEOUT
                    && row.text(1)?.split_once(':').is_some_and(|(old_tip, _)| old_tip == tip) =>
                    row.i64(2)?.saturating_add(1),
                _ => 1,
            };
            drop(rows);
            let now = chrono::Utc::now().timestamp();
            let delay = timeout_backoff_seconds(strikes);
            let retry_at = now.saturating_add(delay);
            let fingerprint = format!("{tip}:{destination}");
            let diagnostic = format!(
                "{error}\nAutomatic reconcile timed out for branch `{branch}` at `{tip}` onto `{destination}`. \
                 This branch is outside automatic reconcile until it changes or the cooldown expires at \
                 Unix time {retry_at} ({delay}s; timeout strike {strikes}). A new main tip does not bypass \
                 this cooldown. Other branches continue. An owner-requested store-side replay bypasses \
                 this automatic cooldown and uses its own cumulative forward budget. Inspect the \
                 timeout/rollback diagnostic before requesting it: an incomplete rollback needs \
                 controlled store-side recovery with execution, not reset or force-push."
            );
            conn.execute(
                "INSERT INTO jj_reconcile_quarantines
                 (project_id, store_path, bookmark, failure_kind, fingerprint, last_diagnostic,
                  strike_count, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8)
                 ON CONFLICT(project_id, store_path, bookmark) DO UPDATE SET
                   failure_kind = excluded.failure_kind, fingerprint = excluded.fingerprint,
                   last_diagnostic = excluded.last_diagnostic, strike_count = excluded.strike_count,
                   updated_at = excluded.updated_at",
                params![project_id.as_str(), store.as_str(), branch.as_str(), RECONCILE_TIMEOUT,
                    fingerprint.as_str(), diagnostic.as_str(), strikes, now],
            ).await?;
            let mut rows = conn.query(
                "SELECT DISTINCT issue_id FROM jobs
                 WHERE project_id = ?1 AND branch = ?2 AND issue_id IS NOT NULL",
                params![project_id.as_str(), branch.as_str()],
            ).await?;
            let mut owners = Vec::new();
            while let Some(row) = rows.next().await? {
                owners.push(row.text(0)?);
            }
            drop(rows);
            for issue_id in owners {
                cairn_core_base::issues::comments::insert_conn(
                    conn, &cairn_common::ids::mint_child(&issue_id), &issue_id,
                    &diagnostic, "agent", now,
                ).await?;
            }
            log::warn!("jj reconcile: {branch} timeout cooldown recorded: coordinates={fingerprint}, strikes={strikes}, retry_at={retry_at}");
            Ok(diagnostic)
        })
    }).await.map_err(|error| format!("record reconcile timeout cooldown: {error}"))
}

async fn release_reconcile_quarantine(
    db: &LocalDb,
    project_id: &str,
    store_path: &Path,
    bookmark: &str,
) -> Result<(), String> {
    db.execute(
        "DELETE FROM jj_reconcile_quarantines
         WHERE project_id = ?1 AND store_path = ?2 AND bookmark = ?3",
        params![project_id, store_path.to_string_lossy().as_ref(), bookmark],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("release reconcile quarantine: {error}"))
}

#[doc(hidden)]
pub async fn release_timeout_cooldown_at(
    db: &LocalDb,
    project_id: &str,
    store_path: &Path,
    bookmark: &str,
    tip: &str,
) -> Result<(), String> {
    db.execute(
        "DELETE FROM jj_reconcile_quarantines
         WHERE project_id = ?1 AND store_path = ?2 AND bookmark = ?3
           AND failure_kind = ?4 AND substr(fingerprint, 1, length(?5) + 1) = ?5 || ':'",
        params![
            project_id,
            store_path.to_string_lossy().as_ref(),
            bookmark,
            RECONCILE_TIMEOUT,
            tip
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("release timeout cooldown: {error}"))
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct SiblingJob {
    #[doc(hidden)]
    pub id: String,
    #[doc(hidden)]
    pub base_commit: Option<String>,
    #[doc(hidden)]
    pub owns_branch: bool,
}

pub(super) fn branch_owners(jobs: &[SiblingJob]) -> Vec<&SiblingJob> {
    let owners: Vec<&SiblingJob> = jobs.iter().filter(|job| job.owns_branch).collect();
    if owners.is_empty() {
        jobs.iter().collect()
    } else {
        owners
    }
}

#[derive(Debug)]
#[doc(hidden)]
pub struct DefaultReconcileProject {
    #[doc(hidden)]
    pub id: String,
    #[doc(hidden)]
    pub repo_path: String,
    #[doc(hidden)]
    pub default_branch: String,
    pub upstream_full_name: Option<String>,
    pub upstream_default_branch: Option<String>,
    pub upstream_tracking: bool,
}

pub async fn notify_downstream_of_base_advance(
    orch: &Orchestrator,
    merged_job_id: &str,
) -> Result<(), String> {
    let db = owning_db_for_job(&orch.db, merged_job_id)
        .await
        .map_err(|error| {
            log::warn!(
                "Skipping base advance notify for owner {merged_job_id}: failed to route owning database: {error}"
            );
            error.to_string()
        })?;
    let Some(merged_job) = load_merged_job_for_owner(&db, merged_job_id).await? else {
        log::debug!(
            "Skipping base advance notify: no implementation job found for owner {}",
            merged_job_id
        );
        return Ok(());
    };
    let Some(base_branch) = merged_job.base_branch.as_deref() else {
        log::debug!(
            "Skipping base advance notify for job {}: no base_branch",
            merged_job.id
        );
        return Ok(());
    };

    let Some(repo_path) = load_project_repo_path(&orch.db, &merged_job.project_id).await? else {
        log::debug!(
            "Skipping base advance reconcile for job {}: no project repo_path",
            merged_job.id
        );
        return Ok(());
    };
    reconcile_jj_downstream(orch, &db, &merged_job, base_branch, &repo_path).await
}

async fn materialize_markers_for_branch(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    diagnostic: &cairn_core_base::jj::ConflictDiagnostic,
) -> (MarkerState, Option<String>, Vec<(String, String)>) {
    if diagnostic.condition == cairn_core_base::jj::ConflictCondition::HealRefused {
        return (
            MarkerState::NotMaterialized,
            Some("an ancestry heal refusal leaves no content to merge".to_string()),
            Vec::new(),
        );
    }
    let paths = diagnostic.conflicting_paths();
    if paths.is_empty() {
        return (
            MarkerState::NotMaterialized,
            Some("the rebase named no conflicting paths".to_string()),
            Vec::new(),
        );
    }
    let (Some(ours), Some(theirs)) = (diagnostic.ours.as_deref(), diagnostic.theirs.as_deref())
    else {
        return (
            MarkerState::NotMaterialized,
            Some("the conflict did not record both merge sides".to_string()),
            Vec::new(),
        );
    };
    let Ok(leases) = load_live_terminal_leases(db, project_id, branch).await else {
        return (
            MarkerState::Pending,
            Some("could not enumerate this branch's live checkouts".to_string()),
            Vec::new(),
        );
    };
    if leases.is_empty() {
        return (
            MarkerState::NotMaterialized,
            Some("this branch has no live checkout to project markers into".to_string()),
            Vec::new(),
        );
    }

    let mut confirmed: Vec<(String, String)> = Vec::new();
    let mut last_error = None;
    let mut confirmations = 0usize;
    let mut attempts = 0usize;
    let mut retryable = false;
    for (residency_holder, incarnation_id, cell_epoch, _job_id) in leases {
        attempts += 1;
        let Some(holder) =
            cairn_common::executor_protocol::ResidencyHolder::parse_storage_key(&residency_holder)
        else {
            last_error = Some(format!(
                "unreadable execution environment {residency_holder}"
            ));
            continue;
        };
        let result = orch
            .fleet
            .operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::MaterializeConflict {
                    fence: cairn_common::executor_protocol::ResidencyFence {
                        holder,
                        incarnation_id,
                        cell_epoch,
                    },
                    request: cairn_common::executor_protocol::ConflictMaterializationRequest {
                        expected_head: ours.to_string(),
                        base_commit: diagnostic.base.clone(),
                        ours_commit: ours.to_string(),
                        theirs_commit: theirs.to_string(),
                        paths: paths.clone(),
                    },
                },
            )
            .await;
        match result {
            ResidencyResult::ConflictMaterialized { outcome, .. } => {
                confirmations += 1;
                for path in outcome.paths {
                    confirmed.push((path.path, path.disposition.as_str().to_string()));
                }
            }
            ResidencyResult::Failed {
                kind, diagnostic, ..
            } => {
                retryable |= matches!(
                    kind,
                    cairn_common::executor_protocol::ResidencyFailureKind::Unavailable
                );
                last_error = Some(diagnostic);
            }
            other => last_error = Some(format!("unexpected materialization reply: {other:?}")),
        }
    }

    if confirmations == attempts && confirmations > 0 {
        (MarkerState::Materialized, last_error, confirmed)
    } else if confirmations > 0 {
        (
            MarkerState::Pending,
            Some(format!(
                "markers landed in {confirmations} of {attempts} live checkouts{}",
                last_error
                    .map(|error| format!("; last failure: {error}"))
                    .unwrap_or_default()
            )),
            confirmed,
        )
    } else if retryable {
        (MarkerState::Pending, last_error, Vec::new())
    } else {
        (MarkerState::Failed, last_error, Vec::new())
    }
}

#[derive(Default)]
#[doc(hidden)]
pub struct ResidencyRefresh {
    #[doc(hidden)]
    pub failed: usize,
    #[doc(hidden)]
    pub deferred: Vec<(String, String)>,
    #[doc(hidden)]
    pub held: Vec<TerminalCheckoutHold>,
}

fn terminal_holds(
    orch: &Orchestrator,
) -> std::sync::MutexGuard<'_, std::collections::HashMap<String, TerminalCheckoutHold>> {
    orch.pty_state.terminal_checkouts.holds()
}

pub fn terminal_checkout_holds(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Vec<TerminalCheckoutHold> {
    let mut holds: Vec<TerminalCheckoutHold> = terminal_holds(orch)
        .values()
        .filter(|hold| hold.project_id == project_id && hold.branch == branch)
        .cloned()
        .collect();
    holds.sort_by(|a, b| a.job_id.cmp(&b.job_id));
    holds
}

fn short_commit(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

const HELD_RECHECK_FIRST: std::time::Duration = std::time::Duration::from_secs(2);
const HELD_RECHECK_CEILING: std::time::Duration = std::time::Duration::from_secs(30);

fn hold_terminal_checkout(
    orch: &Orchestrator,
    db: &LocalDb,
    holder_key: &str,
    hold: TerminalCheckoutHold,
) {
    let previous = terminal_holds(orch).insert(holder_key.to_string(), hold.clone());
    let changed = previous.is_none_or(|previous| {
        std::mem::discriminant(&previous.cause) != std::mem::discriminant(&hold.cause)
    });
    if changed {
        log::info!(
            "terminal lease {holder_key} kept at {:?} behind `{}` at {}: {:?}",
            hold.checkout,
            hold.branch,
            hold.head,
            hold.cause
        );
        if let Some(run_id) = latest_run_for_job(db, &hold.job_id) {
            let (label, urgency) = match hold.cause {
                CheckoutHoldCause::Command(_) => ("Terminal checkout held", DeliveryUrgency::Steer),
                CheckoutHoldCause::Contended(_) => (
                    "Terminal checkout refresh pending",
                    DeliveryUrgency::Passive,
                ),
            };
            let note = format!(
                "⏸ [{label}] {}",
                terminal_checkout_hold(std::slice::from_ref(&hold)).unwrap_or_default()
            );
            if let Err(error) = queue_system_direct(orch, &run_id, &note, urgency) {
                log::error!(
                    "could not tell job {} its terminal checkout is held: {error}",
                    hold.job_id
                );
            }
        }
    }
    watch_held_terminal_checkouts(orch.clone(), hold.job_id);
}

async fn release_terminal_checkout_hold(
    orch: &Orchestrator,
    db: &LocalDb,
    holder_key: &str,
    head: &str,
) {
    let Some(hold) = terminal_holds(orch).remove(holder_key) else {
        return;
    };
    let from = hold
        .checkout
        .as_deref()
        .map_or("an earlier commit", short_commit);
    let marker = format!(
        "\r\n[cairn] checkout advanced {from} -> {} by base advance\r\n",
        short_commit(head)
    );
    for session in live_terminal_sessions(db, holder_key).await {
        cairn_core_base::execution_outputs::announce_in_terminal(
            &orch.pty_state,
            &*orch.services.emitter,
            &session,
            &marker,
        );
    }
    if let Some(run_id) = latest_run_for_job(db, &hold.job_id) {
        let why = match hold.cause {
            CheckoutHoldCause::Command(_) => {
                "The command that held this job's terminal checkout has ended"
            }
            CheckoutHoldCause::Contended(_) => {
                "The pending retry of this job's terminal checkout refresh got the lock it was \
                 waiting on"
            }
        };
        let note = format!(
            "[Terminal checkout advanced] {why}, and the checkout advanced {from} -> {}, the \
             head of `{}`. The terminal's output carries the same line.",
            short_commit(head),
            hold.branch
        );
        if let Err(error) = queue_system_direct(orch, &run_id, &note, DeliveryUrgency::Passive) {
            log::warn!(
                "could not tell job {} its terminal checkout advanced: {error}",
                hold.job_id
            );
        }
    }
}

pub fn observe_home_grants(orch: &Orchestrator) {
    let pty_state = orch.pty_state.clone();
    let services = orch.services.clone();
    let dbs = orch.db.clone();
    orch.fleet
        .subscribe_home_granted(move |job_id, request_id| {
            let taken = pty_state.terminal_checkouts.take_job(job_id);
            if taken.is_empty() {
                return;
            }
            let batch = crate::runs::batches::occupancy::occupant(job_id)
                .filter(|occupant| occupant.request_id == request_id && !occupant.handle.is_empty())
                .map_or_else(
                    || "a run batch".to_string(),
                    |occupant| format!("run batch {}", occupant.handle),
                );
            let (pty_state, services, dbs) = (pty_state.clone(), services.clone(), dbs.clone());
            let job_id = job_id.to_string();
            cairn_common::task::spawn(async move {
                announce_batch_moved_checkout(&pty_state, &services, &dbs, &job_id, &batch, taken)
                    .await;
            });
        });
}

async fn announce_batch_moved_checkout(
    pty_state: &cairn_core_base::services::PtyState,
    services: &cairn_core_base::services::Services,
    dbs: &Arc<cairn_core_base::db::DbState>,
    job_id: &str,
    batch: &str,
    taken: Vec<(String, TerminalCheckoutHold)>,
) {
    {
        let db = match owning_db_for_job(dbs, job_id).await {
            Ok(db) => db,
            Err(error) => {
                log::warn!("announce a run batch's checkout move for job {job_id}: {error}");
                return;
            }
        };
        for (key, hold) in taken {
            let from = hold
                .checkout
                .as_deref()
                .map_or("an earlier commit", short_commit);
            let marker = format!(
                "\r\n[cairn] checkout advancing {from} -> the head of `{}` for {batch}; \
                 a command still running here may read files from both\r\n",
                hold.branch
            );
            for session in live_terminal_sessions(&db, &key).await {
                cairn_core_base::execution_outputs::announce_in_terminal(
                    pty_state,
                    &*services.emitter,
                    &session,
                    &marker,
                );
            }
        }
    }
}

fn watch_held_terminal_checkouts(orch: Orchestrator, job_id: String) {
    #[cfg(any(test, feature = "test-utils"))]
    let tick = watcher_tick(&job_id);
    #[cfg(test)]
    if tick.is_none() {
        return;
    }
    if !orch
        .pty_state
        .terminal_checkouts
        .watches()
        .insert(job_id.clone())
    {
        return;
    }
    cairn_common::task::spawn(async move {
        let mut wait = HELD_RECHECK_FIRST;
        loop {
            #[cfg(not(any(test, feature = "test-utils")))]
            let pause = tokio::time::sleep(wait);
            #[cfg(any(test, feature = "test-utils"))]
            let pause = async {
                match &tick {
                    Some(tick) => tick.notified().await,
                    None => tokio::time::sleep(wait).await,
                }
            };
            tokio::select! {
                () = pause => {}
                () = orch.fleet.runner_stopped() => break,
            }
            wait = (wait * 2).min(HELD_RECHECK_CEILING);
            {
                let mut watches = orch.pty_state.terminal_checkouts.watches();
                if !terminal_holds(&orch)
                    .values()
                    .any(|hold| hold.job_id == job_id)
                {
                    watches.remove(&job_id);
                    return;
                }
            }
            match vacated_job_head(&orch, &job_id).await {
                Ok(Some((db, project_id, branch, _))) => {
                    refresh_terminal_residencies(&orch, &db, &project_id, &branch, Some(&job_id))
                        .await;
                }
                Ok(None) => terminal_holds(&orch).retain(|_, hold| hold.job_id != job_id),
                Err(error) => log::warn!("recheck held terminal checkouts of {job_id}: {error}"),
            }
        }
        orch.pty_state.terminal_checkouts.watches().remove(&job_id);
    });
}

async fn live_terminal_sessions(db: &LocalDb, holder_key: &str) -> Vec<String> {
    let holder = holder_key.to_string();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT session_id FROM job_terminals
                     WHERE residency_holder = ?1 AND status = 'running'",
                    [holder.as_str()],
                )
                .await?;
            let mut sessions = Vec::new();
            while let Some(row) = rows.next().await? {
                sessions.push(row.text(0)?);
            }
            Ok(sessions)
        })
    })
    .await
    .unwrap_or_else(|error| {
        log::warn!("read the live terminals of lease {holder_key}: {error}");
        Vec::new()
    })
}

enum LeaseRefresh {
    Settled,
    Held(TerminalCheckoutHold),
    Failed,
}

pub fn refresh_vacated_job_terminals(orch: Orchestrator, job_id: String) {
    cairn_common::task::spawn(async move {
        let result: Result<(), String> = async {
            let Some((db, project_id, branch, _)) = vacated_job_head(&orch, &job_id).await? else {
                return Ok(());
            };
            #[cfg(any(test, feature = "test-utils"))]
            pause_vacancy_after_head(&job_id).await;
            let refreshed =
                refresh_terminal_residencies(&orch, &db, &project_id, &branch, Some(&job_id)).await;
            if refreshed.failed != 0 {
                return Err(format!(
                    "{} terminal checkout(s) could not be refreshed",
                    refreshed.failed
                ));
            }
            Ok(())
        }
        .await;
        if let Err(error) = result {
            log::error!("deferred terminal refresh for job {job_id} failed: {error}");
        }
    });
}

async fn vacated_job_head(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<Option<(Arc<LocalDb>, String, String, String)>, String> {
    let db = owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let id = job_id.to_string();
    let coordinates = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT project_id, branch FROM jobs WHERE id = ?1",
                        [id.as_str()],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some((row.text(0)?, row.opt_text(1)?))),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some((project_id, Some(branch))) = coordinates else {
        return Ok(None);
    };
    let Some(repo) = load_project_repo_path(&orch.db, &project_id).await? else {
        return Err("project has no local repository".into());
    };
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo));
    let head = cairn_vcs::resolve_coordinate(&store, &branch)
        .await
        .map_err(|error| error.to_string())?;
    Ok(Some((db, project_id, branch, head)))
}

#[doc(hidden)]
pub async fn refresh_residencies_for_branch(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    new_tip: &str,
) -> ResidencyRefresh {
    let mut result = refresh_terminal_residencies(orch, db, project_id, branch, None).await;
    result.failed +=
        crate::dev_instances::sync_live_branch_instances(orch, project_id, branch, new_tip)
            .await
            .len();
    result
}

#[doc(hidden)]
pub fn terminal_refresh_order(holder: &str) -> Arc<tokio::sync::Mutex<()>> {
    static LOCKS: std::sync::LazyLock<
        std::sync::Mutex<
            std::collections::HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>,
        >,
    > = std::sync::LazyLock::new(Default::default);
    let mut locks = LOCKS.lock().unwrap_or_else(|p| p.into_inner());
    locks.retain(|_, lock| lock.strong_count() != 0);
    if let Some(lock) = locks.get(holder).and_then(std::sync::Weak::upgrade) {
        return lock;
    }
    let lock = Arc::new(tokio::sync::Mutex::new(()));
    locks.insert(holder.into(), Arc::downgrade(&lock));
    lock
}

// WHY: require_clean is false deliberately: with a live process in the cell the executor aligns by
// carrying forward, never by a reset or capture, so nothing a terminal wrote is discarded.
#[doc(hidden)]
pub async fn refresh_terminal_residencies(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    only_job: Option<&str>,
) -> ResidencyRefresh {
    let rows = load_live_terminal_leases(db, project_id, branch).await;
    let Ok(leases) = rows else {
        log::error!("committed branch advance could not enumerate residencies: {rows:?}");
        return ResidencyRefresh {
            failed: 1,
            ..Default::default()
        };
    };
    let mut refresh = ResidencyRefresh::default();
    let mut failed = 0;
    let mut live = BTreeSet::new();
    for (residency_holder, incarnation_id, cell_epoch, job_id) in leases {
        if only_job.is_some_and(|id| id != job_id) {
            continue;
        }
        live.insert(residency_holder.clone());
        let Some(holder) =
            cairn_common::executor_protocol::ResidencyHolder::parse_storage_key(&residency_holder)
        else {
            failed += 1;
            log::error!(
                "terminal row records an unreadable execution environment {residency_holder}"
            );
            continue;
        };
        let order = terminal_refresh_order(&residency_holder);
        #[cfg(any(test, feature = "test-utils"))]
        let ordered = observe_refresh_order_wait(&residency_holder, order.lock_owned()).await;
        #[cfg(not(any(test, feature = "test-utils")))]
        let ordered = order.lock_owned().await;
        let reservation =
            if let cairn_common::executor_protocol::ResidencyHolder::Job { job_id } = &holder {
                match crate::runs::batches::occupancy::reserve_terminal_refresh(job_id) {
                    Ok(reservation) => Some(reservation),
                    Err(occupant) => {
                        refresh.deferred.push((job_id.clone(), occupant.request_id));
                        continue;
                    }
                }
            } else {
                None
            };
        // WHY: Resolve only after taking both the refresh order and the home reservation, so an
        // older callback never sends its captured head after a newer refresh and no batch enters
        // between this decision and the reply.
        let (db, current_head) = match vacated_job_head(orch, &job_id).await {
            Ok(Some((db, _, _, head))) => (db, head),
            Ok(None) => continue,
            Err(error) => {
                failed += 1;
                log::error!("could not resolve current terminal head for {job_id}: {error}");
                continue;
            }
        };
        let hold_at = |checkout: Option<String>, cause: CheckoutHoldCause| TerminalCheckoutHold {
            project_id: project_id.to_string(),
            branch: branch.to_string(),
            job_id: job_id.clone(),
            checkout,
            head: current_head.clone(),
            cause,
        };
        if orch.fleet.holds_refresh_for_terminal_command(&holder) == Some(false) {
            let hold = hold_at(
                None,
                CheckoutHoldCause::Command(
                    "its machine's executor, which predates the check for a running command, so \
                     whether one is running there cannot be told"
                        .into(),
                ),
            );
            hold_terminal_checkout(orch, &db, &residency_holder, hold.clone());
            refresh.held.push(hold);
            continue;
        }
        let known_checkout = terminal_holds(orch)
            .get(&residency_holder)
            .and_then(|hold| hold.checkout.clone());
        let held_at = hold_at(known_checkout, CheckoutHoldCause::Command(String::new()));
        // WHY: Dispatch transfers ownership before the first send, so dropping the observing
        // JoinHandle cannot release the home or let a newer refresh overtake this remote work.
        let orch = orch.clone();
        let completion = cairn_common::task::spawn(async move {
            let _ordered = ordered;
            let _reservation = reservation;
            let new_tip = current_head.as_str();
            // WHY: After a restart the executor lock also covers previously placed batches, which
            // the process-local occupancy registry cannot see.
            let result = orch
                .fleet
                .operate_residency(
                    orch.residency_ports().as_ref(),
                    ResidencyOperation::RefreshCheckout {
                        fence: cairn_common::executor_protocol::ResidencyFence {
                            holder,
                            incarnation_id: incarnation_id.clone(),
                            cell_epoch,
                        },
                        base_commit: new_tip.to_string(),
                        require_clean: false,
                        hold_for_terminal_command: true,
                    },
                )
                .await;
            if let ResidencyResult::CheckoutHeld {
                checkout, held_by, ..
            } = result
            {
                let hold = TerminalCheckoutHold {
                    checkout: Some(checkout),
                    cause: CheckoutHoldCause::Command(
                        held_by
                            .iter()
                            .map(|hold| format!("terminal `{}` ({})", hold.slug, hold.reason))
                            .collect::<Vec<_>>()
                            .join(" and "),
                    ),
                    ..held_at
                };
                hold_terminal_checkout(&orch, &db, &residency_holder, hold.clone());
                return LeaseRefresh::Held(hold);
            }
            if let ResidencyResult::Failed {
                kind,
                diagnostic,
                contended,
                ..
            } = result
            {
                if contended {
                    log::warn!(
                        "terminal lease {residency_holder} was not refreshed to {new_tip}: its executor waited out a shared lock ({diagnostic}); retrying"
                    );
                    let hold = TerminalCheckoutHold {
                        cause: CheckoutHoldCause::Contended(diagnostic),
                        ..held_at
                    };
                    hold_terminal_checkout(&orch, &db, &residency_holder, hold.clone());
                    return LeaseRefresh::Held(hold);
                }
                if kind == cairn_common::executor_protocol::ResidencyFailureKind::Unavailable {
                    log::warn!(
                    "terminal lease {residency_holder} could not be refreshed while its executor is disconnected: {diagnostic}"
                );
                    return LeaseRefresh::Failed;
                }
                if matches!(
                    kind,
                    cairn_common::executor_protocol::ResidencyFailureKind::NotFound
                        | cairn_common::executor_protocol::ResidencyFailureKind::StaleEpoch
                ) {
                    log::info!(
                    "terminal lease {residency_holder} at cell epoch {cell_epoch} is no longer current on its executor ({diagnostic}); terminal liveness reconciliation settles the terminals bound to it"
                );
                    terminal_holds(&orch).remove(&residency_holder);
                    return LeaseRefresh::Settled;
                }
                log::error!("committed branch advance could not refresh terminal lease {residency_holder}: {diagnostic}");
                let stopped = terminal_holds(&orch)
                    .remove(&residency_holder)
                    .is_some_and(|hold| matches!(hold.cause, CheckoutHoldCause::Contended(_)));
                if let Some(run_id) = latest_run_for_job(&db, &job_id) {
                    let stopped = if stopped {
                        " Cairn has stopped retrying this refresh."
                    } else {
                        ""
                    };
                    let note = format!(
                    "⛔ BLOCKING [Terminal head reconciliation] The branch commit succeeded, but Cairn could not advance terminal lease {residency_holder} to {new_tip}. The committed branch was not rolled back.{stopped} Exact executor diagnostic: {diagnostic}"
                );
                    if let Err(error) =
                        queue_system_direct(&orch, &run_id, &note, DeliveryUrgency::Steer)
                    {
                        log::error!(
                        "could not notify terminal owner {job_id} after refresh failure: {error}"
                    );
                    }
                }
                return LeaseRefresh::Failed;
            }
            release_terminal_checkout_hold(&orch, &db, &residency_holder, new_tip).await;
            LeaseRefresh::Settled
        });
        match completion.await {
            Ok(LeaseRefresh::Settled) => {}
            Ok(LeaseRefresh::Held(hold)) => refresh.held.push(hold),
            Ok(LeaseRefresh::Failed) => failed += 1,
            Err(error) => {
                log::error!("terminal refresh completion worker failed: {error}");
                failed += 1;
            }
        }
    }
    terminal_holds(orch).retain(|key, hold| {
        live.contains(key)
            || hold.project_id != project_id
            || hold.branch != branch
            || only_job.is_some_and(|id| id != hold.job_id)
    });
    refresh.failed = failed;
    refresh
}

#[doc(hidden)]
pub async fn load_live_terminal_leases(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> cairn_core_base::storage::DbResult<Vec<(String, String, u64, String)>> {
    let project_id = project_id.to_string();
    let branch = branch.to_string();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT DISTINCT t.residency_holder, t.residency_incarnation_id, t.cell_epoch, t.job_id
             FROM job_terminals t JOIN jobs j ON j.id = t.job_id
             WHERE j.project_id = ?1 AND j.branch = ?2
               AND t.status = 'running' AND t.residency_holder IS NOT NULL",
                    (project_id.as_str(), branch.as_str()),
                )
                .await?;
            let mut leases = Vec::new();
            while let Some(row) = rows.next().await? {
                leases.push((
                    row.text(0)?,
                    row.text(1)?,
                    row.get::<i64>(2)? as u64,
                    row.text(3)?,
                ));
            }
            Ok(leases)
        })
    })
    .await
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct BaseAdvance<'a> {
    pub(crate) project_id: &'a str,
    pub(crate) base_branch: &'a str,
    pub(crate) repo_path: &'a str,
    pub(crate) merged_branch: Option<&'a str>,
    pub(crate) label: &'a str,
}

async fn reconcile_jj_downstream(
    orch: &Orchestrator,
    db: &LocalDb,
    merged_job: &MergedJob,
    base_branch: &str,
    repo_path: &str,
) -> Result<(), String> {
    let label = format!("merged job {}", merged_job.id);
    follow_base_advance(
        orch,
        db,
        &BaseAdvance {
            project_id: &merged_job.project_id,
            base_branch,
            repo_path,
            merged_branch: merged_job.branch.as_deref(),
            label: &label,
        },
    )
    .await
}

pub(crate) async fn follow_base_advance(
    orch: &Orchestrator,
    db: &LocalDb,
    advance: &BaseAdvance<'_>,
) -> Result<(), String> {
    let BaseAdvance {
        project_id,
        base_branch,
        repo_path,
        merged_branch,
        label,
    } = *advance;
    #[cfg(any(test, feature = "test-utils"))]
    follow_probe::record(repo_path, base_branch);
    // WHY: A squash merge on GitHub mints a commit the store has never seen, so origin moves while
    // the store's default bookmark does not; fetch and reconcile here, before the sibling gate.
    if branch_is_project_default(db, &orch.config_dir, project_id, base_branch).await {
        let repo = Path::new(repo_path);
        if project_has_origin(orch, repo) {
            let record = crate::orchestrator::base_branch_sync::FetchRecord {
                project_id,
                source: crate::orchestrator::base_branch_sync::Source::Fetch,
            };
            match crate::orchestrator::base_branch_sync::fetch_origin_serialized(
                orch,
                repo,
                base_branch,
                Some(record),
            )
            .await
            {
                Ok(()) => {
                    let _ = reconcile_store_default_bookmark(
                        orch,
                        db,
                        project_id,
                        repo,
                        base_branch,
                        label,
                    )
                    .await;
                }
                Err(error) => log::warn!(
                    "{label}: git fetch origin failed; skipping default bookmark reconcile: {error}"
                ),
            }
        }
        cairn_checks::main_cadence::spawn(
            &orch.checks_host(),
            project_id.to_string(),
            repo_path.to_string(),
            base_branch.to_string(),
            cairn_checks::main_cadence::Trigger::Merge,
        );
        orch.publications().note_base_advance(orch, project_id);
        crate::project_services::supervisor::note_base_advance(orch, project_id);
        crate::projects::codemap::note_base_advance(orch, db, project_id, repo_path, base_branch)
            .await;
        crate::projects::impact::note_base_advance(orch, project_id, repo_path, base_branch);
        let search = orch.search();
        search.note_base_advance(orch, project_id, repo_path, base_branch);
    }

    if let Some(merged_branch) =
        merged_branch.filter(|branch| !branch.is_empty() && *branch != base_branch)
    {
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(repo_path));
        let _reservation = orch
            .reserve_branches(
                &store,
                &[merged_branch],
                "retarget children after an observed merge",
                crate::orchestrator::STORE_LOCK_TIMEOUT,
            )
            .await?;
        let guard = orch
            .acquire_jj_store_lock_with_timeout(
                &store,
                crate::orchestrator::StoreLockClass::Foreground,
                format!("repoint children of merged branch {merged_branch}"),
                Some(crate::orchestrator::STORE_LOCK_TIMEOUT),
            )
            .await
            .map_err(|crate::orchestrator::StoreLockTimedOut| format!("store busy while repointing children of `{merged_branch}`; no relationship was changed"))?;
        if let Err(error) =
            repoint_children_of_merged_branch(db, &guard, project_id, merged_branch, base_branch)
                .await
        {
            log::warn!(
                "{label}: could not re-point work cut from `{merged_branch}` onto \
                 `{base_branch}`: {error}"
            );
        }
    }

    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
pub mod follow_probe {
    use std::collections::HashSet;
    use std::sync::{Mutex, OnceLock};

    fn seen() -> &'static Mutex<HashSet<(String, String)>> {
        static SEEN: OnceLock<Mutex<HashSet<(String, String)>>> = OnceLock::new();
        SEEN.get_or_init(Default::default)
    }

    pub(super) fn record(repo_path: &str, base_branch: &str) {
        seen()
            .lock()
            .unwrap()
            .insert((repo_path.to_string(), base_branch.to_string()));
    }

    pub fn ran(repo_path: &str, base_branch: &str) -> bool {
        seen()
            .lock()
            .unwrap()
            .contains(&(repo_path.to_string(), base_branch.to_string()))
    }
}

async fn reconcile_store_default_bookmark(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    repo_path: &Path,
    branch: &str,
    ctx: &str,
) -> Result<(), String> {
    reconcile_store_default_bookmark_with_budget(
        orch,
        db,
        project_id,
        repo_path,
        branch,
        ctx,
        orch.automatic_compute_budget.into(),
    )
    .await
}

async fn reconcile_store_default_bookmark_with_budget(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    repo_path: &Path,
    branch: &str,
    ctx: &str,
    budget: cairn_core_base::jj::ComputeBudget,
) -> Result<(), String> {
    if !branch_is_project_default(db, &orch.config_dir, project_id, branch).await {
        log::debug!(
            "{ctx}: `{branch}` is not project {project_id}'s default branch; not reconciling it onto origin"
        );
        return Ok(());
    }
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path);
    let reservation = orch
        .reserve_branches(
            &store,
            &[branch],
            "default bookmark reconcile",
            crate::orchestrator::STORE_LOCK_TIMEOUT,
        )
        .await?;
    let guard = orch
        .acquire_jj_store_lock(
            &store,
            crate::orchestrator::StoreLockClass::Background,
            format!("default bookmark reconcile: {ctx}"),
        )
        .await;
    let jj = budget.scope(&jj);
    let _phase = guard.phase("default bookmark reconcile");
    orch.refuse_foreign_reservations(&guard, Some(&reservation))?;
    let preserved = crate::orchestrator::branch_recovery::preserved_import_bookmarks(
        orch,
        &store,
        &[branch],
        &format!("Reconciling `{branch}` onto origin"),
    )
    .await?;
    let jj = jj.preserving_import_bookmarks(preserved);
    if let Err(error) = cairn_core_base::jj::ensure_store_initialized_with_default(
        &jj,
        &store,
        repo_path,
        Some(branch),
    ) {
        log::warn!("{ctx}: ensure jj store failed; skipping default bookmark reconcile: {error}");
        return Err(format!("ensure jj store failed: {error}"));
    }
    let owning = owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    guard
        .branch_write_permit(
            &owning,
            &reservation,
            project_id,
            branch,
            crate::orchestrator::BatchAdmission::None,
        )
        .await?;
    let (reconcile_store, reconcile_branch) = (store.clone(), branch.to_string());
    let reconciled = orch
        .bracket_store_mutation(guard, Some(&reservation), owning, project_id, move || {
            cairn_core_base::jj::reconcile_tracked_bookmark(
                &jj,
                &reconcile_store,
                &reconcile_branch,
            )
        })
        .await;
    match reconciled {
        Ok((guard, outcome)) => {
            crate::projects::crud::reconcile_recorded_default_branch(
                orch, db, project_id, branch, &guard,
            )
            .await;
            drop(guard);
            log::debug!("{ctx}: default bookmark `{branch}` reconcile: {outcome:?}");
            crate::orchestrator::stranded_checkout::observe_default(
                orch, project_id, branch, &outcome,
            )
            .await;
            crate::operator_requests::republish::signal(
                crate::operator_requests::republish::FactsInput::ProjectMain(
                    project_id.to_string(),
                ),
            );
            Ok(())
        }
        Err(error) => {
            log::error!(
                "{ctx}: default bookmark `{branch}` did not reconcile against origin: {error}"
            );
            Err(format!(
                "default bookmark `{branch}` did not reconcile against origin: {error}"
            ))
        }
    }
}

#[doc(hidden)]
pub async fn reconcile_default_advance(
    orch: &Orchestrator,
    project_id: &str,
    default_branch: &str,
) -> Result<(), String> {
    reconcile_default_advance_with_budget(
        orch,
        project_id,
        default_branch,
        orch.automatic_compute_budget.into(),
    )
    .await
}

#[doc(hidden)]
pub async fn reconcile_default_advance_with_budget(
    orch: &Orchestrator,
    project_id: &str,
    default_branch: &str,
    budget: cairn_core_base::jj::ComputeBudget,
) -> Result<(), String> {
    let db = owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| {
            log::warn!(
                "Skipping external advance reconcile for project {project_id}: failed to route owning database: {error}"
            );
            error.to_string()
        })?;
    let Some(repo_path) = load_project_repo_path(&orch.db, project_id).await? else {
        log::debug!("Skipping external advance reconcile: no repo_path for project {project_id}");
        return Ok(());
    };
    let repo_path_path = Path::new(&repo_path);
    // WHY: Git object writes are content-addressed and additive, so the fetch runs outside the jj
    // critical section; jj observes the fetched refs only at the locked import below.
    crate::orchestrator::base_branch_sync::fetch_origin_serialized(
        orch,
        repo_path_path,
        default_branch,
        Some(crate::orchestrator::base_branch_sync::FetchRecord {
            project_id,
            source: crate::orchestrator::base_branch_sync::Source::Fetch,
        }),
    )
    .await?;
    {
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path_path);
        let reservation = orch
            .reserve_branches(
                &store,
                &[default_branch],
                "external base import",
                crate::orchestrator::STORE_LOCK_TIMEOUT,
            )
            .await?;
        let store_guard = orch
            .acquire_jj_store_lock(
                &store,
                crate::orchestrator::StoreLockClass::Background,
                format!("external import on {default_branch}"),
            )
            .await;
        let jj = budget.scope(&jj);
        let _phase = store_guard.phase("git ref import");
        let preserved = crate::orchestrator::branch_recovery::preserved_import_bookmarks(
            orch,
            &store,
            &[default_branch],
            &format!("Importing origin's `{default_branch}`"),
        )
        .await?;
        let jj = jj.preserving_import_bookmarks(preserved);
        store_guard
            .branch_write_permit(
                &db,
                &reservation,
                project_id,
                default_branch,
                crate::orchestrator::BatchAdmission::None,
            )
            .await?;
        let (import_store, import_repo, import_branch) = (
            store.clone(),
            repo_path_path.to_path_buf(),
            default_branch.to_string(),
        );
        orch.bracket_store_mutation(
            store_guard,
            Some(&reservation),
            db.clone(),
            project_id,
            move || {
                cairn_core_base::jj::ensure_store_initialized(&jj, &import_store, &import_repo)
                    .and_then(|()| {
                        cairn_core_base::jj::import_git_with_remote_authority(
                            &jj,
                            &import_store,
                            &import_branch,
                        )
                    })
                    .map_err(|error| format!("importing origin into the store failed: {error}"))
            },
        )
        .await?;
    }
    let bookmark = reconcile_store_default_bookmark_with_budget(
        orch,
        &db,
        project_id,
        repo_path_path,
        default_branch,
        &format!("external advance on {default_branch}"),
        budget,
    )
    .await;
    if bookmark.is_ok() {
        let effective_branch = load_project_default_branch(&db, &orch.config_dir, project_id)
            .await?
            .ok_or_else(|| format!("project {project_id} is gone"))?;
        cairn_checks::main_cadence::spawn(
            &orch.checks_host(),
            project_id.to_string(),
            repo_path.clone(),
            effective_branch.clone(),
            cairn_checks::main_cadence::Trigger::Merge,
        );
        crate::project_services::supervisor::note_base_advance(orch, project_id);
        crate::projects::codemap::note_base_advance(
            orch,
            &db,
            project_id,
            &repo_path,
            &effective_branch,
        )
        .await;
        // WHY: Publication resolves the default bookmark immediately, so notifying before the
        // import and reconcile races it against the previous commit.
        orch.publications().note_base_advance(orch, project_id);
        crate::projects::impact::note_base_advance(orch, project_id, &repo_path, &effective_branch);
        let search = orch.search();
        search.note_base_advance(orch, project_id, &repo_path, &effective_branch);
    }
    bookmark
}

pub(crate) async fn reconcile_base_branch_advance(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<(), String> {
    let db = owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let Some(repo_path) = load_project_repo_path(&orch.db, project_id).await? else {
        return Ok(());
    };
    let repo = Path::new(&repo_path);
    if !project_has_origin(orch, repo) {
        return Ok(());
    }
    let record = crate::orchestrator::base_branch_sync::FetchRecord {
        project_id,
        source: crate::orchestrator::base_branch_sync::Source::Fetch,
    };
    let Some(observed) =
        crate::orchestrator::base_branch_sync::fetch_origin_observation_serialized(
            orch, repo, branch, record,
        )
        .await?
    else {
        log::debug!("origin holds no `{branch}` for project {project_id}; nothing to take");
        return Ok(());
    };
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo);
    let reservation = orch
        .reserve_branches(
            &store,
            &[branch],
            "origin fast-forward",
            crate::orchestrator::STORE_LOCK_TIMEOUT,
        )
        .await?;
    let outcome =
        take_origin_copy(orch, &db, project_id, repo, branch, &observed, &reservation).await?;
    match outcome {
        cairn_core_base::jj::OriginFastForward::Current { .. }
        | cairn_core_base::jj::OriginFastForward::NoBookmark => Ok(()),
        cairn_core_base::jj::OriginFastForward::Superseded { local, remote } => {
            log::debug!(
                "origin's `{branch}` ({remote}) is the store's own publication, since rewritten \
                 to {local}; its next publication replaces it"
            );
            Ok(())
        }
        cairn_core_base::jj::OriginFastForward::Diverged { local, remote } => {
            let reason = format!(
                "origin's `{branch}` ({remote}) and the store's ({local}) each hold commits the \
                 other lacks, so it is not a fast-forward and the store did not take it; \
                 `merge-origin` on the branch's rebase page combines them in one two-parent \
                 merge that rebases, drops and force-pushes nothing"
            );
            notify_on_branch_jobs(
                orch,
                &db,
                project_id,
                branch,
                &build_origin_divergence_note(branch, &local, &remote),
                DeliveryUrgency::Steer,
                &format!("origin-divergence:{project_id}:{branch}:{local}:{remote}"),
            )
            .await;
            Err(reason)
        }
        cairn_core_base::jj::OriginFastForward::Advanced { from, to } => {
            notify_on_branch_jobs(
                orch,
                &db,
                project_id,
                branch,
                &build_origin_fast_forward_note(branch, &from, &to),
                DeliveryUrgency::Passive,
                &format!("origin-fast-forward:{project_id}:{branch}:{to}"),
            )
            .await;
            Ok(())
        }
        cairn_core_base::jj::OriginFastForward::Settled { sides, to } => {
            notify_on_branch_jobs(
                orch,
                &db,
                project_id,
                branch,
                &build_origin_fast_forward_note(branch, &sides.join("` and `"), &to),
                DeliveryUrgency::Passive,
                &format!("origin-fast-forward:{project_id}:{branch}:{to}"),
            )
            .await;
            Ok(())
        }
    }
}

fn short(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

async fn take_origin_copy(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    project_id: &str,
    repo: &Path,
    branch: &str,
    observed: &str,
    reservation: &crate::orchestrator::BranchReservation,
) -> Result<cairn_core_base::jj::OriginFastForward, String> {
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo);
    let guard = orch
        .acquire_jj_store_lock(
            &store,
            crate::orchestrator::StoreLockClass::Background,
            format!("origin fast-forward of {branch}"),
        )
        .await;
    let jj = jj.with_operation_budget(orch.automatic_compute_budget);
    let _phase = guard.phase("fast-forward from origin");
    let preserved = crate::orchestrator::branch_recovery::preserved_import_bookmarks(
        orch,
        &store,
        &[branch],
        &format!("Fast-forwarding `{branch}` from origin"),
    )
    .await?;
    let jj = jj.preserving_import_bookmarks(preserved);
    guard
        .branch_write_permit(
            db,
            reservation,
            project_id,
            branch,
            crate::orchestrator::BatchAdmission::None,
        )
        .await?;
    let (ff_store, ff_repo, ff_branch, ff_observed) = (
        store.clone(),
        repo.to_path_buf(),
        branch.to_string(),
        observed.to_string(),
    );
    let (guard, outcome) = orch
        .bracket_store_mutation(
            guard,
            Some(reservation),
            db.clone(),
            project_id,
            move || {
                cairn_core_base::jj::ensure_store_initialized(&jj, &ff_store, &ff_repo).and_then(
                    |()| {
                        cairn_core_base::jj::fast_forward_branch_from_origin(
                            &jj,
                            &ff_store,
                            &ff_branch,
                            &ff_observed,
                        )
                    },
                )
            },
        )
        .await?;
    if let Some(head) = outcome.settled_head() {
        crate::merge_requests::accepted_head::synchronize_accepted_branch_head(
            orch, db, project_id, branch, head,
        )
        .await
        .map_err(|error| {
            format!("origin's `{branch}` was taken, but recording its PR head failed: {error}")
        })?;
    }
    drop(guard);
    Ok(outcome)
}

pub async fn merge_origin_into_branch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<String, String> {
    let db = owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let repo_path = load_project_repo_path(&orch.db, project_id)
        .await?
        .ok_or_else(|| "Cairn holds no repository path for this project".to_string())?;
    let repo = Path::new(&repo_path);
    if !project_has_origin(orch, repo) {
        return Err(format!(
            "this project has no `origin` remote, so `{branch}` has no origin copy to merge"
        ));
    }
    let observed = crate::orchestrator::base_branch_sync::fetch_origin_observation_serialized(
        orch,
        repo,
        branch,
        crate::orchestrator::base_branch_sync::FetchRecord {
            project_id,
            source: crate::orchestrator::base_branch_sync::Source::Fetch,
        },
    )
    .await?;
    let Some(origin) = observed else {
        return Ok(format!(
            "Origin holds no `{branch}`, so there is nothing to merge; its next publication \
             creates it."
        ));
    };
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo);
    let reservation = orch
        .reserve_branches(
            &store,
            &[branch],
            "merge origin's copy",
            crate::orchestrator::STORE_LOCK_TIMEOUT,
        )
        .await?;
    let plan = {
        let guard = orch
            .acquire_jj_store_lock(
                &store,
                crate::orchestrator::StoreLockClass::Foreground,
                format!("plan the merge of origin's {branch}"),
            )
            .await;
        guard
            .branch_write_permit(
                &db,
                &reservation,
                project_id,
                branch,
                crate::orchestrator::BatchAdmission::None,
            )
            .await?;
        let fence_db = recovery_fence_db(orch, &store).await;
        crate::orchestrator::branch_recovery::refuse_if_fenced(
            &fence_db,
            &store,
            &[branch],
            &format!("Merging origin's `{branch}`"),
        )
        .await?;
        let plan = cairn_core_base::jj::in_place_blocking(|| {
            cairn_core_base::jj::plan_divergence_merge(&jj, &store, branch, &origin, |store_side| {
                format!(
                    "Merge origin's `{branch}` into the store's\n\nThe store's {store_side} and \
                     origin's {origin} each held commits the other lacked. This merge keeps both \
                     and rewrites neither."
                )
            })
        });
        drop(guard);
        plan?
    };
    let (commit, store_side, sides) = match plan {
        cairn_core_base::jj::DivergenceMerge::OriginContainsStore { .. } => {
            drop(reservation);
            let taken =
                crate::orchestrator::base_branch_sync::fast_forward_now(orch, project_id, branch)
                    .await?;
            return Ok(format!(
                "Origin's `{}` already contains every version the store holds, so there is \
                 nothing to merge. {taken}",
                short(&origin)
            ));
        }
        cairn_core_base::jj::DivergenceMerge::StoreContainsOrigin { local } => {
            return Ok(format!(
                "The store's `{}` already contains origin's `{}`, so there is nothing to merge; \
                 the branch's next publication fast-forwards origin to it.",
                short(&local),
                short(&origin)
            ));
        }
        cairn_core_base::jj::DivergenceMerge::Conflicted {
            store: store_side,
            origin,
            paths,
        } => {
            return Err(format!(
                "Merging origin's `{branch}` ({origin}) into the store's ({store_side}) conflicts \
                 in {}, so nothing was written, pushed or moved. Resolve it in a checkout of \
                 the branch: merge origin's commit in, resolve those paths, and commit.",
                paths
                    .iter()
                    .map(|path| format!("`{path}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
        }
        cairn_core_base::jj::DivergenceMerge::Unmergeable { versions } => {
            return Err(format!(
                "`{branch}` has {} versions that neither origin's {origin} nor one another \
                 contain ({}), so no single two-parent merge holds them all. Settle the store's \
                 conflicted name on this page first; nothing was written or moved.",
                versions.len(),
                versions.join(", ")
            ))
        }
        cairn_core_base::jj::DivergenceMerge::Merge {
            commit,
            store: store_side,
            sides,
            ..
        } => (commit, store_side, sides),
    };
    let observation = orch.base_branch_sync.observe();
    let (push_jj, push_store, push_branch, push_origin, push_commit) = (
        jj.clone(),
        store.clone(),
        branch.to_string(),
        origin.clone(),
        commit.clone(),
    );
    tokio::task::spawn_blocking(move || {
        cairn_core_base::jj::push_divergence_merge_unrecorded(
            &push_jj,
            &push_store,
            &push_branch,
            &sides,
            &push_origin,
            &push_commit,
        )
    })
    .await
    .map_err(|error| format!("the merge push worker did not finish: {error}"))?
    .map_err(|error| match error {
        cairn_core_base::jj::LeasedPushError::TargetMoved { observed, .. } => format!(
            "Origin's `{branch}` moved to {} after it was read as {origin}, so the merge {commit} \
             was not pushed and nothing moved. Ask again to merge its new copy.",
            observed.as_deref().unwrap_or("<absent>")
        ),
        error => format!("The merge {commit} of `{branch}` was not pushed: {error}"),
    })?;
    crate::orchestrator::base_branch_sync::record_publication(
        orch,
        &store,
        branch,
        &commit,
        observation,
    )
    .await;
    let taken = take_origin_copy(orch, &db, project_id, repo, branch, &commit, &reservation).await;
    let pushed = format!(
        "Merged origin's `{branch}` `{}` into the store's `{}` as `{}` (first parent the \
         store's, second origin's), and pushed it to origin as a fast-forward of `{}`. Nothing \
         was rebased, dropped or force-pushed.",
        short(&origin),
        short(&store_side),
        short(&commit),
        short(&origin)
    );
    match taken {
        Ok(
            cairn_core_base::jj::OriginFastForward::Advanced { .. }
            | cairn_core_base::jj::OriginFastForward::Settled { .. }
            | cairn_core_base::jj::OriginFastForward::Current { .. },
        ) => Ok(format!(
            "{pushed} The store fast-forwarded to it, so the store and origin now agree."
        )),
        Ok(other) => Ok(format!(
            "{pushed} The store did not take it ({other:?}); the next poll of origin retries the \
             fast-forward."
        )),
        Err(error) => Ok(format!(
            "{pushed} The store did not take it yet ({error}); the next poll of origin retries \
             the fast-forward."
        )),
    }
}

pub async fn merge_pr_head_into_round(
    orch: &Orchestrator,
    project_id: &str,
    job_id: &str,
    branch: &str,
    contribution: &crate::models::ContributionTarget,
) -> Result<String, String> {
    let db = owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let execution_id = crate::execution::contribution_branch::job_execution(&db, job_id)
        .await?
        .ok_or_else(|| format!("job {job_id} belongs to no execution; nothing was merged"))?;
    round_stands(&db, contribution, &execution_id).await?;
    let repo_path = load_project_repo_path(&orch.db, project_id)
        .await?
        .ok_or_else(|| "Cairn holds no repository path for this project".to_string())?;
    let checkout = std::path::PathBuf::from(&repo_path);
    let origin = tokio::task::spawn_blocking(move || {
        crate::github::cli::OriginRepo::of_checkout(&checkout).map(|origin| origin.full_name())
    })
    .await
    .map_err(|error| format!("the origin lookup worker did not finish: {error}"))??;
    if !origin.eq_ignore_ascii_case(&contribution.head_repository) {
        return Err(format!(
            "origin is now {origin}, not {}, the head repository of {}; nothing was fetched or \
             merged",
            contribution.head_repository,
            contribution.display()
        ));
    }
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
    let observation = format!(
        "{}-merge-{}",
        contribution.contribution_id,
        uuid::Uuid::new_v4().simple()
    );
    let (fetch_store, fetch_id, fetch_ref) = (
        store.clone(),
        observation.clone(),
        contribution.head_ref.clone(),
    );
    let fetched =
        crate::orchestrator::base_branch_sync::with_fetch_lock(orch, &store, || async move {
            tokio::task::spawn_blocking(move || {
                cairn_core_base::jj::fetch_contribution_observation(
                    &fetch_store,
                    &fetch_id,
                    &fetch_ref,
                )
            })
            .await
            .map_err(|error| format!("the fork fetch worker did not finish: {error}"))?
        })
        .await;
    let answer = match fetched {
        Err(error) => Err(format!("{error}; nothing was merged")),
        Ok(None) => Err(format!(
            "origin no longer has `{}`, so there is nothing to merge; nothing was written",
            contribution.head_ref
        )),
        Ok(Some(tip)) => {
            merge_observed_pr_head(
                orch,
                &db,
                project_id,
                &execution_id,
                &store,
                branch,
                contribution,
                &tip,
            )
            .await
        }
    };
    let (cleanup_store, cleanup_id) = (store.clone(), observation);
    match tokio::task::spawn_blocking(move || {
        cairn_core_base::jj::delete_contribution_observation(&cleanup_store, &cleanup_id)
    })
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(error)) => log::warn!(
            "the observation of {} was not deleted: {error}",
            contribution.display()
        ),
        Err(error) => log::warn!(
            "the observation cleanup of {} did not finish: {error}",
            contribution.display()
        ),
    }
    answer
}

async fn round_stands(
    db: &LocalDb,
    contribution: &crate::models::ContributionTarget,
    execution_id: &str,
) -> Result<(), String> {
    use cairn_db::storage::upstream_contributions::{round_standing, RoundStanding};
    let standing = round_standing(
        db,
        &contribution.contribution_id,
        execution_id,
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map_err(|error| error.to_string())?;
    if matches!(standing, RoundStanding::Live) {
        Ok(())
    } else {
        Err(format!(
            "this round's execution {execution_id} no longer stewards {}, so nothing was merged \
             or moved",
            contribution.display()
        ))
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub static BEFORE_ROUND_INSTALL: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>> =
    std::sync::Mutex::new(None);

#[allow(clippy::too_many_arguments)]
async fn merge_observed_pr_head(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    project_id: &str,
    execution_id: &str,
    store: &Path,
    branch: &str,
    contribution: &crate::models::ContributionTarget,
    tip: &str,
) -> Result<String, String> {
    let head_ref = contribution.head_ref.as_str();
    let origin_name = contribution.head_repository.as_str();
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let reservation = orch
        .reserve_branches(
            store,
            &[branch],
            "merge the stewarded PR's head",
            crate::orchestrator::STORE_LOCK_TIMEOUT,
        )
        .await?;
    let plan = {
        let guard = orch
            .acquire_jj_store_lock(
                store,
                crate::orchestrator::StoreLockClass::Foreground,
                format!("plan the merge of origin's {head_ref} into {branch}"),
            )
            .await;
        guard
            .branch_write_permit(
                db,
                &reservation,
                project_id,
                branch,
                crate::orchestrator::BatchAdmission::None,
            )
            .await?;
        let fence_db = recovery_fence_db(orch, store).await;
        crate::orchestrator::branch_recovery::refuse_if_fenced(
            &fence_db,
            store,
            &[branch],
            &format!("Merging origin's `{head_ref}`"),
        )
        .await?;
        let plan = cairn_core_base::jj::in_place_blocking(|| {
            cairn_core_base::jj::plan_divergence_merge(&jj, store, branch, tip, |round| {
                format!(
                    "Merge {origin_name}'s {head_ref} ({}) into this round\n\nThe round's {round} \
                     and {origin_name}'s {head_ref} at {tip} each held commits the other lacked. \
                     This merge keeps both and rewrites neither.",
                    short(tip)
                )
            })
        });
        drop(guard);
        plan?
    };
    let (expected, target, merged) = match plan {
        cairn_core_base::jj::DivergenceMerge::StoreContainsOrigin { local } => {
            return Ok(format!(
                "This round's `{}` already contains origin's `{head_ref}` at `{}`, so there is \
                 nothing to merge; file `update` once its head is approved.",
                short(&local),
                short(tip)
            ));
        }
        cairn_core_base::jj::DivergenceMerge::OriginContainsStore { sides } => {
            let [local] = sides.as_slice() else {
                return Err(conflicted_round(branch, &sides));
            };
            (local.clone(), tip.to_string(), false)
        }
        cairn_core_base::jj::DivergenceMerge::Conflicted {
            store: round,
            paths,
            ..
        } => {
            return Err(format!(
                "Merging origin's `{head_ref}` ({}) into this round's {} conflicts in {}, so \
                 nothing was written, pushed or moved. Cairn writes only a clean merge, and a \
                 merge made by hand in a checkout is published as one ordinary commit, which \
                 still would not descend from origin's tip. Either change this round so it no \
                 longer touches those paths differently from origin and run `merge-origin` \
                 again, or end this round without filing `update`: the next round adopts \
                 origin's new tip and redoes the work on it.",
                short(tip),
                short(&round),
                paths
                    .iter()
                    .map(|path| format!("`{path}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        cairn_core_base::jj::DivergenceMerge::Unmergeable { versions } => {
            return Err(conflicted_round(branch, &versions));
        }
        cairn_core_base::jj::DivergenceMerge::Merge {
            commit,
            store: round,
            sides,
            ..
        } => {
            if sides.as_slice() != [round.clone()] {
                return Err(conflicted_round(branch, &sides));
            }
            (round, commit, true)
        }
    };
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(hook) = BEFORE_ROUND_INSTALL.lock().unwrap().take() {
        hook();
    }
    {
        let guard = orch
            .acquire_jj_store_lock(
                store,
                crate::orchestrator::StoreLockClass::Foreground,
                format!("move {branch} to origin's {head_ref}"),
            )
            .await;
        guard
            .branch_write_permit(
                db,
                &reservation,
                project_id,
                branch,
                crate::orchestrator::BatchAdmission::None,
            )
            .await?;
        round_stands(db, contribution, execution_id).await?;
        let (move_jj, move_store, move_branch, move_expected, move_target, move_tip) = (
            jj.clone(),
            store.to_path_buf(),
            branch.to_string(),
            expected.clone(),
            target.clone(),
            tip.to_string(),
        );
        let (guard, ()) = orch
            .bracket_store_mutation(
                guard,
                Some(&reservation),
                db.clone(),
                project_id,
                move || {
                    cairn_core_base::jj::advance_local_bookmark(
                        &move_jj,
                        &move_store,
                        &move_branch,
                        &move_expected,
                        &move_target,
                        &[&move_tip],
                    )
                },
            )
            .await
            .map_err(|error| format!("{error}; nothing was moved or pushed"))?;
        drop(guard);
    }
    drop(reservation);
    if tokio::time::timeout(
        std::time::Duration::from_secs(30),
        refresh_residencies_for_branch(orch, db, project_id, branch, &target),
    )
    .await
    .is_err()
    {
        log::warn!("refreshing `{branch}`'s checkouts to {target} did not finish in 30s");
    }
    if !merged {
        return Ok(format!(
            "Origin's `{head_ref}` `{}` already contained this round's `{}`, so the round now \
             equals origin's tip and has nothing to push. Nothing was rebased, dropped or \
             pushed.",
            short(tip),
            short(&expected)
        ));
    }
    let reviewer = crate::execution::review_verdicts::round_reviewer(db, execution_id, branch)
        .await
        .ok()
        .flatten();
    let key = db
        .query_opt_text(
            "SELECT key FROM projects WHERE id = ?1",
            (project_id.to_string(),),
        )
        .await
        .ok()
        .flatten();
    let beyond = key
        .map(|key| {
            format!(
                " (what the round adds beyond origin's tip is \
                 cairn://p/{key}/vcs/diff?from={tip}&to={target})"
            )
        })
        .unwrap_or_default();
    let review = match reviewer {
        Some(reviewer) => format!(
            "message {reviewer} for a review of `{}`{beyond}",
            short(&target)
        ),
        None => format!("have the round's review read `{}`{beyond}", short(&target)),
    };
    Ok(format!(
        "Merged origin's `{head_ref}` `{}` into this round's `{}` as `{}` (first parent the \
         round's, second origin's). Nothing was rebased, dropped or pushed; origin is unchanged \
         and moves only when the operator accepts `update`. The head your review approved is no \
         longer the head: {review}, then file `update`.",
        short(tip),
        short(&expected),
        short(&target)
    ))
}

fn conflicted_round(branch: &str, versions: &[String]) -> String {
    format!(
        "`{branch}` holds several versions in the store ({}), so no single merge into it is \
         defined. Settle the store's conflicted name on this page first; nothing was written or \
         moved.",
        versions.join(", ")
    )
}

#[doc(hidden)]
pub async fn notify_on_branch_jobs(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    note: &str,
    urgency: DeliveryUrgency,
    key: &str,
) {
    let jobs = match load_on_branch_jobs(db, project_id, branch).await {
        Ok(jobs) => jobs,
        Err(error) => {
            log::warn!("could not load the jobs on `{branch}` to notify: {error}");
            return;
        }
    };
    for job in branch_owners(&jobs) {
        let Some(run_id) = latest_run_for_job(db, &job.id) else {
            continue;
        };
        let notices = crate::resource_notices::render_for_job(orch, db, &job.id).await;
        let note = format!("{note}\n{notices}");
        if let Err(error) =
            queue_system_direct_once(orch, &run_id, &note, urgency, &format!("{key}:{run_id}"))
        {
            log::warn!("could not notify job {} about `{branch}`: {error}", job.id);
        }
    }
}

fn build_origin_fast_forward_note(branch: &str, from: &str, to: &str) -> String {
    format!(
        "[Branch update] Your branch `{branch}` advanced on origin outside Cairn (a pull request \
         into it merged in GitHub, or a push), from `{from}` to `{to}`. The store fast-forwarded \
         to it. Work cut from this branch remains at its literal head until its next commit, \
         requested check/run capture, or merge prepares it. A clean advance is not a green build."
    )
}

fn build_origin_divergence_note(branch: &str, local: &str, remote: &str) -> String {
    format!(
        "⛔ [Branch update] Origin's `{branch}` is at `{remote}`, which the store's `{local}` \
         does not contain, and it does not contain the store's either: each side holds commits \
         the other lacks. The store will not move your branch sideways, so it stays at \
         `{local}`, and publishing it is refused until the two agree. The remedy that loses \
         nothing is one two-parent merge of both, pushed to origin as a fast-forward and then \
         taken into the store, with nothing rebased or force-pushed:\n\n```\nwrite({{changes:[{{target:\"cairn:~/rebase\",mode:\"patch\",payload:{{action:\"merge-origin\"}}}}]}})\n```\n\nIt refuses, naming the paths, if the two change the same lines. `cairn:~/rebase` shows \
         both commits."
    )
}

pub(crate) async fn reconcile_startup_remote_default_advances(orch: &Orchestrator) {
    let projects = match load_projects_for_default_reconcile(orch).await {
        Ok(projects) => projects,
        Err(error) => {
            log::warn!("startup default-advance catch-up: failed to load projects: {error}");
            return;
        }
    };
    for (db, project) in projects {
        if !project_has_origin(orch, Path::new(&project.repo_path)) {
            log::debug!(
                "startup default-advance catch-up: skipping project {} with no origin remote",
                project.id
            );
            continue;
        }
        if let Err(error) = reconcile_startup_remote_default_advance(orch, &db, &project).await {
            log::warn!(
                "startup default-advance catch-up for project {} failed: {error}",
                project.id
            );
        }
    }
}

async fn reconcile_startup_remote_default_advance(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    project: &DefaultReconcileProject,
) -> Result<(), String> {
    let repo_path = Path::new(&project.repo_path);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path);
    let ctx = format!("startup remote advance on {}", project.default_branch);
    {
        let _store_guard = orch
            .acquire_jj_store_lock(
                &store,
                crate::orchestrator::StoreLockClass::Background,
                format!(
                    "startup remote advance snapshot on {}",
                    project.default_branch
                ),
            )
            .await;
        let jj = jj.with_operation_budget(orch.automatic_compute_budget);
        let (import_jj, import_store, import_repo, default_branch) = (
            jj.clone(),
            store.clone(),
            repo_path.to_path_buf(),
            project.default_branch.clone(),
        );
        let imported = orch
            .bracket_store_mutation(_store_guard, None, db.clone(), &project.id, move || {
                cairn_core_base::jj::ensure_project_store_with_default(
                    &import_jj,
                    &import_store,
                    &import_repo,
                    Some(&default_branch),
                )
            })
            .await;
        if let Err(error) = imported {
            log::warn!("{ctx}: ensure store failed: {error}");
            return Ok(());
        }
    }

    if let Err(error) = crate::orchestrator::base_branch_sync::fetch_origin_serialized(
        orch,
        repo_path,
        &project.default_branch,
        Some(crate::orchestrator::base_branch_sync::FetchRecord {
            project_id: &project.id,
            source: crate::orchestrator::base_branch_sync::Source::Startup,
        }),
    )
    .await
    {
        log::warn!("{ctx}: git fetch origin failed: {error}");
        return Ok(());
    }

    let _ = reconcile_store_default_bookmark(
        orch,
        db,
        &project.id,
        repo_path,
        &project.default_branch,
        &ctx,
    )
    .await;
    Ok(())
}

#[doc(hidden)]
pub fn project_has_origin(orch: &Orchestrator, repo_path: &Path) -> bool {
    orch.services
        .git
        .remote_get_url(repo_path)
        .ok()
        .is_some_and(|url| !url.trim().is_empty())
}

#[doc(hidden)]
pub async fn supervised_sweep_pass<F>(pass: F) -> Result<(), String>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    cairn_common::task::spawn(pass)
        .await
        .map_err(|error| format!("sweep pass did not complete: {error}"))
}

pub(super) async fn retry_pending_materializations(orch: &Orchestrator, db: &LocalDb) {
    let pending = match load_pending_materializations(db).await {
        Ok(pending) => pending,
        Err(error) => {
            log::warn!("could not enumerate pending marker materializations: {error}");
            return;
        }
    };
    for (intent_id, bookmark) in pending {
        let session =
            match crate::orchestrator::conflict_session::load_active_session(db, &bookmark).await {
                Ok(Some(session)) if session.intent_id == intent_id => session,
                Ok(_) => continue,
                Err(error) => {
                    log::warn!("could not reload pending session for {bookmark}: {error}");
                    continue;
                }
            };
        if session.intent_id != intent_id || session.marker_state != MarkerState::Pending {
            continue;
        }
        let diagnostic = cairn_core_base::jj::ConflictDiagnostic {
            base: session.base.clone(),
            ours: session.ours.clone(),
            theirs: session.theirs.clone(),
            conflicted_tip: session.conflicted_tip.clone(),
            condition: cairn_core_base::jj::ConflictCondition::from_stored(&session.condition),
            validation: None,
            heal_refusal: session
                .heal_refusal
                .as_ref()
                .map(|recorded| recorded.refusal.clone()),
            incoming: session
                .files
                .iter()
                .filter(|file| file.is_conflicting())
                .map(|file| cairn_core_base::jj::IncomingFile {
                    path: file.path.clone(),
                    status: file.status.clone(),
                    classification: cairn_core_base::jj::IncomingClassification::Conflicting,
                })
                .collect(),
            scaffolding: None,
        };
        let (state, marker_diagnostic, dispositions) =
            materialize_markers_for_branch(orch, db, &session.project_id, &bookmark, &diagnostic)
                .await;
        if let Err(error) = record_marker_state(
            db,
            &intent_id,
            &bookmark,
            state,
            marker_diagnostic.as_deref(),
            &dispositions,
        )
        .await
        {
            log::warn!("could not record retried marker state for {bookmark}: {error}");
        }
    }
}

async fn load_pending_materializations(db: &LocalDb) -> Result<Vec<(String, String)>, String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT intent_id, bookmark FROM jj_reconcile_items
                     WHERE marker_state = 'pending' AND resolution_state = 'open'",
                    (),
                )
                .await?;
            let mut pending = Vec::new();
            while let Some(row) = rows.next().await? {
                pending.push((row.text(0)?, row.text(1)?));
            }
            Ok(pending)
        })
    })
    .await
    .map_err(|error| format!("load pending materializations: {error}"))
}

struct ReconcileItemUpdate<'a> {
    intent_id: &'a str,
    bookmark: &'a str,
    observed_tip: Option<&'a str>,
    status: &'a str,
    failure_kind: Option<&'a str>,
    outcome_kind: Option<&'a str>,
    fingerprint: Option<&'a str>,
    diagnostic: Option<&'a str>,
}

async fn persist_reconcile_item(db: &LocalDb, item: ReconcileItemUpdate<'_>) -> Result<(), String> {
    db.execute(
        "INSERT INTO jj_reconcile_items
         (intent_id, bookmark, observed_tip, status, failure_kind,
          outcome_kind, suppression_fingerprint, last_diagnostic, attempt_count, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, ?9)
         ON CONFLICT(intent_id, bookmark) DO UPDATE SET
           observed_tip = excluded.observed_tip,
           status = excluded.status,
           failure_kind = excluded.failure_kind,
           outcome_kind = excluded.outcome_kind,
           suppression_fingerprint = excluded.suppression_fingerprint,
           last_diagnostic = excluded.last_diagnostic,
           attempt_count = jj_reconcile_items.attempt_count + 1,
           updated_at = excluded.updated_at",
        params![
            item.intent_id,
            item.bookmark,
            item.observed_tip,
            item.status,
            item.failure_kind,
            item.outcome_kind,
            item.fingerprint,
            item.diagnostic,
            chrono::Utc::now().timestamp()
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("persist reconcile item progress: {error}"))
}

// WHY: A plain write, deliberately not a compare-and-swap: jobs.base_commit is an archival record
// that every reader derives live from the store, and racing reconciles already ended with the later
// writer's value.
#[doc(hidden)]
pub async fn advance_sibling_durable_base(
    db: &LocalDb,
    sibling: &SiblingJob,
    new_base: &str,
) -> Result<(), String> {
    if sibling.base_commit.as_deref() == Some(new_base) {
        return Ok(());
    }
    let changed = db
        .execute(
            "UPDATE jobs SET base_commit = ?2, updated_at = ?3 WHERE id = ?1",
            params![
                sibling.id.as_str(),
                new_base,
                chrono::Utc::now().timestamp()
            ],
        )
        .await
        .map_err(|error| {
            format!(
                "record durable base coordinate for job {}: {error}",
                sibling.id
            )
        })?;
    if changed == 0 {
        log::debug!(
            "jj reconcile: job {} no longer exists; its durable base record was not updated to \
             {new_base}",
            sibling.id
        );
    }
    Ok(())
}

const MAX_LISTED_INCOMING: usize = 40;

fn render_incoming_group(label: &str, paths: &[String]) -> String {
    if paths.is_empty() {
        return String::new();
    }
    let listed: Vec<&str> = paths
        .iter()
        .take(MAX_LISTED_INCOMING)
        .map(String::as_str)
        .collect();
    let elided = paths.len().saturating_sub(listed.len());
    let more = if elided > 0 {
        format!(" (and {elided} more)")
    } else {
        String::new()
    };
    format!("\n{label} ({}): {}{more}", paths.len(), listed.join(", "))
}

fn marker_guidance(
    state: MarkerState,
    condition: cairn_core_base::jj::ConflictCondition,
) -> &'static str {
    let drift = condition == cairn_core_base::jj::ConflictCondition::BaseDrift;
    if condition == cairn_core_base::jj::ConflictCondition::HealRefused {
        return "\nThere are no conflict markers in your checkout, and nothing in it to edit: your \
                content resolution is complete.";
    }
    match state {
        MarkerState::Materialized if drift => {
            "\nAny marker-bearing file in your checkout is scaffolding from this diagnostic, not \
             work to do: the two sides already agree. Request the replay above."
        }
        MarkerState::Materialized => {
            "\nConflict markers have been written into your checkout for the conflicting files \
             above. Resolve them with ordinary file writes; a file still containing marker syntax \
             cannot be committed, so nothing half-resolved can reach history."
        }
        MarkerState::Pending => {
            "\nMarkers were requested but are NOT confirmed present yet, so do not go looking for \
             them. Read both sides of the merge through `cairn:~/rebase` instead; it says so when \
             they land."
        }
        _ if drift => {
            "\nThere are no conflict markers in your checkout, and there is nothing to merge into \
             one. `cairn:~/rebase` carries the coordinates if you want to confirm that for \
             yourself."
        }
        _ => {
            "\nThere are no conflict markers in your checkout. Read both sides of the merge \
             through `cairn:~/rebase` and write the merged result yourself."
        }
    }
}

const REQUEST_THE_REPLAY: &str = "then request the replay on `cairn:~/rebase`";

fn content_conflict_guidance() -> String {
    format!(
        "\nThis is a CONTENT CONFLICT: the two sides genuinely disagree, and your branch has NOT \
         moved onto the new base. Open the session at `cairn:~/rebase`: it lists each conflicting \
         file with both sides' commits, and `cairn:~/rebase?view=merged` shows the two sides \
         merged. Write the merged result of each conflicting file with ordinary edits and commit \
         it on your branch with a normal `commit_msg`, {REQUEST_THE_REPLAY} and follow the \
         resolution that page states; the commit alone does not move your branch. Request \
         `resolution:\"take-committed-tip\"` only when your committed version of every \
         conflicting file already contains the base's side; the page checks that by content and \
         names any file that falls short. Pull the clean-on-retry files across too if your \
         resolution depends on them — they are part of the same coordinated change and your \
         branch will not compile without them. Never rebase or force-push by hand."
    )
}

fn scaffolding_guidance(
    refusal: &cairn_core_base::jj::ScaffoldingRefusal,
    ours: Option<&str>,
) -> String {
    let tip = ours.map(|ours| format!(" {ours}")).unwrap_or_default();
    format!(
        "\nThis replay was WITHHELD BEFORE PUBLICATION. The attempted commit {} carries jj \
         conflict scaffolding ({}), and a tree like that cannot be materialized on any machine. \
         It was never exported: your branch and its git ref stay on your last clean tip{tip}, \
         and a `/rebase` session is open for this conflict at `cairn:~/rebase`. Read both versions \
         of the affected files through that session, commit any \
         merged result your work needs with ordinary edits, {REQUEST_THE_REPLAY}. Never \
         rebase or force-push by hand. If a replay meets the same refusal, the branch needs an \
         operator to repair it in the store.",
        refusal.commit,
        refusal.entries.join(", ")
    )
}

fn append_conflict_diagnostic(
    note: &str,
    diagnostic: Option<&cairn_core_base::jj::ConflictDiagnostic>,
    marker_state: MarkerState,
) -> String {
    let Some(diagnostic) = diagnostic else {
        return note.to_string();
    };
    let conflicting = diagnostic.conflicting_paths();
    let clean = diagnostic.clean_on_retry_paths();

    let coordinates = match (
        diagnostic.base.as_deref(),
        diagnostic.ours.as_deref(),
        diagnostic.theirs.as_deref(),
    ) {
        (Some(base), Some(ours), Some(theirs)) => format!(
            "\nThree-way coordinates — base {base}, yours {ours}, incoming {theirs}. These are \
             immutable commits: read any file as of either side with `?branch=<commit>` to see \
             both versions without reconstructing them by hand."
        ),
        _ => String::new(),
    };

    let guidance = match (&diagnostic.scaffolding, diagnostic.condition) {
        (Some(refusal), _) => scaffolding_guidance(refusal, diagnostic.ours.as_deref()),
        (None, cairn_core_base::jj::ConflictCondition::ContentConflict) => content_conflict_guidance(),
        (None, cairn_core_base::jj::ConflictCondition::BaseDrift) => {
            "\nThis is BASE DRIFT, not a content conflict: every conflicting file is already \
             byte-identical between your branch and the new base, so there is nothing to merge and \
             editing will not clear it. What is stale is your branch's ANCESTRY, and you cannot \
             repair that from here — your checkout is a plain git worktree whose refs are \
             downstream exports of the runner's private jj store, so no local ref move survives. \
             Ask the store to replay your branch instead: \
             write({changes:[{target:\"cairn:~/rebase\",mode:\"patch\",payload:{action:\"replay\"}}]})."
                .to_string()
        }
        (None, cairn_core_base::jj::ConflictCondition::Unparseable) => {
            unparseable_guidance(diagnostic.validation.as_ref())
        }
        (None, cairn_core_base::jj::ConflictCondition::Duplicated) => {
            duplicated_guidance(diagnostic.validation.as_ref())
        }
        (None, cairn_core_base::jj::ConflictCondition::HealRefused) => format!(
            "\n{} Your content resolution stands and your branch is unchanged; editing files \
             cannot change this.\n\n{}",
            diagnostic
                .heal_refusal
                .as_ref()
                .map(crate::orchestrator::conflict_session::heal_refused_condition)
                .unwrap_or_else(|| "Condition: ancestry heal refused.".to_string()),
            replay_cost::merge_catch_up_exit()
        ),
    };
    let conflicting_label = if diagnostic.scaffolding.is_some() {
        "Affected files in the replay withheld for conflict scaffolding"
    } else if diagnostic.condition == cairn_core_base::jj::ConflictCondition::Unparseable {
        "Changed on both sides, merged by jj into files that do not parse"
    } else if diagnostic.condition == cairn_core_base::jj::ConflictCondition::Duplicated {
        "Changed on both sides, merged by jj into files that repeat a block"
    } else if diagnostic.condition == cairn_core_base::jj::ConflictCondition::HealRefused {
        "Files your committed resolution placed, already resolved"
    } else {
        "Conflicting files, yours to merge"
    };

    format!(
        "{note}{}{}{coordinates}{guidance}{}\nThe complete session — both sides of the merge as \
         browsable patches, the whole incoming file set, and the sanctioned replay action — is at \
         `cairn:~/rebase`.",
        render_incoming_group(conflicting_label, &conflicting),
        render_incoming_group("Also arriving with this change, cleanly on retry", &clean),
        marker_guidance(marker_state, diagnostic.condition),
    )
}

fn unparseable_guidance(refusal: Option<&cairn_core_base::jj::ValidationRefusal>) -> String {
    let failures = refusal
        .map(|refusal| {
            format!(
                "\n{}",
                cairn_core_base::jj::render_failures(&refusal.failures)
            )
        })
        .unwrap_or_default();
    format!(
        "\nThis replay MERGED WITHOUT A RECORDED CONFLICT INTO FILES THAT DO NOT PARSE: each side \
         parsed on its own and the line merge of the two did not, so the replay was rolled back \
         and your branch is still on its old base. The parser's first error in each file:{failures}\n\
         Read both versions of each file, write the merged result with ordinary edits (usually a \
         list closed twice or an entry left outside its brackets), commit it on your branch, \
         {REQUEST_THE_REPLAY}; that replay is checked the same way. Never rebase or force-push by \
         hand."
    )
}

fn duplicated_guidance(refusal: Option<&cairn_core_base::jj::ValidationRefusal>) -> String {
    let findings = refusal
        .map(|refusal| {
            format!(
                "\n{}",
                cairn_core_base::jj::render_failures(&refusal.failures)
            )
        })
        .unwrap_or_default();
    format!(
        "\nThis merge was REFUSED BECAUSE IT REPEATS CONTENT YOUR BRANCH ALREADY HOLDS: your \
         branch carries base content without the base as a parent (a content merge committed \
         as one commit), so the merge was judged against your original fork, and no later \
         version of these files on the base merged without the repeat. Your branch is unchanged. \
         The first repeated block in each file:{findings}\n\
         If your committed version of each file already holds what the base added, request the \
         replay with `resolution:\"take-committed-tip\"`; otherwise write the merged file with \
         ordinary edits, commit it on your branch, {REQUEST_THE_REPLAY}. Never rebase or \
         force-push by hand. Use `Integrates: <full base commit>` only on a commit that brings \
         in the entire base, including changes outside the conflicts. Leave it out when editing \
         only the conflicting files."
    )
}

async fn load_merged_job_for_owner(
    db: &LocalDb,
    owner_id: &str,
) -> Result<Option<MergedJob>, String> {
    if let Some(job) = load_job_by_id(db, owner_id).await? {
        return Ok(Some(job));
    }

    let Some(action_run) = load_action_run_pr_owner(db, owner_id).await? else {
        return Ok(None);
    };

    if let Some(parent_job_id) = action_run.parent_job_id.as_deref() {
        if let Some(job) = load_job_by_id(db, parent_job_id).await? {
            if job.base_branch.is_some() {
                return Ok(Some(job));
            }
        }
    }

    if let Some(job) =
        find_context_source_job(db, &action_run.execution_id, &action_run.recipe_node_id).await?
    {
        return Ok(Some(job));
    }

    latest_complete_implementation_job(db, &action_run.execution_id).await
}

#[derive(Debug)]
struct ActionRunOwner {
    execution_id: String,
    recipe_node_id: String,
    parent_job_id: Option<String>,
}

async fn load_job_by_id(db: &LocalDb, job_id: &str) -> Result<Option<MergedJob>, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move { load_job_by_id_conn(conn, &job_id).await })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn load_job_by_id_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<MergedJob>> {
    let mut rows = conn
        .query(
            "SELECT id, project_id, issue_id, branch, base_branch
             FROM jobs
             WHERE id = ?1",
            params![job_id],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| {
            Ok(MergedJob {
                id: row.text(0)?,
                project_id: row.text(1)?,
                branch: row.opt_text(3)?,
                base_branch: row.opt_text(4)?,
            })
        })
        .transpose()
}

async fn load_action_run_pr_owner(
    db: &LocalDb,
    owner_id: &str,
) -> Result<Option<ActionRunOwner>, String> {
    let owner_id = owner_id.to_string();
    db.read(|conn| {
        let owner_id = owner_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT execution_id, recipe_node_id, parent_job_id
                         FROM action_runs
                         WHERE id = ?1",
                    params![owner_id.as_str()],
                )
                .await?;
            rows.next()
                .await?
                .map(|row| {
                    Ok(ActionRunOwner {
                        execution_id: row.text(0)?,
                        recipe_node_id: row.text(1)?,
                        parent_job_id: row.opt_text(2)?,
                    })
                })
                .transpose()
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn find_context_source_job(
    db: &LocalDb,
    execution_id: &str,
    pr_node_id: &str,
) -> Result<Option<MergedJob>, String> {
    let execution_id = execution_id.to_string();
    let pr_node_id = pr_node_id.to_string();
    db.read(|conn| {
        let execution_id = execution_id.clone();
        let pr_node_id = pr_node_id.clone();
        Box::pin(async move {
            let snapshot = load_execution_snapshot_conn(conn, &execution_id).await?;
            for edge in snapshot.recipe.edges.iter().filter(|edge| {
                edge.edge_type.to_string() == "context" && edge.target_node_id == pr_node_id
            }) {
                let mut rows = conn
                    .query(
                        "SELECT id, project_id, issue_id, branch, base_branch
                             FROM jobs
                             WHERE execution_id = ?1
                               AND recipe_node_id = ?2
                               AND branch IS NOT NULL
                               AND status <> 'cancelled'
                             ORDER BY created_at DESC
                             LIMIT 1",
                        params![execution_id.as_str(), edge.source_node_id.as_str()],
                    )
                    .await?;
                if let Some(row) = rows.next().await? {
                    return Ok(Some(MergedJob {
                        id: row.text(0)?,
                        project_id: row.text(1)?,
                        branch: row.opt_text(3)?,
                        base_branch: row.opt_text(4)?,
                    }));
                }
            }
            Ok(None)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn latest_complete_implementation_job(
    db: &LocalDb,
    execution_id: &str,
) -> Result<Option<MergedJob>, String> {
    let execution_id = execution_id.to_string();
    db.read(|conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, project_id, issue_id, branch, base_branch
                         FROM jobs
                         WHERE execution_id = ?1
                           AND branch IS NOT NULL
                           AND status = 'complete'
                         ORDER BY completed_at DESC, updated_at DESC
                         LIMIT 1",
                    params![execution_id.as_str()],
                )
                .await?;
            rows.next()
                .await?
                .map(|row| {
                    Ok(MergedJob {
                        id: row.text(0)?,
                        project_id: row.text(1)?,
                        branch: row.opt_text(3)?,
                        base_branch: row.opt_text(4)?,
                    })
                })
                .transpose()
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn load_execution_snapshot_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<ExecutionSnapshot> {
    let mut rows = conn
        .query(
            "SELECT snapshot FROM executions WHERE id = ?1",
            params![execution_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Err(DbError::Row("execution not found".to_string()));
    };
    let Some(snapshot_json) = row.opt_text(0)? else {
        return Err(DbError::Row("execution has no snapshot".to_string()));
    };
    crate::config::snapshot_migrate::load_conn(conn, execution_id, &snapshot_json).await
}

const DELEGATOR_ON_BRANCH_JOIN: &str = "LEFT JOIN jobs delegator
             ON delegator.id = j.parent_job_id
            AND delegator.project_id = j.project_id
            AND delegator.branch = j.branch";

const OWNS_BRANCH: &str = "(delegator.id IS NULL)";

pub async fn repoint_children_of_merged_branch(
    db: &LocalDb,
    _guard: &crate::orchestrator::JjStoreGuard,
    project_id: &str,
    merged_branch: &str,
    new_base: &str,
) -> Result<(), String> {
    let now = chrono::Utc::now().timestamp();
    let jobs_sql = format!(
        "UPDATE jobs SET base_branch = ?3, updated_at = ?4
          WHERE id IN (
            SELECT j.id FROM jobs j
             WHERE j.project_id = ?1 AND j.base_branch = ?2 AND {LIVE_JOB_PREDICATE}
          )"
    );
    let project = project_id.to_string();
    let merged = merged_branch.to_string();
    let base = new_base.to_string();
    // WHY: SQL only, because LocalDb may retry this transaction; the caller's store guard
    // serializes it with bookmark publication.
    let (jobs, pull_requests) = db
        .write(move |conn| {
            let (project, merged, base, jobs_sql) = (
                project.clone(),
                merged.clone(),
                base.clone(),
                jobs_sql.clone(),
            );
            Box::pin(async move {
                let jobs = conn
                    .execute(
                        &jobs_sql,
                        params![project.as_str(), merged.as_str(), base.as_str(), now],
                    )
                    .await?;
                let pull_requests = conn
                    .execute(
                        "UPDATE merge_requests SET target_branch = ?3, updated_at = ?4
                  WHERE project_id = ?1 AND target_branch = ?2
                    AND status NOT IN ('merged', 'closed')",
                        params![project.as_str(), merged.as_str(), base.as_str(), now],
                    )
                    .await?;
                Ok((jobs, pull_requests))
            })
        })
        .await
        .map_err(|error| format!("repoint work cut from `{merged_branch}`: {error}"))?;
    if jobs > 0 || pull_requests > 0 {
        log::info!(
            "merged branch `{merged_branch}` was folded into `{new_base}`: re-pointed {jobs} job(s) \
             and {pull_requests} open pull request(s) that were cut from it"
        );
    }
    Ok(())
}

#[doc(hidden)]
pub async fn load_tracked_base_branches(
    db: &LocalDb,
    project_id: &str,
    default_branch: &str,
) -> Result<Vec<String>, String> {
    let sql = format!(
        "SELECT j.base_branch FROM jobs j
          WHERE j.project_id = ?1 AND j.base_branch IS NOT NULL
            AND j.base_branch NOT IN ('', ?2) AND {LIVE_JOB_PREDICATE}
         UNION
         SELECT j.branch FROM jobs j
          WHERE j.project_id = ?1
            AND j.branch IN (
              SELECT b.base_branch FROM jobs b
               WHERE b.project_id = ?1 AND b.base_branch IS NOT NULL
                 AND b.base_branch NOT IN ('', ?2)
            )
            AND {LIVE_JOB_PREDICATE}"
    );
    let project_id = project_id.to_string();
    let default_branch = default_branch.to_string();
    db.read(|conn| {
        let sql = sql.clone();
        let project_id = project_id.clone();
        let default_branch = default_branch.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(&sql, params![project_id.as_str(), default_branch.as_str()])
                .await?;
            let mut branches = Vec::new();
            while let Some(row) = rows.next().await? {
                let branch = row.text(0)?;
                if cairn_common::upstream_base::UpstreamBase::parse(&branch).is_none() {
                    branches.push(branch);
                }
            }
            branches.sort();
            branches.dedup();
            Ok(branches)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn load_on_branch_jobs(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Vec<SiblingJob>, String> {
    let project_id = project_id.to_string();
    let branch = branch.to_string();
    let sql = format!(
        "SELECT j.id, j.base_commit, {OWNS_BRANCH}
           FROM jobs j {DELEGATOR_ON_BRANCH_JOIN}
          WHERE j.project_id = ?1
            AND j.branch = ?2
            AND {LIVE_JOB_PREDICATE}"
    );
    db.read(|conn| {
        let project_id = project_id.clone();
        let branch = branch.clone();
        let sql = sql.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(&sql, params![project_id.as_str(), branch.as_str()])
                .await?;
            let mut jobs = Vec::new();
            while let Some(row) = rows.next().await? {
                jobs.push(SiblingJob {
                    id: row.text(0)?,
                    base_commit: row.opt_text(1)?,
                    owns_branch: row.i64(2)? != 0,
                });
            }
            Ok(jobs)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn branch_is_project_default(
    db: &LocalDb,
    home: &Path,
    project_id: &str,
    branch: &str,
) -> bool {
    match load_project_default_branch(db, home, project_id).await {
        Ok(Some(default_branch)) => default_branch == branch,
        Ok(None) => false,
        Err(error) => {
            log::warn!(
                "could not read default_branch for project {project_id}; skipping default bookmark reconcile: {error}"
            );
            false
        }
    }
}

pub async fn load_project_default_branch(
    db: &LocalDb,
    home: &Path,
    project_id: &str,
) -> Result<Option<String>, String> {
    let id = project_id.to_string();
    let row = db
        .read(|conn| {
            let project_id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT repo_path, default_branch FROM projects WHERE id = ?1",
                        params![project_id.as_str()],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some((row.opt_text(0)?, row.opt_text(1)?))),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some((repo_path, stored)) = row else {
        return Ok(None);
    };
    let config = match repo_path.filter(|path| !path.trim().is_empty()) {
        Some(_) => Some(
            cairn_core_base::project_source_context::ProjectSourceContext::load_in(
                db, home, project_id,
            )
            .await?,
        ),
        None => None,
    };
    Ok(Some(match config {
        Some(context) => context.effective_live_default_branch(home)?,
        None => crate::config::project_settings::effective_default_branch(None, stored.as_deref()),
    }))
}

pub async fn load_project_repo_path(
    dbs: &cairn_core_base::db::DbState,
    project_id: &str,
) -> Result<Option<String>, String> {
    cairn_core_base::projects::crud::resolve_local_repo_path_and_key(dbs, project_id)
        .await
        .map(|(path, _)| path)
        .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn load_projects_for_default_reconcile(
    orch: &Orchestrator,
) -> Result<Vec<(Arc<LocalDb>, DefaultReconcileProject)>, String> {
    let mut all_projects = Vec::new();
    for db in orch.db.all_dbs().await {
        let mut projects = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT id, repo_path, default_branch, upstream_full_name,
                                upstream_default_branch, upstream_tracking FROM projects
                         WHERE repo_path IS NOT NULL AND repo_path != ''",
                            (),
                        )
                        .await?;
                    let mut projects = Vec::new();
                    while let Some(row) = rows.next().await? {
                        projects.push(DefaultReconcileProject {
                            id: row.text(0)?,
                            repo_path: row.text(1)?,
                            default_branch: row.opt_text(2)?.unwrap_or_default(),
                            upstream_full_name: row.opt_text(3)?,
                            upstream_default_branch: row.opt_text(4)?,
                            upstream_tracking: row.i64(5)? != 0,
                        });
                    }
                    Ok(projects)
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        for mut project in projects.drain(..) {
            if let Some(repo_path) = load_project_repo_path(&orch.db, &project.id).await? {
                let branch =
                    match load_project_default_branch(&db, &orch.config_dir, &project.id).await {
                        Ok(Some(branch)) => branch,
                        Ok(None) => continue,
                        Err(error) => {
                            log::warn!(
                                "startup default-advance catch-up for {}: {error}",
                                project.id
                            );
                            continue;
                        }
                    };
                project.default_branch = branch;
                project.repo_path = repo_path;
                all_projects.push((db.clone(), project));
            }
        }
    }
    Ok(all_projects)
}

#[doc(hidden)]
#[cfg(any(test, feature = "test-utils"))]
pub type VacancyGate = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);
#[doc(hidden)]
#[cfg(any(test, feature = "test-utils"))]
pub static VACANCY_GATES: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, VacancyGate>>,
> = std::sync::LazyLock::new(Default::default);

#[doc(hidden)]
#[cfg(any(test, feature = "test-utils"))]
pub static REFRESH_ORDER_WAITERS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, tokio::sync::oneshot::Sender<()>>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(any(test, feature = "test-utils"))]
async fn observe_refresh_order_wait(
    holder: &str,
    lock: impl std::future::Future<Output = tokio::sync::OwnedMutexGuard<()>>,
) -> tokio::sync::OwnedMutexGuard<()> {
    let mut signal = REFRESH_ORDER_WAITERS.lock().unwrap().remove(holder);
    tokio::pin!(lock);
    std::future::poll_fn(|cx| {
        let result = lock.as_mut().poll(cx);
        if result.is_pending() {
            if let Some(signal) = signal.take() {
                signal.send(()).unwrap();
            }
        }
        result
    })
    .await
}

#[cfg(any(test, feature = "test-utils"))]
static WATCHER_TICKS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, Arc<tokio::sync::Notify>>>,
> = std::sync::LazyLock::new(Default::default);

#[doc(hidden)]
#[cfg(any(test, feature = "test-utils"))]
pub fn drive_watcher(job: &str) -> Arc<tokio::sync::Notify> {
    WATCHER_TICKS
        .lock()
        .unwrap()
        .entry(job.to_string())
        .or_default()
        .clone()
}

#[cfg(any(test, feature = "test-utils"))]
fn watcher_tick(job: &str) -> Option<Arc<tokio::sync::Notify>> {
    WATCHER_TICKS.lock().unwrap().get(job).cloned()
}

#[cfg(any(test, feature = "test-utils"))]
async fn pause_vacancy_after_head(job: &str) {
    let gate = VACANCY_GATES.lock().unwrap().remove(job);
    if let Some((captured, resume)) = gate {
        captured.send(()).unwrap();
        resume.await.unwrap();
    }
}
