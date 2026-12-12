//! Landing a pull request on its project's default branch.
//!
//! Every default-branch landing runs one loop, and the store lock is held only
//! where something must not move:
//!
//! 1. **Prepare**: the canonical branch preparer carries the source onto the
//!    target it actually lands on, as its owner's merge
//!    (`store_merge::prepare_landing_source`). The result is one exact
//!    coordinate: the source head, its tree, the target commit it descends
//!    from, and the declared relationship. For a project with a remote, origin's
//!    copy of the target is fetched into the store first, and the coordinate
//!    holds only while the store's target and origin's are the same commit.
//! 2. **Prospect**, under the lock, in an unpublished index: the result as it would
//!    land on exactly that coordinate. A branch that changed a declared
//!    identifier site (`landing.identifiers`) is bound there
//!    (`orchestrator::landing::bind`); any other branch is folded prospectively.
//!    Nothing here replays the source: a coordinate that no longer holds sends
//!    the attempt back to preparation.
//! 3. **Validate**, off the lock: every file the landing changes still parses,
//!    and every bound identifier holds its invariant (no NEXT, the next numbers
//!    and no others, at most one new protocol version).
//! 4. **Land if unchanged**, under the lock: the prepared coordinate is
//!    revalidated (source, target and relationship). Origin's target is protected
//!    by the exact publication lease. Movement restarts preparation and validation;
//!    otherwise the exact immutable candidate that was validated lands. Its
//!    publication intent is durable before any live coordinate changes.
//!
//! Holding the lock from the recheck through the landing is what serializes
//! binding: a second landing that bound against the same tip finds it moved
//! and binds again against the first one's result.
//!
//! Publication enforces both expected coordinates. The validated commit is
//! folded in the store onto exactly the prepared target, and for a project with
//! a remote it reaches origin by one push of the target ref alone
//! ([`publish_target`]): leased on the prepared target as its exact expected
//! old value and refused unless the landing descends from it. The source ref is
//! not pushed, so there is no second ref whose publication could diverge.
//! GitHub's merge API is not used: it can require the pull request's head but
//! not the base, so it could land a tree nothing validated. Each publication
//! try journals its intent before the push (`landing_record`), so a landing
//! origin accepted is never lost to a crash or reported as unpublished.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::config::project_settings::IdentifierRule;
use crate::github::api;
use crate::github::credentials::get_owner_repo;
use crate::orchestrator::base_advance::preparation::PreparedBranch;
use crate::orchestrator::landing::{self, bind};
use crate::orchestrator::{BranchReservation, JjStoreGuard, Orchestrator};
use crate::security::broker::github::installation_authority;
use crate::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

use super::context::{LandingSubject, MergeMrContext};
use super::human_approval::{
    self, approval_strategy, gate_checks, Ceremony, Execution, InFlight, LandedShape,
    LandingEvidence, LandingWorld, Observation, SystemClock,
};
use super::landing_record::{
    journal_publication_intent, journal_publication_outcome, Publication, PublicationOutcome,
    PublicationShape,
};
use super::merge::MergeAttemptJournal;
use super::store_merge::{
    prepare_landing_source, prepared_landing_holds, prospective_default_landing, ProspectiveMerge,
    SourceRefusal,
};

/// How long a landing waits for its source and target to be free of another
/// publication before it refuses.
pub(super) const LANDING_RESERVATION_WAIT: std::time::Duration =
    crate::mcp::vcs::STORE_LOCK_TIMEOUT;

/// How many times the loop builds and validates a merge result because a tip
/// moved under it, before it gives the merge back to its caller.
pub(super) const MAX_LANDING_ATTEMPTS: usize = 4;

/// What landed, and what it allocated.
#[derive(Debug)]
pub(super) struct DefaultLanding {
    /// The exact landing commit the store built on the target and origin
    /// accepted. The GitHub merge API is no longer a transport, so no answer
    /// from GitHub supplies it. It stays an `Option` only until the field's
    /// owners can change its type.
    pub landed_commit: Option<String>,
    /// The identifiers the landing bound.
    pub plan: bind::BindPlan,
    /// What the running build says of the `.cairn/config.yaml` this landing
    /// puts on the default branch, judged on the exact merge result.
    pub config_notice: Option<String>,
    /// The journaled landing intent for the remote publication or local
    /// installation. Its outcome is recorded by the caller.
    pub published: Option<PublishedLanding>,
    /// The landing's reservation of its source and target, handed to the
    /// caller so it is still held while the merge is recorded. Until the
    /// source's pull request reads merged, a child could otherwise land into
    /// the source after it landed. The caller releases it once the merge is
    /// recorded.
    pub reservation: Option<Arc<BranchReservation>>,
    /// The source head before preparation carried it onto the target: the
    /// head its owner's lanes judged and its merger decided on. The landing
    /// consumes the carried head (`source_before`), which no lane has run on
    /// when the carry rewrote it.
    pub judged_source: Option<String>,
}

/// A landing origin accepted, and the journal attempt that recorded its
/// intent. Its outcome is journaled once the landing is recorded.
#[derive(Debug, Clone)]
pub(super) struct PublishedLanding {
    pub publication: Publication,
    pub attempt_id: String,
    /// Origin accepted the landing, but local recording or read-back remains unconfirmed.
    /// Its durable intent must stay executing until existing recovery completes it.
    pub recording_pending: Option<String>,
    /// Keeps the attempt in flight until the last copy is dropped, which the
    /// merge command does only after it has journaled the outcome.
    pub _driving: PublicationInFlight,
}

/// A publication attempt this process is driving, from its intent to its
/// outcome: landing recovery leaves it alone (`Busy`) for as long as any copy
/// is held. Without it, recovery reads a live publication's missing outcome as
/// a lost one and settles it under the command that is still recording it.
#[derive(Clone)]
pub(super) struct PublicationInFlight {
    _held: Arc<InFlight>,
}

impl PublicationInFlight {
    /// Refused when something in this process already drives the attempt: a
    /// publication's attempt id is minted fresh, so that is a defect, and
    /// nothing has been pushed yet.
    pub(super) fn enter(attempt_id: &str) -> Result<Self, String> {
        InFlight::try_enter(attempt_id)
            .map(|driving| Self {
                _held: Arc::new(driving),
            })
            .ok_or_else(|| {
                format!("publication attempt {attempt_id} is already being driven in this process")
            })
    }
}

impl std::fmt::Debug for PublicationInFlight {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PublicationInFlight")
    }
}

/// What one landing attempt put on its target.
pub(super) struct Landed {
    pub commit: Option<String>,
    pub published: Option<PublishedLanding>,
}

/// What one landing attempt came to, short of an error.
pub(super) enum Attempt {
    Landed(Box<Landed>),
    /// The store's source, target or their relationship moved after the
    /// attempt prepared: prepare again.
    StoreMoved,
    /// Origin refused the target's lease: its copy is not the commit the
    /// attempt leased on, so it moved outside this store's record. Nothing was
    /// published; the next attempt reads origin before preparing.
    OriginMoved,
}

/// How a landing attempt learns origin's copy of its target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OriginRead {
    /// Lease on the store's recorded copy when the store's target is exactly
    /// it ([`recorded_origin_target`]), and read origin only when it is not.
    /// The publication's compare-and-swap asks origin anyway: a copy that moved
    /// refuses the lease with nothing pushed, and the landing retries with
    /// [`OriginRead::Fetch`].
    Recorded,
    /// Fetch origin's copy and judge it before preparing.
    Fetch,
}

impl OriginRead {
    /// The read the attempt after `attempt` makes. Once origin has refused a
    /// lease, every later attempt of the landing reads origin first.
    pub(super) fn after(self, attempt: &Attempt) -> Self {
        match attempt {
            Attempt::OriginMoved => Self::Fetch,
            Attempt::Landed(_) | Attempt::StoreMoved => self,
        }
    }
}

/// What pushing a folded landing to origin's target did.
pub(super) enum Publish {
    /// Origin accepted it. `unconfirmed` carries why the read-back did not
    /// complete; the publication happened regardless.
    Accepted { unconfirmed: Option<String> },
    /// Origin's target was not the expected old commit. Nothing was published.
    TargetMoved {
        observed: Option<String>,
        error: String,
    },
    /// Refused definitively before or by the receiver. Nothing was published.
    Refused(String),
    /// Origin may or may not hold it.
    Unknown(String),
}

/// How a publication origin did not accept settles.
pub(super) struct Unaccepted {
    /// What the attempt's journal records.
    pub(super) outcome: PublicationOutcome,
    /// Only an unknown outcome keeps the landing pinned, for recovery.
    pub(super) keeps_pin: bool,
    /// What the merge reports.
    pub(super) result: Result<Attempt, String>,
}

impl Publish {
    /// What a leased push's error comes to. Only `Unknown` leaves origin in
    /// doubt; every other error is definitive and nothing was published.
    pub(super) fn of_push_error(
        publication: &Publication,
        error: crate::jj::LeasedPushError,
    ) -> Self {
        match error {
            crate::jj::LeasedPushError::Unknown(error) => Self::Unknown(error),
            crate::jj::LeasedPushError::TargetMoved { observed, .. } => Self::TargetMoved {
                error: format!(
                    "target moved: origin's `{}` is {}, not the prepared {}; nothing was pushed",
                    publication.target_branch,
                    observed.as_deref().unwrap_or("<absent>"),
                    publication.expected_old
                ),
                observed,
            },
            error => Self::Refused(error.to_string()),
        }
    }

    /// The settlement of a publication of `source` as `commit` onto `target`
    /// that origin did not accept, or, for an accepted one, `Err` with why its
    /// read-back did not complete.
    pub(super) fn unaccepted(
        self,
        source: &str,
        target: &str,
        commit: &str,
    ) -> Result<Unaccepted, Option<String>> {
        Ok(match self {
            Self::Accepted { unconfirmed } => return Err(unconfirmed),
            Self::TargetMoved { observed, error } => {
                log::info!("landing: {error}; reading origin and preparing again");
                Unaccepted {
                    outcome: PublicationOutcome::TargetMoved { observed },
                    keeps_pin: false,
                    result: Ok(Attempt::OriginMoved),
                }
            }
            // Definitive refusals settle now, rather than blocking subsequent
            // merges behind an indeterminate attempt awaiting recovery.
            Self::Refused(error) => Unaccepted {
                result: Err(format!(
                    "Refusing to merge `{source}` into `{target}`: {error}. Nothing was published."
                )),
                outcome: PublicationOutcome::Refused(error),
                keeps_pin: false,
            },
            // Origin may hold the landing, so the store keeps it: rolling
            // back would report as unpublished a commit origin may have taken.
            // A write that asked for it is unconfirmed, never failed.
            Self::Unknown(error) => Unaccepted {
                result: Err({
                    crate::dispatch::note_effect_unconfirmed();
                    format!(
                    "The landing of `{source}` as {commit} on `{target}` has an unknown outcome \
                     ({error}). Origin may hold it. Refresh this PR to run landing recovery, then \
                     read it again to confirm settlement. Do not merge again until recovery \
                     records the landing or settles this attempt as definitely not landed. An \
                     unreadable origin leaves the hold in place; restore access in the merge \
                     host's context first."
                    )
                }),
                outcome: PublicationOutcome::Unknown(error),
                keeps_pin: true,
            },
        })
    }
}

/// Defer the store's object reclamation for as long as a landing holds it.
/// The landing builds commits that nothing references while they are set
/// aside (a prospect's fold-and-undo; the landing commit between its undo and
/// origin's acceptance). The named `refs/cairn/landing` pin is the durable
/// root once created; this covers the jj metadata and the window before the
/// pin exists. Taken before the store lock, never under it. Maintenance never
/// refuses it: a reclamation waits for the leases older than itself instead.
fn object_lease(
    store: &Store,
    merge_context: &LandingSubject,
) -> Result<crate::jj::StoreObjectLease, String> {
    crate::jj::StoreObjectLease::for_store(&store.path).map_err(|error| {
        format!(
            "Refusing to merge `{}` into `{}`: the store's Git repository could not be \
             resolved ({error}). Nothing changed.",
            merge_context.source_branch, merge_context.target_branch
        )
    })
}

/// Whether `reservation` holds both of the landing's bookmarks, which is what
/// lets it publish with the store lock released.
pub(super) fn reservation_covers(
    reservation: &BranchReservation,
    store: &Store,
    merge_context: &LandingSubject,
) -> Result<(), String> {
    for branch in [&merge_context.source_branch, &merge_context.target_branch] {
        if !reservation.covers(&store.path, branch) {
            return Err(format!(
                "the landing does not hold `{branch}` reserved, so it cannot publish with the \
                 store lock released"
            ));
        }
    }
    Ok(())
}

/// Admit the landing's writers of its source and its target under `guard`:
/// neither may be under a branch recovery fence (nor the store), and each must
/// be reserved by the landing and owe no acceptance
/// (`JjStoreGuard::branch_write_permit`). Only this issue's live batches are
/// exempt: landing consumes committed store state, not their executor cells.
/// Required before the landing moves
/// either bookmark or publishes, and again under every re-taken guard, so a
/// fence laid after the landing prepared or validated still refuses it.
pub(super) async fn admit_landing_writers(
    orch: &Orchestrator,
    guard: &JjStoreGuard,
    reservation: &BranchReservation,
    merge_context: &LandingSubject,
) -> Result<(), String> {
    // Timed here, not at its callers, so every admission is attributed: the
    // ones the build and the fold run are carved out of those phases.
    let _admission = super::merge_metrics::time(super::merge_metrics::Phase::Admission);
    let started = std::time::Instant::now();
    let store = crate::jj::project_store_dir(&orch.config_dir, Path::new(&merge_context.repo_path));
    let fence_db = crate::orchestrator::base_advance::recovery_fence_db(orch, &store).await;
    let fence_db_found = started.elapsed();
    crate::orchestrator::branch_recovery::refuse_if_fenced(
        &fence_db,
        &store,
        &[
            merge_context.source_branch.as_str(),
            merge_context.target_branch.as_str(),
        ],
        "Merging this pull request",
    )
    .await?;
    let fence_checked = started.elapsed();
    let db = crate::execution::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let db_found = started.elapsed();
    let mut permits = Vec::with_capacity(2);
    for branch in [&merge_context.source_branch, &merge_context.target_branch] {
        let permit_started = std::time::Instant::now();
        guard
            .branch_write_permit(
                &db,
                reservation,
                &merge_context.project_id,
                branch,
                merge_context.issue_id.as_deref().map_or(
                    crate::orchestrator::BatchAdmission::None,
                    crate::orchestrator::BatchAdmission::LandingIssue,
                ),
            )
            .await?;
        permits.push(format!(
            "permit `{branch}` {} ms",
            permit_started.elapsed().as_millis()
        ));
    }
    log::debug!(
        "landing writer admission of `{}` into `{}` took {} ms: fence db {} ms, fence check {} \
         ms, project db {} ms, {}",
        merge_context.source_branch,
        merge_context.target_branch,
        started.elapsed().as_millis(),
        fence_db_found.as_millis(),
        (fence_checked - fence_db_found).as_millis(),
        (db_found - fence_checked).as_millis(),
        permits.join(", "),
    );
    Ok(())
}

/// Which refs a landing's publication moves on origin.
pub(super) enum PublishRefs {
    /// The target alone: a default landing does not push its source ref, so
    /// there is no second ref whose publication could diverge.
    Target,
    /// Source and target together in one atomic push: a child landing's pull
    /// request head moves with the integration branch it lands in.
    /// `source_origin` is the source ref's exact lease, the store's recorded
    /// copy of origin's source (`None`: origin must not have the branch).
    /// `remote_rewrite` is `Some` only when origin's target is not an ancestor
    /// of the landing and the target is a managed integration branch: the
    /// accepted installs' drop claims the transport's supersession proof may
    /// use before it rewrites origin's target (refusing when it cannot prove
    /// it). `None` only ever fast-forwards origin.
    SourceAndTarget {
        source_origin: Option<String>,
        remote_rewrite: Option<Vec<crate::jj::AcceptedAdvanceDrops>>,
    },
}

/// Publish a landing commit to origin with the store lock released, then
/// re-take the lock and record the outcome.
///
/// The landing commit is immutable and the store's bookmarks still hold the
/// prepared target and source: nothing local names a landing origin has not
/// accepted, so no other branch can prepare onto it. The caller's reservation
/// of the source and the target (checked by [`reservation_covers`]) keeps both
/// still while the lock is free. The push moves the refs `refs` names, each
/// leased on its exact expected old value; the target's is the prepared
/// target, and the landing must descend from it. Only an accepted push moves
/// the store: both bookmarks forward to the landing, each only from its
/// expected value ([`advance_landing_bookmarks`]), then origin's new value is
/// recorded. A refusal leaves the store as it was; so does an unknown outcome,
/// for recovery.
async fn publish_released(
    orch: &Orchestrator,
    store: &Store,
    merge_context: &LandingSubject,
    guard: JjStoreGuard,
    reservation: &BranchReservation,
    publication: &Publication,
    refs: PublishRefs,
) -> (JjStoreGuard, Publish) {
    let source = merge_context.source_branch.as_str();
    drop(guard);
    let (jj, path, pushed) = (store.jj.clone(), store.path.clone(), publication.clone());
    let publish = super::merge_metrics::time(super::merge_metrics::Phase::Publish);
    let outcome = tokio::task::spawn_blocking(move || {
        #[cfg(test)]
        publication_barrier::reached(&path);
        let heads = match refs {
            PublishRefs::Target => crate::jj::push_commit_expecting_unrecorded(
                &jj,
                &path,
                &pushed.target_branch,
                &pushed.expected_old,
                &pushed.landing_commit,
            ),
            PublishRefs::SourceAndTarget {
                source_origin,
                remote_rewrite,
            } => crate::jj::publish_landing_atomic_unrecorded(
                &jj,
                &path,
                &crate::jj::LandingPublication {
                    source_branch: pushed.source_branch.clone(),
                    source_expected_old: source_origin,
                    target_branch: pushed.target_branch.clone(),
                    target_expected_old: pushed.expected_old.clone(),
                    landing: pushed.landing_commit.clone(),
                    proof: crate::jj::TargetProof::Descends,
                    remote_rewrite,
                },
                &pushed.source_before,
                &pushed.target_before,
            ),
        }?;
        // Reading origin back is network I/O too, so it stays off the lock.
        let readback = crate::jj::readback_leased_push_exact(&jj, &path, &heads);
        Ok((heads, readback))
    })
    .await;
    drop(publish);
    let wait = super::merge_metrics::time(super::merge_metrics::Phase::LockWait);
    let guard = orch
        .acquire_jj_store_lock(
            &store.path,
            crate::orchestrator::StoreLockClass::Foreground,
            format!("record the landing publication of {source}"),
        )
        .await;
    drop(wait);
    let publish = match outcome {
        Err(join) => Publish::Unknown(format!("the push worker did not finish: {join}")),
        Ok(Ok((heads, readback))) => {
            // Only a read-back of exactly the landing proves origin holds it;
            // a descendant still confirms the landing, but proves nothing a
            // checkpoint could name.
            let exact = matches!(readback, Ok(true));
            let readback = readback.err();
            // Origin said yes: the store moves to the landing whether or not
            // the read-back completed, and records origin's value locally.
            // Only this landing's own bookmarks move, and only once both
            // writers are admitted again under this guard: the lock was free
            // for the push. A refusal leaves the store unmoved; origin took the
            // landing regardless, and recovery records it.
            let admission = super::merge_metrics::time(super::merge_metrics::Phase::Admission);
            let admitted = match reservation_covers(reservation, store, merge_context) {
                Ok(()) => admit_landing_writers(orch, &guard, reservation, merge_context).await,
                Err(error) => Err(error),
            };
            drop(admission);
            let moves = [
                (
                    publication.target_branch.as_str(),
                    publication.target_before.as_str(),
                    publication.landing_commit.as_str(),
                ),
                (
                    source,
                    publication.source_before.as_str(),
                    publication.landing_commit.as_str(),
                ),
            ];
            let advanced = admitted.and_then(|()| {
                let _install = super::merge_metrics::time(super::merge_metrics::Phase::Install);
                guard.blocking_phase("install accepted landing", || {
                    advance_landing_bookmarks(store, &moves)
                })
            });
            // A failure leaves the intent executing (`recording_pending`), so
            // landing recovery projects the installed heads again.
            let projected = match &advanced {
                Ok(()) => {
                    let _recording =
                        super::merge_metrics::time(super::merge_metrics::Phase::Bookkeeping);
                    match crate::execution::routing::owning_db_for_project(
                        &orch.db,
                        &merge_context.project_id,
                    )
                    .await
                    {
                        Ok(db) => project_landing_heads(
                            &db,
                            &merge_context.project_id,
                            &landed_heads(
                                &publication.target_branch,
                                &publication.landing_commit,
                                source,
                                &publication.source_before,
                            ),
                        )
                        .await
                        .err(),
                        Err(error) => Some(format!(
                            "the landed heads were not recorded on their pull requests: the \
                             project's database is unavailable ({error})"
                        )),
                    }
                }
                Err(_) => None,
            };
            let repointed = match &advanced {
                Ok(()) => {
                    let _recording =
                        super::merge_metrics::time(super::merge_metrics::Phase::Bookkeeping);
                    repoint_landed_children(orch, merge_context, &guard)
                        .await
                        .err()
                }
                Err(_) => None,
            };
            // Recording origin's value moves exactly the accepted refs' tracked
            // copies (no import), which the landing's own permits cover, so
            // another branch's reservation does not defer it.
            let recorded = advanced.and_then(|()| {
                let _record =
                    super::merge_metrics::time(super::merge_metrics::Phase::RecordPublication);
                guard.blocking_phase("record landing publication", || {
                    crate::jj::in_place_blocking(|| {
                        crate::jj::record_leased_push(&store.jj, &store.path, &heads)
                    })
                })
            });
            // The store holds the landing, records origin at it, and origin
            // holds exactly it: the confirmed publication is each managed
            // branch's claims reset point. Never on anything less.
            let checkpointed = if exact && recorded.is_ok() {
                let _recording =
                    super::merge_metrics::time(super::merge_metrics::Phase::Bookkeeping);
                checkpoint_publication(
                    orch,
                    &guard,
                    reservation,
                    store,
                    merge_context,
                    &publication.landing_commit,
                )
                .await
            } else {
                None
            };
            Publish::Accepted {
                unconfirmed: match (readback, recorded, projected, repointed, checkpointed) {
                    (None, Ok(()), None, None, None) => None,
                    (readback, recorded, projected, repointed, checkpointed) => Some(
                        [readback, recorded.err(), projected, repointed, checkpointed]
                            .into_iter()
                            .flatten()
                            .collect::<Vec<_>>()
                            .join("; "),
                    ),
                },
            }
        }
        Ok(Err(error)) => Publish::of_push_error(publication, error),
    };
    (guard, publish)
}

/// Record a confirmed publication at exactly `landing` as the claims reset
/// point of each of the landing's managed branches (`preparation::
/// record_publication_checkpoint`), under the re-taken `guard` and the
/// landing's reservation. The project default and a branch with no live owner
/// carry no claims and are skipped. Returns why a checkpoint that applies was
/// not recorded; that never undoes the landing, it only leaves the claims for
/// the next confirmed publication to reset.
async fn checkpoint_publication(
    orch: &Orchestrator,
    guard: &JjStoreGuard,
    reservation: &BranchReservation,
    store: &Store,
    merge_context: &LandingSubject,
    landing: &str,
) -> Option<String> {
    use crate::orchestrator::base_advance::preparation::{
        live_branch_owner, record_publication_checkpoint,
    };
    let project = merge_context.project_id.as_str();
    let db = match crate::execution::routing::owning_db_for_project(&orch.db, project).await {
        Ok(db) => db,
        Err(error) => {
            return Some(format!(
                "no publication checkpoint was recorded: the project's database is unavailable \
                 ({error})"
            ))
        }
    };
    let mut missed = Vec::new();
    for branch in [&merge_context.target_branch, &merge_context.source_branch] {
        if *branch == merge_context.default_branch {
            continue;
        }
        match live_branch_owner(&db, project, branch).await {
            Ok(Some(_)) => {}
            Ok(None) => continue,
            Err(error) => {
                missed.push(format!("`{branch}`'s owner is unreadable: {error}"));
                continue;
            }
        }
        if let Err(error) = record_publication_checkpoint(
            &db,
            &orch.config_dir,
            guard,
            reservation,
            project,
            &store.path,
            branch,
            landing,
        )
        .await
        {
            missed.push(error);
        }
    }
    (!missed.is_empty()).then(|| {
        format!(
            "the publication checkpoint was not recorded for every managed branch: {}",
            missed.join("; ")
        )
    })
}

/// A pause between releasing the store lock and pushing a landing, so tests can
/// move origin, write other branches, or try the reserved ones while the push
/// is pending. Runs on the push's blocking worker.
#[cfg(test)]
pub(in crate::pr_data::actions) mod publication_barrier {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Mutex, OnceLock};

    type Hook = Box<dyn FnMut() + Send>;

    fn hooks() -> &'static Mutex<HashMap<PathBuf, Hook>> {
        static HOOKS: OnceLock<Mutex<HashMap<PathBuf, Hook>>> = OnceLock::new();
        HOOKS.get_or_init(Default::default)
    }

    /// Run `hook` before each landing push from the store at `store`.
    pub(in crate::pr_data::actions) fn set(store: &Path, hook: impl FnMut() + Send + 'static) {
        hooks()
            .lock()
            .unwrap()
            .insert(store.to_path_buf(), Box::new(hook));
    }

    pub(in crate::pr_data::actions) fn clear(store: &Path) {
        hooks().lock().unwrap().remove(store);
    }

    pub(super) fn reached(store: &Path) {
        let hook = hooks().lock().unwrap().remove(store);
        if let Some(mut hook) = hook {
            hook();
            hooks().lock().unwrap().insert(store.to_path_buf(), hook);
        }
    }
}

/// A pause inside a landing's origin take, on the worker that owns the store
/// guard, so tests can cancel the landing mid-take. Same contract as
/// [`publication_barrier`]; a separate point so publication tests never stop
/// here.
#[cfg(test)]
pub(in crate::pr_data::actions) mod origin_take_barrier {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Mutex, OnceLock};

    type Hook = Box<dyn FnMut() + Send>;

    fn hooks() -> &'static Mutex<HashMap<PathBuf, Hook>> {
        static HOOKS: OnceLock<Mutex<HashMap<PathBuf, Hook>>> = OnceLock::new();
        HOOKS.get_or_init(Default::default)
    }

    pub(super) fn reached(store: &Path) {
        let hook = hooks().lock().unwrap().remove(store);
        if let Some(mut hook) = hook {
            hook();
            hooks().lock().unwrap().insert(store.to_path_buf(), hook);
        }
    }
}

/// Point everything cut from the landed source (child jobs' declared base and
/// their open pull requests' target) at the branch it landed on, as part of
/// the landing itself: under the store lock, while the landing still holds
/// the source reserved, so no child can prepare onto or land into the landed
/// branch in between. A failure leaves the children naming the landed branch;
/// the landing's final check then refuses them (`prepared_landing_holds`)
/// until they are corrected, rather than landing them into it.
pub(super) async fn repoint_landed_children(
    orch: &Orchestrator,
    merge_context: &LandingSubject,
    guard: &JjStoreGuard,
) -> Result<(), String> {
    let (source, target) = (
        merge_context.source_branch.as_str(),
        merge_context.target_branch.as_str(),
    );
    let db = crate::execution::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    crate::orchestrator::base_advance::repoint_children_of_merged_branch(
        &db,
        guard,
        &merge_context.project_id,
        source,
        target,
    )
    .await
    .map_err(|error| {
        format!(
            "the children of `{source}` were not re-pointed at `{target}` ({error}); they are \
             refused from landing on `{source}` until they are"
        )
    })
}

/// The ref that keeps a landing commit's objects alive from the moment it is
/// built until its publication has a terminal outcome. Between the fold being
/// set aside and origin accepting it, nothing else references the commit, so
/// reclamation could prune it; and after an unknown outcome the commit must
/// outlive this process for recovery to install it. `refs/cairn/` is the
/// namespace compaction keeps. Named by the publication's journal attempt, so
/// recovery finds it from the journal and releases it once the attempt is
/// settled.
pub(crate) fn landing_pin_ref(attempt_id: &str) -> String {
    format!("refs/cairn/landing/{attempt_id}")
}

/// Create the landing pin in the store's backing repository (`repo_path`,
/// the project checkout the store exports to). Creation only: an existing pin
/// for the same attempt is a reused attempt id and refused.
pub(super) fn pin_landing(repo_path: &str, attempt_id: &str, commit: &str) -> Result<(), String> {
    let pin = landing_pin_ref(attempt_id);
    let output = crate::env::git()
        .args(["update-ref", &pin, commit, ""])
        .current_dir(repo_path)
        .output()
        .map_err(|error| format!("pin the landing commit as {pin}: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "pin the landing commit as {pin}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(())
}

/// Release a landing pin once its publication is settled: the store's
/// bookmarks reference the commit, or origin refused it. Best effort: a pin
/// left behind only retains objects.
fn unpin_landing(repo_path: &str, attempt_id: &str) {
    let pin = landing_pin_ref(attempt_id);
    match crate::env::git()
        .args(["update-ref", "-d", &pin])
        .current_dir(repo_path)
        .output()
    {
        Ok(output) if output.status.success() => {}
        Ok(output) => log::warn!(
            "landing: {pin} was not released: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ),
        Err(error) => log::warn!("landing: {pin} was not released: {error}"),
    }
}

/// Move a landing's bookmarks forward once origin accepted it, as `(bookmark,
/// expected value, landing commit)`: only when every one of them still holds
/// its expected value, so nothing that moved one since is overwritten. The
/// caller holds the store lock and the bookmarks' reservation.
pub(super) fn advance_landing_bookmarks(
    store: &Store,
    moves: &[(&str, &str, &str)],
) -> Result<(), String> {
    for (name, expected, _) in moves {
        let now = crate::jj::bookmark_commit(&store.jj, &store.path, name);
        if now.as_deref() != Some(*expected) {
            return Err(format!(
                "`{name}` is at {now:?}, not the expected {expected}, so the store was not \
                 moved to the landing; recovery records it"
            ));
        }
    }
    let moved = (|| -> Result<(), String> {
        crate::jj::install_default_landing(&store.path, moves)?;
        let exported: Vec<(&str, &str)> = moves
            .iter()
            .map(|(name, _, landing)| (*name, *landing))
            .collect();
        crate::jj::export_git_verified(
            &store.jj,
            &store.path,
            true,
            "advance landing bookmarks",
            &exported,
        )
    })();
    // Reported on the landing's own task: every caller runs this inline under
    // `blocking_phase`. Past the precheck a failure may have moved some of
    // them, so it is reported unobserved, never as unmoved.
    match &moved {
        Ok(()) => super::merge_metrics::note_bookmark_writes(moves),
        Err(_) => {
            let names: Vec<&str> = moves.iter().map(|(name, _, _)| *name).collect();
            super::merge_metrics::note_unobserved_writes(&names);
        }
    }
    moved
}

/// The `(bookmark, head)` the open pull requests of an installed landing
/// name: the target its landing commit. The source bookmark moves to the
/// landing too, but the source's pull request, still open until its
/// resolution records it, consumed `source_before`, and keeps naming it.
fn landed_heads<'a>(
    target: &'a str,
    landing: &'a str,
    source: &'a str,
    source_before: &'a str,
) -> [(&'a str, &'a str); 2] {
    [(target, landing), (source, source_before)]
}

/// Point the open pull requests whose head is one of a landing's bookmarks at
/// the head they name, as `(bookmark, head)`, while the caller still holds the
/// store lock it installed or read the bookmarks under. A target's head is the
/// commit its bookmark now holds; a landed source's is the head its pull
/// request consumed ([`landed_heads`]), not the landing its bookmark was moved
/// to. Target projection matters most for a stacked landing: the integration
/// branch a child lands on is the head of its own open pull request. Only open
/// requests move, so a resolved one keeps the merged source its resolution
/// recorded. The bookmarks and these rows live in different stores and share
/// no transaction: a failure leaves the landing installed, and the branch's
/// next projection (recovery, a take, its next publication) records the head
/// again.
pub(super) async fn project_landing_heads(
    db: &LocalDb,
    project_id: &str,
    heads: &[(&str, &str)],
) -> Result<(), String> {
    for &(branch, head) in heads {
        crate::merge_requests::queries::synchronize_accepted_branch_head(
            db, project_id, branch, head,
        )
        .await
        .map_err(|error| {
            format!("the open pull requests of `{branch}` were not pointed at {head}: {error}")
        })?;
    }
    Ok(())
}

/// One merge result as it would land on one prepared coordinate, and what it
/// took to build it.
struct Prospect {
    prepared: PreparedBranch,
    merge: ProspectiveMerge,
    /// Whether the landing replays and binds the branch.
    binds: bool,
    /// The identifier rules whose invariants validation judges the result by:
    /// every declared rule when the landing binds or touches an identifier.
    judged: Vec<(String, IdentifierRule)>,
    plan: bind::BindPlan,
    /// An `upstream-merge` landing's second parent: the upstream commit it
    /// merges, which the publication journals as `merge_parent`.
    upstream_parent: Option<String>,
}

/// The landing method of a merge-shaped landing on the default branch: one
/// commit whose parents are the target's tip and upstream's commit. Only an
/// upstream sync, or the pull request of the project's Sync with upstream
/// issue, lands this way.
pub(crate) const UPSTREAM_MERGE_METHOD: &str = "upstream-merge";

/// A prospect, or why the prepared coordinate stopped holding before one
/// could be built on it.
enum Built {
    Ready(Box<Prospect>),
    Moved(String),
    /// An exact source no longer sits on the target's tip
    /// (`store_merge::SourceRefusal::BaseMoved`).
    BaseMoved(String),
}

pub(super) struct Store {
    pub(super) jj: crate::jj::JjEnv,
    pub(super) path: PathBuf,
}

pub(super) fn store_of(orch: &Orchestrator, merge_context: &LandingSubject) -> Store {
    Store {
        jj: crate::jj::environment(&orch.jj_binary_path, &orch.config_dir),
        path: crate::jj::project_store_dir(&orch.config_dir, Path::new(&merge_context.repo_path)),
    }
}

/// Land `merge_context`'s branch on the default branch. `method` is the
/// landing method as the route resolves it. `verified_head` is a pin bump's
/// verified head, which must be exactly what lands. `journal` is the merge
/// call's attempt; each publication try to origin journals under its own
/// attempt id derived from it.
///
/// `owner_id` is whose landing this is, as the journal's `job_id` column
/// records it under migration 0019's owner convention: the pull request's
/// owning job, or an operator request's attempt. It reaches nothing but log
/// lines here.
pub(super) async fn land_on_default(
    orch: &Orchestrator,
    owner_id: &str,
    merge_context: &LandingSubject,
    method: &str,
    verified_head: Option<&str>,
    journal: &MergeAttemptJournal<'_>,
) -> Result<DefaultLanding, LandingError> {
    let source = merge_context.source_branch.as_str();
    let target = merge_context.target_branch.as_str();
    let store = store_of(orch, merge_context);
    let reserving = super::merge_metrics::time(super::merge_metrics::Phase::ReservationWait);
    // Held from preparation through publication: neither branch moves while
    // the store lock is free for the network push.
    let reservation = orch
        .reserve_branches(
            &store.path,
            &[source, target],
            &format!("landing {source} on {target}"),
            LANDING_RESERVATION_WAIT,
        )
        .await
        .map_err(|error| {
            format!("Refusing to merge `{source}` into `{target}`: {error}. Nothing changed.")
        })?;
    // Shared with the preparation, which installs under it.
    let reservation = Arc::new(reservation);
    let _lease = object_lease(&store, merge_context)?;
    drop(reserving);
    let mut origin_read = OriginRead::Recorded;
    for attempt in 0..MAX_LANDING_ATTEMPTS {
        super::merge_metrics::landing_attempt();
        let prospect = match prepare_prospect(
            orch,
            owner_id,
            merge_context,
            method,
            &store,
            &reservation,
            origin_read,
        )
        .await?
        {
            Built::Ready(prospect) => prospect,
            Built::Moved(moved) => {
                log::info!(
                    "landing[{owner_id}]: the prepared coordinate of `{source}` moved before its \
                     merge result was built (attempt {}): {moved}",
                    attempt + 1
                );
                continue;
            }
            // Not retried: nothing here can carry the source, so another
            // attempt would find the same shape. The caller seals again.
            Built::BaseMoved(why) => return Err(LandingError::BaseMoved(why)),
        };
        if let Some(verified) = verified_head {
            // A pin bump lands exactly its verified head: one the preparation
            // carried onto a newer target is a different input, never reused.
            if prospect.binds || prospect.prepared.head_after != verified {
                return Err(LandingError::Failed(format!(
                    "Refusing to merge `{source}` as a pin bump: the head that would land is not \
                     the verified head {verified} (the branch moved, or it changes an identifier \
                     the landing binds, which a pin bump never does). Merge again so the new head \
                     is verified."
                )));
            }
        }

        let preview_relevant = validate_prospect(orch, &store, merge_context, &prospect).await?;
        // The running build judges the configuration this exact merge result
        // puts on the default branch: unloadable is refused, set-aside checks
        // land with a notice.
        let preflight = super::merge_metrics::time(super::merge_metrics::Phase::ConfigPreflight);
        let config_notice = super::config_preflight::preflight_landing_config(
            orch,
            merge_context,
            &prospect.prepared.base_commit,
            &prospect.merge.commit_id,
        )
        .await?;
        drop(preflight);

        let landed = {
            // An upstream sync publishes only while its consent, its
            // generation and the policy still hold, re-read now and held until
            // the publication's intent is journaled. Taken before the store
            // lock, the order every holder of the upstream gate takes them in.
            let admission = match merge_context.upstream_sync() {
                Some(sync) => Some(
                    crate::orchestrator::upstream_merge::admit_publication(
                        orch,
                        &merge_context.project_id,
                        sync,
                    )
                    .await?,
                ),
                None => None,
            };
            let wait = super::merge_metrics::time(super::merge_metrics::Phase::LockWait);
            let guard = orch
                .acquire_jj_store_lock(
                    &store.path,
                    crate::orchestrator::StoreLockClass::Foreground,
                    format!("landing {source} on {target}"),
                )
                .await;
            drop(wait);
            let attempt_id = format!("{}-publication-{}", journal.attempt_id, attempt + 1);
            let publication_journal = MergeAttemptJournal {
                attempt_id: &attempt_id,
                ..*journal
            };
            land_if_unchanged(
                orch,
                merge_context,
                method,
                &store,
                &prospect,
                preview_relevant,
                guard,
                &reservation,
                &publication_journal,
                admission,
            )
            .await?
        };
        origin_read = origin_read.after(&landed);
        match landed {
            Attempt::Landed(landed) => {
                let Landed { commit, published } = *landed;
                return Ok(DefaultLanding {
                    landed_commit: commit,
                    judged_source: Some(prospect.prepared.head_before.clone()),
                    plan: prospect.plan,
                    config_notice,
                    published,
                    reservation: Some(reservation),
                });
            }
            Attempt::StoreMoved => log::info!(
                "landing[{owner_id}]: `{source}` or `{target}` moved while the landing was \
                 validated (attempt {}); building and validating the new merge result",
                attempt + 1
            ),
            Attempt::OriginMoved => log::info!(
                "landing[{owner_id}]: origin's `{target}` was not the copy the landing leased on \
                 (attempt {}); reading origin and preparing again",
                attempt + 1
            ),
        }
    }
    Err(LandingError::Failed(format!(
        "Refusing to merge `{source}` into `{target}`: `{target}` or the branch kept moving while \
         the landing was validated, {MAX_LANDING_ATTEMPTS} times. `{target}` was not advanced; merge \
         again."
    )))
}

/// Why [`land_on_default`] landed nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum LandingError {
    /// An exact source (a request branch) no longer sits on the target's tip.
    /// Only its owner can answer that, by sealing again on the new tip.
    BaseMoved(String),
    /// Every other refusal or failure, as the merge reports it.
    Failed(String),
}

impl From<String> for LandingError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

impl From<LandingError> for String {
    fn from(error: LandingError) -> Self {
        match error {
            LandingError::BaseMoved(why) | LandingError::Failed(why) => why,
        }
    }
}

// ─── An operator request's landing ─────────────────────────────────────────────────────────────

/// What an operator request's landing put on the default branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RequestLanding {
    /// The commit now on the default branch: the sealed commit itself, which
    /// the landing fast-forwards the target to.
    pub(crate) landed_commit: String,
}

/// What a request landing requires of the project checkout before it lands.
///
/// The checkout repair after a default-branch landing moves the checkout onto
/// the new tip by hard-resetting it, and declines (leaving it as it was) when
/// tracked files are dirty. A command's output may touch any file, so its
/// landing requires the whole checkout clean. An operator's Settings save
/// changes only the files it names: it checks those itself and switches the
/// checkout afterwards in a way that carries every other edit across.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestCheckout {
    /// Refuse unless every tracked file outside the regenerable set is clean.
    WholeCheckoutClean,
    /// The caller verified that the files its commit changes are clean in
    /// the checkout, and repairs the checkout itself after the landing.
    ChangedFilesChecked,
}

/// Why an operator request's commit did not land.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RequestLandingError {
    /// The default branch moved after the seal. The consumer discards the
    /// branch and runs the accepted command again on the new tip.
    BaseMoved(String),
    /// The project's base-merge policy does not let an unapproved landing
    /// onto the base: only `disabled` does.
    PolicyRefused(String),
    /// Anything else. Nothing landed.
    Failed(String),
}

/// Land an operator request's sealed commit, the one commit on `source_branch`
/// (`crate::jj::request_branch(attempt_id)`), onto the project's default
/// branch, through the one landing core and its exact admission
/// (`store_merge::exact_landing_source`).
///
/// The provably-human base-merge policy is read and enforced first: only
/// `disabled` proceeds, because a request never takes the approval ceremony.
/// The landing is a fast-forward, so the commit that lands is the sealed
/// commit with its trailers. It journals under the attempt id, with no merge
/// request, and writes no merge-request or job row. Once it landed, the
/// follow-ups every default-branch landing owes run: the project checkout's
/// repair and [`crate::orchestrator::base_advance::follow_base_advance`].
pub(crate) async fn land_request_commit(
    orch: &Orchestrator,
    project_id: &str,
    attempt_id: &str,
    source_branch: &str,
    title: &str,
    checkout: RequestCheckout,
) -> Result<RequestLanding, RequestLandingError> {
    if crate::jj::request_attempt_of(source_branch) != Some(attempt_id) {
        return Err(RequestLandingError::Failed(format!(
            "`{source_branch}` is not request attempt {attempt_id}'s branch"
        )));
    }
    land_ownerless(
        orch,
        Ownerless {
            project_id,
            attempt_id,
            source_branch,
            title,
            journal: super::context::LandingJournal::OperatorRequest {
                attempt_id: attempt_id.to_string(),
            },
            method: "merge",
            checkout,
            label: format!("operator request {attempt_id}"),
            policy_refusal: "Refusing to land: the project requires provably-human approval to \
                             merge into its base branch, and an operator request never takes \
                             that ceremony. Disable the policy to land approved commands.",
        },
    )
    .await
}

/// How an upstream sync's sealed head relates to the default branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SyncShape {
    /// The head is upstream's tip itself, and the default branch's tip is a
    /// proper ancestor of it: the default branch fast-forwards to it.
    FastForward,
    /// The head is the merge of the default branch's tip and upstream's tip.
    Merge,
}

/// Land an upstream sync's sealed head, the one head of `source_branch`
/// (`crate::jj::request_branch(attempt_id)`, `attempt_id` an upstream sync's),
/// onto the project's default branch, through the one landing core and its
/// exact admission (`store_merge::exact_sync_source`), as an operator request
/// lands. `shape` says what was sealed: upstream's tip itself, published as a
/// fast-forward, or the merge with it, published as
/// [`PublicationShape::Merge`]. Only the `disabled` base-merge policy lands; any
/// other is [`RequestLandingError::PolicyRefused`].
#[allow(clippy::too_many_arguments)]
pub(crate) async fn land_upstream_sync(
    orch: &Orchestrator,
    project_id: &str,
    attempt_id: &str,
    source_branch: &str,
    upstream_tip: &str,
    sealed: &str,
    generation: u64,
    shape: SyncShape,
    title: &str,
) -> Result<RequestLanding, RequestLandingError> {
    if !crate::jj::is_upstream_sync_attempt(attempt_id)
        || crate::jj::request_attempt_of(source_branch) != Some(attempt_id)
    {
        return Err(RequestLandingError::Failed(format!(
            "`{source_branch}` is not upstream sync attempt {attempt_id}'s branch"
        )));
    }
    land_ownerless(
        orch,
        Ownerless {
            project_id,
            attempt_id,
            source_branch,
            title,
            journal: super::context::LandingJournal::UpstreamSync(
                super::context::UpstreamSyncLanding {
                    attempt_id: attempt_id.to_string(),
                    upstream_tip: upstream_tip.to_string(),
                    sealed: sealed.to_string(),
                    generation,
                },
            ),
            method: match shape {
                SyncShape::FastForward => "merge",
                SyncShape::Merge => UPSTREAM_MERGE_METHOD,
            },
            // The same rule a pull request's default landing applies.
            checkout: RequestCheckout::WholeCheckoutClean,
            label: format!("upstream sync {attempt_id}"),
            policy_refusal: "the project requires provably-human approval to merge into its \
                             base branch, and an automatic upstream sync never takes that \
                             ceremony",
        },
    )
    .await
}

/// A landing no merge request owns, as [`land_ownerless`] takes it.
struct Ownerless<'a> {
    project_id: &'a str,
    attempt_id: &'a str,
    source_branch: &'a str,
    title: &'a str,
    journal: super::context::LandingJournal,
    method: &'a str,
    checkout: RequestCheckout,
    /// Names the landing in the base-advance follow-ups' log lines.
    label: String,
    /// The refusal when the base-merge policy requires the approval ceremony.
    policy_refusal: &'static str,
}

/// The one body of every ownerless landing: the base-merge policy gate, the
/// checkout rule, the landing core, the publication outcome, and the
/// follow-ups every default-branch landing owes.
async fn land_ownerless(
    orch: &Orchestrator,
    landing: Ownerless<'_>,
) -> Result<RequestLanding, RequestLandingError> {
    use super::merge::{
        enforce_human_base_merge_policy, journal_merge_attempt_terminal, journal_policy_gate_event,
        BaseMergeGate,
    };
    use cairn_db::models::HumanBaseMergePolicyReadState;
    let failed = RequestLandingError::Failed;
    let Ownerless {
        project_id,
        attempt_id,
        source_branch,
        title,
        journal: landing_journal,
        method,
        checkout,
        label,
        policy_refusal,
    } = landing;
    let db = crate::execution::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| failed(format!("the project's database is unavailable: {error}")))?;
    let (repo_path, stored_default, stored_policy) = db
        .query_opt(
            "SELECT repo_path, default_branch, human_base_merge_policy FROM projects WHERE id = ?1",
            params![project_id],
            |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await
        .map_err(|error| failed(format!("the project is unreadable: {error}")))?
        .ok_or_else(|| failed(format!("project {project_id} is gone")))?;
    let stored_default = stored_default.unwrap_or_else(|| "main".to_string());
    let stored_policy = stored_policy.ok_or_else(|| {
        RequestLandingError::PolicyRefused(
            "Refusing to land: the project's provably-human merge policy is unavailable."
                .to_string(),
        )
    })?;
    let default_branch =
        super::merge::resolve_project_default_branch(orch, project_id, &stored_default)
            .await
            .map_err(failed)?;
    let subject = LandingSubject {
        project_id: project_id.to_string(),
        repo_path: repo_path.clone(),
        // The rule a pull request's `is_local` is recorded by when it opens.
        is_local: !crate::mcp::git::has_remote(Path::new(&repo_path)),
        source_branch: source_branch.to_string(),
        target_branch: default_branch.clone(),
        default_branch: default_branch.clone(),
        issue_id: None,
        title: title.to_string(),
        journal: landing_journal,
    };
    let gate = enforce_human_base_merge_policy(
        &HumanBaseMergePolicyReadState::from_stored(&stored_policy),
        true,
    );
    let (state, detail) = gate.journal();
    let merge_attempt =
        journal_policy_gate_event(&db, &subject, state, &stored_policy, None, detail)
            .await
            .map_err(failed)?;
    let journal = MergeAttemptJournal {
        attempt_id: &merge_attempt,
        project_id,
        merge_request_id: None,
        job_id: attempt_id,
        target_ref: &default_branch,
        source_ref: source_branch,
        policy_json: &stored_policy,
    };
    let terminal = |state: &'static str, detail: String| {
        let db = db.clone();
        async move {
            if let Err(error) =
                journal_merge_attempt_terminal(&db, journal, state, Some(&detail)).await
            {
                log::warn!("request landing {attempt_id}: its outcome was not journaled: {error}");
            }
        }
    };
    let refused = match gate {
        BaseMergeGate::Disabled => None,
        BaseMergeGate::Unavailable(refusal) => Some(refusal),
        BaseMergeGate::RequiresHumanApproval { .. } => Some(policy_refusal.to_string()),
        BaseMergeGate::NotApplicable => Some("a request always lands on the base".to_string()),
    };
    if let Some(refusal) = refused {
        terminal("failed", refusal.clone()).await;
        return Err(RequestLandingError::PolicyRefused(refusal));
    }
    if checkout == RequestCheckout::WholeCheckoutClean {
        if let Err(error) = crate::pr_data::helpers::assert_main_checkout_clean_for_default_merge(
            &*orch.services.git,
            &repo_path,
            &default_branch,
        ) {
            terminal("failed", error.clone()).await;
            return Err(failed(error));
        }
    }
    let mut landing =
        match land_on_default(orch, attempt_id, &subject, method, None, &journal).await {
            Ok(landing) => landing,
            Err(LandingError::BaseMoved(why)) => {
                terminal("failed", why.clone()).await;
                return Err(RequestLandingError::BaseMoved(why));
            }
            Err(LandingError::Failed(error)) => {
                terminal("failed", error.clone()).await;
                return Err(failed(error));
            }
        };
    let Some(landed_commit) = landing.landed_commit.clone() else {
        terminal(
            "failed",
            "the landing reported no landed commit".to_string(),
        )
        .await;
        return Err(failed("the landing reported no landed commit".to_string()));
    };
    // No merge request records this landing: the publication's own journal
    // does. One whose local recording is still pending stays `executing`, so
    // landing recovery finishes it (`landing_record::settle_publication`'s
    // request arm).
    if let Some(published) = landing.published.take() {
        if published.recording_pending.is_none() {
            let publication_journal = MergeAttemptJournal {
                attempt_id: &published.attempt_id,
                ..journal
            };
            if let Err(error) = super::landing_record::journal_publication_outcome(
                &db,
                &publication_journal,
                &published.publication,
                &PublicationOutcome::Accepted { detail: None },
            )
            .await
            {
                log::warn!(
                    "request landing {attempt_id}: publication outcome not journaled: {error}"
                );
            }
        }
    }
    terminal(
        "succeeded",
        serde_json::json!({ "landedCommit": landed_commit }).to_string(),
    )
    .await;
    landing.reservation = None;
    after_default_landing(orch, &db, &subject, &stored_default, &label, checkout).await;
    Ok(RequestLanding { landed_commit })
}

/// The follow-ups a landing on the default branch owes, with nothing about an
/// issue or a merge request: the project checkout is brought to it, then the
/// base-advance follow-ups run (origin import and default-bookmark reconcile,
/// main-cadence checks, publication, service and code-map notices).
async fn after_default_landing(
    orch: &Orchestrator,
    db: &LocalDb,
    subject: &LandingSubject,
    stored_default: &str,
    label: &str,
    checkout: RequestCheckout,
) {
    // A caller that checked only its own files moves the checkout itself after
    // the landing (a Settings save's re-checked switch), so a repair declined
    // over those files is not the operator's to be told about. The repair
    // still runs: the landing's export already ran the same one.
    super::merge::reconcile_project_checkout(
        orch,
        &subject.project_id,
        &subject.repo_path,
        stored_default,
        &subject.target_branch,
        super::merge::CheckoutReconciliation::RepairLocalFold,
        checkout == RequestCheckout::WholeCheckoutClean,
    )
    .await;
    let advance = crate::orchestrator::base_advance::BaseAdvance {
        project_id: &subject.project_id,
        base_branch: &subject.target_branch,
        repo_path: &subject.repo_path,
        merged_branch: None,
        label,
    };
    if let Err(error) =
        crate::orchestrator::base_advance::follow_base_advance(orch, db, &advance).await
    {
        log::warn!("{label}: the base-advance follow-ups did not complete: {error}");
    }
}

/// Retire a request branch once its commit landed: only while the branch is
/// exactly `landed_commit` and that commit is on `target`, under the branch's
/// reservation, the store lock and its write permit. A request branch is never
/// pushed, so its local copies are all there is.
pub(crate) async fn retire_request_branch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    target: &str,
    landed_commit: &str,
) -> Result<(), String> {
    let (jj, target, landed) = (
        crate::jj::environment(&orch.jj_binary_path, &orch.config_dir),
        target.to_string(),
        landed_commit.to_string(),
    );
    let name = branch.to_string();
    end_request_branch(
        orch,
        project_id,
        branch,
        "retire a landed request branch",
        move |store| {
            let state = crate::jj::read_local_branch_state(store, &name)?;
            if state.bookmark.as_deref() != Some(landed.as_str())
                || !crate::jj::bookmark_landed_in(&jj, store, &name, &target)
            {
                return Ok(crate::jj::Retirement::Refused(format!(
                "`{name}` is not exactly its landed commit {landed} on `{target}` (it is at {:?})",
                state.bookmark
            )));
            }
            crate::jj::retire_bookmark_expecting(store, &name, &state)
        },
    )
    .await
}

/// Discard a request branch whose commit did not land (the base moved, or the
/// attempt failed after its seal), while it is still exactly `expected_head`
/// and that head carries this attempt's trailer
/// (`crate::jj::discard_unlanded_bookmark_expecting`).
pub(crate) async fn discard_request_branch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    expected_head: &str,
) -> Result<(), String> {
    let (name, head) = (branch.to_string(), expected_head.to_string());
    end_request_branch(
        orch,
        project_id,
        branch,
        "discard an unlanded request branch",
        move |store| crate::jj::discard_unlanded_bookmark_expecting(store, &name, &head),
    )
    .await
}

/// Discard an upstream sync's branch that did not land, while it is still
/// exactly `expected_head`. A merge the sync sealed carries the attempt's
/// trailer and is discarded as a request branch is ([`discard_request_branch`]).
/// A behind-only sync's head is upstream's own commit, which carries no
/// trailer: it is discarded only while the store's `<upstream_branch>@upstream`
/// still contains it, so the bookmark's removal loses nothing.
pub(crate) async fn discard_sync_branch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    expected_head: &str,
    upstream_branch: Option<&str>,
) -> Result<(), String> {
    if !crate::jj::request_attempt_of(branch).is_some_and(crate::jj::is_upstream_sync_attempt) {
        return Err(format!("`{branch}` is not an upstream sync's branch"));
    }
    let jj = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let (name, head) = (branch.to_string(), expected_head.to_string());
    let kept_by = upstream_branch.map(|upstream| {
        format!(
            "remote_bookmarks(exact:{upstream:?}, exact:{:?})",
            crate::orchestrator::upstream_sync::UPSTREAM_REMOTE
        )
    });
    end_request_branch(
        orch,
        project_id,
        branch,
        "discard an unlanded upstream sync branch",
        move |store| {
            let upstreams = kept_by.is_some_and(|kept_by| {
                crate::jj::revset_commit(&jj, store, &format!("{head} & ::({kept_by})")).is_some()
            });
            if !upstreams {
                return crate::jj::discard_unlanded_bookmark_expecting(store, &name, &head);
            }
            let state = crate::jj::read_local_branch_state(store, &name)?;
            if state.bookmark.as_deref() != Some(head.as_str())
                || state
                    .git_ref
                    .as_deref()
                    .is_some_and(|git_ref| git_ref != head)
            {
                return Ok(crate::jj::Retirement::Refused(format!(
                    "`{name}` is not at {head} (bookmark {:?}, git ref {:?})",
                    state.bookmark, state.git_ref
                )));
            }
            crate::jj::retire_bookmark_expecting(store, &name, &state)
        },
    )
    .await
}

/// The project's database and its jj store.
async fn project_store(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<(std::sync::Arc<LocalDb>, PathBuf), String> {
    let db = crate::execution::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let repo_path = db
        .query_opt_text(
            "SELECT repo_path FROM projects WHERE id = ?1",
            params![project_id],
        )
        .await
        .map_err(|error| format!("the project is unreadable: {error}"))?
        .ok_or_else(|| format!("project {project_id} is gone"))?;
    let store = crate::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
    Ok((db, store))
}

/// What [`seal_request_edits`] sealed.
#[derive(Debug)]
pub(crate) struct SealedEdits<T> {
    pub(crate) commit: String,
    /// The target's tip the commit sits on.
    pub(crate) base: String,
    /// What the plan said about the edits.
    pub(crate) planned: T,
}

/// A plan for [`seal_request_edits`]: the commit message, the edits, and what
/// the caller keeps about them; `None` when the tip needs nothing.
pub(crate) type PlannedEdits<T> = Option<(String, Vec<crate::jj::LandingTreeEdit>, T)>;

/// Seal one commit on the fresh request branch `branch` whose only parent is
/// `target`'s tip, its edits planned by `plan` against that tip. The plan and
/// the seal happen under one hold of the store lock, so no landing moves
/// `target` between them, and the commit lands later through
/// [`land_request_commit`] only if `target` is still that tip. `Ok(None)` when
/// the plan needs nothing; then no branch is made.
pub(crate) async fn seal_request_edits<T>(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    target: &str,
    plan: impl FnOnce(&crate::jj::JjEnv, &Path, &str) -> Result<PlannedEdits<T>, String>,
) -> Result<Option<SealedEdits<T>>, String> {
    sealing(
        orch,
        project_id,
        branch,
        "seal a request commit",
        |jj, store| {
            let base = crate::jj::bookmark_commit(jj, store, target)
                .ok_or_else(|| format!("the store has no `{target}`"))?;
            let Some((message, edits, planned)) = plan(jj, store, &base)? else {
                return Ok(None);
            };
            let commit =
                crate::jj::commit_edits_on_new_bookmark(store, branch, &base, &message, &edits)?;
            Ok(Some(SealedEdits {
                commit,
                base,
                planned,
            }))
        },
    )
    .await
}

/// Seal an upstream sync's head on the fresh request branch `branch`: `plan`
/// reads `target`'s tip and answers with the existing commit to point the
/// branch at, or with why there is none (`Err(T)`, and then no branch is
/// made). The plan and the seal happen under one hold of the store lock and
/// the branch's write permit, so no landing moves `target` between them.
pub(crate) async fn seal_request_head<T>(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    target: &str,
    plan: impl FnOnce(&crate::jj::JjEnv, &Path, &str) -> Result<Result<String, T>, String>,
) -> Result<Result<SealedEdits<()>, T>, String> {
    sealing(
        orch,
        project_id,
        branch,
        "seal an upstream sync",
        |jj, store| {
            let base = crate::jj::bookmark_commit(jj, store, target)
                .ok_or_else(|| format!("the store has no `{target}`"))?;
            match plan(jj, store, &base)? {
                Ok(commit) => {
                    crate::jj::create_bookmark_at_commit(store, branch, &commit)?;
                    Ok(Ok(SealedEdits {
                        commit,
                        base,
                        planned: (),
                    }))
                }
                Err(why) => Ok(Err(why)),
            }
        },
    )
    .await
}

/// Run `seal` on the project's store under the fresh request branch's
/// reservation, the store lock, the store's object lease and the branch's
/// write permit.
async fn sealing<R>(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    what: &str,
    seal: impl FnOnce(&crate::jj::JjEnv, &Path) -> Result<R, String>,
) -> Result<R, String> {
    if !crate::jj::is_request_branch(branch) {
        return Err(format!(
            "refusing to seal `{branch}`: it is not a request branch"
        ));
    }
    let (db, store) = project_store(orch, project_id).await?;
    let reservation = orch
        .reserve_branches(&store, &[branch], what, LANDING_RESERVATION_WAIT)
        .await?;
    let guard = orch
        .acquire_jj_store_lock(
            &store,
            crate::orchestrator::StoreLockClass::Foreground,
            format!("{what}: {branch}"),
        )
        .await;
    let _lease = crate::jj::StoreObjectLease::for_store(&store)?;
    let _permit = guard
        .branch_write_permit(
            &db,
            &reservation,
            project_id,
            branch,
            crate::orchestrator::BatchAdmission::None,
        )
        .await
        .map_err(|refusal| refusal.to_string())?;
    let jj = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    guard.blocking_phase(what, || seal(&jj, &store))
}

/// End a request branch's life with `end`, under the branch's reservation, the
/// store lock, the store's object lease and the branch's write permit.
async fn end_request_branch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    what: &str,
    end: impl FnOnce(&Path) -> Result<crate::jj::Retirement, String>,
) -> Result<(), String> {
    if !crate::jj::is_request_branch(branch) {
        return Err(format!(
            "refusing to {what}: `{branch}` is not a request branch"
        ));
    }
    let (db, store) = project_store(orch, project_id).await?;
    let reservation = orch
        .reserve_branches(&store, &[branch], what, LANDING_RESERVATION_WAIT)
        .await?;
    let guard = orch
        .acquire_jj_store_lock(
            &store,
            crate::orchestrator::StoreLockClass::Foreground,
            format!("{what}: {branch}"),
        )
        .await;
    let _lease = crate::jj::StoreObjectLease::for_store(&store)?;
    let _permit = guard
        .branch_write_permit(
            &db,
            &reservation,
            project_id,
            branch,
            crate::orchestrator::BatchAdmission::None,
        )
        .await
        .map_err(|refusal| refusal.to_string())?;
    match guard.blocking_phase("end a request branch", || end(&store))? {
        crate::jj::Retirement::Retired => Ok(()),
        crate::jj::Retirement::Refused(why) | crate::jj::Retirement::Partial(why) => {
            Err(format!("`{branch}` was not ended ({what}): {why}"))
        }
    }
}

/// Validate a prospect off the store lock: every changed file parses, and
/// every bound identifier holds its invariant. `Ok` carries whether the
/// landed diff is previewable, for the publication intent to record.
async fn validate_prospect(
    orch: &Orchestrator,
    store: &Store,
    merge_context: &LandingSubject,
    prospect: &Prospect,
) -> Result<Option<bool>, String> {
    let _validate = super::merge_metrics::time(super::merge_metrics::Phase::Validate);
    // Relevance reads the prepared source head's diff, the tree a preview can
    // serve, never the bound merge commit, whose rewrites no preview shows.
    let preview_relevant = crate::previews::relevance::for_landing(
        orch,
        &merge_context.project_id,
        Path::new(&merge_context.repo_path),
        &merge_context.default_branch,
        &prospect.prepared.base_commit,
        &prospect.prepared.head_after,
    )
    .await;

    let (head, tip) = (
        prospect.merge.commit_id.clone(),
        prospect.merge.target_tip.clone(),
    );
    // Off the store lock, so every read is pinned to an operation that indexes
    // both commits: an unpinned jj read would merge a split operation log behind
    // the writer. The unpublished prospect owns its immutable index, and the
    // caller's object lease keeps its objects from reclamation.
    let jj = store.jj.at_operation(&prospect.merge.operation);
    let path = store.path.clone();
    let (target, source) = (
        merge_context.target_branch.clone(),
        merge_context.source_branch.clone(),
    );
    let rules = prospect.judged.clone();
    let expected = prospect.merge.tree_hash.clone();
    tokio::task::spawn_blocking(move || {
        let tree = crate::jj::sealed_tree_hash_via_git(&jj, &path, &head)?;
        if tree != expected {
            return Err(format!(
                "Refusing to merge: judged head {head} has tree {tree}, not {expected}"
            ));
        }
        if !crate::jj::revset_descends_from(&jj, &path, &head, &tip) {
            return Err(format!(
                "Refusing to merge: judged head {head} does not contain prepared target {tip}"
            ));
        }
        bind::validate_landing(&jj, &path, &head, &tip, &target, &source, &rules)
    })
    .await
    .map_err(|error| format!("landing validation did not finish: {error}"))??;
    Ok(preview_relevant)
}

/// Prepare the source onto the landing target, then build the merge result on
/// exactly the prepared coordinate. `origin_read` says whether a project with
/// a remote reads origin's target first or may lease on the store's record.
async fn prepare_prospect(
    orch: &Orchestrator,
    owner_id: &str,
    merge_context: &LandingSubject,
    method: &str,
    store: &Store,
    reservation: &Arc<BranchReservation>,
    origin_read: OriginRead,
) -> Result<Built, String> {
    let source = merge_context.source_branch.as_str();
    reservation_covers(reservation, store, merge_context)?;
    if !merge_context.is_local {
        let recorded = match origin_read {
            OriginRead::Recorded => {
                recorded_origin_target(store, &merge_context.target_branch).await
            }
            OriginRead::Fetch => None,
        };
        match recorded {
            Some(recorded) => log::debug!(
                "landing[{owner_id}]: the store's `{}` is its recorded copy of origin's ({recorded}); \
                 leasing on it without a fetch",
                merge_context.target_branch
            ),
            None => take_origin_target(orch, store, merge_context, reservation).await?,
        }
    }
    let prepared = match prepare_landing_source(orch, owner_id, merge_context, reservation).await {
        Ok(prepared) => prepared,
        Err(SourceRefusal::BaseMoved(why)) => return Ok(Built::BaseMoved(why)),
        Err(SourceRefusal::Refused(error)) => return Err(error),
    };
    let wait = super::merge_metrics::time(super::merge_metrics::Phase::LockWait);
    let guard = orch
        .acquire_jj_store_lock(
            &store.path,
            crate::orchestrator::StoreLockClass::Foreground,
            format!("landing prospect for {source}"),
        )
        .await;
    drop(wait);
    let _build = super::merge_metrics::time(super::merge_metrics::Phase::Build);
    build_prospect(
        orch,
        merge_context,
        method,
        store,
        prepared,
        &guard,
        reservation,
    )
    .await
}

/// Bring origin's copy of the default branch into the store, so the source is
/// prepared onto the target the landing publishes onto. A store copy that is
/// not exactly origin's afterwards (diverged, or ahead with commits origin
/// never took) is refused: the default branch's landing is leased on, and
/// built onto, one exact commit both hold.
pub(super) async fn take_origin_target(
    orch: &Orchestrator,
    store: &Store,
    merge_context: &LandingSubject,
    reservation: &BranchReservation,
) -> Result<(), String> {
    let taken = judge_origin_target(orch, store, merge_context, reservation).await?;
    if let crate::jj::OriginFastForward::Diverged { local, remote } = &taken.judged {
        return Err(origin_target_refusal(
            merge_context,
            format!(
                "the store's `{}` ({local}) and origin's ({remote}) have diverged",
                merge_context.target_branch
            ),
        ));
    }
    if taken.local.as_deref() != Some(taken.origin.as_str()) {
        // The store holds origin's copy and more: the unlanded-default
        // incident, which this landing now waits on.
        if matches!(taken.judged, crate::jj::OriginFastForward::Current { .. }) {
            crate::orchestrator::unlanded_default::landing_refused(
                orch,
                &merge_context.project_id,
                &merge_context.target_branch,
                merge_context.record_id(),
            );
        }
        return Err(origin_target_refusal(
            merge_context,
            format!(
                "the store's `{}` is at {:?}, not origin's {}",
                merge_context.target_branch, taken.local, taken.origin
            ),
        ));
    }
    Ok(())
}

/// The store's `target` when it is exactly the store's tracked record of
/// origin's copy, which a landing may lease on without asking origin: the
/// publication's compare-and-swap asks origin anyway, and refuses with nothing
/// pushed when origin holds anything else. `None` when there is no tracked
/// record, the store's target is anything else (ahead of origin's, diverged,
/// conflicted, absent), or the store cannot be read at one settled operation;
/// the landing then reads origin first.
///
/// A literal read with no store lock taken: it only decides whether to ask
/// origin. The landing's reservation keeps the target still, and the
/// prepared target is checked again under the lock before anything lands.
pub(super) async fn recorded_origin_target(store: &Store, target: &str) -> Option<String> {
    let (path, branch) = (store.path.clone(), target.to_string());
    let read =
        tokio::task::spawn_blocking(move || {
            let (recorded, tracked) = cairn_vcs::recorded_origin_bookmark(&path, &branch)?;
            let local = cairn_vcs::local_bookmark_targets(&path, &branch)?;
            Ok::<_, String>(recorded.filter(|recorded| {
                tracked && matches!(local.as_slice(), [only] if only == recorded)
            }))
        })
        .await
        .map_err(|error| format!("the read did not finish: {error}"))
        .and_then(|read| read);
    read.unwrap_or_else(|error| {
        log::debug!(
            "the store's record of origin's `{target}` could not be read, so the landing reads \
             origin: {error}"
        );
        None
    })
}

/// Origin's copy of a landing target, and what the store made of it.
pub(super) struct OriginTarget {
    /// The commit origin's copy names.
    pub(super) origin: String,
    /// The store's judgement of it. Each route decides which shapes it can
    /// land on: the default branch only the store's own copy, a managed
    /// integration branch also one the transport's supersession proof must
    /// settle (`Superseded` and `Diverged` by the hidden-commit test, which
    /// a dormant child's visible old commit alone can turn into `Diverged`).
    pub(super) judged: crate::jj::OriginFastForward,
    /// The store's target afterwards, read under the same lock.
    pub(super) local: Option<String>,
}

/// The refusal of a landing because of what origin's copy of its target is.
pub(super) fn origin_target_refusal(merge_context: &LandingSubject, why: String) -> String {
    let (source, target) = (
        merge_context.source_branch.as_str(),
        merge_context.target_branch.as_str(),
    );
    format!("Refusing to merge `{source}` into `{target}`: {why}. `{target}` was not advanced.")
}

/// Read origin's copy of the landing target with no store lock held, then
/// judge it under the lock, taking it into the store when it is a pure
/// fast-forward of the store's copy, which the landing's reservation of the
/// target entitles it to move. A copy that diverged from the store's is
/// refused: neither could be leased on the other. Each route decides which of
/// the remaining shapes it can land on.
pub(super) async fn judge_origin_target(
    orch: &Orchestrator,
    store: &Store,
    merge_context: &LandingSubject,
    reservation: &BranchReservation,
) -> Result<OriginTarget, String> {
    let (source, target) = (
        merge_context.source_branch.as_str(),
        merge_context.target_branch.as_str(),
    );
    let refuse = |why: String| origin_target_refusal(merge_context, why);
    let fetch = super::merge_metrics::time(super::merge_metrics::Phase::Fetch);
    // Recorded as a look at origin, so the base-branch registry holds what
    // the landing learned and when.
    let observed = crate::orchestrator::base_branch_sync::fetch_origin_observation_serialized(
        orch,
        Path::new(&merge_context.repo_path),
        target,
        crate::orchestrator::base_branch_sync::FetchRecord {
            project_id: &merge_context.project_id,
            source: crate::orchestrator::base_branch_sync::Source::Fetch,
        },
    )
    .await
    .map_err(|error| refuse(format!("origin's `{target}` could not be read ({error})")))?
    .ok_or_else(|| refuse(format!("origin has no `{target}`")))?;
    drop(fetch);
    let wait = super::merge_metrics::time(super::merge_metrics::Phase::LockWait);
    let guard = orch
        .acquire_jj_store_lock(
            &store.path,
            crate::orchestrator::StoreLockClass::Foreground,
            format!("take origin's {target} for landing {source}"),
        )
        .await;
    drop(wait);
    let take = super::merge_metrics::time(super::merge_metrics::Phase::Take);
    // Under the lock, so a fence the previous holder recorded is seen. A fence
    // on the target or source, in any open database, refuses the take; every
    // other fenced bookmark is named so the import leaves it where its recorded
    // repair expects it.
    let preserved = crate::orchestrator::branch_recovery::preserved_import_bookmarks(
        orch,
        &store.path,
        &[target, source],
        &format!("Taking origin's `{target}` before this merge"),
    )
    .await
    .map_err(refuse)?;
    let db = crate::execution::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
        .await
        .map_err(|error| refuse(format!("the project's database is unavailable: {error}")))?;
    // The take moves only the target (its local bookmark, tracked remote and
    // export, each by compare-and-swap), so the target's permit admits it. It
    // runs the supersession proof, so it runs on a blocking worker, and that
    // worker owns the guard by value from the permit until the take returns,
    // even if this caller stops awaiting meanwhile.
    let (jj, path, branch, seen) = (
        store.jj.preserving_import_bookmarks(preserved),
        store.path.clone(),
        target.to_string(),
        observed.clone(),
    );
    guard
        .branch_write_permit(
            &db,
            reservation,
            &merge_context.project_id,
            target,
            merge_context.issue_id.as_deref().map_or(
                crate::orchestrator::BatchAdmission::None,
                crate::orchestrator::BatchAdmission::LandingIssue,
            ),
        )
        .await
        .map_err(|refusal| refuse(refusal.to_string()))?;
    let joined = tokio::task::spawn_blocking(move || {
        let taken = guard.blocking_phase("take origin's landing target", || {
            #[cfg(test)]
            origin_take_barrier::reached(&path);
            let judged = crate::jj::fast_forward_branch_from_origin(&jj, &path, &branch, &seen)?;
            Ok::<_, String>((judged, crate::jj::bookmark_commit(&jj, &path, &branch)))
        });
        (guard, taken)
    })
    .await;
    drop(take);
    // Reported here, on the landing's task: the worker cannot see the merge
    // attempt's collector.
    if !matches!(&joined, Ok((_, Ok(_)))) {
        super::merge_metrics::note_unobserved_writes(&[target]);
    }
    let (guard, taken) = joined
        .map_err(|error| refuse(format!("the origin take worker did not finish: {error}")))?;
    let (judged, local) = taken.map_err(refuse)?;
    if let crate::jj::OriginFastForward::Advanced { from, to } = &judged {
        super::merge_metrics::note_bookmark_writes(&[(target, from.as_str(), to.as_str())]);
    }
    // A stacked target is the head of its own open pull request.
    if let Some(head) = judged.settled_head() {
        project_landing_heads(&db, &merge_context.project_id, &[(target, head)])
            .await
            .map_err(refuse)?;
    }
    drop(guard);
    Ok(OriginTarget {
        origin: observed,
        judged,
        local,
    })
}

/// Why the store no longer holds `prepared`, if it does not: the source
/// bookmark at the prepared head and the target bookmark at the prepared target
/// commit. Origin's target is not compared here: the publication's lease on
/// the exact prepared target is the authority on that. The caller holds the
/// store lock.
pub(super) fn coordinate_moved(
    store: &Store,
    merge_context: &LandingSubject,
    prepared: &PreparedBranch,
) -> Option<String> {
    let (source, target) = (
        merge_context.source_branch.as_str(),
        merge_context.target_branch.as_str(),
    );
    let source_now = crate::jj::bookmark_commit(&store.jj, &store.path, source);
    if source_now.as_deref() != Some(prepared.head_after.as_str()) {
        return Some(format!(
            "`{source}` is at {source_now:?}, not the prepared {}",
            prepared.head_after
        ));
    }
    let target_now = crate::jj::bookmark_commit(&store.jj, &store.path, target);
    if target_now.as_deref() != Some(prepared.base_commit.as_str()) {
        return Some(format!(
            "`{target}` is at {target_now:?}, not the prepared {}",
            prepared.base_commit
        ));
    }
    None
}

/// Plan binding against the prepared target without installing a bind commit.
/// Preparation already carried the source onto that target. The caller holds
/// the store lock and has checked the source bookmark at the prepared head.
fn bind_prepared(
    store: &Store,
    merge_context: &LandingSubject,
    prepared: &PreparedBranch,
    rules: &[(String, IdentifierRule)],
) -> Result<bind::BindPlan, String> {
    let descends = crate::jj::revset_commit(
        &store.jj,
        &store.path,
        &format!("{} & ::{}", prepared.base_commit, prepared.head_after),
    )
    .is_some();
    if !descends {
        return Err(format!(
            "Refusing to merge `{}`: its prepared head {} does not descend from `{}` at {}.",
            merge_context.source_branch,
            prepared.head_after,
            merge_context.target_branch,
            prepared.base_commit
        ));
    }
    bind::plan_onto(
        &store.jj,
        &store.path,
        &merge_context.source_branch,
        &prepared.head_after,
        &prepared.base_commit,
        &merge_context.target_branch,
        rules,
    )
}

/// The merge result as it would land on exactly `prepared`, computed without
/// publishing a live operation or changing refs. The caller holds the store lock.
async fn build_prospect(
    orch: &Orchestrator,
    merge_context: &LandingSubject,
    method: &str,
    store: &Store,
    prepared: PreparedBranch,
    guard: &JjStoreGuard,
    reservation: &BranchReservation,
) -> Result<Built, String> {
    if let Some(moved) = coordinate_moved(store, merge_context, &prepared) {
        return Ok(Built::Moved(moved));
    }
    let (source_tip, target_tip) = (prepared.head_after.clone(), prepared.base_commit.clone());
    let mode = crate::orchestrator::catch_up::mode_for_project(
        orch,
        &merge_context.project_id,
        &store.path,
        &merge_context.source_branch,
    )
    .await?;
    if let Some(mode) = mode.as_ref() {
        crate::orchestrator::catch_up::landing_review_gate(
            orch,
            mode,
            &store.jj,
            &store.path,
            &merge_context.target_branch,
            &target_tip,
        )
        .await?;
    }
    let config = {
        let db =
            crate::execution::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
                .await
                .map_err(|error| error.to_string())?;
        crate::config::project_source_context::ProjectSourceContext::load_in(
            &db,
            &orch.config_dir,
            &merge_context.project_id,
        )
        .await
        .map_err(|error| {
            format!("the project's config source, which declares its landing rules, could not be selected: {error}")
        })?
    };
    let rules = landing::identifier_rules(&landing::landing_settings_at(
        &config.source(),
        &store.jj,
        &store.path,
        &target_tip,
    ))?;
    // An exact source (a request branch) lands as exactly its sealed commit,
    // so nothing binds it; one that touches an identifier is still judged by
    // the identifier invariants. That is how a repair of provisional
    // identifiers a merge left on the default branch lands
    // (`orchestrator::landing::repair`).
    let exact = matches!(
        prepared.provenance,
        crate::orchestrator::base_advance::preparation::Provenance::Exact { .. }
    );
    let touches =
        bind::touches_identifiers(&store.jj, &store.path, &source_tip, &target_tip, &rules)?;
    let binds = !exact && (mode.is_some() || touches);
    let plan = if binds {
        bind_prepared(store, merge_context, &prepared, &rules)?
    } else {
        bind::BindPlan::default()
    };
    let judged = if binds || touches { rules } else { Vec::new() };
    let edits = plan
        .edits
        .iter()
        .map(bind::FileEdit::landing_tree_edit)
        .collect::<Vec<_>>();
    let message = if method == "squash" || method == UPSTREAM_MERGE_METHOD {
        merge_context.title.clone()
    } else {
        plan.commit_message()
    };
    // An exact sync source already is the merge, sealed on the target's tip;
    // a pull request's merge is built here from its prepared tree.
    let upstream_parent = match (
        method == UPSTREAM_MERGE_METHOD,
        merge_context.upstream_sync_tip(),
    ) {
        (false, _) => None,
        (true, Some(tip)) => Some(tip.to_string()),
        (true, None) => {
            Some(upstream_merge_parent(orch, store, merge_context, &source_tip, &target_tip).await?)
        }
    };
    let builds_merge = upstream_parent.as_deref().filter(|_| !exact);
    let merge = prospective_default_landing(
        orch,
        merge_context,
        method,
        &target_tip,
        &source_tip,
        guard,
        reservation,
        &edits,
        &message,
        builds_merge,
    )
    .await?;
    if merge.source_tip != source_tip || merge.target_tip != target_tip {
        return Ok(Built::Moved(
            "detached landing does not match its prepared coordinate".into(),
        ));
    }
    Ok(Built::Ready(Box::new(Prospect {
        prepared,
        merge,
        binds,
        judged,
        plan,
        upstream_parent,
    })))
}

/// The upstream commit a Sync with upstream pull request merges: the one head
/// of what its prepared head holds of the store's `<branch>@upstream` beyond
/// the target's tip. A branch that took nothing of upstream, or several
/// unrelated upstream heads, is refused with what to do. The caller holds the
/// store lock.
async fn upstream_merge_parent(
    orch: &Orchestrator,
    store: &Store,
    merge_context: &LandingSubject,
    source_tip: &str,
    target_tip: &str,
) -> Result<String, String> {
    let (source, target) = (
        merge_context.source_branch.as_str(),
        merge_context.target_branch.as_str(),
    );
    let db = crate::execution::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let branch = crate::projects::crud::get_db(&db, &merge_context.project_id)
        .await
        .map_err(|error| error.to_string())?
        .filter(|project| project.upstream_full_name.is_some())
        .and_then(|project| project.upstream_default_branch)
        .ok_or_else(|| {
            format!(
                "Refusing to merge `{source}` into `{target}` as a merge with upstream: the \
                 project records no upstream. `{target}` was not advanced."
            )
        })?;
    let remote = crate::orchestrator::upstream_sync::UPSTREAM_REMOTE;
    let upstream_tip = crate::jj::remote_bookmark_target(&store.path, remote, &branch)?;
    let Some(upstream_tip) = upstream_tip else {
        return Err(format!(
            "Refusing to merge `{source}` into `{target}` as a merge with upstream: the store \
             holds no `{branch}@{remote}` (is upstream tracking on?). `{target}` was not \
             advanced."
        ));
    };
    let revset = format!("heads((::{source_tip} & ::{upstream_tip}) ~ ::{target_tip})");
    let heads: Vec<String> = jj_log(
        store,
        &revset,
        "commit_id ++ \"\\n\"",
        "upstream merge parent",
    )?
    .lines()
    .map(str::trim)
    .filter(|line| !line.is_empty())
    .map(str::to_string)
    .collect();
    match heads.as_slice() {
        [parent] => Ok(parent.clone()),
        [] => Err(format!(
            "Refusing to merge `{source}` into `{target}`: this is the project's Sync with \
             upstream issue, so it lands as a merge with upstream, but the branch does not \
             merge upstream's `{branch}`. In the branch run `jj new @ {upstream_tip}`, resolve \
             the conflicts, and merge again. `{target}` was not advanced."
        )),
        several => Err(format!(
            "Refusing to merge `{source}` into `{target}`: the branch takes in {} separate \
             upstream heads ({}), so no one two-parent merge records it. Merge upstream's \
             `{branch}` at {upstream_tip} once (`jj new @ {upstream_tip}`) and merge again. \
             `{target}` was not advanced.",
            several.len(),
            several.join(", ")
        )),
    }
}

/// The shape a default landing publishes, as its fold produces it: `squash`
/// mints one commit on the target; [`UPSTREAM_MERGE_METHOD`] publishes one
/// commit whose second parent is upstream's; any other method (a workspace
/// pull request's forced `merge`, an operator request's or a behind-only
/// upstream sync's exact head) fast-forwards the target to the prepared head,
/// keeping its commits. Recovery and refresh judge origin's history by the
/// journaled shape, so it must name what was actually published.
fn publication_shape(method: &str) -> PublicationShape {
    match method {
        "squash" => PublicationShape::Squash,
        UPSTREAM_MERGE_METHOD => PublicationShape::Merge,
        _ => PublicationShape::FastForward,
    }
}

/// Revalidate the prepared coordinate, then journal and install or publish the
/// exact judged candidate. The reservation outlives any network lock release.
#[allow(clippy::too_many_arguments)] // the eight are one landing's coordinate set; bundling them would churn the import's hottest file
async fn land_if_unchanged(
    orch: &Orchestrator,
    merge_context: &LandingSubject,
    method: &str,
    store: &Store,
    prospect: &Prospect,
    preview_relevant: Option<bool>,
    guard: JjStoreGuard,
    reservation: &BranchReservation,
    journal: &MergeAttemptJournal<'_>,
    sync_admission: Option<crate::orchestrator::upstream_merge::SyncAdmission>,
) -> Result<Attempt, String> {
    // The admission below is timed as its own phase, nested in this one.
    let recheck = super::merge_metrics::time(super::merge_metrics::Phase::Recheck);
    reservation_covers(reservation, store, merge_context)?;
    if let Some(moved) = coordinate_moved(store, merge_context, &prospect.prepared) {
        log::info!("landing: {moved}; preparing again");
        return Ok(Attempt::StoreMoved);
    }
    if !prepared_landing_holds(orch, merge_context, &prospect.prepared, &guard).await? {
        return Ok(Attempt::StoreMoved);
    }
    // Both branches are admitted before anything is folded or pushed; the
    // reservation keeps the admission true while the guard is free.
    admit_landing_writers(orch, &guard, reservation, merge_context).await?;
    drop(recheck);
    let commit = prospect.merge.commit_id.clone();
    if merge_context.is_local {
        // The immutable candidate has not moved either live coordinate.
        let db =
            crate::execution::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
                .await
                .map_err(|error| error.to_string())?;
        let published = super::landing_record::begin_landing_publication(
            &db,
            journal,
            Publication {
                target_branch: merge_context.target_branch.clone(),
                expected_old: prospect.prepared.base_commit.clone(),
                target_before: prospect.prepared.base_commit.clone(),
                landing_commit: commit.clone(),
                landing_tree: prospect.merge.tree_hash.clone(),
                source_branch: merge_context.source_branch.clone(),
                source_before: prospect.prepared.head_after.clone(),
                source_after: commit.clone(),
                shape: publication_shape(method),
                merge_parent: prospect.upstream_parent.clone(),
            },
            true,
            preview_relevant,
        )
        .await?;
        drop(sync_admission);
        let install = super::merge_metrics::time(super::merge_metrics::Phase::Install);
        let moves = [
            (
                merge_context.target_branch.as_str(),
                prospect.prepared.base_commit.as_str(),
                commit.as_str(),
            ),
            (
                merge_context.source_branch.as_str(),
                prospect.prepared.head_after.as_str(),
                commit.as_str(),
            ),
        ];
        guard.blocking_phase("install local landing", || {
            advance_landing_bookmarks(store, &moves)
        })?;
        drop(install);
        let _recording = super::merge_metrics::time(super::merge_metrics::Phase::Bookkeeping);
        let heads = landed_heads(
            &merge_context.target_branch,
            &commit,
            &merge_context.source_branch,
            &prospect.prepared.head_after,
        );
        if let Err(error) = project_landing_heads(&db, &merge_context.project_id, &heads).await {
            log::warn!("landing: {error}");
        }
        if let Err(error) = repoint_landed_children(orch, merge_context, &guard).await {
            log::warn!("landing: {error}");
        }
        return Ok(Attempt::Landed(Box::new(Landed {
            commit: Some(commit),
            published: Some(published),
        })));
    }

    // Pin the detached object for transport; live coordinates remain prepared.
    let repo_path = merge_context.repo_path.as_str();
    pin_landing(repo_path, journal.attempt_id, &commit)?;
    let publication = Publication {
        target_branch: merge_context.target_branch.clone(),
        expected_old: prospect.prepared.base_commit.clone(),
        // The default branch's store target is origin's: they are one commit.
        target_before: prospect.prepared.base_commit.clone(),
        landing_commit: commit.clone(),
        landing_tree: prospect.merge.tree_hash.clone(),
        source_branch: merge_context.source_branch.clone(),
        source_before: prospect.prepared.head_after.clone(),
        source_after: commit,
        shape: publication_shape(method),
        merge_parent: prospect.upstream_parent.clone(),
    };
    publish_pinned(
        orch,
        store,
        merge_context,
        guard,
        reservation,
        journal,
        publication,
        preview_relevant,
        PublishRefs::Target,
        sync_admission,
    )
    .await
}

/// Publish a pinned landing to origin with the store lock released, and settle
/// the store and the journal by origin's answer: the one publication path of
/// every ungated landing. The caller holds `guard`, has revalidated the
/// prepared coordinate under it, and has pinned `publication.landing_commit` as
/// [`landing_pin_ref`]`(journal.attempt_id)`; the store's bookmarks still name
/// the prepared target and source. The intent is journaled before anything is
/// sent, and the pin is released unless the outcome is unknown.
/// [`Attempt::OriginMoved`] when origin's target was no longer the leased one,
/// which restarts the landing from preparation with origin read first. Only
/// that refusal (`LeasedPushError::TargetMoved`) restarts it: every other
/// refusal, and an unknown outcome, is the landing's error. An upstream sync's
/// `sync_admission` is released once the intent is journaled: from there the
/// push has begun, and a switch turned afterwards no longer stops it.
#[allow(clippy::too_many_arguments)]
pub(super) async fn publish_pinned(
    orch: &Orchestrator,
    store: &Store,
    merge_context: &LandingSubject,
    guard: JjStoreGuard,
    reservation: &BranchReservation,
    journal: &MergeAttemptJournal<'_>,
    publication: Publication,
    preview_relevant: Option<bool>,
    refs: PublishRefs,
    sync_admission: Option<crate::orchestrator::upstream_merge::SyncAdmission>,
) -> Result<Attempt, String> {
    let source = merge_context.source_branch.as_str();
    let repo_path = merge_context.repo_path.as_str();
    let commit = publication.landing_commit.clone();
    let journaling = super::merge_metrics::time(super::merge_metrics::Phase::Bookkeeping);
    let db = crate::execution::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
        .await
        .map_err(|error| {
            unpin_landing(repo_path, journal.attempt_id);
            format!("the project's database is unavailable: {error}")
        })?;
    // In flight before its intent is visible, so no recovery pass can find
    // the intent without also finding it driven.
    let driving = PublicationInFlight::enter(journal.attempt_id).map_err(|error| {
        unpin_landing(repo_path, journal.attempt_id);
        format!("Refusing to merge `{source}`: {error}. Nothing was pushed.")
    })?;
    // A publication no recovery could find is never pushed.
    journal_publication_intent(&db, journal, &publication, preview_relevant)
        .await
        .map_err(|error| {
            unpin_landing(repo_path, journal.attempt_id);
            format!(
                "Refusing to merge `{source}`: the landing's publication intent could not be \
                 recorded ({error}). Nothing was pushed."
            )
        })?;
    drop(sync_admission);
    let outcome = |outcome: PublicationOutcome| {
        let (db, publication) = (db.clone(), publication.clone());
        async move {
            if let Err(error) =
                journal_publication_outcome(&db, journal, &publication, &outcome).await
            {
                log::warn!(
                    "landing: the publication outcome of {} was not journaled: {error}",
                    publication.landing_commit
                );
            }
        }
    };
    drop(journaling);
    let (guard, publish) = publish_released(
        orch,
        store,
        merge_context,
        guard,
        reservation,
        &publication,
        refs,
    )
    .await;
    // Releasing the pin and journaling a refused or unknown outcome.
    let _settling = super::merge_metrics::time(super::merge_metrics::Phase::Bookkeeping);
    // From here the store already holds the outcome: nothing below rolls the
    // operation log back. Only an unknown outcome keeps the pin, for recovery.
    let landed = match publish.unaccepted(source, &merge_context.target_branch, &commit) {
        Ok(settled) => {
            if !settled.keeps_pin {
                unpin_landing(repo_path, journal.attempt_id);
            }
            outcome(settled.outcome).await;
            settled.result
        }
        Err(unconfirmed) => {
            unpin_landing(repo_path, journal.attempt_id);
            if let Some(error) = unconfirmed.as_deref() {
                log::warn!(
                    "landing: origin accepted {commit} for `{}`, but recording it in the store \
                     did not complete: {error}",
                    merge_context.target_branch
                );
            }
            Ok(Attempt::Landed(Box::new(Landed {
                commit: Some(commit),
                // The caller journals the outcome once the landing is
                // recorded; the attempt stays driven until then.
                published: Some(PublishedLanding {
                    publication,
                    attempt_id: journal.attempt_id.to_string(),
                    recording_pending: unconfirmed,
                    _driving: driving,
                }),
            })))
        }
    };
    drop(guard);
    landed
}

// ─── The approval-gated landing ────────────────────────────────────────────────────────

/// What an approval-gated landing needs beyond an ordinary one.
pub(super) struct ApprovalGate<'a> {
    pub db: &'a LocalDb,
    pub enrollment_id: &'a str,
    pub description: Option<String>,
    pub attempt: MergeAttemptJournal<'a>,
}

/// Land on the default branch only on the selected phone's approval of exactly
/// this act. The full prepare-and-prospect loop runs, but the landing executes
/// once: an approval binds one act, so a moved coordinate ends the attempt
/// rather than retrying it. Returns a notice when the landing could not yet be
/// proven to the approvals service.
pub(super) async fn land_on_default_with_approval(
    orch: &Orchestrator,
    job_id: &str,
    merge_context: &MergeMrContext,
    method: &str,
    gate: ApprovalGate<'_>,
) -> Result<(DefaultLanding, Option<String>), String> {
    let journal = human_approval::AttemptJournal::new(gate.db, gate.attempt, 1);
    let credential = match crate::api::runner_credential() {
        Ok(credential) => credential,
        Err(error) => {
            journal
                .append(
                    cairn_common::approvals::ApprovalOutcome::PolicyUnavailable,
                    super::merge::JournalEntry {
                        detail: Some(error.clone()),
                        ..Default::default()
                    },
                )
                .await?;
            return Err(format!(
                "Refusing to merge into the project base branch: the approval phone cannot be \
                 asked because this runner has no approvals credential ({error})."
            ));
        }
    };
    let client = crate::approvals_client::ApprovalsClient::new(
        &*orch.services.http,
        orch.approval_keys.clone(),
        orch.runtime_admission_api_config(),
        credential,
    );
    let mut world =
        match GatedLanding::new(orch, job_id, merge_context, method, gate.attempt.attempt_id) {
            Ok(world) => world,
            Err(refusal) => {
                journal
                    .append(
                        cairn_common::approvals::ApprovalOutcome::Failed,
                        super::merge::JournalEntry {
                            detail: Some(refusal.clone()),
                            ..Default::default()
                        },
                    )
                    .await?;
                return Err(refusal);
            }
        };
    let ceremony = Ceremony {
        client: &client,
        journal: &journal,
        clock: &SystemClock,
        enrollment_id: gate.enrollment_id,
        project_id: &merge_context.project_id,
        attempt_id: gate.attempt.attempt_id,
        job_id,
        title: Some(merge_context.title.clone()),
        description: gate.description,
    };
    let approved = ceremony.run(&mut world).await?;
    let notice = (!approved.proven).then(|| {
        "The merge landed, but whether it is exactly the approved merge is not yet proven; the \
         approval stays unsettled until Cairn reconciles it."
            .to_string()
    });
    Ok((approved.landing, notice))
}

/// The default-branch landing as the approval ceremony drives it.
struct GatedLanding<'a> {
    orch: &'a Orchestrator,
    job_id: &'a str,
    merge_context: LandingSubject,
    method: &'a str,
    store: Store,
    owner: String,
    repo: String,
    prospect: Option<Prospect>,
    /// Whether the observed merge result's diff is previewable, for the
    /// adoption metric; `None` when it could not be judged.
    preview_relevant: Option<bool>,
    /// The configuration notice judged on the observed merge result.
    config_notice: Option<String>,
    /// The approval attempt, which names the landing pin.
    attempt_id: &'a str,
}

impl<'a> GatedLanding<'a> {
    fn new(
        orch: &'a Orchestrator,
        job_id: &'a str,
        merge_context: &'a MergeMrContext,
        method: &'a str,
        attempt_id: &'a str,
    ) -> Result<Self, String> {
        if method == UPSTREAM_MERGE_METHOD {
            return Err(format!(
                "Refusing to merge `{}` into the project base branch: it is the project's Sync \
                 with upstream pull request, which lands as a two-parent merge with upstream, \
                 and the approval ceremony does not yet support merge-shaped landings. Nothing \
                 was asked or landed.",
                merge_context.source_branch
            ));
        }
        let (owner, repo) = get_owner_repo(&merge_context.mr.repo_path).map_err(|error| {
            format!(
                "Refusing to merge into the project base branch: approval needs the project's \
                 GitHub repository, and it could not be resolved ({error})."
            )
        })?;
        Ok(Self {
            orch,
            job_id,
            merge_context: LandingSubject::from(merge_context),
            method,
            store: store_of(orch, &LandingSubject::from(merge_context)),
            owner,
            repo,
            prospect: None,
            preview_relevant: None,
            config_notice: None,
            attempt_id,
        })
    }

    fn remote(&self) -> bool {
        !self.merge_context.is_local
    }
}

fn jj_log(store: &Store, revset: &str, template: &str, label: &str) -> Result<String, String> {
    store.jj.run(
        &store.path,
        &[
            "log",
            "-r",
            revset,
            "--no-graph",
            "-T",
            template,
            "--ignore-working-copy",
        ],
        label,
    )
}

pub(super) fn store_commit_shape(store: &Store, commit: &str) -> Result<LandedShape, String> {
    let parents = jj_log(
        store,
        commit,
        "parents.map(|c| c.commit_id()).join(\" \")",
        "jj log parents",
    )?;
    Ok(LandedShape {
        parents: parents.split_whitespace().map(str::to_string).collect(),
        tree: crate::jj::sealed_tree_hash_via_git(&store.jj, &store.path, commit)?,
    })
}

/// The approval route of a landing published to origin by a leased
/// fast-forward of its target, whose evidence is origin's target history.
const ORIGIN_ROUTE: &str = "origin";

impl LandingWorld for GatedLanding<'_> {
    type Landing = DefaultLanding;

    fn route(&self) -> &'static str {
        if self.remote() {
            ORIGIN_ROUTE
        } else {
            "store"
        }
    }

    async fn observe(&mut self) -> Result<Observation, String> {
        let source = self.merge_context.source_branch.as_str();
        let target = self.merge_context.target_branch.as_str();
        // Held only while preparing: the approval wait that follows may take
        // minutes, and `execute` reserves again and compares.
        let reservation = self
            .orch
            .reserve_branches(
                &self.store.path,
                &[source, target],
                &format!("approval prospect for {source}"),
                LANDING_RESERVATION_WAIT,
            )
            .await?;
        let reservation = Arc::new(reservation);
        // Protect only this computation. Approval waiting retains neither a
        // reclamation lease nor writer authority; execute computes again.
        let _lease = object_lease(&self.store, &self.merge_context)?;
        let mut prospect = None;
        for attempt in 0..MAX_LANDING_ATTEMPTS {
            super::merge_metrics::landing_attempt();
            // Origin is read up front: a lease refused after the approval
            // voids the approval itself, which costs far more than a fetch.
            match prepare_prospect(
                self.orch,
                self.job_id,
                &self.merge_context,
                self.method,
                &self.store,
                &reservation,
                OriginRead::Fetch,
            )
            .await?
            {
                Built::Ready(ready) => {
                    prospect = Some(*ready);
                    break;
                }
                Built::Moved(moved) => log::info!(
                    "approval landing: the prepared coordinate of `{source}` moved (attempt {}): \
                     {moved}",
                    attempt + 1
                ),
                Built::BaseMoved(why) => return Err(why),
            }
        }
        drop(reservation);
        let prospect = prospect.ok_or_else(|| {
            format!(
                "`{source}` or its target kept moving while the landing was prepared, \
                 {MAX_LANDING_ATTEMPTS} times; nothing was asked or landed"
            )
        })?;
        self.preview_relevant =
            validate_prospect(self.orch, &self.store, &self.merge_context, &prospect).await?;
        // Judged on the merge result the approval binds; execute lands exactly
        // that tree or refuses.
        self.config_notice = super::config_preflight::preflight_landing_config(
            self.orch,
            &self.merge_context,
            &prospect.prepared.base_commit,
            &prospect.merge.commit_id,
        )
        .await?;
        let strategy = approval_strategy(self.method, false)?;
        // Everything below runs with no store lock held.
        let auth = installation_authority(&self.orch.db.local, &self.owner).await?;
        let repository =
            api::fetch_repository(&*self.orch.services.http, &auth, &self.owner, &self.repo)
                .await
                .map_err(|error| format!("the repository could not be read: {error}"))?;
        let (source_tip, target_tip) = (
            prospect.prepared.head_after.clone(),
            prospect.prepared.base_commit.clone(),
        );
        let source_message = jj_log(
            &self.store,
            &source_tip,
            "description",
            "jj log description",
        )?;
        let count = jj_log(
            &self.store,
            &format!("{target_tip}..{source_tip}"),
            "commit_id ++ \"\\n\"",
            "jj log source range",
        )?
        .lines()
        .filter(|line| !line.trim().is_empty())
        .count();
        let source_commit_count = u32::try_from(count)
            .ok()
            .filter(|count| *count >= 1)
            .ok_or_else(|| {
                format!("`{source}` has no commits to merge that the base does not already hold")
            })?;
        let merge_base_oid = crate::jj::revset_commit_checked(
            &self.store.jj,
            &self.store.path,
            &format!("heads(::{target_tip} & ::{source_tip})"),
        )?;
        let statuses =
            crate::execution::checks_status::node_check_statuses(self.orch, self.job_id).await;
        let observation = Observation {
            repository_id: repository.id.to_string(),
            repository_name: repository.full_name,
            target_ref: format!("refs/heads/{}", self.merge_context.target_branch),
            target_oid: target_tip,
            source_ref: format!("refs/heads/{source}"),
            source_oid: source_tip.clone(),
            source_message,
            source_commit_count,
            merge_base_oid,
            // Approval binds the tree. Execution recomputes detached objects
            // after the wait, without retaining a reclamation lease through it.
            candidate_oid: None,
            result_tree_oid: prospect.merge.tree_hash.clone(),
            strategy,
            // Nothing deletes the source branch: worktree teardown owns it.
            deletes_branch: false,
            checks: gate_checks(statuses.as_deref(), &source_tip),
        };
        self.prospect = Some(prospect);
        Ok(observation)
    }

    async fn execute(&mut self, approved: &Observation) -> Execution<DefaultLanding> {
        let config_notice = self.config_notice.take();
        let Some(prospect) = self.prospect.take() else {
            return Execution::Refused("the landing was never observed".to_string());
        };
        let source = self.merge_context.source_branch.as_str();
        let target = self.merge_context.target_branch.as_str();
        let store = &self.store;
        let reservation = match self
            .orch
            .reserve_branches(
                &store.path,
                &[source, target],
                &format!("approved landing {source} on {target}"),
                LANDING_RESERVATION_WAIT,
            )
            .await
        {
            Ok(reservation) => reservation,
            Err(error) => return Execution::Refused(error),
        };
        let reservation = Arc::new(reservation);
        let _lease = match object_lease(store, &self.merge_context) {
            Ok(lease) => lease,
            Err(error) => return Execution::Refused(error),
        };
        // ── The final comparison and the local landing, under the store lock ──
        let wait = super::merge_metrics::time(super::merge_metrics::Phase::LockWait);
        let guard = self
            .orch
            .acquire_jj_store_lock(
                &store.path,
                crate::orchestrator::StoreLockClass::Foreground,
                format!("approved landing {source} on {target}"),
            )
            .await;
        drop(wait);
        // The approval binds the prepared coordinate: it must still hold in
        // full (source, target and the relationship). Origin's target is held
        // to it by the publication's lease.
        let moved = coordinate_moved(store, &self.merge_context, &prospect.prepared);
        let holds = match prepared_landing_holds(
            self.orch,
            &self.merge_context,
            &prospect.prepared,
            &guard,
        )
        .await
        {
            Ok(holds) => holds,
            Err(error) => return Execution::Refused(error),
        };
        if moved.is_some()
            || !holds
            || approved.source_oid != prospect.prepared.head_after
            || approved.target_oid != prospect.prepared.base_commit
        {
            return Execution::BoundStateChanged {
                observed: serde_json::json!({
                    "sourceOid": crate::jj::bookmark_commit(&store.jj, &store.path, source),
                    "targetOid": crate::jj::bookmark_commit(&store.jj, &store.path, target),
                    "moved": moved,
                }),
            };
        }
        // The approval wait owns no reclamation lease. Recompute from the
        // still-exact prepared source, on another unpublished index, rather
        // than depending on an unattached object surviving that wait.
        let prospect = match build_prospect(
            self.orch,
            &self.merge_context,
            self.method,
            store,
            prospect.prepared.clone(),
            &guard,
            &reservation,
        )
        .await
        {
            Ok(Built::Ready(prospect)) if prospect.merge.tree_hash == approved.result_tree_oid => {
                prospect
            }
            Ok(Built::Ready(prospect)) => {
                return Execution::BoundStateChanged {
                    observed: serde_json::json!({ "resultTreeOid": prospect.merge.tree_hash }),
                }
            }
            Ok(Built::Moved(moved) | Built::BaseMoved(moved)) => {
                return Execution::BoundStateChanged {
                    observed: serde_json::json!({ "moved": moved }),
                }
            }
            Err(error) => return Execution::Refused(error),
        };
        let head = approved.source_oid.clone();
        let commit = prospect.merge.commit_id.clone();
        let publication = Publication {
            target_branch: target.to_string(),
            expected_old: approved.target_oid.clone(),
            target_before: approved.target_oid.clone(),
            landing_commit: commit.clone(),
            landing_tree: approved.result_tree_oid.clone(),
            source_branch: source.to_string(),
            source_before: prospect.prepared.head_after.clone(),
            source_after: commit.clone(),
            shape: publication_shape(self.method),
            merge_parent: None,
        };
        let db = match crate::execution::routing::owning_db_for_project(
            &self.orch.db,
            &self.merge_context.project_id,
        )
        .await
        {
            Ok(db) => db,
            Err(error) => {
                return Execution::Refused(error.to_string());
            }
        };
        let publication_id = format!("{}-publication-1", self.attempt_id);
        let policy = match db.query_opt_text(
            "SELECT policy_json FROM merge_attempt_events WHERE attempt_id = ?1 ORDER BY sequence LIMIT 1",
            params![self.attempt_id],
        ).await {
            Ok(Some(policy)) => policy,
            Ok(None) => { return Execution::Refused("approval policy event is missing".to_string()); }
            Err(error) => { return Execution::Refused(error.to_string()); }
        };
        let publication_journal = MergeAttemptJournal {
            attempt_id: &publication_id,
            project_id: &self.merge_context.project_id,
            merge_request_id: self.merge_context.merge_request_id(),
            job_id: self.job_id,
            target_ref: target,
            source_ref: source,
            policy_json: &policy,
        };
        let published = match super::landing_record::begin_landing_publication(
            &db,
            &publication_journal,
            publication.clone(),
            !self.remote(),
            self.preview_relevant,
        )
        .await
        {
            Ok(published) => published,
            Err(error) => {
                return Execution::Refused(error);
            }
        };
        let landed = |commit: String,
                      reservation: Arc<BranchReservation>,
                      recording_pending: Option<String>| Execution::Landed {
            commit: commit.clone(),
            approved_head: head.clone(),
            landing: DefaultLanding {
                landed_commit: Some(commit),
                judged_source: Some(prospect.prepared.head_before.clone()),
                plan: prospect.plan.clone(),
                config_notice: config_notice.clone(),
                published: Some(PublishedLanding {
                    recording_pending,
                    ..published.clone()
                }),
                reservation: Some(reservation),
            },
        };
        if !self.remote() {
            // The durable intent precedes the first live coordinate change.
            let moves = [
                (target, approved.target_oid.as_str(), commit.as_str()),
                (
                    source,
                    prospect.prepared.head_after.as_str(),
                    commit.as_str(),
                ),
            ];
            let installed = guard.blocking_phase("install local landing", || {
                advance_landing_bookmarks(store, &moves)
            });
            if let Err(error) = installed {
                return Execution::Refused(error);
            }
            let heads = landed_heads(target, &commit, source, &prospect.prepared.head_after);
            if let Err(error) =
                project_landing_heads(&db, &self.merge_context.project_id, &heads).await
            {
                log::warn!("approval landing: {error}");
            }
            if let Err(error) =
                repoint_landed_children(self.orch, &self.merge_context, &guard).await
            {
                log::warn!("approval landing: {error}");
            }
            return landed(commit, reservation, None);
        }
        // Pin the immutable candidate; both live refs still name preparation.
        let repo_path = self.merge_context.repo_path.as_str();
        if let Err(error) = pin_landing(repo_path, self.attempt_id, &commit) {
            return Execution::Refused(error);
        }
        // The exact publication intent also keeps recording failure recoverable
        // after the ceremony itself has truthfully settled the transport.
        if let Err(error) = reservation_covers(&reservation, store, &self.merge_context) {
            unpin_landing(repo_path, self.attempt_id);
            return Execution::Refused(error);
        }
        let (guard, publish) = publish_released(
            self.orch,
            store,
            &self.merge_context,
            guard,
            &reservation,
            &publication,
            PublishRefs::Target,
        )
        .await;
        // The store holds the outcome now; nothing below restores operations.
        // Only an unknown outcome keeps the pin, for recovery.
        if !matches!(publish, Publish::Unknown(_)) {
            unpin_landing(repo_path, self.attempt_id);
        }
        let execution = match publish {
            Publish::Accepted { unconfirmed } => {
                if let Some(error) = unconfirmed.as_deref() {
                    log::warn!(
                        "approval landing: origin accepted {commit} for `{target}`, but \
                         recording it in the store did not complete: {error}"
                    );
                }
                landed(commit, reservation, unconfirmed)
            }
            Publish::TargetMoved { observed, error } => {
                let _ = super::landing_record::journal_publication_outcome(
                    &db,
                    &publication_journal,
                    &publication,
                    &PublicationOutcome::TargetMoved {
                        observed: observed.clone(),
                    },
                )
                .await;
                log::info!("approval landing: {error}");
                Execution::BoundStateChanged {
                    observed: serde_json::json!({ "targetOid": observed }),
                }
            }
            Publish::Refused(error) => {
                let _ = super::landing_record::journal_publication_outcome(
                    &db,
                    &publication_journal,
                    &publication,
                    &PublicationOutcome::Refused(error.clone()),
                )
                .await;
                Execution::Refused(error)
            }
            Publish::Unknown(reason) => Execution::Unknown {
                reason,
                approved_head: Some(head),
            },
        };
        drop(guard);
        execution
    }

    async fn landed_shape(&self, commit: &str) -> Result<LandedShape, String> {
        if !self.remote() {
            return store_commit_shape(&self.store, commit);
        }
        let auth = installation_authority(&self.orch.db.local, &self.owner).await?;
        let shape = api::fetch_commit_shape(
            &*self.orch.services.http,
            &auth,
            &self.owner,
            &self.repo,
            commit,
        )
        .await?;
        Ok(LandedShape {
            parents: shape.parents,
            tree: shape.tree,
        })
    }
}

/// Reconcile every approved merge whose outcome was never settled: prove it
/// landed, find definitive evidence it did not, or leave it `indeterminate`.
/// Runs at startup and on a slow timer; an attempt still running in this
/// process is left to the call driving it.
pub async fn reconcile_approved_merges(orch: &Orchestrator) {
    let db = &orch.db.local;
    let attempts = match human_approval::unsettled_attempts(db).await {
        Ok(attempts) => attempts,
        Err(error) => {
            log::warn!("approval reconciliation: {error}");
            return;
        }
    };
    if attempts.is_empty() {
        return;
    }
    let credential = match crate::api::runner_credential() {
        Ok(credential) => credential,
        Err(error) => {
            log::warn!(
                "approval reconciliation: {} unsettled approved merge(s) wait: {error}",
                attempts.len()
            );
            return;
        }
    };
    let client = crate::approvals_client::ApprovalsClient::new(
        &*orch.services.http,
        orch.approval_keys.clone(),
        orch.runtime_admission_api_config(),
        credential,
    );
    for attempt in attempts {
        let evidence = landing_evidence(orch, &attempt).await;
        match human_approval::settle_attempt(db, &client, &attempt, &evidence).await {
            Ok(Some(outcome)) => log::info!(
                "approval reconciliation: merge attempt {} settled as {outcome:?}",
                attempt.attempt_id
            ),
            Ok(None) => {}
            Err(error) => log::warn!(
                "approval reconciliation: merge attempt {}: {error}",
                attempt.attempt_id
            ),
        }
    }
}

async fn landing_evidence(
    orch: &Orchestrator,
    attempt: &human_approval::UnsettledAttempt,
) -> LandingEvidence {
    if attempt.mutation_issued == Some(false) {
        return LandingEvidence::DefinitelyNotLanded(
            "the attempt recorded that no mutation was issued".to_string(),
        );
    }
    let context =
        match super::context::resolve_merge_mr_context_for_job(&orch.db.local, &attempt.job_id)
            .await
        {
            Ok(context) => context,
            Err(error) => return LandingEvidence::Unknown(error),
        };
    if attempt.route == ORIGIN_ROUTE {
        // Published by a leased fast-forward: GitHub's merged flag says
        // nothing about it. Origin's target history is the evidence.
        return super::landing_record::remote_target_evidence(
            orch,
            &context.mr.repo_path,
            &context.target_branch,
            &attempt.intent.target_oid,
            attempt.intent.result_tree_oid.as_deref(),
        )
        .await;
    }
    // Attempts made before landings left GitHub's merge API.
    if attempt.route == "github" {
        let Some(pr_number) = context.mr.github_pr_number else {
            return LandingEvidence::Unknown("the pull request has no number".to_string());
        };
        let Ok((owner, repo)) = get_owner_repo(&context.mr.repo_path) else {
            return LandingEvidence::Unknown("the repository is unresolvable".to_string());
        };
        let auth = match installation_authority(&orch.db.local, &owner).await {
            Ok(auth) => auth,
            Err(error) => return LandingEvidence::Unknown(error),
        };
        let http = &*orch.services.http;
        let state = match api::fetch_pr_merge_state(http, &auth, &owner, &repo, pr_number).await {
            Ok(state) => state,
            Err(error) => return LandingEvidence::Unknown(error),
        };
        let pr = human_approval::PullRequestState {
            merged: state.merged,
            closed: state.state == "closed",
            head: Some(state.head.sha),
            merge_commit: state.merge_commit_sha,
        };
        let commit = match human_approval::github_attribution(&pr, attempt.bound_head()) {
            Ok(commit) => commit,
            Err(evidence) => return evidence,
        };
        return match api::fetch_commit_shape(http, &auth, &owner, &repo, &commit).await {
            Ok(shape) => LandingEvidence::Landed {
                commit,
                shape: LandedShape {
                    parents: shape.parents,
                    tree: shape.tree,
                },
            },
            Err(error) => LandingEvidence::Unknown(error),
        };
    }
    // The store fold runs in this process under the store lock and its jj
    // operation is atomic, so once no call is driving it the target either
    // advanced with this attempt's fold or did not.
    let store = store_of(orch, &LandingSubject::from(&context));
    let Some(tip) = crate::jj::bookmark_commit(&store.jj, &store.path, &context.target_branch)
    else {
        return LandingEvidence::Unknown("the target bookmark is unreadable".to_string());
    };
    human_approval::store_evidence(&tip, &attempt.intent, |commit| {
        store_commit_shape(&store, commit)
    })
}

/// Record what a landing bound: one `landing_allocations` row per value, and a
/// comment on the issue saying what the branch landed as. Written only after
/// the landing succeeded; a failure is logged and never undoes the landing,
/// whose commit already says what it bound.
pub(super) async fn record_allocations(
    orch: &Orchestrator,
    db: &LocalDb,
    merge_context: &MergeMrContext,
    landed: &DefaultLanding,
) {
    if landed.plan.allocations.is_empty() {
        return;
    }
    insert_allocations(
        orch,
        &merge_context.project_id,
        merge_context.issue_id.as_deref(),
        &merge_context.source_branch,
        landed.landed_commit.as_deref(),
        &landed.plan,
    )
    .await;
    if let Some(issue_id) = merge_context.issue_id.as_deref() {
        let content = format!("Landed as {}.", landed.plan.summary());
        comment_on_issue(orch, db, issue_id, &content).await;
    }
}

/// Add a Cairn-written comment to `issue_id`. A failure is logged: the comment
/// reports something already done.
pub(crate) async fn comment_on_issue(
    orch: &Orchestrator,
    db: &LocalDb,
    issue_id: &str,
    content: &str,
) {
    let (issue, text) = (issue_id.to_string(), content.to_string());
    let commented = db
        .write(move |conn| {
            let (issue, text) = (issue.clone(), text.clone());
            Box::pin(async move {
                crate::issues::comments::insert_conn(
                    conn,
                    &cairn_common::ids::mint_child(&issue),
                    &issue,
                    &text,
                    "agent",
                    now_secs(),
                )
                .await
                .map(|_| ())
            })
        })
        .await;
    match commented {
        Ok(()) => {
            let _ = orch.services.emitter.emit(
                "db-change",
                serde_json::json!({"table": "comments", "action": "insert"}),
            );
        }
        Err(error) => log::warn!("the comment on issue {issue_id} was not written: {error}"),
    }
}

fn now_secs() -> i64 {
    chrono::Utc::now().timestamp()
}

/// One `landing_allocations` row per value `plan` allocated, for the landing
/// of `branch` that put `landed_commit` on the default branch. A failure is
/// logged and never undoes the landing, whose commit already says what it
/// bound.
pub(crate) async fn insert_allocations(
    orch: &Orchestrator,
    project_id: &str,
    issue_id: Option<&str>,
    branch: &str,
    landed_commit: Option<&str>,
    plan: &bind::BindPlan,
) {
    let now = now_secs();
    for allocation in &plan.allocations {
        let written = orch
            .db
            .local
            .execute(
                "INSERT INTO landing_allocations
                   (id, project_id, kind, value, name, provisional, issue_id, branch,
                    landed_commit, allocated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                cairn_db::turso::params![
                    uuid::Uuid::new_v4().to_string(),
                    project_id,
                    allocation.kind.as_str(),
                    i64::try_from(allocation.value).unwrap_or(i64::MAX),
                    allocation.name.as_str(),
                    allocation.provisional.as_str(),
                    issue_id,
                    branch,
                    landed_commit,
                    now,
                ],
            )
            .await;
        if let Err(error) = written {
            log::warn!(
                "landing: `{branch}` landed as {} {}, but the allocation was not recorded: {error}",
                allocation.kind,
                allocation.name
            );
        }
    }
}
