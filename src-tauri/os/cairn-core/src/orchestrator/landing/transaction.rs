use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::config::project_settings::IdentifierRule;
use crate::merge_requests::context::LandingSubject;
use crate::merge_requests::landing_journal::{
    journal_publication_intent, journal_publication_outcome, short, LandedShape,
    MergeAttemptJournal, PublicationInFlight, PublicationOutcome, PublishedLanding,
};
use crate::orchestrator::base_advance::preparation::PreparedBranch;
use crate::orchestrator::{BranchReservation, JjStoreGuard, Orchestrator};
use cairn_core_base::landing::{Publication, PublicationShape};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

use super::request_branch::LANDING_RESERVATION_WAIT;
use super::store_merge::{
    prepare_landing_source, prepared_landing_holds, prospective_default_landing, ProspectiveMerge,
    SourceRefusal,
};
use super::{self as landing, bind};

pub const MAX_LANDING_ATTEMPTS: usize = 4;

#[derive(Debug)]
pub struct DefaultLanding {
    pub landed_commit: Option<String>,
    pub plan: bind::BindPlan,
    pub config_notice: Option<String>,
    pub published: Option<PublishedLanding>,
    pub reservation: Option<Arc<BranchReservation>>,
    pub judged_source: Option<String>,
}

pub struct Landed {
    pub commit: Option<String>,
    pub published: Option<PublishedLanding>,
}

pub enum Attempt {
    Landed(Box<Landed>),
    StoreMoved,
    OriginMoved,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OriginRead {
    Recorded,
    Fetch,
}

impl OriginRead {
    pub fn after(self, attempt: &Attempt) -> Self {
        match attempt {
            Attempt::OriginMoved => Self::Fetch,
            Attempt::Landed(_) | Attempt::StoreMoved => self,
        }
    }
}

pub enum Publish {
    Accepted {
        unconfirmed: Option<String>,
    },
    TargetMoved {
        observed: Option<String>,
        error: String,
    },
    Refused(String),
    Unknown(String),
}

pub struct Unaccepted {
    pub outcome: PublicationOutcome,
    pub keeps_pin: bool,
    pub result: Result<Attempt, String>,
}

impl Publish {
    pub fn of_push_error(
        publication: &Publication,
        error: cairn_core_base::jj::LeasedPushError,
    ) -> Self {
        match error {
            cairn_core_base::jj::LeasedPushError::Unknown(error) => Self::Unknown(error),
            cairn_core_base::jj::LeasedPushError::TargetMoved { observed, .. } => {
                Self::TargetMoved {
                    error: format!(
                    "target moved: origin's `{}` is {}, not the prepared {}; nothing was pushed",
                    publication.target_branch,
                    observed.as_deref().unwrap_or("<absent>"),
                    publication.expected_old
                ),
                    observed,
                }
            }
            error => Self::Refused(error.to_string()),
        }
    }

    pub fn unaccepted(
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
            Self::Refused(error) => Unaccepted {
                result: Err(format!(
                    "Refusing to merge `{source}` into `{target}`: {error}. Nothing was published."
                )),
                outcome: PublicationOutcome::Refused(error),
                keeps_pin: false,
            },
            Self::Unknown(error) => Unaccepted {
                result: Err({
                    crate::callback::delivery::note_effect_unconfirmed();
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

pub fn object_lease(
    store: &Store,
    merge_context: &LandingSubject,
) -> Result<cairn_core_base::jj::StoreObjectLease, String> {
    cairn_core_base::jj::StoreObjectLease::for_store(&store.path).map_err(|error| {
        format!(
            "Refusing to merge `{}` into `{}`: the store's Git repository could not be \
             resolved ({error}). Nothing changed.",
            merge_context.source_branch, merge_context.target_branch
        )
    })
}

pub fn reservation_covers(
    reservation: &BranchReservation,
    store: &Store,
    merge_context: &LandingSubject,
) -> Result<(), String> {
    for branch in merge_context.landing_bookmarks() {
        if !reservation.covers(&store.path, branch) {
            return Err(format!(
                "the landing does not hold `{branch}` reserved, so it cannot publish with the \
                 store lock released"
            ));
        }
    }
    Ok(())
}

pub async fn admit_landing_writers(
    orch: &Orchestrator,
    guard: &JjStoreGuard,
    reservation: &BranchReservation,
    merge_context: &LandingSubject,
) -> Result<(), String> {
    let _admission = crate::merge_requests::merge_metrics::time(
        crate::merge_requests::merge_metrics::Phase::Admission,
    );
    let started = std::time::Instant::now();
    let store = cairn_core_base::jj::project_store_dir(
        &orch.config_dir,
        Path::new(&merge_context.repo_path),
    );
    let fence_db = crate::orchestrator::base_advance::recovery_fence_db(orch, &store).await;
    let fence_db_found = started.elapsed();
    let bookmarks = merge_context.landing_bookmarks();
    crate::orchestrator::branch_recovery::refuse_if_fenced(
        &fence_db,
        &store,
        &bookmarks,
        "Merging this pull request",
    )
    .await?;
    let fence_checked = started.elapsed();
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let db_found = started.elapsed();
    let mut permits = Vec::with_capacity(bookmarks.len());
    for branch in bookmarks {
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

pub enum PublishRefs {
    Target,
    SourceAndTarget {
        source_origin: Option<String>,
        remote_rewrite: Option<Vec<cairn_core_base::jj::AcceptedAdvanceDrops>>,
    },
}

pub async fn publish_released(
    orch: &Orchestrator,
    store: &Store,
    merge_context: &LandingSubject,
    guard: JjStoreGuard,
    reservation: &BranchReservation,
    publication: &Publication,
    refs: PublishRefs,
) -> (JjStoreGuard, Publish) {
    let source = merge_context.source_branch.as_str();
    // WHY: Neither the send nor its readback may hold the store lock.
    drop(guard);
    let (jj, path, pushed) = (store.jj.clone(), store.path.clone(), publication.clone());
    let publish = crate::merge_requests::merge_metrics::time(
        crate::merge_requests::merge_metrics::Phase::Publish,
    );
    let outcome = tokio::task::spawn_blocking(move || {
        #[cfg(any(test, feature = "test-utils"))]
        publication_barrier::reached(&path);
        #[cfg(any(test, feature = "test-utils"))]
        let injected = publication_outcome::take(&path);
        #[cfg(any(test, feature = "test-utils"))]
        if injected == Some(publication_outcome::Injected::UnknownUnsent) {
            return Err(cairn_core_base::jj::LeasedPushError::Unknown(
                "injected: the push's outcome is unknown and nothing was sent".to_string(),
            ));
        }
        let heads = match refs {
            PublishRefs::Target => cairn_core_base::jj::push_commit_expecting_unrecorded(
                &jj,
                &path,
                &pushed.target_branch,
                &pushed.expected_old,
                &pushed.landing_commit,
            ),
            PublishRefs::SourceAndTarget {
                source_origin,
                remote_rewrite,
            } => cairn_core_base::jj::publish_landing_atomic_unrecorded(
                &jj,
                &path,
                &cairn_core_base::jj::LandingPublication {
                    source_branch: pushed.source_branch.clone(),
                    source_expected_old: source_origin,
                    target_branch: pushed.target_branch.clone(),
                    target_expected_old: pushed.expected_old.clone(),
                    landing: pushed.landing_commit.clone(),
                    proof: cairn_core_base::jj::TargetProof::Descends,
                    remote_rewrite,
                },
                &pushed.source_before,
                &pushed.target_before,
            ),
        }?;
        #[cfg(any(test, feature = "test-utils"))]
        if injected == Some(publication_outcome::Injected::AcknowledgementLost) {
            return Err(cairn_core_base::jj::LeasedPushError::Unknown(
                "injected: origin accepted the push, but its acknowledgement was lost".to_string(),
            ));
        }
        let readback = cairn_core_base::jj::readback_leased_push_exact(&jj, &path, &heads);
        Ok((heads, readback))
    })
    .await;
    drop(publish);
    let wait = crate::merge_requests::merge_metrics::time(
        crate::merge_requests::merge_metrics::Phase::LockWait,
    );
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
            let exact = matches!(readback, Ok(true));
            let readback = readback.err();
            let admission = crate::merge_requests::merge_metrics::time(
                crate::merge_requests::merge_metrics::Phase::Admission,
            );
            let admitted = match reservation_covers(reservation, store, merge_context) {
                Ok(()) => admit_landing_writers(orch, &guard, reservation, merge_context).await,
                Err(error) => Err(error),
            };
            drop(admission);
            let source_bookmark = merge_context.source_bookmark();
            let mut moves = Vec::new();
            if publication.target_branch != merge_context.default_branch {
                moves.push((
                    publication.target_branch.as_str(),
                    publication.target_before.as_str(),
                    publication.landing_commit.as_str(),
                ));
            }
            if let Some(source) = source_bookmark {
                moves.push((
                    source,
                    publication.source_before.as_str(),
                    publication.landing_commit.as_str(),
                ));
            }
            let advanced = admitted.and_then(|()| {
                let _install = crate::merge_requests::merge_metrics::time(
                    crate::merge_requests::merge_metrics::Phase::Install,
                );
                guard.blocking_phase("install accepted landing", || {
                    advance_landing_bookmarks(store, &moves)
                })
            });
            let projected = match &advanced {
                Ok(()) => {
                    let _recording = crate::merge_requests::merge_metrics::time(
                        crate::merge_requests::merge_metrics::Phase::Bookkeeping,
                    );
                    match cairn_core_base::routing::owning_db_for_project(
                        &orch.db,
                        &merge_context.project_id,
                    )
                    .await
                    {
                        Ok(db) => {
                            let heads = landed_heads(
                                &publication.target_branch,
                                &publication.landing_commit,
                                source,
                                &publication.source_before,
                            );
                            let heads = if source_bookmark.is_some() {
                                &heads[..]
                            } else {
                                &heads[..1]
                            };
                            project_landing_heads(&db, &merge_context.project_id, heads)
                                .await
                                .err()
                        }
                        Err(error) => Some(format!(
                            "the landed heads were not recorded on their pull requests: the \
                             project's database is unavailable ({error})"
                        )),
                    }
                }
                Err(_) => None,
            };
            let repointed = match &advanced {
                Ok(()) if source_bookmark.is_some() => {
                    let _recording = crate::merge_requests::merge_metrics::time(
                        crate::merge_requests::merge_metrics::Phase::Bookkeeping,
                    );
                    repoint_landed_children(orch, merge_context, &guard)
                        .await
                        .err()
                }
                Ok(()) | Err(_) => None,
            };
            let recorded = advanced.and_then(|()| {
                let _record = crate::merge_requests::merge_metrics::time(
                    crate::merge_requests::merge_metrics::Phase::RecordPublication,
                );
                guard.blocking_phase("record landing publication", || {
                    cairn_core_base::jj::in_place_blocking(|| {
                        if publication.target_branch == merge_context.default_branch {
                            cairn_core_base::jj::record_default_landing_push(
                                &store.jj,
                                &store.path,
                                &merge_context.default_branch,
                                &heads,
                            )
                        } else {
                            cairn_core_base::jj::record_leased_push(&store.jj, &store.path, &heads)
                        }
                    })
                })
            });
            let checkpointed = if exact && recorded.is_ok() {
                let _recording = crate::merge_requests::merge_metrics::time(
                    crate::merge_requests::merge_metrics::Phase::Bookkeeping,
                );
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
    let db = match cairn_core_base::routing::owning_db_for_project(&orch.db, project).await {
        Ok(db) => db,
        Err(error) => {
            return Some(format!(
                "no publication checkpoint was recorded: the project's database is unavailable \
                 ({error})"
            ))
        }
    };
    let mut missed = Vec::new();
    for branch in merge_context.landing_bookmarks() {
        if branch == merge_context.default_branch {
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

#[cfg(any(test, feature = "test-utils"))]
pub mod publication_barrier {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Mutex, OnceLock};

    type Hook = Box<dyn FnMut() + Send>;

    fn hooks() -> &'static Mutex<HashMap<PathBuf, Hook>> {
        static HOOKS: OnceLock<Mutex<HashMap<PathBuf, Hook>>> = OnceLock::new();
        HOOKS.get_or_init(Default::default)
    }

    pub fn set(store: &Path, hook: impl FnMut() + Send + 'static) {
        hooks()
            .lock()
            .unwrap()
            .insert(store.to_path_buf(), Box::new(hook));
    }

    pub fn clear(store: &Path) {
        hooks().lock().unwrap().remove(store);
    }

    pub(crate) fn reached(store: &Path) {
        let hook = hooks().lock().unwrap().remove(store);
        if let Some(mut hook) = hook {
            hook();
            hooks().lock().unwrap().insert(store.to_path_buf(), hook);
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod publication_outcome {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Mutex, OnceLock};

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Injected {
        UnknownUnsent,
        AcknowledgementLost,
    }

    fn injected() -> &'static Mutex<HashMap<PathBuf, Injected>> {
        static INJECTED: OnceLock<Mutex<HashMap<PathBuf, Injected>>> = OnceLock::new();
        INJECTED.get_or_init(Default::default)
    }

    pub fn inject(store: &Path, outcome: Injected) {
        injected()
            .lock()
            .unwrap()
            .insert(store.to_path_buf(), outcome);
    }

    pub(crate) fn take(store: &Path) -> Option<Injected> {
        injected().lock().ok()?.remove(store)
    }
}

#[cfg(test)]
pub(crate) mod origin_take_barrier {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Mutex, OnceLock};

    type Hook = Box<dyn FnMut() + Send>;

    fn hooks() -> &'static Mutex<HashMap<PathBuf, Hook>> {
        static HOOKS: OnceLock<Mutex<HashMap<PathBuf, Hook>>> = OnceLock::new();
        HOOKS.get_or_init(Default::default)
    }

    pub(crate) fn reached(store: &Path) {
        let hook = hooks().lock().unwrap().remove(store);
        if let Some(mut hook) = hook {
            hook();
            hooks().lock().unwrap().insert(store.to_path_buf(), hook);
        }
    }
}

pub async fn repoint_landed_children(
    orch: &Orchestrator,
    merge_context: &LandingSubject,
    guard: &JjStoreGuard,
) -> Result<(), String> {
    let (source, target) = (
        merge_context.source_branch.as_str(),
        merge_context.target_branch.as_str(),
    );
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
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

pub fn landing_pin_ref(attempt_id: &str) -> String {
    format!("refs/cairn/landing/{attempt_id}")
}

pub fn pin_landing(repo_path: &str, attempt_id: &str, commit: &str) -> Result<(), String> {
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

pub fn unpin_landing(repo_path: &str, attempt_id: &str) {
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

pub fn merge_queue_pin_ref(batch_id: &str) -> String {
    format!("refs/cairn/merge-queue/{batch_id}")
}

pub async fn pin_merge_queue_candidate(
    orch: &Orchestrator,
    repo_path: &str,
    batch_id: &str,
    candidate: &str,
) -> Result<(), String> {
    let project = PathBuf::from(repo_path);
    let config = orch.config_dir.clone();
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &config);
    let store = cairn_core_base::jj::project_store_dir(&config, &project);
    let guard = orch
        .acquire_jj_store_lock(
            &store,
            crate::orchestrator::StoreLockClass::Foreground,
            format!("pin merge queue batch {batch_id}"),
        )
        .await;
    let (repo_path, batch_id, candidate) = (
        repo_path.to_owned(),
        batch_id.to_owned(),
        candidate.to_owned(),
    );
    tokio::task::spawn_blocking(move || {
        guard.blocking_phase("pin sealed candidate", || {
            let store = cairn_core_base::jj::coordinate_repository(&jj, &config, &project)?;
            pin_merge_queue_candidate_locked(&store, &repo_path, &batch_id, &candidate)
        })
    })
    .await
    .map_err(|error| format!("pin sealed candidate: {error}"))?
}

fn pin_merge_queue_candidate_locked(
    store: &std::path::Path,
    repo_path: &str,
    batch_id: &str,
    candidate: &str,
) -> Result<(), String> {
    let record = merge_queue_pin_record(store, batch_id)?;
    let recorded = read_merge_queue_pin_record(&record)?;
    if let Some(recorded) = &recorded {
        if recorded != candidate {
            return Err(format!(
                "batch {batch_id} already records candidate {recorded}, not {candidate}"
            ));
        }
    }
    pin_merge_queue_git_ref(repo_path, batch_id, candidate)?;
    if recorded.is_none() {
        write_merge_queue_pin_record(&record, candidate)?;
    }
    cairn_core_base::jj::register_merge_queue_head(store, candidate)
}

fn pin_merge_queue_git_ref(repo_path: &str, batch_id: &str, candidate: &str) -> Result<(), String> {
    let pin = merge_queue_pin_ref(batch_id);
    let created = crate::env::git()
        .args(["update-ref", &pin, candidate, ""])
        .current_dir(repo_path)
        .output()
        .map_err(|error| format!("pin the merge-queue candidate as {pin}: {error}"))?;
    if created.status.success() {
        return Ok(());
    }
    let held = crate::env::git()
        .args(["rev-parse", "--verify", "--quiet", &pin])
        .current_dir(repo_path)
        .output()
        .map_err(|error| format!("read {pin}: {error}"))?;
    let held = String::from_utf8_lossy(&held.stdout).trim().to_string();
    if held == candidate {
        return Ok(());
    }
    Err(format!(
        "pin the merge-queue candidate {candidate} as {pin}: {}",
        if held.is_empty() {
            String::from_utf8_lossy(&created.stderr).trim().to_string()
        } else {
            format!("it already pins {held}")
        }
    ))
}

fn merge_queue_git_pins(project: &std::path::Path) -> Result<Vec<(String, String)>, String> {
    let prefix = merge_queue_pin_ref("");
    let output = crate::env::git()
        .args(["for-each-ref", "--format=%(refname) %(objectname)", &prefix])
        .current_dir(project)
        .output()
        .map_err(|error| format!("read merge-queue pins: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "read merge-queue pins: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    let refs = std::str::from_utf8(&output.stdout)
        .map_err(|error| format!("read merge-queue pins: {error}"))?;
    refs.lines()
        .map(|line| {
            let (name, sha) = line
                .split_once(' ')
                .ok_or("malformed merge-queue ref row")?;
            let id = name
                .strip_prefix(&prefix)
                .ok_or("unexpected merge-queue ref name")?;
            Ok((id.to_string(), sha.to_string()))
        })
        .collect()
}

fn merge_queue_pin_directory(store: &std::path::Path) -> PathBuf {
    store.join(".jj").join("cairn-merge-queue-pins")
}

fn merge_queue_pin_record(store: &std::path::Path, batch_id: &str) -> Result<PathBuf, String> {
    if batch_id.is_empty()
        || !batch_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(format!("invalid merge-queue batch ID {batch_id:?}"));
    }
    Ok(merge_queue_pin_directory(store).join(batch_id))
}

fn read_merge_queue_pin_record(record: &std::path::Path) -> Result<Option<String>, String> {
    match std::fs::read_to_string(record) {
        Ok(candidate) => Ok(Some(candidate)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("read pin record {}: {error}", record.display())),
    }
}

fn write_merge_queue_pin_record(record: &std::path::Path, candidate: &str) -> Result<(), String> {
    use std::io::Write as _;

    (|| -> std::io::Result<()> {
        let directory = record.parent().expect("pin record has a directory");
        std::fs::create_dir_all(directory)?;
        let mut file = tempfile::NamedTempFile::new_in(directory)?;
        file.write_all(candidate.as_bytes())?;
        file.as_file().sync_all()?;
        file.persist(record)?;
        Ok(())
    })()
    .map_err(|error| format!("write pin record {}: {error}", record.display()))
}

fn merge_queue_pin_record_ids(store: &std::path::Path) -> Result<Vec<String>, String> {
    let directory = merge_queue_pin_directory(store);
    let records = match std::fs::read_dir(&directory) {
        Ok(records) => records,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(format!(
                "list pin records in {}: {error}",
                directory.display()
            ))
        }
    };
    let mut ids = Vec::new();
    for record in records {
        let record = record.map_err(|error| error.to_string())?;
        if let Ok(id) = record.file_name().into_string() {
            if merge_queue_pin_record(store, &id).is_ok() {
                ids.push(id);
            }
        }
    }
    Ok(ids)
}

pub async fn pending_merge_queue_pins(
    orch: &Orchestrator,
    repo_path: &str,
) -> Result<std::collections::BTreeSet<String>, String> {
    let project = PathBuf::from(repo_path);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &project);
    tokio::task::spawn_blocking(move || {
        Ok(merge_queue_git_pins(&project)?
            .into_iter()
            .map(|(id, _)| id)
            .chain(merge_queue_pin_record_ids(&store)?)
            .collect())
    })
    .await
    .map_err(|error| format!("list merge-queue pins: {error}"))?
}

pub async fn retire_merge_queue_pin(
    orch: &Orchestrator,
    repo_path: &str,
    batch_id: &str,
    expected: Option<&str>,
) -> Result<(), String> {
    let project = PathBuf::from(repo_path);
    let config = orch.config_dir.clone();
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &config);
    let store = cairn_core_base::jj::project_store_dir(&config, &project);
    let guard = orch
        .acquire_jj_store_lock(
            &store,
            crate::orchestrator::StoreLockClass::Foreground,
            format!("retire merge queue batch {batch_id}"),
        )
        .await;
    let batch_id = batch_id.to_owned();
    let expected = expected.map(str::to_owned);
    tokio::task::spawn_blocking(move || {
        guard.blocking_phase("retire sealed candidate", || {
            let pin = merge_queue_pin_ref(&batch_id);
            let refs = merge_queue_git_pins(&project)?;
            let held = refs
                .iter()
                .find_map(|(id, sha)| (id == &batch_id).then_some(sha.as_str()));
            let record = merge_queue_pin_record(&store, &batch_id)?;
            let recorded = read_merge_queue_pin_record(&record)?;
            let Some(candidate) = expected.as_deref().or(recorded.as_deref()).or(held) else {
                return Ok(());
            };
            for current in [held, recorded.as_deref()].into_iter().flatten() {
                if current != candidate {
                    return Err(format!(
                        "refuse to retire {pin}: expected {candidate}, found {current}"
                    ));
                }
            }
            let mut shared = refs
                .iter()
                .any(|(id, sha)| id != &batch_id && sha == candidate);
            if !shared {
                for id in merge_queue_pin_record_ids(&store)? {
                    if id != batch_id
                        && read_merge_queue_pin_record(&merge_queue_pin_record(&store, &id)?)?
                            .as_deref()
                            == Some(candidate)
                    {
                        shared = true;
                        break;
                    }
                }
            }
            if !shared {
                let store = cairn_core_base::jj::coordinate_repository(&jj, &config, &project)?;
                cairn_core_base::jj::retire_merge_queue_head(&store, candidate)?;
            }
            if held.is_some() {
                let output = crate::env::git()
                    .args(["update-ref", "-d", &pin, candidate])
                    .current_dir(&project)
                    .output()
                    .map_err(|error| format!("release {pin}: {error}"))?;
                if !output.status.success() {
                    return Err(format!(
                        "release {pin}: {}",
                        String::from_utf8_lossy(&output.stderr).trim()
                    ));
                }
            }
            if recorded.is_some() {
                std::fs::remove_file(&record)
                    .map_err(|error| format!("clear pin record {}: {error}", record.display()))?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("retire sealed candidate: {error}"))?
}

pub fn advance_landing_bookmarks(
    store: &Store,
    moves: &[(&str, &str, &str)],
) -> Result<(), String> {
    if moves.is_empty() {
        return Ok(());
    }
    for (name, expected, _) in moves {
        let now = cairn_core_base::jj::bookmark_commit(&store.jj, &store.path, name);
        if now.as_deref() != Some(*expected) {
            return Err(format!(
                "`{name}` is at {now:?}, not the expected {expected}, so the store was not \
                 moved to the landing; recovery records it"
            ));
        }
    }
    let moved = (|| -> Result<(), String> {
        cairn_core_base::jj::install_default_landing(&store.path, moves)?;
        let exported: Vec<(&str, &str)> = moves
            .iter()
            .map(|(name, _, landing)| (*name, *landing))
            .collect();
        cairn_core_base::jj::export_git_verified(
            &store.jj,
            &store.path,
            true,
            "advance landing bookmarks",
            &exported,
        )
    })();
    match &moved {
        Ok(()) => crate::merge_requests::merge_metrics::note_bookmark_writes(moves),
        Err(_) => {
            let names: Vec<&str> = moves.iter().map(|(name, _, _)| *name).collect();
            crate::merge_requests::merge_metrics::note_unobserved_writes(&names);
        }
    }
    moved
}

pub fn landed_heads<'a>(
    target: &'a str,
    landing: &'a str,
    source: &'a str,
    source_before: &'a str,
) -> [(&'a str, &'a str); 2] {
    [(target, landing), (source, source_before)]
}

pub async fn project_landing_heads(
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

pub struct Prospect {
    pub prepared: PreparedBranch,
    pub merge: ProspectiveMerge,
    pub binds: bool,
    pub judged: Vec<(String, IdentifierRule)>,
    pub plan: bind::BindPlan,
    pub upstream_parent: Option<String>,
}

pub const UPSTREAM_MERGE_METHOD: &str = "upstream-merge";

pub enum Built {
    Ready(Box<Prospect>),
    Moved(String),
    BaseMoved(String),
}

pub struct Store {
    pub jj: cairn_core_base::jj::JjEnv,
    pub path: PathBuf,
}

pub fn store_of(orch: &Orchestrator, merge_context: &LandingSubject) -> Store {
    let path = cairn_core_base::jj::project_store_dir(
        &orch.config_dir,
        Path::new(&merge_context.repo_path),
    );
    let _ = cairn_core_base::jj::declare_origin_authority(&path, &merge_context.default_branch);
    Store {
        jj: cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir),
        path,
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct HeadPins<'a> {
    pub verified: Option<&'a str>,
    pub submitted: Option<&'a str>,
}

pub fn submitted_head_holds(
    source: &str,
    head_before: &str,
    submitted: Option<&str>,
) -> Result<(), String> {
    match submitted {
        Some(submitted) if submitted != head_before => Err(format!(
            "Refusing to merge `{source}`: its head {} is not the submitted head {}. The producer \
             writes create-pr to submit the head it means to land. Nothing changed.",
            &head_before[..head_before.len().min(12)],
            &submitted[..submitted.len().min(12)]
        )),
        _ => Ok(()),
    }
}

pub async fn land_on_default(
    orch: &Orchestrator,
    owner_id: &str,
    merge_context: &LandingSubject,
    method: &str,
    pins: Option<HeadPins<'_>>,
    journal: &MergeAttemptJournal<'_>,
) -> Result<DefaultLanding, LandingError> {
    let pins = pins.unwrap_or_default();
    let verified_head = pins.verified;
    let source = merge_context.source_branch.as_str();
    let target = merge_context.target_branch.as_str();
    let store = store_of(orch, merge_context);
    let reserving = crate::merge_requests::merge_metrics::time(
        crate::merge_requests::merge_metrics::Phase::ReservationWait,
    );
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
    let reservation = Arc::new(reservation);
    let _lease = object_lease(&store, merge_context)?;
    drop(reserving);
    let mut origin_read = OriginRead::Recorded;
    for attempt in 0..MAX_LANDING_ATTEMPTS {
        crate::merge_requests::merge_metrics::landing_attempt();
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
            Built::BaseMoved(why) => return Err(LandingError::BaseMoved(why)),
        };
        submitted_head_holds(source, &prospect.prepared.head_before, pins.submitted)
            .map_err(LandingError::Failed)?;
        if let Some(verified) = verified_head {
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
        let preflight = crate::merge_requests::merge_metrics::time(
            crate::merge_requests::merge_metrics::Phase::ConfigPreflight,
        );
        let config_notice =
            crate::orchestrator::landing::config_preflight::preflight_landing_config(
                orch,
                merge_context,
                &prospect.prepared.base_commit,
                &prospect.merge.commit_id,
            )
            .await?;
        drop(preflight);

        let landed = {
            // WHY: The upstream consent gate must precede the store lock.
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
            let wait = crate::merge_requests::merge_metrics::time(
                crate::merge_requests::merge_metrics::Phase::LockWait,
            );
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LandingError {
    BaseMoved(String),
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestLanding {
    pub landed_commit: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestCheckout {
    WholeCheckoutClean,
    ChangedFilesChecked,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestLandingError {
    BaseMoved(String),
    PolicyRefused(String),
    Failed(String),
}

pub async fn land_request_commit(
    orch: &Orchestrator,
    project_id: &str,
    attempt_id: &str,
    source_branch: &str,
    title: &str,
    checkout: RequestCheckout,
) -> Result<RequestLanding, RequestLandingError> {
    if cairn_core_base::jj::request_attempt_of(source_branch) != Some(attempt_id) {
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
            journal: crate::merge_requests::context::LandingJournal::OperatorRequest {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncShape {
    FastForward,
    Merge,
}

#[allow(clippy::too_many_arguments)]
pub async fn land_upstream_sync(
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
    if !cairn_core_base::jj::is_upstream_sync_attempt(attempt_id)
        || cairn_core_base::jj::request_attempt_of(source_branch) != Some(attempt_id)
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
            journal: crate::merge_requests::context::LandingJournal::UpstreamSync(
                crate::merge_requests::context::UpstreamSyncLanding {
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
            checkout: RequestCheckout::WholeCheckoutClean,
            label: format!("upstream sync {attempt_id}"),
            policy_refusal: "the project requires provably-human approval to merge into its \
                             base branch, and an automatic upstream sync never takes that \
                             ceremony",
        },
    )
    .await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchPublication {
    Landed {
        landed_sha: String,
        publication_id: String,
    },
    Stale(String),
    Refused(String),
    Unknown {
        publication_id: String,
        error: String,
    },
}

pub async fn land_merge_queue_batch(
    orch: &Orchestrator,
    project_id: &str,
    batch: &cairn_db::storage::merge_queue::QueueBatch,
    sealed: &crate::orchestrator::merge_queue::seal::SealedCandidate,
) -> Result<BatchPublication, String> {
    use crate::merge_requests::context::{LandingJournal, MergeQueueBatchLanding};
    use crate::merge_requests::landing_journal::MERGE_QUEUE_ATTEMPT_PREFIX;
    use crate::merge_requests::landing_policy::{enforce_human_base_merge_policy, BaseMergeGate};
    use crate::orchestrator::merge_queue::policy::{read_gate, PolicyGate};
    use cairn_db::models::HumanBaseMergePolicyReadState;
    let refused = |why: String| {
        Ok(BatchPublication::Refused(format!(
            "Refusing to land merge-queue batch {}: {why}. Nothing was published.",
            batch.id
        )))
    };
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let (repo_path, stored_default, stored_policy) = db
        .query_opt(
            "SELECT repo_path, default_branch, human_base_merge_policy FROM projects WHERE id = ?1",
            params![project_id],
            |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await
        .map_err(|error| format!("the project is unreadable: {error}"))?
        .ok_or_else(|| format!("project {project_id} is gone"))?;
    if let Err(why) = sealed_candidate_holds(&db, project_id, batch, sealed).await? {
        return refused(why);
    }
    let members = match sealed_members_hold(&db, &batch.id, sealed).await? {
        Ok(members) => members,
        Err(why) => return refused(why),
    };
    let gate = read_gate(&db, project_id).await;
    let enforced = stored_policy.as_deref().map(|stored| {
        enforce_human_base_merge_policy(&HumanBaseMergePolicyReadState::from_stored(stored), true)
    });
    let stored_policy = match (gate, enforced, stored_policy) {
        (PolicyGate::Open, Some(BaseMergeGate::Disabled), Some(stored)) => stored,
        (PolicyGate::Refused(why), ..) => return refused(why),
        _ => return refused("the base-merge policy does not let the queue land".to_string()),
    };
    if !cairn_core_base::git::has_remote(Path::new(&repo_path)) {
        return refused("the project has no remote to publish to".to_string());
    }
    let stored_default = stored_default.unwrap_or_else(|| "main".to_string());
    let default_branch =
        super::checkout::resolve_project_default_branch(orch, project_id, &stored_default).await?;
    let publication_id = format!(
        "{MERGE_QUEUE_ATTEMPT_PREFIX}{}-{}",
        batch.id,
        uuid::Uuid::new_v4().simple()
    );
    let pin = merge_queue_pin_ref(&batch.id);
    let subject = LandingSubject {
        project_id: project_id.to_string(),
        repo_path: repo_path.clone(),
        is_local: false,
        source_branch: pin.clone(),
        target_branch: default_branch.clone(),
        default_branch: default_branch.clone(),
        issue_id: None,
        title: format!("merge queue batch {}", batch.id),
        journal: LandingJournal::MergeQueueBatch(MergeQueueBatchLanding {
            batch_id: batch.id.clone(),
            candidate_sha: sealed.candidate_sha.clone(),
            base_sha: batch.base_sha.clone(),
            members: members.clone(),
            publication_id: publication_id.clone(),
        }),
    };
    let store = store_of(orch, &subject);
    let reservation = orch
        .reserve_branches(
            &store.path,
            &[default_branch.as_str()],
            &format!("landing merge queue batch {}", batch.id),
            LANDING_RESERVATION_WAIT,
        )
        .await
        .map_err(|error| {
            format!(
                "merge-queue batch {} could not reserve `{default_branch}`: {error}. Nothing \
                 was published.",
                batch.id
            )
        })?;
    let _lease = object_lease(&store, &subject)?;
    let guard = orch
        .acquire_jj_store_lock(
            &store.path,
            crate::orchestrator::StoreLockClass::Foreground,
            format!("landing merge queue batch {}", batch.id),
        )
        .await;
    let tip = cairn_core_base::jj::default_base_commit(&store.jj, &store.path, &default_branch)?;
    if tip.as_deref() != Some(batch.base_sha.as_str()) {
        return Ok(BatchPublication::Stale(format!(
            "the store's `{default_branch}` is {}, not the base {} merge-queue batch {} was \
             sealed on. Nothing was published.",
            tip.as_deref().unwrap_or("<absent>"),
            batch.base_sha,
            batch.id
        )));
    }
    admit_landing_writers(orch, &guard, &reservation, &subject).await?;
    let _admitted = crate::merge_requests::landing_journal::InFlight::enter(
        &merge_queue_admission_key(&publication_id),
    );
    let policy_open: cairn_db::storage::merge_queue::PolicyOpen =
        std::sync::Arc::new(|stored: Option<&str>| {
            match crate::orchestrator::merge_queue::policy::gate_of_stored(stored) {
                PolicyGate::Open => Ok(()),
                PolicyGate::Refused(why) => Err(why),
            }
        });
    let admission = cairn_db::storage::merge_queue::admit_publication(
        &db,
        &batch.id,
        &publication_id,
        members,
        policy_open,
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map_err(|error| {
        format!(
            "merge-queue batch {} could not be admitted to publication: {error}. Nothing was \
             published.",
            batch.id
        )
    })?;
    let stored_policy = match admission {
        cairn_db::storage::merge_queue::PublicationAdmission::Admitted { policy_json, .. } => {
            policy_json.unwrap_or(stored_policy)
        }
        cairn_db::storage::merge_queue::PublicationAdmission::Refused(why) => return refused(why),
    };
    let admitted_as = publication_id.clone();
    let outcome: Result<BatchPublication, String> = async {
        let coordinates = store.path.clone();
        let repo = repo_path.clone();
        let batch_id = batch.id.clone();
        let attempt = publication_id.clone();
        let candidate = sealed.candidate_sha.clone();
        let guard = tokio::task::spawn_blocking(move || {
            guard.blocking_phase("pin merge queue publication", || {
                pin_merge_queue_candidate_locked(&coordinates, &repo, &batch_id, &candidate)?;
                pin_landing(&repo, &attempt, &candidate)
            })?;
            Ok::<_, String>(guard)
        })
        .await
        .map_err(|error| format!("pin merge queue publication: {error}"))??;
        let journal = MergeAttemptJournal {
            attempt_id: &publication_id,
            project_id,
            merge_request_id: None,
            job_id: &publication_id,
            target_ref: &default_branch,
            source_ref: &pin,
            policy_json: &stored_policy,
        };
        let publication = Publication {
            target_branch: default_branch.clone(),
            expected_old: batch.base_sha.clone(),
            target_before: batch.base_sha.clone(),
            landing_commit: sealed.candidate_sha.clone(),
            landing_tree: sealed.tree_oid.clone(),
            source_branch: pin.clone(),
            source_before: sealed.candidate_sha.clone(),
            source_after: sealed.candidate_sha.clone(),
            shape: PublicationShape::Chain,
            merge_parent: None,
        };
        let settled = publish_pinned_settled(
            orch,
            &store,
            &subject,
            guard,
            &reservation,
            &journal,
            publication.clone(),
            None,
            PublishRefs::Target,
            None,
        )
        .await?;
        Ok(match settled {
            PinnedPublication::Accepted(landed) => {
                if let Some(published) = landed
                    .published
                    .filter(|published| published.recording_pending.is_none())
                {
                    let detail = serde_json::json!({ "landedCommit": sealed.candidate_sha });
                    if let Err(error) = journal_publication_outcome(
                        &db,
                        &journal,
                        &published.publication,
                        &PublicationOutcome::Accepted {
                            detail: Some(detail.to_string()),
                        },
                    )
                    .await
                    {
                        log::warn!(
                            "merge-queue batch {}: publication outcome not journaled: {error}",
                            batch.id
                        );
                    }
                }
                BatchPublication::Landed {
                    landed_sha: sealed.candidate_sha.clone(),
                    publication_id,
                }
            }
            PinnedPublication::Unaccepted(settled) => match settled.outcome {
                PublicationOutcome::TargetMoved { observed } => BatchPublication::Stale(format!(
                    "origin's `{default_branch}` is {}, not the base {} merge-queue batch {} was \
                 sealed on. Nothing was published.",
                    observed.as_deref().unwrap_or("<absent>"),
                    batch.base_sha,
                    batch.id
                )),
                PublicationOutcome::Refused(why) => BatchPublication::Refused(why),
                PublicationOutcome::Unknown(error) => BatchPublication::Unknown {
                    publication_id,
                    error,
                },
                PublicationOutcome::Accepted { .. } => {
                    return Err("an unaccepted publication settled as accepted".to_string())
                }
            },
        })
    }
    .await;
    if !matches!(
        outcome,
        Ok(BatchPublication::Landed { .. } | BatchPublication::Unknown { .. })
    ) {
        if let Err(error) = cairn_db::storage::merge_queue::release_publication(
            &db,
            &batch.id,
            &admitted_as,
            chrono::Utc::now().timestamp_millis(),
        )
        .await
        {
            log::warn!(
                "merge-queue batch {}: its admission to publication was not released: {error}",
                batch.id
            );
        }
    }
    outcome
}

fn merge_queue_admission_key(publication_id: &str) -> String {
    format!("mq-admission:{publication_id}")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishingReconciled {
    Released,
    Kept(crate::merge_requests::landing_journal::AttemptSettlement),
    Driven,
}

pub async fn reconcile_publishing_batches(
    db: &LocalDb,
) -> Result<Vec<(String, PublishingReconciled)>, String> {
    use crate::merge_requests::landing_journal::{
        is_in_flight, publication_settlement, AttemptSettlement,
    };
    let batches = cairn_db::storage::merge_queue::publishing_batches(db)
        .await
        .map_err(|error| format!("publishing merge-queue batches are unreadable: {error}"))?;
    let mut reconciled = Vec::with_capacity(batches.len());
    for batch in batches {
        let Some(attempt) = batch.publication_ref.clone() else {
            continue;
        };
        if is_in_flight(&merge_queue_admission_key(&attempt)) || is_in_flight(&attempt) {
            reconciled.push((batch.id, PublishingReconciled::Driven));
            continue;
        }
        let settlement = publication_settlement(db, &attempt).await?;
        let outcome = match settlement {
            AttemptSettlement::NoIntent | AttemptSettlement::NotLanded => {
                cairn_db::storage::merge_queue::release_publication(
                    db,
                    &batch.id,
                    &attempt,
                    chrono::Utc::now().timestamp_millis(),
                )
                .await
                .map_err(|error| {
                    format!(
                        "merge-queue batch {}'s admission was not released: {error}",
                        batch.id
                    )
                })?;
                PublishingReconciled::Released
            }
            AttemptSettlement::Pending | AttemptSettlement::Landed => {
                PublishingReconciled::Kept(settlement)
            }
        };
        reconciled.push((batch.id, outcome));
    }
    Ok(reconciled)
}

async fn sealed_candidate_holds(
    db: &LocalDb,
    project_id: &str,
    batch: &cairn_db::storage::merge_queue::QueueBatch,
    sealed: &crate::orchestrator::merge_queue::seal::SealedCandidate,
) -> Result<Result<(), String>, String> {
    let row = cairn_db::storage::merge_queue::get_batch(db, &batch.id)
        .await
        .map_err(|error| format!("merge-queue batch {} is unreadable: {error}", batch.id))?;
    let Some(row) = row else {
        return Ok(Err("the batch no longer exists".to_string()));
    };
    if row.project_id != project_id {
        return Ok(Err(format!(
            "the batch belongs to project {}",
            row.project_id
        )));
    }
    if row.state.is_terminal() {
        return Ok(Err(format!("the batch is already {}", row.state.as_str())));
    }
    if row.base_sha != batch.base_sha || sealed.base != row.base_sha {
        return Ok(Err(format!(
            "the candidate was sealed on {}, not the batch's base {}",
            sealed.base, row.base_sha
        )));
    }
    if row.candidate_sha.as_deref() != Some(sealed.candidate_sha.as_str())
        || row.tree_oid.as_deref() != Some(sealed.tree_oid.as_str())
    {
        return Ok(Err(format!(
            "the batch records candidate {:?} with tree {:?}, not {} with {}",
            row.candidate_sha, row.tree_oid, sealed.candidate_sha, sealed.tree_oid
        )));
    }
    let recorded = row
        .sealed_json
        .as_deref()
        .map(serde_json::from_str::<crate::orchestrator::merge_queue::seal::SealedCandidate>);
    match recorded {
        Some(Ok(recorded)) if recorded == *sealed => Ok(Ok(())),
        Some(Ok(_)) => Ok(Err(
            "the batch's recorded seal is not the candidate being published".to_string(),
        )),
        Some(Err(error)) => Ok(Err(format!(
            "the batch's recorded seal does not parse: {error}"
        ))),
        None => Ok(Err("the batch records no seal".to_string())),
    }
}

async fn sealed_members_hold(
    db: &LocalDb,
    batch_id: &str,
    sealed: &crate::orchestrator::merge_queue::seal::SealedCandidate,
) -> Result<Result<Vec<(String, String)>, String>, String> {
    use cairn_db::storage::merge_queue::{batch_members, get_entry, EntryState};
    let unreadable = |error: &dyn std::fmt::Display| {
        format!("merge-queue batch {batch_id}'s members are unreadable: {error}")
    };
    let members = batch_members(db, batch_id)
        .await
        .map_err(|error| unreadable(&error))?;
    if sealed.members.is_empty() {
        return Ok(Err("the candidate seals no member".to_string()));
    }
    let mut held = Vec::with_capacity(sealed.members.len());
    for member in &sealed.members {
        if !members.contains(&member.entry_id) {
            return Ok(Err(format!(
                "entry {} is not a member of the batch",
                member.entry_id
            )));
        }
        let Some(entry) = get_entry(db, &member.entry_id)
            .await
            .map_err(|error| unreadable(&error))?
        else {
            return Ok(Err(format!("entry {} no longer exists", member.entry_id)));
        };
        if entry.state != EntryState::Batched || entry.owner_batch_id.as_deref() != Some(batch_id) {
            return Ok(Err(format!(
                "entry {} is {} held by {}, not batched by this batch",
                entry.id,
                entry.state.as_str(),
                entry.owner_batch_id.as_deref().unwrap_or("no batch")
            )));
        }
        if entry.head_sha != member.head_sha {
            return Ok(Err(format!(
                "entry {}'s head is {}, not the sealed {}",
                entry.id, entry.head_sha, member.head_sha
            )));
        }
        if entry.authorization_ref.is_empty() {
            return Ok(Err(format!("entry {} holds no authorization", entry.id)));
        }
        held.push((entry.id, entry.head_sha));
    }
    Ok(Ok(held))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchLandingEvidence {
    Landed,
    NotLanded(String),
    Unknown(String),
}

pub async fn batch_landing_evidence(
    orch: &Orchestrator,
    project_id: &str,
    repo_path: &str,
    publication: &Publication,
) -> BatchLandingEvidence {
    let target = publication.target_branch.as_str();
    let tip = match crate::orchestrator::base_branch_sync::fetch_origin_observation_serialized(
        orch,
        Path::new(repo_path),
        target,
        crate::orchestrator::base_branch_sync::FetchRecord {
            project_id,
            source: crate::orchestrator::base_branch_sync::Source::Fetch,
        },
    )
    .await
    {
        Ok(Some(tip)) => tip,
        Ok(None) => return BatchLandingEvidence::Unknown(format!("origin has no `{target}`")),
        Err(error) => return BatchLandingEvidence::Unknown(error),
    };
    let candidate = publication.landing_commit.clone();
    if tip == candidate {
        return BatchLandingEvidence::Landed;
    }
    let (repo, observed) = (repo_path.to_string(), tip.clone());
    let contained = tokio::task::spawn_blocking(move || {
        crate::env::git()
            .args(["merge-base", "--is-ancestor", &candidate, &observed])
            .current_dir(&repo)
            .output()
    })
    .await;
    match contained {
        Ok(Ok(output)) if output.status.success() => BatchLandingEvidence::Landed,
        Ok(Ok(output)) if output.status.code() == Some(1) => {
            BatchLandingEvidence::NotLanded(format!(
                "origin's `{target}` is {}, which does not contain the candidate {}",
                short(&tip),
                short(&publication.landing_commit)
            ))
        }
        Ok(Ok(output)) => BatchLandingEvidence::Unknown(format!(
            "whether origin's `{target}` contains {} is unreadable: {}",
            short(&publication.landing_commit),
            String::from_utf8_lossy(&output.stderr).trim()
        )),
        Ok(Err(error)) => BatchLandingEvidence::Unknown(format!("git merge-base: {error}")),
        Err(error) => BatchLandingEvidence::Unknown(format!("git merge-base task: {error}")),
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod merge_queue_testing;

struct Ownerless<'a> {
    project_id: &'a str,
    attempt_id: &'a str,
    source_branch: &'a str,
    title: &'a str,
    journal: crate::merge_requests::context::LandingJournal,
    method: &'a str,
    checkout: RequestCheckout,
    label: String,
    policy_refusal: &'static str,
}

async fn land_ownerless(
    orch: &Orchestrator,
    landing: Ownerless<'_>,
) -> Result<RequestLanding, RequestLandingError> {
    use crate::merge_requests::landing_journal::{
        journal_merge_attempt_terminal, journal_policy_gate_event,
    };
    use crate::merge_requests::landing_policy::{enforce_human_base_merge_policy, BaseMergeGate};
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
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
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
        super::checkout::resolve_project_default_branch(orch, project_id, &stored_default)
            .await
            .map_err(failed)?;
    let subject = LandingSubject {
        project_id: project_id.to_string(),
        repo_path: repo_path.clone(),
        is_local: !cairn_core_base::git::has_remote(Path::new(&repo_path)),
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
    if subject.is_local && checkout == RequestCheckout::WholeCheckoutClean {
        if let Err(error) =
            crate::merge_requests::helpers::assert_main_checkout_clean_for_default_merge(
                &*orch.services.git,
                &repo_path,
                &default_branch,
            )
        {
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
    if let Some(published) = landing.published.take() {
        if published.recording_pending.is_none() {
            let publication_journal = MergeAttemptJournal {
                attempt_id: &published.attempt_id,
                ..journal
            };
            if let Err(error) = crate::merge_requests::landing_journal::journal_publication_outcome(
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

async fn after_default_landing(
    orch: &Orchestrator,
    db: &LocalDb,
    subject: &LandingSubject,
    stored_default: &str,
    label: &str,
    checkout: RequestCheckout,
) {
    if subject.is_local && checkout == RequestCheckout::WholeCheckoutClean {
        super::checkout::reconcile_project_checkout(
            orch,
            &subject.project_id,
            &subject.repo_path,
            stored_default,
            &subject.target_branch,
            super::checkout::CheckoutReconciliation::RepairLocalFold,
            true,
        )
        .await;
    }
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

pub async fn validate_prospect(
    orch: &Orchestrator,
    store: &Store,
    merge_context: &LandingSubject,
    prospect: &Prospect,
) -> Result<Option<bool>, String> {
    let _validate = crate::merge_requests::merge_metrics::time(
        crate::merge_requests::merge_metrics::Phase::Validate,
    );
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
    let jj = store.jj.at_operation(&prospect.merge.operation);
    let path = store.path.clone();
    let (target, source) = (
        merge_context.target_branch.clone(),
        merge_context.source_branch.clone(),
    );
    let rules = prospect.judged.clone();
    let expected = prospect.merge.tree_hash.clone();
    tokio::task::spawn_blocking(move || {
        let tree = cairn_core_base::jj::sealed_tree_hash_via_git(&jj, &path, &head)?;
        if tree != expected {
            return Err(format!(
                "Refusing to merge: judged head {head} has tree {tree}, not {expected}"
            ));
        }
        if !cairn_core_base::jj::revset_descends_from(&jj, &path, &head, &tip) {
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

pub async fn prepare_prospect(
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
    let wait = crate::merge_requests::merge_metrics::time(
        crate::merge_requests::merge_metrics::Phase::LockWait,
    );
    let guard = orch
        .acquire_jj_store_lock(
            &store.path,
            crate::orchestrator::StoreLockClass::Foreground,
            format!("landing prospect for {source}"),
        )
        .await;
    drop(wait);
    let _build = crate::merge_requests::merge_metrics::time(
        crate::merge_requests::merge_metrics::Phase::Build,
    );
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

pub async fn take_origin_target(
    orch: &Orchestrator,
    store: &Store,
    merge_context: &LandingSubject,
    reservation: &BranchReservation,
) -> Result<(), String> {
    let taken = judge_origin_target(orch, store, merge_context, reservation).await?;
    if let cairn_core_base::jj::OriginFastForward::Diverged { local, remote } = &taken.judged {
        return Err(origin_target_refusal(
            merge_context,
            format!(
                "the store's `{}` ({local}) and origin's ({remote}) have diverged",
                merge_context.target_branch
            ),
        ));
    }
    if taken.local.as_deref() != Some(taken.origin.as_str()) {
        if matches!(
            taken.judged,
            cairn_core_base::jj::OriginFastForward::Current { .. }
        ) {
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

pub async fn recorded_origin_target(store: &Store, target: &str) -> Option<String> {
    let (path, branch) = (store.path.clone(), target.to_string());
    let read =
        tokio::task::spawn_blocking(move || {
            let (recorded, tracked) = cairn_vcs::recorded_origin_bookmark(&path, &branch)?;
            if cairn_core_base::jj::has_recorded_origin_observation(&path, &branch) {
                return Ok::<_, String>(recorded);
            }
            if cairn_core_base::jj::declared_origin_authority(&path).contains(&branch) {
                return Ok::<_, String>(None);
            }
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

pub struct OriginTarget {
    pub origin: String,
    pub judged: cairn_core_base::jj::OriginFastForward,
    pub local: Option<String>,
}

pub fn origin_target_refusal(merge_context: &LandingSubject, why: String) -> String {
    let (source, target) = (
        merge_context.source_branch.as_str(),
        merge_context.target_branch.as_str(),
    );
    format!("Refusing to merge `{source}` into `{target}`: {why}. `{target}` was not advanced.")
}

pub async fn judge_origin_target(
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
    let fetch = crate::merge_requests::merge_metrics::time(
        crate::merge_requests::merge_metrics::Phase::Fetch,
    );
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
    let wait = crate::merge_requests::merge_metrics::time(
        crate::merge_requests::merge_metrics::Phase::LockWait,
    );
    let guard = orch
        .acquire_jj_store_lock(
            &store.path,
            crate::orchestrator::StoreLockClass::Foreground,
            format!("take origin's {target} for landing {source}"),
        )
        .await;
    drop(wait);
    let take = crate::merge_requests::merge_metrics::time(
        crate::merge_requests::merge_metrics::Phase::Take,
    );
    let preserved = crate::orchestrator::branch_recovery::preserved_import_bookmarks(
        orch,
        &store.path,
        &[target, source],
        &format!("Taking origin's `{target}` before this merge"),
    )
    .await
    .map_err(refuse)?;
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
        .await
        .map_err(|error| refuse(format!("the project's database is unavailable: {error}")))?;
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
    let default = target == merge_context.default_branch;
    let joined = tokio::task::spawn_blocking(move || {
        let taken = guard.blocking_phase("take origin's landing target", || {
            if default {
                cairn_core_base::jj::record_default_origin_observation(&jj, &path, &branch, &seen)?;
                return Ok((
                    cairn_core_base::jj::OriginFastForward::Current {
                        local: seen.clone(),
                    },
                    Some(seen),
                ));
            }
            #[cfg(test)]
            origin_take_barrier::reached(&path);
            let judged =
                cairn_core_base::jj::fast_forward_branch_from_origin(&jj, &path, &branch, &seen)?;
            Ok::<_, String>((
                judged,
                cairn_core_base::jj::bookmark_commit(&jj, &path, &branch),
            ))
        });
        (guard, taken)
    })
    .await;
    drop(take);
    if !matches!(&joined, Ok((_, Ok(_)))) {
        crate::merge_requests::merge_metrics::note_unobserved_writes(&[target]);
    }
    let (guard, taken) = joined
        .map_err(|error| refuse(format!("the origin take worker did not finish: {error}")))?;
    let (judged, local) = taken.map_err(refuse)?;
    if let cairn_core_base::jj::OriginFastForward::Advanced { from, to } = &judged {
        crate::merge_requests::merge_metrics::note_bookmark_writes(&[(
            target,
            from.as_str(),
            to.as_str(),
        )]);
    }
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

pub(super) fn landing_base_commit(
    store: &Store,
    subject: &LandingSubject,
) -> Result<Option<String>, String> {
    if subject.target_branch == subject.default_branch && !subject.is_local {
        cairn_core_base::jj::default_base_commit(&store.jj, &store.path, &subject.target_branch)
    } else {
        cairn_core_base::jj::bookmark_commit_checked(&store.jj, &store.path, &subject.target_branch)
    }
}

pub fn coordinate_moved(
    store: &Store,
    merge_context: &LandingSubject,
    prepared: &PreparedBranch,
) -> Option<String> {
    let (source, target) = (
        merge_context.source_branch.as_str(),
        merge_context.target_branch.as_str(),
    );
    let source_now = cairn_core_base::jj::bookmark_commit(&store.jj, &store.path, source);
    if source_now.as_deref() != Some(prepared.head_after.as_str()) {
        return Some(format!(
            "`{source}` is at {source_now:?}, not the prepared {}",
            prepared.head_after
        ));
    }
    let target_now = match landing_base_commit(store, merge_context) {
        Ok(tip) => tip,
        Err(error) => return Some(error),
    };
    if target_now.as_deref() != Some(prepared.base_commit.as_str()) {
        return Some(format!(
            "`{target}` is at {target_now:?}, not the prepared {}",
            prepared.base_commit
        ));
    }
    None
}

fn bind_prepared(
    store: &Store,
    merge_context: &LandingSubject,
    prepared: &PreparedBranch,
    rules: &[(String, IdentifierRule)],
) -> Result<bind::BindPlan, String> {
    let descends = cairn_core_base::jj::revset_commit(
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

pub async fn build_prospect(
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
            cairn_core_base::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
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
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let branch = cairn_core_base::projects::crud::get_db(&db, &merge_context.project_id)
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
    let upstream_tip = cairn_core_base::jj::remote_bookmark_target(&store.path, remote, &branch)?;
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

pub fn publication_shape(method: &str) -> PublicationShape {
    match method {
        "squash" => PublicationShape::Squash,
        UPSTREAM_MERGE_METHOD => PublicationShape::Merge,
        _ => PublicationShape::FastForward,
    }
}

#[allow(clippy::too_many_arguments)]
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
    let recheck = crate::merge_requests::merge_metrics::time(
        crate::merge_requests::merge_metrics::Phase::Recheck,
    );
    reservation_covers(reservation, store, merge_context)?;
    if let Some(moved) = coordinate_moved(store, merge_context, &prospect.prepared) {
        log::info!("landing: {moved}; preparing again");
        return Ok(Attempt::StoreMoved);
    }
    if !prepared_landing_holds(orch, merge_context, &prospect.prepared, &guard).await? {
        return Ok(Attempt::StoreMoved);
    }
    admit_landing_writers(orch, &guard, reservation, merge_context).await?;
    drop(recheck);
    let commit = prospect.merge.commit_id.clone();
    if merge_context.is_local {
        let db =
            cairn_core_base::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
                .await
                .map_err(|error| error.to_string())?;
        let published = crate::merge_requests::landing_journal::begin_landing_publication(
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
        let install = crate::merge_requests::merge_metrics::time(
            crate::merge_requests::merge_metrics::Phase::Install,
        );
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
        let _recording = crate::merge_requests::merge_metrics::time(
            crate::merge_requests::merge_metrics::Phase::Bookkeeping,
        );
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

    let repo_path = merge_context.repo_path.as_str();
    pin_landing(repo_path, journal.attempt_id, &commit)?;
    let publication = Publication {
        target_branch: merge_context.target_branch.clone(),
        expected_old: prospect.prepared.base_commit.clone(),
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

#[allow(clippy::too_many_arguments)]
pub async fn publish_pinned(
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
    match publish_pinned_settled(
        orch,
        store,
        merge_context,
        guard,
        reservation,
        journal,
        publication,
        preview_relevant,
        refs,
        sync_admission,
    )
    .await?
    {
        PinnedPublication::Accepted(landed) => Ok(Attempt::Landed(landed)),
        PinnedPublication::Unaccepted(settled) => settled.result,
    }
}

pub enum PinnedPublication {
    Accepted(Box<Landed>),
    Unaccepted(Unaccepted),
}

#[allow(clippy::too_many_arguments)]
pub async fn publish_pinned_settled(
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
) -> Result<PinnedPublication, String> {
    let source = merge_context.source_branch.as_str();
    let repo_path = merge_context.repo_path.as_str();
    let commit = publication.landing_commit.clone();
    let journaling = crate::merge_requests::merge_metrics::time(
        crate::merge_requests::merge_metrics::Phase::Bookkeeping,
    );
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
        .await
        .map_err(|error| {
            unpin_landing(repo_path, journal.attempt_id);
            format!("the project's database is unavailable: {error}")
        })?;
    // WHY: Recovery must see the attempt as in flight before its intent becomes visible.
    let driving = PublicationInFlight::enter(journal.attempt_id).map_err(|error| {
        unpin_landing(repo_path, journal.attempt_id);
        format!("Refusing to merge `{source}`: {error}. Nothing was pushed.")
    })?;
    journal_publication_intent(&db, journal, &publication, preview_relevant)
        .await
        .map_err(|error| {
            unpin_landing(repo_path, journal.attempt_id);
            format!(
                "Refusing to merge `{source}`: the landing's publication intent could not be \
                 recorded ({error}). Nothing was pushed."
            )
        })?;
    // WHY: The durable intent orders the send before later revocations of upstream consent.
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
    let _settling = crate::merge_requests::merge_metrics::time(
        crate::merge_requests::merge_metrics::Phase::Bookkeeping,
    );
    let landed = match publish.unaccepted(source, &merge_context.target_branch, &commit) {
        Ok(settled) => {
            if !settled.keeps_pin {
                unpin_landing(repo_path, journal.attempt_id);
            }
            outcome(settled.outcome.clone()).await;
            Ok(PinnedPublication::Unaccepted(settled))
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
            Ok(PinnedPublication::Accepted(Box::new(Landed {
                commit: Some(commit),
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

pub fn jj_log(store: &Store, revset: &str, template: &str, label: &str) -> Result<String, String> {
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

pub fn store_commit_shape(store: &Store, commit: &str) -> Result<LandedShape, String> {
    let parents = jj_log(
        store,
        commit,
        "parents.map(|c| c.commit_id()).join(\" \")",
        "jj log parents",
    )?;
    Ok(LandedShape {
        parents: parents.split_whitespace().map(str::to_string).collect(),
        tree: cairn_core_base::jj::sealed_tree_hash_via_git(&store.jj, &store.path, commit)?,
    })
}
