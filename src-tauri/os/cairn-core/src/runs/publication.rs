//! Prepare, seal, and publish routed deltas through one branch authority.

use std::path::Path;

use super::batches::held;
use super::batches::records::RunBatchSettlement;
use super::branch;
use crate::fleet::CellRequest;
use crate::orchestrator::base_advance::preparation::{
    prepare_branch, PreparationPurpose, PreparationRefusal, PreparationRequest, PreparedBranch,
    PREPARATION_ATTEMPTS,
};
use crate::orchestrator::{
    acquire_store_lock, BranchReservation, JjStoreGuard, JjStoreOperationTrace, Orchestrator,
    STORE_LOCK_TIMEOUT,
};
use cairn_core_base::storage::RowExt;
use cairn_vcs::PublicationIdentity;

#[derive(Debug, Clone)]
pub(crate) struct PublishedSlotDelta {
    pub commit: String,
    pub patch: String,
    pub paths: Vec<String>,
    /// The fix landed directly on the commit the batch ran against. False when
    /// the branch advanced first and the delta was merged onto (or was already
    /// carried by) a newer head: `commit` then holds code the batch never ran.
    pub landed_on_tested_base: bool,
    /// Paths the delta changed that were left out of `commit` because the
    /// publisher was told to withhold them. When the delta changed nothing
    /// else, nothing landed and `commit` is the commit the batch ran on.
    pub withheld: Vec<String>,
}

/// Why a check's delta did not land, split by what offering the same delta
/// again could do. Its text is the publisher's own account.
#[derive(Debug)]
pub(crate) enum CheckDeltaRefusal {
    /// Nothing was consumed: the delta's upload is still staged, or the
    /// repository could not be read. Offering it again may land it.
    Retryable(String),
    /// Offering it again would meet the same refusal: its upload receipt is
    /// spent or expired, there is nothing to install it from, or the publisher
    /// discarded it (check output is never held; see [`DeltaFold::Exact`]).
    Spent(String),
}

impl std::fmt::Display for CheckDeltaRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Retryable(text) | Self::Spent(text) => f.write_str(text),
        }
    }
}

/// Publish a durable check's delta, recovering a landing made before its
/// result checkpoint. The lower bound is the request's persisted acceptance
/// time, never a fresh timestamp chosen by a restarted driver.
///
/// The delta's changes to `withheld` are left out (see
/// [`cairn_core_base::jj::withhold_delta_paths`]) and named in the result; the rest
/// lands as one narrowed commit.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn publish_and_seal_slot_delta_replayable(
    orch: &Orchestrator,
    store_dir: &Path,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    branch: &str,
    message: &str,
    author: Option<&PublicationIdentity>,
    since_unix_ms: i64,
    withheld: &std::collections::BTreeSet<String>,
) -> Result<Option<PublishedSlotDelta>, CheckDeltaRefusal> {
    publish_and_seal_slot_delta_inner(
        orch,
        store_dir,
        request,
        delta,
        branch,
        message,
        author,
        None,
        Some(since_unix_ms),
        Some(withheld),
    )
    .await
}

/// The paths a delta changes that `admits` does not accept.
pub(crate) fn delta_paths_outside(
    repository: &Path,
    delta: &crate::fleet::MutationDelta,
    admits: &(dyn Fn(&str) -> bool + Send + Sync),
) -> Result<Vec<String>, String> {
    let names = git_output(
        repository,
        &[
            "diff",
            "--no-renames",
            "--name-only",
            &delta.base_commit,
            &delta.delta_commit,
        ],
        "list the delta's changed paths",
    )?;
    Ok(names
        .lines()
        .filter(|path| !path.is_empty() && !admits(path))
        .map(str::to_string)
        .collect())
}

/// Publish a delta that may change only the paths
/// `admits` accepts. One that changes any other is discarded unlanded, naming
/// them: what a command was allowed to rewrite is the whole of what it may
/// publish.
#[allow(clippy::too_many_arguments)] // The publication's coordinates, plus its one restriction.
pub(crate) async fn publish_and_seal_slot_delta_within(
    orch: &Orchestrator,
    store_dir: &Path,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    branch: &str,
    message: &str,
    author: Option<&PublicationIdentity>,
    admits: Option<&(dyn Fn(&str) -> bool + Send + Sync)>,
) -> Result<Option<PublishedSlotDelta>, String> {
    publish_and_seal_slot_delta_inner(
        orch, store_dir, request, delta, branch, message, author, admits, None, None,
    )
    .await
    .map_err(|refusal| refusal.to_string())
}

#[allow(clippy::too_many_arguments)]
async fn publish_and_seal_slot_delta_inner(
    orch: &Orchestrator,
    store_dir: &Path,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    branch: &str,
    message: &str,
    author: Option<&PublicationIdentity>,
    admits: Option<&(dyn Fn(&str) -> bool + Send + Sync)>,
    prior_since_ms: Option<i64>,
    withheld: Option<&std::collections::BTreeSet<String>>,
) -> Result<Option<PublishedSlotDelta>, CheckDeltaRefusal> {
    let repository = request.repository.colocated_path().ok_or_else(|| {
        CheckDeltaRefusal::Spent("delta publication requires a colocated repository".to_string())
    })?;
    let repository = std::fs::canonicalize(repository).map_err(|error| {
        CheckDeltaRefusal::Retryable(format!(
            "canonicalize delta publication repository: {error}"
        ))
    })?;
    let target = RunnerPublicationTarget {
        project_id: request.project_id.clone(),
        repository_identity: request.repository.identity(),
        git_common_dir: repository.join(".git"),
        repository,
        store_dir: store_dir.to_path_buf(),
        branch: branch.to_string(),
    };
    // Installed, pinned, its branch prepared, and integrated onto the prepared
    // head before the lock (I3, I4). The barrier releases the lock before it
    // returns: receipt finalization releases staging files and patch capture
    // reads immutable commits, so neither needs the store.
    let mut prepared =
        match prepare_slot_publication(orch, &target, request, delta, message, author).await {
            Ok(prepared) => prepared,
            Err(
                error @ SlotPublicationError::NotInStore {
                    upload_staged: true,
                    ..
                },
            ) => return Err(CheckDeltaRefusal::Retryable(error.to_string())),
            Err(error) => return Err(CheckDeltaRefusal::Spent(error.to_string())),
        };
    prepared.prior_since_ms = prior_since_ms;
    // Taken before the barrier consumes the slot: the upload is installed by
    // now, so it is finalized whether the fix lands, is superseded, or fails.
    let consume_receipt = prepared.available.consume_receipt;
    let finalize_receipt = || {
        if consume_receipt {
            if let Err(error) = finalize_delta_receipt(orch, delta) {
                log::warn!(
                    "unpublished delta upload {:?} staging cleanup failed: {error}",
                    delta
                        .upload_receipt
                        .as_ref()
                        .map(|receipt| &receipt.receipt_id)
                );
            }
        }
    };
    // Withheld paths are left out before anything lands. The rest of the delta
    // publishes as its own narrowed commit, prepared (and so pinned) before the
    // original's slot is released; a delta that changed nothing else
    // publishes nothing.
    let narrowed;
    let mut publishing = delta;
    let mut withheld_paths = Vec::new();
    if let Some(withheld) = withheld.filter(|withheld| !withheld.is_empty()) {
        match cairn_core_base::jj::withhold_delta_paths(
            &target.repository,
            &delta.base_commit,
            &delta.delta_commit,
            withheld,
        ) {
            Ok(cairn_core_base::jj::WithheldDelta::Untouched) => {}
            Ok(cairn_core_base::jj::WithheldDelta::Everything { paths }) => {
                drop(prepared);
                finalize_receipt();
                return Ok(Some(PublishedSlotDelta {
                    commit: delta.base_commit.clone(),
                    patch: String::new(),
                    paths: Vec::new(),
                    landed_on_tested_base: true,
                    withheld: paths,
                }));
            }
            Ok(cairn_core_base::jj::WithheldDelta::Narrowed { commit, paths }) => {
                narrowed = crate::fleet::MutationDelta {
                    base_commit: delta.base_commit.clone(),
                    delta_commit: commit,
                    upload_receipt: None,
                };
                match prepare_slot_publication(orch, &target, request, &narrowed, message, author)
                    .await
                {
                    Ok(mut again) => {
                        again.prior_since_ms = prior_since_ms;
                        prepared = again;
                    }
                    Err(error) => {
                        drop(prepared);
                        finalize_receipt();
                        return Err(CheckDeltaRefusal::Spent(format!(
                            "the fix without its withheld paths could not be prepared: {error}"
                        )));
                    }
                }
                publishing = &narrowed;
                withheld_paths = paths;
            }
            Err(error) => {
                drop(prepared);
                finalize_receipt();
                return Err(CheckDeltaRefusal::Spent(format!(
                    "the fix's withheld paths could not be left out ({error}); nothing was \
                     published"
                )));
            }
        }
    }
    if let Some(admits) = admits {
        let refused = match delta_paths_outside(&target.repository, publishing, admits) {
            Ok(outside) if outside.is_empty() => None,
            Ok(outside) => Some(format!(
                "the command changed paths outside its declared globs: {}; nothing was \
                 published",
                outside.join(", ")
            )),
            Err(error) => Some(format!(
                "the delta's changed paths could not be read ({error}); nothing was published"
            )),
        };
        if let Some(refused) = refused {
            // Dropping the slot releases its pin: the delta is discarded.
            drop(prepared);
            finalize_receipt();
            return Err(CheckDeltaRefusal::Spent(refused));
        }
    }
    let (_, landed) = delta_barrier(
        orch,
        Some(store_dir),
        "build-slot delta publication and seal",
        false,
        OwnDelta {
            target: &target,
            request,
            delta: publishing,
            message,
            author,
            slot: prepared,
            fold: DeltaFold::Exact,
        },
    )
    .await;
    finalize_receipt();
    let mut outcome = match landed {
        Ok(publication) => publication.outcome,
        Err(SlotPublicationError::Superseded) => return Ok(None),
        // Check output that did not land is discarded, never held: its pin is
        // released and any upload it came with was consumed above.
        Err(error) => return Err(CheckDeltaRefusal::Spent(error.to_string())),
    };
    outcome.capture_patch(&target.repository);
    let (commit, patch, landed_on_tested_base) = match outcome {
        SlotPublicationOutcome::Published {
            landed,
            export,
            patch,
            integration,
            ..
        } => {
            // Fails closed: a fix whose commit never reached `refs/heads/*` is
            // not published, and reporting its sha would hand the caller a
            // commit no git consumer can see.
            export.map_err(|error| {
                CheckDeltaRefusal::Spent(format!(
                    "delta {} was sealed locally but remains unpublished: {error}",
                    landed.head
                ))
            })?;
            (landed.head, patch, integration.is_none())
        }
        // The branch head already carries this fix. There is nothing to seal,
        // and an empty commit is not a better answer than saying so.
        SlotPublicationOutcome::AlreadyLanded { head } => {
            let on_base = head == delta.base_commit;
            (head, String::new(), on_base)
        }
        SlotPublicationOutcome::PublishedEarlier { head, export } => {
            export.map_err(|error| {
                CheckDeltaRefusal::Spent(format!(
                    "delta {head} was sealed locally but remains unpublished: {error}"
                ))
            })?;
            let parent = git_output(
                &target.repository,
                &["rev-parse", &format!("{head}^1")],
                "recover the check publication's parent",
            )
            .map_err(CheckDeltaRefusal::Spent)?;
            let patch = git_output(
                &target.repository,
                &["diff", "--binary", "--no-ext-diff", &parent, &head],
                "recover the check publication's patch",
            )
            .map_err(CheckDeltaRefusal::Spent)?;
            let on_base = parent == delta.base_commit;
            (head, patch, on_base)
        }
    };
    let paths = cairn_core_base::jj::parse_git_diff(&patch)
        .into_iter()
        .map(|change| change.path)
        .collect();
    Ok(Some(PublishedSlotDelta {
        commit,
        patch,
        paths,
        landed_on_tested_base,
        withheld: withheld_paths,
    }))
}

/// Land check output under the barrier's reservation and store guard, and
/// only on the exact head it was tested on.
///
/// Check output is valid only for the tree it ran on. Unlike an agent's edits,
/// a formatter delta must never be integrated onto a newer head, so it is
/// compared with `expected_head`, the head the barrier revalidated under this
/// guard, rather than at preparation time: a commit arriving while the fold
/// waits for the lock, or a base advance its own preparation made, supersedes
/// it too. A landing that fails is discarded, never held, so no later drain
/// can replay stale output onto a newer head.
async fn land_prepared_check_delta(
    orch: &Orchestrator,
    own: OwnDelta<'_>,
    reservation: &BranchReservation,
    guard: &JjStoreGuard,
    expected_head: &str,
) -> Result<SlotPublication, SlotPublicationError> {
    let OwnDelta {
        target,
        request,
        delta,
        message,
        author,
        slot,
        ..
    } = own;
    // `available` is kept until the landing transaction has committed: its
    // pin protects the delta's objects through the publication attempt.
    let PreparedSlot {
        available,
        plan,
        coordinate,
        sealed,
        run_id,
        prior_since_ms,
    } = slot;
    let discarded =
        |error: String| SlotPublicationError::Discarded(format!("check output discarded: {error}"));
    let coordinate = coordinate
        .as_ref()
        .map_err(|reason| discarded(unprepared(reason)))?;
    let trace = guard.trace();
    let admission = crate::orchestrator::BatchAdmission::of(sealed.as_ref());
    let publication = slot_delta_publication(
        target,
        request,
        delta,
        message,
        author,
        Some(&trace),
        admission,
        run_id.as_deref(),
        prior_since_ms,
    );
    if coordinate.prepared.branch != target.branch
        || !reservation.covers(&coordinate.prepared.store, &target.branch)
    {
        return Err(discarded(
            "the check publication lacks its prepared branch reservation".into(),
        ));
    }
    match recover_prior_publication(orch, &publication).await {
        Ok(Some(outcome)) => {
            return Ok(SlotPublication {
                consume_receipt: available.consume_receipt,
                outcome,
            })
        }
        Ok(None) => {}
        Err(PublishFailure::Failed(error)) => return Err(discarded(error)),
        Err(PublishFailure::Retired(retired)) => return Err(discarded(retired.to_string())),
        Err(PublishFailure::Conflicted { head, paths }) => {
            return Err(discarded(format!(
                "branch moved to {head}; conflicting paths: {}",
                paths.join(", ")
            )))
        }
    }
    let parent = git_output(
        &target.repository,
        &["rev-parse", &format!("{}^1", delta.delta_commit)],
        "read check fold input commit",
    )
    .map_err(discarded)?;
    if expected_head != request.base_commit
        || expected_head != delta.base_commit
        || parent != expected_head
    {
        return Err(SlotPublicationError::Superseded);
    }
    let landed = publish_available_delta(
        orch,
        &publication,
        &coordinate.prepared,
        &coordinate.db,
        reservation,
        guard,
        expected_head,
        plan,
    )
    .await;
    let consume_receipt = available.consume_receipt;
    drop(available);
    match landed {
        Ok(outcome) => Ok(SlotPublication {
            consume_receipt,
            outcome,
        }),
        Err(PublishFailure::Failed(error)) => Err(discarded(error)),
        Err(PublishFailure::Retired(retired)) => Err(discarded(retired.to_string())),
        Err(PublishFailure::Conflicted { head, paths }) => Err(discarded(format!(
            "branch moved to {head}; conflicting paths: {}",
            paths.join(", ")
        ))),
    }
}

pub(crate) fn validate_publication_identity(
    managed_project_id: &str,
    request: &CellRequest,
) -> Result<(), String> {
    if request.project_id != managed_project_id
        || request.repository.project_id() != managed_project_id
    {
        return Err(format!(
            "build-slot publication identity mismatch: request project/repository {}/{} does not match managed project {}",
            request.repository.project_id(),
            request.repository.repository_id(),
            managed_project_id
        ));
    }
    Ok(())
}

/// Why a routed delta's objects are not in the project store.
struct DeltaNotInstalled {
    error: String,
    /// See [`SlotPublicationError::NotInStore`].
    upload_staged: bool,
}

impl DeltaNotInstalled {
    fn spent(error: String) -> Self {
        Self {
            error,
            upload_staged: false,
        }
    }

    fn staged(error: String) -> Self {
        Self {
            error,
            upload_staged: true,
        }
    }
}

fn make_delta_objects_available(
    orch: &Orchestrator,
    repository: &std::path::Path,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
) -> Result<(bool, Option<std::path::PathBuf>), DeltaNotInstalled> {
    let Some(receipt) = delta.upload_receipt.as_ref() else {
        verify_available_delta(repository, delta).map_err(DeltaNotInstalled::spent)?;
        return Ok((false, None));
    };
    if receipt.coordinate.repository != request.repository.identity()
        || receipt.coordinate.request_id != request.request_id
        || receipt.coordinate.attempt_id != request.attempt_id
        || receipt.base_commit != request.base_commit
        || receipt.base_commit != delta.base_commit
        || receipt.delta_commit != delta.delta_commit
    {
        return Err(DeltaNotInstalled::spent(
            "managed delta receipt does not match the routed execution".into(),
        ));
    }
    let staged = orch.object_plane.staged_delta(receipt).ok_or_else(|| {
        DeltaNotInstalled::spent("managed delta receipt is expired or stale".to_string())
    })?;
    // The upload stays staged through every failure below: it is consumed only
    // after a publication attempt that installed it.
    let install = || -> Result<std::path::PathBuf, String> {
        let pack = std::fs::read(&staged.path)
            .map_err(|error| format!("read staged managed delta pack: {error}"))?;
        let validated = cairn_codec::transfer::validate_pack(
            &pack,
            cairn_codec::transfer::PackLimits::default(),
            &std::env::temp_dir(),
        )
        .map_err(|error| format!("validate staged managed delta pack: {error}"))?;
        if validated.manifest.pack_checksum != receipt.pack_checksum {
            return Err("managed delta pack checksum changed after upload".into());
        }
        let objects_text = git_output(
            repository,
            &["rev-parse", "--git-path", "objects"],
            "resolve canonical repository object database",
        )?;
        let objects_dir = {
            let path = std::path::PathBuf::from(objects_text);
            if path.is_absolute() {
                path
            } else {
                repository.join(path)
            }
        };
        let installed = cairn_codec::transfer::install_pack(&objects_dir, &validated)
            .map_err(|error| format!("install managed delta pack: {error}"))?;
        // A shallow canonical repository's history stops at its own boundary, and
        // the walk's throwaway repository cannot see that file unless it is passed.
        let shallow = cairn_codec::transfer::shallow_commits(repository)
            .map_err(|error| format!("read canonical repository shallow boundary: {error}"))?;
        cairn_codec::transfer::verify_commit_closure(
            &objects_dir,
            &[],
            &shallow,
            &delta.delta_commit,
            &std::env::temp_dir(),
        )
        .map_err(|error| format!("verify imported managed delta closure: {error}"))?;
        verify_available_delta(repository, delta)?;
        Ok(installed.pack_path)
    };
    let installed = install().map_err(DeltaNotInstalled::staged)?;
    orch.replicate_object_commit(&receipt.coordinate.repository, &delta.delta_commit);
    Ok((true, Some(installed)))
}

pub(crate) fn verify_available_delta(
    repository: &std::path::Path,
    delta: &crate::fleet::MutationDelta,
) -> Result<(), String> {
    git_output(
        repository,
        &[
            "cat-file",
            "-e",
            &format!("{}^{{commit}}", delta.delta_commit),
        ],
        "verify build-slot delta object availability",
    )?;
    let relationship = cairn_common::spawn::command("git")
        .args([
            "merge-base",
            "--is-ancestor",
            &delta.base_commit,
            &delta.delta_commit,
        ])
        .current_dir(repository)
        .status()
        .map_err(|error| format!("verify build-slot delta base relationship: {error}"))?;
    if !relationship.success() {
        return Err("build-slot delta is not descended from its declared base".into());
    }
    Ok(())
}

pub(crate) fn git_output(
    repository: &std::path::Path,
    args: &[&str],
    context: &str,
) -> Result<String, String> {
    let output = cairn_common::spawn::command("git")
        .args(args)
        .current_dir(repository)
        .output()
        .map_err(|error| format!("{context}: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "{context}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

#[derive(Debug)]
pub struct RunnerPublicationTarget {
    pub(crate) project_id: String,
    pub(crate) repository_identity: cairn_common::executor_protocol::RepositoryIdentity,
    pub(crate) repository: std::path::PathBuf,
    pub store_dir: std::path::PathBuf,
    pub(crate) git_common_dir: std::path::PathBuf,
    pub branch: String,
}

/// A delta the runner accepted, whatever became of it.
///
/// `consume_receipt` sits beside the outcome rather than inside it because a
/// managed upload has been validated and installed by the time either outcome
/// is reached, so finalizing it is the caller's obligation on every branch.
/// Held here, no branch can be written that forgets it.
#[derive(Debug)]
pub struct SlotPublication {
    pub(crate) consume_receipt: bool,
    pub(crate) outcome: SlotPublicationOutcome,
}

#[derive(Debug)]
pub(crate) enum SlotPublicationOutcome {
    Published {
        landed: cairn_vcs::LogicalHeadPublication,
        /// The jj→git export leg of this publication. `Err` means the commit is
        /// sealed in the store but `refs/heads/<branch>` never moved, so it must
        /// not be reported as committed.
        export: Result<(), String>,
        /// Empty when `patch_unavailable` says why it could not be read.
        patch: String,
        /// Why the landed patch could not be captured. Capturing it happens
        /// after the bookmark moved, so its failure is a missing line count,
        /// never an unpublished commit.
        patch_unavailable: Option<String>,
        /// Present when the branch moved while the batch ran and its changes
        /// were merged onto the head the branch actually held.
        integration: Option<IntegrationNote>,
        /// The head the landing transaction was expected to find.
        published_onto: String,
    },
    /// The branch head's tree already carries this batch's content.
    AlreadyLanded { head: String },
    /// This very batch's delta was published earlier, by a runner process that
    /// ended before it could say so: its landing is in the store's operation
    /// log under the batch's publication key. `export` is the branch ref's
    /// export, climbed again in case that process ended between the two.
    PublishedEarlier {
        head: String,
        export: Result<(), String>,
    },
}

/// The key a routed batch's delta landing is recorded under, so a later runner
/// process can tell whether it landed (see [`cairn_vcs::find_keyed_publication`]).
pub(crate) fn publication_key(request_id: &str) -> String {
    format!("run-batch:{request_id}")
}

#[derive(Debug)]
pub(crate) struct IntegrationNote {
    pub(crate) head: String,
    /// An amend cannot rewrite a head the batch never built on — under a
    /// straddle that commit may be a sibling's landed work. The amend became a
    /// child of the moved head instead.
    pub(crate) amend_converted: bool,
}

/// Why a routed batch could not be published, classified by where its sealed
/// delta was when publication stopped.
///
/// The classification is the whole point. A batch that ran and sealed a commit
/// has done real work, and what the agent must be told depends entirely on
/// whether this machine holds that commit: before the store has it there is
/// nothing to retry and the edits have to be re-applied; once it has it, the
/// commit is held and republished, and re-applying the edits would duplicate
/// them. A blanket conversion of every error into one variant is what once told
/// an agent a sealed commit had not been made.
#[derive(Debug)]
pub enum SlotPublicationError {
    /// Publication stopped before the delta was installed and verified in the
    /// project store (target resolution, upload receipt, pack install,
    /// base-ancestry check). Nothing is held host-side.
    NotInStore {
        delta: String,
        error: String,
        /// Whether the delta's upload is still staged under its receipt, so
        /// offering the same delta again could still install it. False when
        /// the receipt names no staged upload (an earlier attempt consumed it,
        /// it expired, or its connection was replaced), when it does not match
        /// the routed execution, or when the delta came with no upload at all.
        upload_staged: bool,
    },
    /// Installed in the store, but the branch could not be advanced. The delta
    /// is held for republication at the next commit barrier on the branch.
    /// `consume_receipt` is the caller's obligation exactly as on a
    /// publication: the upload was installed, so its staging copy is spent.
    Held {
        consume_receipt: bool,
        held: Box<held::HeldDelta>,
    },
    /// The branch moved while the batch ran and its changes conflict with what
    /// moved onto it. The delta is kept under a stranded ref.
    Straddled(String),
    /// The branch was retired before the delta could land: its issue resolved,
    /// or the job publishing it was archived. Nothing was sealed onto the
    /// branch; the delta is kept under a stranded ref so the work is not lost.
    Retired(String),
    /// Check output whose tested head is no longer the branch head. Nothing
    /// landed, and nothing is held or stranded.
    Superseded,
    /// Check output that could not land on its tested head. It is discarded
    /// rather than held: see [`DeltaFold::Exact`].
    Discarded(String),
}

impl std::fmt::Display for SlotPublicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotInStore { delta, error, .. } => {
                f.write_str(&held::not_in_store_message(delta, error))
            }
            Self::Held { held, .. } => f.write_str(&held.message()),
            Self::Superseded => f.write_str(
                "check output superseded: the branch moved past the commit it was tested on",
            ),
            Self::Straddled(text) | Self::Retired(text) | Self::Discarded(text) => {
                f.write_str(text)
            }
        }
    }
}

/// Why publishing a delta the store already holds did not land it.
#[derive(Debug)]
pub(crate) enum PublishFailure {
    /// Its changes conflict with what the branch now holds.
    Conflicted { head: String, paths: Vec<String> },
    /// The job publishing it may no longer write to the branch. Not retryable:
    /// unlike [`Self::Failed`], holding the delta for a later barrier would only
    /// replay the same refusal.
    Retired(branch::BranchRetired),
    /// Anything else. The delta is still in the store and can be retried.
    Failed(String),
}

// Sound only because every fallible step of [`publish_available_delta`] runs
// after the delta is installed: a failure there is always retryable.
impl From<String> for PublishFailure {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

/// A delta installed and verified in the project store, protected from
/// pruning for as long as this value lives.
pub struct AvailableDelta {
    consume_receipt: bool,
    _pin: cairn_core_base::jj::DeltaObjectPin,
}

/// The invoking run batch's own sealed result: the one in-flight batch a
/// commit barrier may land under. Minted only from proof that the batch can
/// publish nothing more (its delta installed and verified in the store, or its
/// outcomes read back with no delta after it won its settle gate), naming the
/// job that parked the batch and the project, store and branch it was sealed
/// for. A child task sharing its parent's branch is named itself, never the
/// branch's owner. The fields are private so nothing outside this module can
/// assert one.
#[derive(Debug, Clone)]
pub struct SealedPublication {
    pub(crate) job_id: String,
    pub(crate) request_id: String,
    pub(crate) project_id: String,
    /// The store's canonical key, resolved strictly when minted.
    pub(crate) store_key: String,
    pub(crate) branch: String,
}

impl SealedPublication {
    /// A routed delta now installed and verified in the store. `None` for a
    /// request no job parked (a system check's fix): nothing of its own waits.
    fn delivered(
        _available: &AvailableDelta,
        target: &RunnerPublicationTarget,
        request: &CellRequest,
    ) -> Option<Self> {
        Some(Self {
            job_id: request.requesting_job_id.clone()?,
            request_id: request.request_id.clone(),
            project_id: target.project_id.clone(),
            store_key: strict_store_key(&target.store_dir)?,
            branch: target.branch.clone(),
        })
    }

    /// A batch whose settlement, run only after it won its settle gate, read
    /// its outcomes back with no delta among them.
    fn verified_empty(
        s: &RunBatchSettlement,
        resolution: &branch::BranchResolution,
        request: &CellRequest,
    ) -> Option<Self> {
        Some(Self {
            job_id: s.run_context.as_ref()?.job_id.clone(),
            request_id: request.request_id.clone(),
            project_id: resolution.project_id.clone(),
            store_key: strict_store_key(&resolution.repository_path)?,
            branch: resolution.rev.clone(),
        })
    }

    pub(crate) fn job_id(&self) -> &str {
        &self.job_id
    }

    pub(crate) fn request_id(&self) -> &str {
        &self.request_id
    }

    /// Whether this was sealed for exactly this target: the project by id, the
    /// store by its strictly resolved canonical path, the branch by name. A
    /// store that cannot be resolved now (deleted since minting, say) matches
    /// nothing, even under the spelling it was minted with.
    pub(crate) fn is_for(&self, project_id: &str, store: &Path, branch: &str) -> bool {
        self.project_id == project_id
            && self.branch == branch
            && strict_store_key(store).is_some_and(|key| key == self.store_key)
    }

    #[cfg(test)]
    pub(crate) fn for_test(
        job: &str,
        request: &str,
        project: &str,
        store: &Path,
        branch: &str,
    ) -> Self {
        Self {
            job_id: job.into(),
            request_id: request.into(),
            project_id: project.into(),
            store_key: strict_store_key(store).expect("a test capability's store exists"),
            branch: branch.into(),
        }
    }
}

/// The canonical key of a store a capability is minted for, with no fallback to
/// its spelling: an unresolvable store mints no capability, so its publication
/// is admitted only as an ordinary writer.
fn strict_store_key(store: &Path) -> Option<String> {
    std::fs::canonicalize(store)
        .ok()
        .map(|path| path.to_string_lossy().into_owned())
}

/// Everything needed to publish a delta the store already holds. Deliberately
/// free of the routed request, so a held delta can be republished long after
/// the batch that sealed it returned.
pub(crate) struct DeltaPublication<'a> {
    pub(crate) repository: &'a Path,
    pub(crate) store_dir: &'a Path,
    pub(crate) project_id: &'a str,
    pub(crate) branch: &'a str,
    pub(crate) base_commit: &'a str,
    pub(crate) delta_commit: &'a str,
    pub(crate) message: &'a str,
    pub(crate) author: Option<&'a PublicationIdentity>,
    /// The job whose check status a landing invalidates.
    pub(crate) job_id: Option<&'a str>,
    /// The run that sealed the delta, whose session the publication authority
    /// checks. `None` for system publications and held rows recorded before
    /// held rows named their run.
    pub(crate) run_id: Option<&'a str>,
    /// The enclosing store-lock hold, whose phases this publication reports.
    pub(crate) trace: Option<&'a JjStoreOperationTrace>,
    /// The in-flight batch this publication is the sealed result of, if any.
    pub(crate) admission: crate::orchestrator::BatchAdmission<'a>,
    /// The key this landing is recorded under in the store's operation log.
    /// `None` for a republished held delta, which has no batch of its own.
    pub(crate) key: Option<String>,
    /// Look for a landing already recorded under `key` since this instant
    /// before landing anything. Set only when a runner process re-drives a
    /// batch an earlier process may have published before it ended.
    pub(crate) prior_since_ms: Option<i64>,
}

fn resolve_runner_publication_target(
    resolution: &branch::BranchResolution,
    request: &CellRequest,
) -> Result<RunnerPublicationTarget, String> {
    validate_publication_identity(&resolution.project_id, request)?;
    let Some(request_repository) = request.repository.colocated_path() else {
        return Err("logical-head publication requires a colocated repository".to_string());
    };
    let repository =
        std::fs::canonicalize(&resolution.object_repository_path).map_err(|error| {
            format!(
                "canonicalize logical repository {}: {error}",
                resolution.object_repository_path.display()
            )
        })?;
    let request_repository = std::fs::canonicalize(request_repository).map_err(|error| {
        format!("canonicalize build-slot request repository {request_repository}: {error}")
    })?;
    if request_repository != repository {
        return Err(format!(
            "build-slot publication repository mismatch: request resolves to {}, logical project resolves to {}",
            request_repository.display(), repository.display()
        ));
    }
    let common = git_output(
        &repository,
        &["rev-parse", "--git-common-dir"],
        "resolve git common directory",
    )?;
    let common = std::path::PathBuf::from(common);
    let git_common_dir = if common.is_absolute() {
        common
    } else {
        repository.join(common)
    };
    Ok(RunnerPublicationTarget {
        project_id: resolution.project_id.clone(),
        repository_identity: request.repository.identity(),
        repository,
        store_dir: resolution.repository_path.clone(),
        git_common_dir,
        branch: resolution.rev.clone(),
    })
}

/// Install a routed delta's objects in the project store, pin them, and verify
/// the delta descends from its declared base. Every failure here leaves the
/// store without the delta, so nothing can be held.
fn make_delta_available(
    orch: &Orchestrator,
    repository: &Path,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
) -> Result<AvailableDelta, DeltaNotInstalled> {
    let (consume_receipt, installed_pack) =
        make_delta_objects_available(orch, repository, request, delta)?;
    // An installed upload is still staged here: only a publication attempt
    // consumes it.
    let not_pinned = |error: String| DeltaNotInstalled {
        error,
        upload_staged: consume_receipt,
    };
    let pin = cairn_core_base::jj::pin_validated_delta(
        repository,
        &delta.base_commit,
        &delta.delta_commit,
        installed_pack.as_deref(),
    )
    .map_err(not_pinned)?;
    verify_available_delta(repository, delta).map_err(not_pinned)?;
    Ok(AvailableDelta {
        consume_receipt,
        _pin: pin,
    })
}

/// Install a routed delta's objects into its repository and pin them, the
/// step every publication takes first, without sealing anything onto a
/// branch: for a caller that reads what the delta changed instead of landing
/// it. Nothing retries the import, so an upload is consumed whether or not it
/// installed. Returns the canonical repository and the pin, which keeps the
/// objects reachable while it is held.
pub(crate) fn import_routed_delta(
    orch: &Orchestrator,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
) -> Result<(std::path::PathBuf, AvailableDelta), String> {
    let repository = request
        .repository
        .colocated_path()
        .ok_or_else(|| "a delta is imported only into a colocated repository".to_string())?;
    let repository = std::fs::canonicalize(repository)
        .map_err(|error| format!("canonicalize the delta's repository: {error}"))?;
    let imported = make_delta_available(orch, &repository, request, delta);
    let staged = match &imported {
        Ok(available) => available.consume_receipt,
        Err(unavailable) => unavailable.upload_staged,
    };
    if staged {
        if let Err(error) = finalize_delta_receipt(orch, delta) {
            log::warn!("imported delta upload staging cleanup failed: {error}");
        }
    }
    imported
        .map(|available| (repository, available))
        .map_err(|unavailable| unavailable.error)
}

/// A branch prepared for publication: its immutable coordinate, and the
/// database its base relationship is revalidated against under the store lock.
pub struct PublicationCoordinate {
    pub prepared: PreparedBranch,
    pub db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
}

/// Prepare `branch` onto its base for an owner's publication, outside the
/// store lock.
///
/// `sealed` is the invoking run batch's own [`SealedPublication`], minted only
/// from its proofs, so that batch does not hold up its own preparation. Every
/// other in-flight batch on the branch still does.
pub(crate) async fn prepare_publication(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    owner_job_id: Option<&str>,
    sealed: Option<&SealedPublication>,
) -> Result<PublicationCoordinate, PreparationRefusal> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| PreparationRefusal::Repository(error.to_string()))?;
    let mut request = PreparationRequest::new(
        project_id,
        branch,
        owner_job_id.map(str::to_string),
        PreparationPurpose::OwnerCommit,
    );
    request.sealed = sealed.cloned();
    let prepared = prepare_branch(orch, request).await?;
    Ok(PublicationCoordinate { prepared, db })
}

/// Whose publication a commit barrier prepares its branch for.
#[derive(Clone, Copy)]
pub(crate) struct PreparationKey<'a> {
    pub(crate) project_id: &'a str,
    pub(crate) branch: &'a str,
    pub(crate) owner_job_id: Option<&'a str>,
    /// See [`prepare_publication`].
    pub(crate) sealed: Option<&'a SealedPublication>,
}

impl<'a> PreparationKey<'a> {
    /// A routed delta's branch, prepared for its owner, with the sealed result
    /// its installation proved.
    fn for_slot(
        target: &'a RunnerPublicationTarget,
        request: &'a CellRequest,
        sealed: Option<&'a SealedPublication>,
    ) -> Self {
        Self {
            project_id: &target.project_id,
            branch: &target.branch,
            owner_job_id: request
                .owner
                .as_ref()
                .and_then(|owner| owner.job_id.as_deref()),
            sealed,
        }
    }

    fn admission(self) -> crate::orchestrator::BatchAdmission<'a> {
        crate::orchestrator::BatchAdmission::of(self.sealed)
    }

    async fn prepare(self, orch: &Orchestrator) -> Result<PublicationCoordinate, String> {
        prepare_publication(
            orch,
            self.project_id,
            self.branch,
            self.owner_job_id,
            self.sealed,
        )
        .await
        .map_err(|refusal| refusal.to_string())
    }
}

fn unprepared(reason: &str) -> String {
    format!("its branch could not be prepared for publication ({reason})")
}

/// A routed delta made ready to land: installed, pinned, its branch prepared,
/// and — when it could be — integrated against the head that preparation
/// captured.
///
/// Everything here is computed without the store lock. The objects are pinned
/// from installation until the landing transaction commits or a held ref takes
/// over (I4), and the plan is only used under the lock if the branch is still
/// at the head it was computed against (I3). A branch that could not be
/// prepared is kept as the reason, so the installed delta is held with it and
/// never reported as having missed the store.
pub struct PreparedSlot {
    pub(crate) available: AvailableDelta,
    /// Planned on the prepared head, never on the branch name.
    pub(crate) plan: Option<IntegrationPlan>,
    pub coordinate: Result<PublicationCoordinate, String>,
    /// The batch's own sealed result, proven by the installation.
    pub(crate) sealed: Option<SealedPublication>,
    /// The agent run publishing it, set by the run barrier. Carried to the
    /// locked publication authority and into a hold, so the run's session is
    /// judged however late the delta lands.
    pub(crate) run_id: Option<String>,
    /// See [`DeltaPublication::prior_since_ms`].
    pub prior_since_ms: Option<i64>,
}

#[allow(clippy::too_many_arguments)]
fn slot_delta_publication<'a>(
    target: &'a RunnerPublicationTarget,
    request: &'a CellRequest,
    delta: &'a crate::fleet::MutationDelta,
    message: &'a str,
    author: Option<&'a PublicationIdentity>,
    trace: Option<&'a JjStoreOperationTrace>,
    admission: crate::orchestrator::BatchAdmission<'a>,
    run_id: Option<&'a str>,
    prior_since_ms: Option<i64>,
) -> DeltaPublication<'a> {
    DeltaPublication {
        repository: &target.repository,
        store_dir: &target.store_dir,
        project_id: &target.project_id,
        branch: &target.branch,
        base_commit: &delta.base_commit,
        delta_commit: &delta.delta_commit,
        message,
        author,
        job_id: request
            .owner
            .as_ref()
            .and_then(|owner| owner.job_id.as_deref()),
        run_id,
        trace,
        admission,
        key: Some(publication_key(&request.request_id)),
        prior_since_ms,
    }
}

/// Install, pin, prepare, and integrate a routed delta without holding the
/// store lock.
///
/// Only installation can fail the publication here, and then nothing is in
/// the store and nothing is held. A branch that cannot be prepared, or an
/// integration that cannot be planned, is carried to the barrier, which holds
/// the delta or plans again under the lock.
pub async fn prepare_slot_publication(
    orch: &Orchestrator,
    target: &RunnerPublicationTarget,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    message: &str,
    author: Option<&PublicationIdentity>,
) -> Result<PreparedSlot, SlotPublicationError> {
    debug_assert_eq!(target.project_id, request.project_id);
    debug_assert_eq!(target.repository_identity, request.repository.identity());
    debug_assert!(target.git_common_dir.is_absolute());
    let available =
        make_delta_available(orch, &target.repository, request, delta).map_err(|unavailable| {
            SlotPublicationError::NotInStore {
                delta: delta.delta_commit.clone(),
                error: unavailable.error,
                upload_staged: unavailable.upload_staged,
            }
        })?;
    let sealed = SealedPublication::delivered(&available, target, request);
    let mut prepared = PreparedSlot {
        available,
        plan: None,
        coordinate: Err(String::new()),
        sealed,
        run_id: None,
        prior_since_ms: None,
    };
    if cairn_core_base::jj::is_request_branch(&target.branch) {
        // Nothing to prepare: a request branch is sealed exactly on the run's
        // base, and preparation refuses the namespace by name.
        prepared.coordinate = exact_request_coordinate(orch, target, request).await;
    } else {
        prepare_slot_branch(orch, target, request, delta, message, author, &mut prepared).await;
    }
    Ok(prepared)
}

/// Runs once, right after the next exact coordinate captures its target's tip,
/// so a test can move the target inside the seal's preparation interval.
#[cfg(any(test, feature = "test-utils"))]
pub static AFTER_EXACT_CAPTURE: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>> =
    std::sync::Mutex::new(None);

/// The exact coordinate an operator request's branch is sealed at: head and
/// base are both the run's base, and the target is the project's default
/// branch at its current tip. The branch does not exist yet; the publication
/// creates it, expecting it absent, under the store lock.
async fn exact_request_coordinate(
    orch: &Orchestrator,
    target: &RunnerPublicationTarget,
    request: &CellRequest,
) -> Result<PublicationCoordinate, String> {
    use crate::orchestrator::base_advance::preparation::{PreparedExport, Provenance};
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &target.project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let stored_default = db
        .query_opt(
            "SELECT default_branch FROM projects WHERE id = ?1",
            cairn_db::turso::params![target.project_id.as_str()],
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| format!("the project is unreadable: {error}"))?
        .ok_or_else(|| format!("project {} is gone", target.project_id))?;
    let config = crate::config::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        &target.project_id,
    )
    .await
    .map_err(|error| format!("the project's config source could not be selected: {error}"))?;
    let default_branch = crate::config::project_settings::effective_default_branch(
        Some(&config.source()),
        stored_default.as_deref(),
    );
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let tip = cairn_core_base::jj::bookmark_commit(&jj, &target.store_dir, &default_branch)
        .ok_or_else(|| format!("the store has no `{default_branch}` to seal a request onto"))?;
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(hook) = AFTER_EXACT_CAPTURE.lock().unwrap().take() {
        hook();
    }
    let base = request.base_commit.clone();
    let tree = cairn_core_base::jj::sealed_tree_hash_via_git(&jj, &target.store_dir, &base)?;
    Ok(PublicationCoordinate {
        prepared: PreparedBranch {
            project_id: target.project_id.clone(),
            store: target.store_dir.clone(),
            branch: target.branch.clone(),
            head_before: base.clone(),
            head_after: base.clone(),
            tree,
            provenance: Provenance::Exact {
                target: default_branch,
                tip,
            },
            base_commit: base,
            pinned_base: false,
            advanced: false,
            export: PreparedExport::NotNeeded,
            attempts: 1,
            session: None,
            warnings: Vec::new(),
            advance_pending: None,
            declined_carry: None,
        },
        db,
    })
}

/// What [`seal_request_delta`] sealed: the one commit on the request branch,
/// and the base that is its only parent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealedRequestCommit {
    pub commit: String,
    pub base: String,
}

/// Why [`seal_request_delta`] sealed nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SealRefusal {
    /// The target moved past the tip the seal captured, so the delta can no
    /// longer be sealed exactly there. Running again on the new tip may.
    BaseMoved(String),
    /// Anything else. Running again would meet the same refusal.
    Refused(String),
}

impl std::fmt::Display for SealRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BaseMoved(why) | Self::Refused(why) => f.write_str(why),
        }
    }
}

/// Seal an accepted operator request's delta as exactly one commit on its own
/// branch `branch` (`cairn_core_base::jj::REQUEST_BRANCH_PREFIX`), authored by the
/// managed identity, whose only parent is the run's base. The branch must not
/// exist yet: it is created expecting it absent, under the store lock.
///
/// The delta must change something, and only paths `admits` accepts. Anything
/// else is refused; a branch or target that moved before the seal is
/// [`SealRefusal::BaseMoved`]. Either way nothing is kept: an exact seal is
/// never held, stranded or integrated.
pub async fn seal_request_delta(
    orch: &Orchestrator,
    store_dir: &Path,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    branch: &str,
    message: &str,
    admits: &(dyn Fn(&str) -> bool + Send + Sync),
) -> Result<SealedRequestCommit, SealRefusal> {
    if !cairn_core_base::jj::is_request_branch(branch) {
        return Err(SealRefusal::Refused(format!(
            "`{branch}` is not a request branch; a request delta is sealed only under `{}`",
            cairn_core_base::jj::REQUEST_BRANCH_PREFIX
        )));
    }
    let repository = request.repository.colocated_path().ok_or_else(|| {
        SealRefusal::Refused("a request seal requires a colocated repository".to_string())
    })?;
    let changed =
        delta_paths_outside(Path::new(repository), delta, &|_| false).map_err(|error| {
            SealRefusal::Refused(format!(
                "the delta's changed paths could not be read: {error}"
            ))
        })?;
    if changed.is_empty() {
        return Err(SealRefusal::Refused(
            "the command changed nothing, so there is nothing to seal".to_string(),
        ));
    }
    let author = cairn_vcs::PublicationIdentity::new(
        cairn_vcs::MANAGED_IDENTITY_NAME,
        cairn_vcs::MANAGED_IDENTITY_EMAIL,
    );
    let published = publish_and_seal_slot_delta_within(
        orch,
        store_dir,
        request,
        delta,
        branch,
        message,
        Some(&author),
        Some(admits),
    )
    .await
    .map_err(SealRefusal::Refused)?
    .ok_or_else(|| {
        SealRefusal::BaseMoved(format!(
            "`{branch}` or its target moved before the seal; nothing was sealed"
        ))
    })?;
    if !published.landed_on_tested_base || published.patch.is_empty() {
        return Err(SealRefusal::Refused(format!(
            "the seal of `{branch}` did not produce one commit on the run's base {}",
            delta.base_commit
        )));
    }
    Ok(SealedRequestCommit {
        commit: published.commit,
        base: delta.base_commit.clone(),
    })
}

/// Prepare (again) the branch an installed delta lands on, and plan the delta
/// onto the head that preparation captured.
async fn prepare_slot_branch(
    orch: &Orchestrator,
    target: &RunnerPublicationTarget,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    message: &str,
    author: Option<&PublicationIdentity>,
    prepared: &mut PreparedSlot,
) {
    prepared.plan = None;
    let coordinate = PreparationKey::for_slot(target, request, prepared.sealed.as_ref())
        .prepare(orch)
        .await;
    prepared.coordinate = coordinate;
    if let Ok(coordinate) = &prepared.coordinate {
        // Planning only: nothing is admitted or moved here.
        let publication = slot_delta_publication(
            target,
            request,
            delta,
            message,
            author,
            None,
            crate::orchestrator::BatchAdmission::None,
            None,
            None,
        );
        prepared.plan =
            plan_integration(orch, &publication, coordinate.prepared.head_after.clone())
                .await
                .ok();
    }
}

/// Land a prepared delta onto `expected_head` under the caller's branch
/// reservation and store guard.
///
/// The caller revalidated the prepared coordinate under `guard` before its
/// first landing, and `expected_head` is the exact head the branch holds now:
/// the prepared head, or the one the held deltas drained ahead of this delta
/// left under the same guard. A delta whose branch could not be prepared, or
/// whose landing fails after installation, is held here; one that conflicts
/// with the head is stranded.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn land_prepared_slot_delta(
    orch: &Orchestrator,
    target: &RunnerPublicationTarget,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    message: &str,
    author: Option<&PublicationIdentity>,
    reservation: &BranchReservation,
    guard: &JjStoreGuard,
    expected_head: &str,
    prepared: PreparedSlot,
) -> Result<SlotPublication, SlotPublicationError> {
    // `available` is kept to the end: its pin protects the delta's objects
    // until the landing transaction has committed or a held ref has taken over.
    let PreparedSlot {
        available,
        plan,
        coordinate,
        sealed,
        run_id,
        prior_since_ms,
    } = prepared;
    let trace = guard.trace();
    let admission = crate::orchestrator::BatchAdmission::of(sealed.as_ref());
    let publication = slot_delta_publication(
        target,
        request,
        delta,
        message,
        author,
        Some(&trace),
        admission,
        run_id.as_deref(),
        prior_since_ms,
    );
    let landed = match &coordinate {
        Ok(coordinate) => {
            publish_available_delta(
                orch,
                &publication,
                &coordinate.prepared,
                &coordinate.db,
                reservation,
                guard,
                expected_head,
                plan,
            )
            .await
        }
        Err(reason) => Err(PublishFailure::Failed(unprepared(reason))),
    };
    match landed {
        Ok(outcome) => Ok(SlotPublication {
            consume_receipt: available.consume_receipt,
            outcome,
        }),
        Err(PublishFailure::Conflicted { head, paths }) => {
            let _phase = trace.phase("strand conflicted delta");
            Err(SlotPublicationError::Straddled(strand_conflicted_delta(
                &target.repository,
                request,
                delta,
                &head,
                &paths,
            )))
        }
        Err(PublishFailure::Retired(retired)) => {
            let _phase = trace.phase("strand retired delta");
            let reference = stranded_ref_name(publication.job_id, &request.attempt_id);
            Err(SlotPublicationError::Retired(format!(
                "{retired} {}",
                keep_stranded_delta(&target.repository, &reference, &delta.delta_commit)
            )))
        }
        Err(PublishFailure::Failed(error)) => Err(hold_slot_delta(
            orch,
            target,
            request,
            delta,
            message,
            author,
            run_id.as_deref(),
            available,
            Some(&trace),
            &error,
        )
        .await),
    }
}

/// Hold an installed delta that could not land. Written while `available`
/// still pins the objects, so the ref takes over protecting them before the
/// pin is released.
#[allow(clippy::too_many_arguments)]
async fn hold_slot_delta(
    orch: &Orchestrator,
    target: &RunnerPublicationTarget,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    message: &str,
    author: Option<&PublicationIdentity>,
    run_id: Option<&str>,
    available: AvailableDelta,
    trace: Option<&JjStoreOperationTrace>,
    error: &str,
) -> SlotPublicationError {
    let _phase = trace.map(|trace| trace.phase("hold delta"));
    let held = held::hold_delta(
        orch,
        held::Hold {
            project_id: &target.project_id,
            store_dir: &target.store_dir,
            repository: &target.repository,
            branch: &target.branch,
            job_id: request
                .owner
                .as_ref()
                .and_then(|owner| owner.job_id.as_deref()),
            run_id,
            attempt_id: &request.attempt_id,
            base_commit: &delta.base_commit,
            delta_commit: &delta.delta_commit,
            message,
            author,
            error,
        },
    )
    .await;
    let consume_receipt = available.consume_receipt;
    drop(available);
    SlotPublicationError::Held {
        consume_receipt,
        held: Box::new(held),
    }
}

/// A routed delta a commit barrier lands after whatever held work it drains.
pub struct OwnDelta<'a> {
    pub(crate) target: &'a RunnerPublicationTarget,
    pub(crate) request: &'a CellRequest,
    pub(crate) delta: &'a crate::fleet::MutationDelta,
    pub(crate) message: &'a str,
    pub(crate) author: Option<&'a PublicationIdentity>,
    pub(crate) slot: PreparedSlot,
    pub(crate) fold: DeltaFold,
}

/// How a barrier lands its own delta once the branch is prepared and guarded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeltaFold {
    /// An agent's edits: merged onto whatever head the branch holds, and held
    /// when they cannot land.
    Integrate,
    /// A check's output, valid only for the tree it ran on: it lands only on
    /// that exact head, and is otherwise discarded, never held, so no later
    /// drain can replay stale output onto a newer head.
    Exact,
}

/// What a prepared barrier did. Its store lock is already released.
pub(crate) struct PreparedBarrier {
    pub(crate) drained: Vec<held::Drained>,
    /// The own delta's landing, hold, or strand, when it was given one.
    pub(crate) own: Option<Result<SlotPublication, SlotPublicationError>>,
}

/// The one commit barrier every managed landing on a branch goes through: a
/// run batch's own delta, the held deltas a commit_msg or a PR action drains
/// ahead of it, and a system check's fix.
///
/// The branch is prepared with nothing held. Then the branch is reserved, and
/// only then the store guard taken, so a reservation is never awaited under
/// the guard. Under both the original capture is revalidated before anything
/// moves; if the branch, its base, or its relationship moved in between, both
/// are released and the branch is prepared again, at most
/// [`PREPARATION_ATTEMPTS`] times, so preparation never runs under this
/// barrier's own reservation. Once it holds, held deltas land oldest first and
/// then the own delta, each revalidated against the exact head the one before
/// it left under this same guard. The guard is released after the landings and
/// the reservation after any hold or strand is written, so the settlement that
/// follows (origin push, receipt) holds neither. Nothing lands on a head that
/// was not prepared, and an installed delta that cannot land is held, never
/// dropped.
pub(crate) async fn prepared_barrier(
    orch: &Orchestrator,
    store: Option<&Path>,
    operation: &str,
    drain: bool,
    key: PreparationKey<'_>,
    mut own: Option<OwnDelta<'_>>,
) -> PreparedBarrier {
    // A delta carries the coordinate prepared with its installation.
    let mut standalone = match own {
        Some(_) => Err(String::new()),
        None => key.prepare(orch).await,
    };
    let mut attempt = 0;
    loop {
        attempt += 1;
        let coordinate = match own.as_ref().map_or(&standalone, |own| &own.slot.coordinate) {
            Ok(coordinate) => coordinate,
            Err(reason) => {
                let reason = unprepared(reason);
                return refuse_barrier(orch, key, drain, own, &reason).await;
            }
        };
        let Some(store_path) = store else {
            let reason = "the branch's store has no lock to publish under";
            return refuse_barrier(orch, key, drain, own, reason).await;
        };
        // Held until this function returns: through the landings and any
        // hold or strand they leave.
        let reservation = match orch
            .reserve_branches(store_path, &[key.branch], operation, STORE_LOCK_TIMEOUT)
            .await
        {
            Ok(reservation) => reservation,
            Err(error) => return refuse_barrier(orch, key, drain, own, &error).await,
        };
        let guard = match acquire_store_lock(
            orch,
            store,
            crate::orchestrator::StoreLockClass::Foreground,
            operation,
            STORE_LOCK_TIMEOUT,
        )
        .await
        {
            Ok(Some(guard)) => guard,
            Ok(None) => {
                let reason = "the branch's store has no lock to publish under";
                return refuse_barrier(orch, key, drain, own, reason).await;
            }
            Err(error) => return refuse_barrier(orch, key, drain, own, &error).await,
        };
        match coordinate.prepared.revalidate(&coordinate.db, &guard).await {
            Ok(()) => {}
            // An exact coordinate is pinned to the tip it captured, and its
            // namespace is never prepared, so preparing again cannot help:
            // the delta is superseded, and its caller runs again on the new tip.
            Err(PreparationRefusal::Moved { what })
                if matches!(
                    coordinate.prepared.provenance,
                    crate::orchestrator::base_advance::preparation::Provenance::Exact { .. }
                ) && own.as_ref().is_some_and(|own| own.fold == DeltaFold::Exact) =>
            {
                drop(guard);
                drop(reservation);
                log::info!(
                    "{operation} on `{}`: {what} after its exact capture; superseded",
                    key.branch
                );
                return PreparedBarrier {
                    drained: Vec::new(),
                    own: Some(Err(SlotPublicationError::Superseded)),
                };
            }
            Err(PreparationRefusal::Moved { what }) if attempt < PREPARATION_ATTEMPTS => {
                drop(guard);
                drop(reservation);
                log::info!(
                    "{operation} on `{}`: {what} after preparation; preparing it again",
                    key.branch
                );
                match own.as_mut() {
                    Some(own) => {
                        prepare_slot_branch(
                            orch,
                            own.target,
                            own.request,
                            own.delta,
                            own.message,
                            own.author,
                            &mut own.slot,
                        )
                        .await
                    }
                    None => standalone = key.prepare(orch).await,
                }
                continue;
            }
            Err(refusal) => {
                drop(guard);
                let reason = unprepared(&refusal.to_string());
                return refuse_barrier(orch, key, drain, own, &reason).await;
            }
        }
        // Every landing below moves the branch and mints its write permit
        // under this guard, which refuses any in-flight run batch on the
        // branch but this barrier's own sealed one: a batch that parked after
        // preparation is seen there.
        let mut drained = Vec::new();
        let mut head = coordinate.prepared.head_after.clone();
        if drain {
            match held::drain_held_publications(
                orch,
                &coordinate.prepared,
                &coordinate.db,
                &reservation,
                &guard,
                &head,
                key.admission(),
            )
            .await
            {
                Ok(drain) => {
                    drained = drain.drained;
                    head = drain.head;
                }
                // Revalidated just above under this guard, so nothing moved
                // and nothing was drained: a store or database failure.
                Err(refusal) => {
                    drop(guard);
                    let reason = unprepared(&refusal.to_string());
                    return refuse_barrier(orch, key, drain, own, &reason).await;
                }
            }
        }
        let landed = match own {
            Some(own) if own.fold == DeltaFold::Exact => {
                Some(land_prepared_check_delta(orch, own, &reservation, &guard, &head).await)
            }
            Some(own) => Some(
                land_prepared_slot_delta(
                    orch,
                    own.target,
                    own.request,
                    own.delta,
                    own.message,
                    own.author,
                    &reservation,
                    &guard,
                    &head,
                    own.slot,
                )
                .await,
            ),
            None => None,
        };
        drop(guard);
        drop(reservation);
        return PreparedBarrier {
            drained,
            own: landed,
        };
    }
}

/// A barrier that could land nothing: its branch could not be prepared, its
/// lock not taken, or its capture kept moving. An installed own delta is held
/// with the reason — never dropped, never reported as missing the store — and
/// held work on the branch stays held, and says so.
async fn refuse_barrier(
    orch: &Orchestrator,
    key: PreparationKey<'_>,
    drain: bool,
    own: Option<OwnDelta<'_>>,
    reason: &str,
) -> PreparedBarrier {
    let mut drained = Vec::new();
    if drain {
        match held::held_rows(&orch.db.local, key.project_id, key.branch).await {
            Ok(rows) if rows.is_empty() => {}
            Ok(_) => drained.push(held::Drained::Note(format!(
                "⚠️ Held commits on this branch could not be published: {reason}. They stay held."
            ))),
            Err(error) => drained.push(held::Drained::Note(format!(
                "⚠️ Could not check this branch for held commits, so none were published: {error}."
            ))),
        }
    }
    let own = match own {
        // Dropping the slot releases the pin: check output is discarded.
        Some(own) if own.fold == DeltaFold::Exact => Some(Err(SlotPublicationError::Discarded(
            format!("check output discarded: {reason}"),
        ))),
        Some(own) => Some(Err(hold_slot_delta(
            orch,
            own.target,
            own.request,
            own.delta,
            own.message,
            own.author,
            own.slot.run_id.as_deref(),
            own.slot.available,
            None,
            reason,
        )
        .await)),
        None => None,
    };
    PreparedBarrier { drained, own }
}

/// [`prepared_barrier`] for a routed delta: what it drained, and the delta's
/// landing, hold, or strand.
pub async fn delta_barrier(
    orch: &Orchestrator,
    store: Option<&Path>,
    operation: &str,
    drain: bool,
    own: OwnDelta<'_>,
) -> (
    Vec<held::Drained>,
    Result<SlotPublication, SlotPublicationError>,
) {
    let sealed = own.slot.sealed.clone();
    let key = PreparationKey::for_slot(own.target, own.request, sealed.as_ref());
    let barrier = prepared_barrier(orch, store, operation, drain, key, Some(own)).await;
    let landed = barrier
        .own
        .expect("a prepared barrier answers for the delta it was given");
    (barrier.drained, landed)
}

/// A routed publication's outcome, with the successful target needed to push.
type RoutedPublication = Result<(SlotPublication, RunnerPublicationTarget), SlotPublicationError>;

fn not_in_store(delta: &crate::fleet::MutationDelta, error: String) -> SlotPublicationError {
    SlotPublicationError::NotInStore {
        delta: delta.delta_commit.clone(),
        error,
        upload_staged: false,
    }
}

/// A managed batch's commit barrier: drain the branch's held deltas, then land
/// this batch's own, all through the prepared barrier.
///
/// A commit_msg drains held work whether or not this batch changed anything: a
/// trivial batch with a commit_msg is the lever an agent is given for
/// publishing a held commit now.
pub(crate) async fn logical_commit_barrier(
    orch: &Orchestrator,
    s: &RunBatchSettlement,
    resolution: &branch::BranchResolution,
    message: &str,
    delta: Option<&crate::fleet::MutationDelta>,
    request: Option<&CellRequest>,
    author: Option<&PublicationIdentity>,
) -> (
    Option<RoutedPublication>,
    Vec<held::Drained>,
    Option<SealedPublication>,
) {
    const OPERATION: &str = "run commit barrier publication";
    let store = s.store_lock.as_deref();
    let owner_job_id = s
        .run_context
        .as_ref()
        .map(|context| context.job_id.as_str());
    let Some(delta) = delta else {
        // Settlement runs only after this batch won its settle gate, and it
        // read the batch's outcomes back with no delta among them: its sealed
        // result is verified empty, so it can publish nothing more and is
        // named as sealed rather than holding up its own drain. Any other
        // batch on the branch still does.
        let sealed =
            request.and_then(|request| SealedPublication::verified_empty(s, resolution, request));
        let key = PreparationKey {
            project_id: &resolution.project_id,
            branch: &resolution.rev,
            owner_job_id,
            sealed: sealed.as_ref(),
        };
        let barrier = prepared_barrier(orch, store, OPERATION, true, key, None).await;
        return (None, barrier.drained, sealed);
    };
    let prepared = match (store, request) {
        (Some(_), Some(request)) => match resolve_runner_publication_target(resolution, request) {
            Ok(target) => {
                match prepare_slot_publication(orch, &target, request, delta, message, author).await
                {
                    // The run publishing it, judged by the locked publication
                    // authority and recorded with any hold.
                    Ok(mut slot) => {
                        slot.run_id = s.request.run_id.clone();
                        // Set on a settlement a later runner process rebuilt:
                        // the landing first looks for its earlier one.
                        slot.prior_since_ms = s.prior_publication_since_ms;
                        Ok((target, slot, request))
                    }
                    Err(error) => Err(error),
                }
            }
            Err(error) => Err(not_in_store(delta, error)),
        },
        (None, _) => Err(not_in_store(
            delta,
            "build-slot publication has no resolved shared-store lock path".to_string(),
        )),
        (Some(_), None) => Err(not_in_store(
            delta,
            "the routed request that sealed this delta is missing".to_string(),
        )),
    };
    match prepared {
        Ok((target, slot, request)) => {
            let sealed = slot.sealed.clone();
            let (drained, landed) = delta_barrier(
                orch,
                store,
                OPERATION,
                true,
                OwnDelta {
                    target: &target,
                    request,
                    delta,
                    message,
                    author,
                    slot,
                    fold: DeltaFold::Integrate,
                },
            )
            .await;
            let routed = match landed {
                Ok(publication) => Ok((publication, target)),
                Err(error) => Err(error),
            };
            (Some(routed), drained, sealed)
        }
        Err(failed) => {
            // This batch's delta never reached the store, so its sealed result
            // was not captured here and it is not named: the drain prepares as
            // any other writer on the branch would.
            let key = PreparationKey {
                project_id: &resolution.project_id,
                branch: &resolution.rev,
                owner_job_id,
                sealed: None,
            };
            let barrier = prepared_barrier(orch, store, OPERATION, true, key, None).await;
            (Some(Err(failed)), barrier.drained, None)
        }
    }
}

/// Prepare, land, and capture the patch of a routed delta in one call, through
/// the same prepared barrier production publishes through.
#[cfg(any(test, feature = "test-utils"))]
pub(crate) async fn publish_visible_slot_delta(
    orch: &Orchestrator,
    target: &RunnerPublicationTarget,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    message: &str,
    author: Option<&PublicationIdentity>,
    _trace: Option<&JjStoreOperationTrace>,
) -> Result<SlotPublication, SlotPublicationError> {
    let prepared = prepare_slot_publication(orch, target, request, delta, message, author).await?;
    let (_, landed) = delta_barrier(
        orch,
        Some(&target.store_dir),
        "slot delta publication",
        false,
        OwnDelta {
            target,
            request,
            delta,
            message,
            author,
            slot: prepared,
            fold: DeltaFold::Integrate,
        },
    )
    .await;
    let mut publication = landed?;
    publication.outcome.capture_patch(&target.repository);
    Ok(publication)
}

/// The merge base for a delta whose parent is a commit its batch's execution
/// home carried forward unpublished.
///
/// Once the branch carries that parent, the parent: the delta then contributes
/// exactly what its batch did, including an undo of the parent's own lines.
/// While the parent is a held delta still waiting on this branch, nothing: this
/// delta is held behind it, because publishing it first would land the batch's
/// edits of a change the branch does not have yet, and the held commit landing
/// afterwards would then re-apply whatever the batch undid. A parent a drain
/// already landed here is on the branch even when a later commit (a sibling's
/// write) rewrote its lines so the head no longer reads as carrying it, so it
/// is still the merge base. A parent the runner never received (it never
/// reached the store) is published together with the delta, against the routed
/// base.
async fn merge_base_for_carried_parent(
    orch: &Orchestrator,
    publication: &DeltaPublication<'_>,
    parent: &str,
    head: &str,
) -> Result<String, PublishFailure> {
    let repository = publication.repository;
    if matches!(
        cairn_core_base::jj::integrate_delta_onto_head(
            repository,
            publication.base_commit,
            parent,
            head
        )?,
        cairn_core_base::jj::Integration::AlreadyLanded
    ) {
        return Ok(parent.to_string());
    }
    let pending = held::held_rows(&orch.db.local, publication.project_id, publication.branch)
        .await
        .map_err(PublishFailure::Failed)?;
    if let Some(row) = pending.iter().find(|row| {
        row.delta_commit != publication.delta_commit
            && git_is_ancestor(repository, &row.delta_commit, parent)
    }) {
        return Err(PublishFailure::Failed(format!(
            "this batch was built on commit {}, which an earlier batch made and which is still \
             waiting to be published to this branch, so this one waits behind it",
            row.delta_commit
        )));
    }
    if held::landed_here(
        &orch.db.local,
        publication.project_id,
        publication.branch,
        parent,
    )
    .await
    .map_err(PublishFailure::Failed)?
    {
        return Ok(parent.to_string());
    }
    Ok(publication.base_commit.to_string())
}

pub(crate) fn git_is_ancestor(repository: &Path, ancestor: &str, descendant: &str) -> bool {
    cairn_common::spawn::command("git")
        .args(["merge-base", "--is-ancestor", ancestor, descendant])
        .current_dir(repository)
        .status()
        .is_ok_and(|status| status.success())
}

/// What landing a delta on one particular head would publish.
///
/// A function of that head, the delta, and the message alone — except when the
/// delta's parent is a carried commit, whose merge base also depends on which
/// held deltas are waiting, which a head comparison cannot revalidate. Such a
/// plan is never reused under the lock.
pub(crate) struct IntegrationPlan {
    pub(crate) head: String,
    reusable: bool,
    landing: PlannedLanding,
}

enum PlannedLanding {
    Land {
        proposed: String,
        integrated: bool,
        mode: cairn_vcs::PublicationMode,
        amend_converted: bool,
        /// The merged commit, its tree, and the blobs the merge wrote are
        /// ref-less until the transaction commits.
        _pin: Option<cairn_core_base::jj::DeltaObjectPin>,
    },
    AlreadyLanded,
    Conflicted {
        paths: Vec<String>,
    },
}

/// Integrate a delta onto `head`. Needs no exclusion: it writes only
/// unreferenced objects, which it pins, and reads immutable commits.
async fn plan_integration(
    orch: &Orchestrator,
    publication: &DeltaPublication<'_>,
    head: String,
) -> Result<IntegrationPlan, PublishFailure> {
    let DeltaPublication {
        repository,
        base_commit,
        delta_commit,
        message,
        ..
    } = *publication;
    // The delta's own parent is the commit its batch opened at: the routed base,
    // or an unpublished commit the execution home carried forward. In the
    // second case the batch's work is the diff against that parent, so that is
    // the merge base once the branch carries it.
    let parent = git_output(
        repository,
        &["rev-parse", &format!("{delta_commit}^1")],
        "read the delta's parent",
    )?;
    let carried = parent != base_commit;
    let merge_base = if carried {
        merge_base_for_carried_parent(orch, publication, &parent, &head).await?
    } else {
        base_commit.to_string()
    };
    // A carried parent published together with this delta lands as part of one
    // single-parent commit. A hand-made merge among those carried commits
    // loses its other parents there, so the commit records what they brought
    // in, for the catch-up merge and replay to read.
    let flattened = if carried && merge_base == base_commit {
        cairn_core_base::jj::flattened_merge_parents(repository, base_commit, &parent)
            .unwrap_or_else(|error| {
                log::warn!(
                    "delta {delta_commit}: could not list the merges its carried parent holds, so \
                     none is recorded: {error}"
                );
                Vec::new()
            })
    } else {
        Vec::new()
    };
    let plan = |landing| IntegrationPlan {
        head: head.clone(),
        reusable: !carried,
        landing,
    };
    let integration = cairn_core_base::jj::integrate_delta_onto_head(
        repository,
        &merge_base,
        delta_commit,
        &head,
    )?;
    let mut pin = None;
    let (proposed, integrated) = match integration {
        cairn_core_base::jj::Integration::Unmoved if parent == head => {
            (delta_commit.to_string(), false)
        }
        // The branch never held the carried parent, which is published together
        // with this delta: the delta's tree re-rooted onto the head.
        cairn_core_base::jj::Integration::Unmoved => {
            let commit =
                cairn_core_base::jj::reparent_delta_onto_head(repository, delta_commit, &head)?;
            pin = Some(cairn_core_base::jj::pin_validated_delta(
                repository, &head, &commit, None,
            )?);
            (commit, false)
        }
        cairn_core_base::jj::Integration::AlreadyLanded => {
            return Ok(plan(PlannedLanding::AlreadyLanded))
        }
        cairn_core_base::jj::Integration::Commit(commit) => {
            pin = Some(cairn_core_base::jj::pin_validated_delta(
                repository, &head, &commit, None,
            )?);
            (commit, true)
        }
        cairn_core_base::jj::Integration::Conflicted { paths } => {
            return Ok(plan(PlannedLanding::Conflicted { paths }))
        }
    };
    let head_description = if integrated && message == "^" {
        Some(git_output(
            repository,
            &["log", "-1", "--format=%B", &head],
            "read the logical head description for a converted amend",
        )?)
    } else {
        None
    };
    let (mode, amend_converted) = publication_mode(message, head_description.as_deref());
    let mode = if flattened.is_empty() {
        mode
    } else {
        // An amend publishes as a child carrying the head's description, so
        // the record rides on that description the same way.
        let description = match mode {
            cairn_vcs::PublicationMode::Child { description } => description,
            cairn_vcs::PublicationMode::Amend => git_output(
                repository,
                &["log", "-1", "--format=%B", &head],
                "read the logical head description to record a flattened merge",
            )?,
        };
        cairn_vcs::PublicationMode::Child {
            description: cairn_core_base::jj::with_integration_trailers(&description, &flattened),
        }
    };
    Ok(plan(PlannedLanding::Land {
        proposed,
        integrated,
        mode,
        amend_converted,
        _pin: pin,
    }))
}

/// Check publication authority, then recover the keyed landing under the caller's
/// store lock. Recovery precedes stale-head rejection: that head may have moved
/// because this exact request already published before the runner stopped.
async fn recover_prior_publication(
    orch: &Orchestrator,
    publication: &DeltaPublication<'_>,
) -> Result<Option<SlotPublicationOutcome>, PublishFailure> {
    let DeltaPublication {
        store_dir,
        branch,
        job_id,
        run_id,
        trace,
        ..
    } = *publication;
    if let Some(job_id) = job_id {
        let _checking = trace.map(|trace| trace.phase("publication authority"));
        match branch::publication_authority(&orch.db, job_id, run_id, Some(branch)).await {
            branch::PublicationAuthority::Authorized => {}
            branch::PublicationAuthority::Retired(retired) => {
                return Err(PublishFailure::Retired(retired))
            }
            // The commit gate refuses a frozen branch before its batch runs,
            // so only a batch that raced the check-in arrives here; its delta
            // stays held, as any unpublished delta is.
            branch::PublicationAuthority::Frozen(frozen) => {
                return Err(PublishFailure::Failed(frozen.to_string()))
            }
            branch::PublicationAuthority::Unknown(error) => {
                return Err(PublishFailure::Failed(format!(
                    "could not confirm that this job may still publish to `{branch}`: {error}"
                )))
            }
        }
    }
    let (Some(key), Some(since)) = (publication.key.clone(), publication.prior_since_ms) else {
        return Ok(None);
    };
    let _checking = trace.map(|trace| trace.phase("find prior publication"));
    let (store, bookmark) = (store_dir.to_path_buf(), branch.to_string());
    let found = tokio::task::spawn_blocking(move || {
        cairn_vcs::find_keyed_publication(&store, &bookmark, &key, since)
    })
    .await
    .map_err(|error| format!("publication lookup worker failed: {error}"))?
    .map_err(|error| {
        format!(
            "could not read whether an earlier Cairn process already published this batch: {error}"
        )
    })?;
    match found {
        Some(head) => {
            let export = cairn_core_base::jj::export_branch_head(
                &cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir),
                store_dir,
                branch,
            )
            .await;
            // The keyed commit proves this request landed, but later commits
            // may now own the bookmark. Repair the projection from the current
            // literal branch, never from the historical request's head.
            let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
            let (store, bookmark) = (store_dir.to_path_buf(), branch.to_string());
            let current = tokio::task::spawn_blocking(move || {
                cairn_core_base::jj::bookmark_commit_checked(&jj, &store, &bookmark)
            })
            .await
            .map_err(|error| format!("branch head lookup worker failed: {error}"))
            .and_then(|result| result)
            .and_then(|head| head.ok_or_else(|| "the local bookmark is absent".to_string()));
            let projection = match current {
                Ok(current) => {
                    match cairn_core_base::routing::owning_db_for_project(
                        &orch.db,
                        publication.project_id,
                    )
                    .await
                    {
                        Ok(db) => record_accepted_branch_head(
                            &db,
                            publication.project_id,
                            branch,
                            &current,
                            export,
                        )
                        .await,
                        Err(error) => Err(format!(
                            "earlier publication accepted; pull-request head bookkeeping could not open its database: {error}; export: {export:?}"
                        )),
                    }
                }
                Err(error) => Err(format!(
                    "earlier publication accepted; pull-request head bookkeeping could not read the current bookmark: {error}; export: {export:?}"
                )),
            };
            Ok(Some(SlotPublicationOutcome::PublishedEarlier {
                head,
                export: projection,
            }))
        }
        None => Ok(None),
    }
}

/// Land a delta the project store already holds onto its prepared branch.
///
/// Caller holds `reservation` on the branch and then `guard`, the canonical
/// per-store lock, and keeps the delta's objects pinned for the duration. Shared by a batch's own publication and by
/// the republication of a held delta, so both land through one funnel.
///
/// The branch name is never re-read to find a head to land on. `expected_head`
/// is the head the caller established under this guard: the prepared head, or
/// the exact head its own earlier landings left. Immediately before the
/// transaction the prepared coordinate is revalidated against it — base,
/// relationship, bound conflict session, and head — so a delta lands only on a
/// head prepared onto the base it was prepared against.
///
/// `prepared` is an integration planned before the lock, used only when it was
/// planned on `expected_head`; otherwise the integration is computed again here
/// against that head, so the outcome is the same either way (I3). The
/// transaction itself still refuses a bookmark that is no longer that head.
/// The patch is not captured here: it is a read of two immutable commits, left
/// to [`SlotPublicationOutcome::capture_patch`] once the lock is released.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn publish_available_delta(
    orch: &Orchestrator,
    publication: &DeltaPublication<'_>,
    coordinate: &PreparedBranch,
    db: &cairn_core_base::storage::LocalDb,
    reservation: &BranchReservation,
    guard: &JjStoreGuard,
    expected_head: &str,
    prepared: Option<IntegrationPlan>,
) -> Result<SlotPublicationOutcome, PublishFailure> {
    let DeltaPublication {
        store_dir,
        branch,
        author,
        job_id,
        trace,
        admission,
        ..
    } = *publication;
    if coordinate.branch != branch {
        return Err(PublishFailure::Failed(format!(
            "the branch was prepared as `{}`, not `{branch}`",
            coordinate.branch
        )));
    }
    if !reservation.covers(&coordinate.store, branch) {
        return Err(PublishFailure::Failed(format!(
            "publishing to `{branch}` requires its branch reservation, which this writer does \
             not hold"
        )));
    }
    if let Some(prior) = recover_prior_publication(orch, publication).await? {
        return Ok(prior);
    }

    let _admission = guard
        .branch_write_permit(db, reservation, &coordinate.project_id, branch, admission)
        .await
        .map_err(|refusal| PublishFailure::Failed(refusal.to_string()))?;
    let revalidating = trace.map(|trace| trace.phase("revalidate prepared coordinate"));
    coordinate
        .revalidate_for_publication(db, guard, expected_head)
        .await
        .map_err(|refusal| PublishFailure::Failed(refusal.to_string()))?;
    drop(revalidating);
    let head = expected_head.to_string();
    let plan = match prepared {
        Some(plan) if plan.reusable && plan.head == head => plan,
        prepared => {
            if let Some(stale) = prepared.filter(|plan| plan.head != head) {
                log::info!(
                    "delta publication on `{branch}`: planned on {} but landing on {head}, which \
                     held deltas reached first; integrating again under the store lock",
                    stale.head
                );
            }
            let _integrating = trace.map(|trace| trace.phase("integrate"));
            plan_integration(orch, publication, head).await?
        }
    };
    let IntegrationPlan { head, landing, .. } = plan;
    let (proposed, integrated, mode, amend_converted, _pin) = match landing {
        PlannedLanding::AlreadyLanded => return Ok(SlotPublicationOutcome::AlreadyLanded { head }),
        PlannedLanding::Conflicted { paths } => {
            return Err(PublishFailure::Conflicted { head, paths })
        }
        PlannedLanding::Land {
            proposed,
            integrated,
            mode,
            amend_converted,
            _pin,
        } => (proposed, integrated, mode, amend_converted, _pin),
    };
    // Carried for BOTH modes: an amend re-stamps the committer even though it
    // preserves the author, so withholding the identity here leaves the
    // amended commit unpushable.
    let identity = author.cloned();
    let fence_db = crate::orchestrator::base_advance::recovery_fence_db(orch, store_dir).await;
    crate::orchestrator::branch_recovery::refuse_if_fenced(
        &fence_db,
        store_dir,
        &[branch],
        "This commit",
    )
    .await?;
    // An exact coordinate's branch is created here, at its head, only while
    // it is absent; the transaction below then moves it from that head.
    let created = create_exact_branch(coordinate, store_dir, branch, &head)?;
    let published = cairn_core_base::jj::publish_logical_head_exported(
        &cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir),
        store_dir,
        branch,
        &head,
        cairn_core_base::jj::ProposedPublication::DeltaCommit(cairn_core_base::jj::ProposedDelta {
            commit: proposed,
            key: publication.key.clone(),
        }),
        identity,
        mode,
    )
    .await;
    let cairn_core_base::jj::PublishedLogicalHead {
        landed,
        export,
        timings,
    } = match published {
        Ok(published) => published,
        Err(error) => {
            if created {
                remove_created_exact_branch(store_dir, branch, &head);
            }
            return Err(error.into());
        }
    };
    if let Some(trace) = trace {
        trace.record_publication(&timings);
    }
    let export =
        record_accepted_branch_head(db, publication.project_id, branch, &landed.head, export).await;
    // Nothing below may fail the publication: the bookmark has moved, and
    // reporting a landed commit as unpublished is the one wrong answer.
    if let Some(job_id) = job_id {
        orch.invalidate_node_check_status(job_id, "logical-head-tree-or-contract-change");
    }
    Ok(SlotPublicationOutcome::Published {
        landed,
        export,
        patch: String::new(),
        patch_unavailable: None,
        integration: integrated.then_some(IntegrationNote {
            head: head.clone(),
            amend_converted,
        }),
        published_onto: head,
    })
}

/// Create an exact coordinate's branch at `head` when it does not exist yet.
/// `Ok(true)` when this call created it. A prepared coordinate's branch always
/// exists, and is never created here. The caller holds the store lock.
fn create_exact_branch(
    coordinate: &PreparedBranch,
    store_dir: &Path,
    branch: &str,
    head: &str,
) -> Result<bool, PublishFailure> {
    use crate::orchestrator::base_advance::preparation::Provenance;
    if !matches!(coordinate.provenance, Provenance::Exact { .. }) {
        return Ok(false);
    }
    let state = cairn_core_base::jj::read_local_branch_state(store_dir, branch)?;
    if state.bookmark.is_some() {
        return Ok(false);
    }
    cairn_core_base::jj::create_bookmark_expecting_absent(store_dir, branch, head)?;
    Ok(true)
}

/// Undo [`create_exact_branch`] after the publication onto it failed, so a
/// failed seal keeps nothing. Only the bookmark exactly as created is removed.
fn remove_created_exact_branch(store_dir: &Path, branch: &str, head: &str) {
    let removed =
        cairn_core_base::jj::read_local_branch_state(store_dir, branch).and_then(|state| {
            if state.bookmark.as_deref() != Some(head) {
                return Ok(cairn_core_base::jj::Retirement::Refused(format!(
                    "`{branch}` is no longer at {head}"
                )));
            }
            cairn_core_base::jj::retire_bookmark_expecting(store_dir, branch, &state)
        });
    match removed {
        Ok(cairn_core_base::jj::Retirement::Retired) => {}
        Ok(other) => log::warn!("the unsealed `{branch}` was not removed: {other:?}"),
        Err(error) => log::warn!("the unsealed `{branch}` was not removed: {error}"),
    }
}

impl SlotPublicationOutcome {
    /// Read the landed patch. Against the head actually published onto, never
    /// the routed base: after an integration those differ, and diffing from the
    /// routed base would attribute every line the advance carried to this
    /// batch. Needs no lock: both commits are immutable.
    pub(crate) fn capture_patch(&mut self, repository: &Path) {
        let Self::Published {
            landed,
            patch,
            patch_unavailable,
            published_onto,
            ..
        } = self
        else {
            return;
        };
        match git_output(
            repository,
            &[
                "diff",
                "--no-ext-diff",
                "--binary",
                published_onto,
                &landed.head,
            ],
            "capture logical-head delta patch",
        ) {
            Ok(captured) => *patch = captured,
            Err(error) => *patch_unavailable = Some(error),
        }
    }
}

/// Finalize the local acceptance projection while the caller still holds the
/// store lock. The store and LocalDb cannot share a transaction: a database
/// failure must retain the accepted commit and report pending bookkeeping, not
/// pretend that the bookmark did not move.
pub async fn record_accepted_branch_head(
    db: &cairn_core_base::storage::LocalDb,
    project_id: &str,
    branch: &str,
    head: &str,
    export: Result<(), String>,
) -> Result<(), String> {
    match crate::merge_requests::queries::synchronize_accepted_branch_head(
        db, project_id, branch, head,
    )
    .await
    {
        Ok(()) => export,
        Err(error) => {
            let pending = format!(
                "local bookmark accepted at {head}, but pull-request head bookkeeping failed: {error}"
            );
            log::warn!("{pending}");
            Err(match export {
                Ok(()) => pending,
                Err(export) => format!("{export}; {pending}"),
            })
        }
    }
}

/// Where a landed commit's remaining publication rungs reach.
pub(crate) struct LandingRungs<'a> {
    pub(crate) project_id: &'a str,
    pub(crate) store_dir: &'a Path,
    pub(crate) branch: &'a str,
    /// The job the commit is attributed to. `None` when it cannot be: the
    /// origin push then happens unconditionally, because nothing can prove no
    /// open PR depends on the branch.
    pub(crate) routed: Option<RoutedLanding<'a>>,
    /// The admission the commit landed under, passed to the origin push. A run
    /// batch's own row holds its branch until its call answers, after these
    /// rungs, so its sealed result must be named here as at the landing.
    pub(crate) admission: crate::orchestrator::BatchAdmission<'a>,
}

pub(crate) struct RoutedLanding<'a> {
    pub(crate) job_id: &'a str,
    pub(crate) project_id: &'a str,
    /// The database holding the job's pull-request state.
    pub(crate) db: &'a cairn_core_base::storage::LocalDb,
}

/// What the rungs after the logical-head transaction did.
pub(crate) struct LandingReport {
    /// `Err` when the commit is in the store but did not reach the branch ref,
    /// or origin when an open PR requires it.
    pub(crate) published: Result<(), String>,
    /// Rungs that never fail publication (live dev instance sync, the cloud
    /// pack), each rendered as a ` — ⚠️ ...` suffix.
    pub(crate) warnings: String,
}

/// Climb the publication ladder past the logical-head transaction: the export
/// always, the origin push when an open PR is on the branch, then the live dev
/// instances and the cloud pack.
///
/// One function for a batch's own commit and a republished held one, so the two
/// cannot drift. The push requirement is the question the write verb asks,
/// asked the same way. Must run without the store lock held: the push is
/// network I/O.
pub(crate) async fn climb_landing_rungs(
    orch: &Orchestrator,
    rungs: &LandingRungs<'_>,
    head: &str,
    export: Result<(), String>,
) -> LandingReport {
    use crate::merge_requests::queries::PublicationRequirement;

    let published = match export {
        Err(error) => Err(error),
        Ok(()) => {
            let requirement = match rungs.routed.as_ref() {
                Some(routed) => {
                    crate::merge_requests::queries::publication_requirement_for_managed_branch(
                        routed.db,
                        routed.job_id,
                        routed.project_id,
                        rungs.branch,
                    )
                    .await
                }
                None => PublicationRequirement::RequiredForOpenPr,
            };
            match requirement {
                PublicationRequirement::RequiredForOpenPr => {
                    crate::orchestrator::base_advance::publish_managed_branch(
                        orch,
                        rungs.store_dir,
                        rungs.branch,
                        rungs.admission,
                    )
                    .await
                }
                PublicationRequirement::DeferredUntilPublication => Ok(()),
            }
        }
    };
    let mut warnings = String::new();
    let sync_failures = crate::dev_instances::sync_live_branch_instances(
        orch,
        rungs.project_id,
        rungs.branch,
        head,
    )
    .await;
    if !sync_failures.is_empty() {
        warnings.push_str(&format!(
            " — ⚠️ live dev instance sync blocked ({} instance(s)); the owner received a blocking notice",
            sync_failures.len()
        ));
    }
    LandingReport {
        published,
        warnings,
    }
}

/// The publication mode a batch's `commit_msg` selects.
///
/// `^` means amend, which rewrites the commit the bookmark holds. That commit is
/// the batch's own only while the bookmark has not moved. `head_description` is
/// supplied exactly when the batch's changes had to be merged onto a head it
/// never built on — which may be a sibling's landed commit, and rewriting that
/// is strictly worse than the refusal the merge exists to fix. The amend becomes
/// a child of the moved head instead, keeping its description: the same fallback
/// the publication transaction already takes when the head carries a foreign
/// bookmark. Refusing the amend is not an option, because it would leave the
/// amend case with exactly the stranded work this integration removes.
///
/// Returns the mode and whether an amend was converted.
pub(crate) fn publication_mode(
    message: &str,
    head_description: Option<&str>,
) -> (cairn_vcs::PublicationMode, bool) {
    if message != "^" {
        return (
            cairn_vcs::PublicationMode::Child {
                description: message.to_string(),
            },
            false,
        );
    }
    match head_description {
        None => (cairn_vcs::PublicationMode::Amend, false),
        Some(description) => (
            cairn_vcs::PublicationMode::Child {
                description: match description.trim() {
                    "" => "amend".to_string(),
                    description => description.to_string(),
                },
            },
            true,
        ),
    }
}

/// Give a straddled delta that could not be merged a durable name, and say how
/// to get it into the branch by hand.
///
/// The delta commit exists in the working directory's object database — the
/// batch's own seal created it — so a ref is all that stands between it and the
/// next prune.
fn strand_conflicted_delta(
    repository: &std::path::Path,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    head: &str,
    paths: &[String],
) -> String {
    let reference = stranded_ref_name(
        request
            .owner
            .as_ref()
            .and_then(|owner| owner.job_id.as_deref()),
        &request.attempt_id,
    );
    keep_stranded_delta(repository, &reference, &delta.delta_commit);
    straddled_conflict_message(head, &delta.delta_commit, paths)
}

/// Record `delta_commit` under `reference` so a delta that will not land is not
/// pruned, and say where it was kept.
///
/// This ref is the only thing standing between the agent's sealed work and the
/// next prune, and it contends for the repository's one `packed-refs.lock` like
/// every other ref transaction. Patience is what keeps a lost race from turning
/// recoverable work into lost work.
fn keep_stranded_delta(
    repository: &std::path::Path,
    reference: &str,
    delta_commit: &str,
) -> String {
    match cairn_core_base::jj::with_packed_refs_patience(
        cairn_core_base::jj::PackedRefs::Checkout(repository),
        "record the stranded delta",
        || {
            git_output(
                repository,
                &["update-ref", reference, delta_commit],
                "record the stranded delta",
            )
        },
    ) {
        Ok(_) => format!(
            "The batch's sealed changes are kept as commit {delta_commit} under {reference}."
        ),
        Err(error) => {
            log::warn!("stranded delta {delta_commit} was not recorded under {reference}: {error}");
            format!("The batch's sealed changes are commit {delta_commit}; it could not be kept under a ref ({error}).")
        }
    }
}

/// Where a stranded delta is kept: `refs/cairn/stranded/<job>/<attempt>` when the
/// batch names its job, so the ref-store sweep can retire it once that job's
/// issue has been resolved for the retention window, and the bare
/// `refs/cairn/stranded/<attempt>` otherwise, which the sweep never retires.
///
/// A held delta is kept under the same name: it needs the same lifecycle.
pub(crate) fn stranded_ref_name(job_id: Option<&str>, attempt_id: &str) -> String {
    match job_id.filter(|job| !job.is_empty() && !job.contains('/')) {
        Some(job) => format!("refs/cairn/stranded/{job}/{attempt_id}"),
        None => format!("refs/cairn/stranded/{attempt_id}"),
    }
}

/// How an agent sees what its straddled batch changed, so it can put that work
/// back on the branch by hand.
///
/// Deliberately inspection rather than replay. `git cherry-pick` is the obvious
/// suggestion and it does not survive contact with a batch: this message only
/// appears when there IS a conflict, so a cherry-pick inside a `commit_msg`
/// batch would commit conflict markers, and inside a batch without one the
/// batch undoes exactly the paths it changed. There is no batch shape in which
/// the replay both applies and gets resolved before the commit. Ordinary
/// editing, on the other hand, always lands. So the saved commit's job is to
/// say what was lost, not to be replayed mechanically.
pub(crate) fn straddle_inspection_commands(head: &str, delta_commit: &str) -> [String; 2] {
    [
        format!("git show {delta_commit}"),
        format!("git diff {head} {delta_commit}"),
    ]
}

/// What an agent is told when its batch straddled a branch move it cannot be
/// merged past.
///
/// Unlike a held delta, which republishes itself, this one needs the agent:
/// real work was sealed and nothing has been lost, but it cannot land as it is.
/// This names where the branch went, what collided,
/// where the work is, and — the part that is easy to get wrong — that simply
/// running again will not pick it up, because a batch commits only what it
/// changes while it runs and those edits are already present when it starts.
fn straddled_conflict_message(head: &str, delta_commit: &str, paths: &[String]) -> String {
    let [show, diff] = straddle_inspection_commands(head, delta_commit);
    format!(
        "The branch moved to {head} while this batch ran, and this batch's changes conflict with \
         what moved onto it in {}. Nothing was committed. Your changes are saved as commit \
         {delta_commit}: `{show}` shows them, and `{diff}` compares them with what the branch \
         holds now. Re-apply them on top of the branch's version, editing as you normally would, \
         and commit as usual. Running again without re-applying them will not pick them up.",
        paths.join(", "),
    )
}

pub(crate) fn finalize_delta_receipt(
    orch: &Orchestrator,
    delta: &crate::fleet::MutationDelta,
) -> Result<(), String> {
    let receipt = delta
        .upload_receipt
        .as_ref()
        .ok_or_else(|| "managed delta receipt disappeared before consumption".to_string())?;
    orch.object_plane.consume_staged_delta(receipt)
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing;

#[cfg(test)]
mod slot_publication_tests;

#[cfg(test)]
mod publication_mode_tests {
    use super::testing::identity_request;
    use super::*;

    #[test]
    fn an_unmoved_amend_selects_managed_amend_publication() {
        let (mode, converted) = publication_mode("^", None);
        assert_eq!(mode, cairn_vcs::PublicationMode::Amend);
        assert!(!converted);
    }

    /// The commands the message hands the agent have to work in the state the
    /// agent is actually in, which is either a clean checkout at the moved head
    /// (the ordinary case, once the next batch realigns) or one still carrying
    /// the batch's own edits. Run verbatim against a real repository in both.
    #[test]
    fn the_inspection_commands_work_from_either_state_a_straddle_leaves() {
        for still_dirty in [false, true] {
            let repo = tempfile::tempdir().unwrap();
            let path = std::fs::canonicalize(repo.path()).unwrap();
            cairn_core_base::jj::tests::git(&path, &["init", "-q", "-b", "main"]);
            cairn_core_base::jj::tests::git(&path, &["config", "user.email", "p@e.com"]);
            cairn_core_base::jj::tests::git(&path, &["config", "user.name", "p"]);
            std::fs::write(path.join("shared.rs"), "one\ntwo\nthree\n").unwrap();
            cairn_core_base::jj::tests::git(&path, &["add", "-A"]);
            cairn_core_base::jj::tests::git(&path, &["commit", "-q", "-m", "base"]);
            let base = cairn_core_base::jj::tests::git_stdout(&path, &["rev-parse", "HEAD"]);

            std::fs::write(path.join("shared.rs"), "one\nTHE BRANCH\nthree\n").unwrap();
            cairn_core_base::jj::tests::git(&path, &["add", "-A"]);
            cairn_core_base::jj::tests::git(&path, &["commit", "-q", "-m", "a sibling lands"]);
            let head = cairn_core_base::jj::tests::git_stdout(&path, &["rev-parse", "HEAD"]);

            cairn_core_base::jj::tests::git(&path, &["checkout", "-q", "--detach", &base]);
            std::fs::write(path.join("shared.rs"), "one\nTHE BATCH\nthree\n").unwrap();
            cairn_core_base::jj::tests::git(&path, &["add", "-A"]);
            cairn_core_base::jj::tests::git(&path, &["commit", "-q", "-m", "the batch"]);
            let delta = cairn_core_base::jj::tests::git_stdout(&path, &["rev-parse", "HEAD"]);

            cairn_core_base::jj::tests::git(&path, &["checkout", "-q", "--detach", &head]);
            if still_dirty {
                std::fs::write(path.join("shared.rs"), "one\nTHE BATCH\nthree\n").unwrap();
            }

            for command in straddle_inspection_commands(&head, &delta) {
                let output = std::process::Command::new("sh")
                    .args(["-c", &command])
                    .current_dir(&path)
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "`{command}` failed (dirty={still_dirty}): {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                assert!(
                    String::from_utf8_lossy(&output.stdout).contains("THE BATCH"),
                    "`{command}` did not show the batch's own version (dirty={still_dirty})"
                );
            }
        }
    }
    #[test]
    fn publication_identity_keeps_project_and_repository_ids_distinct() {
        let request = identity_request("project", "repository");
        assert!(validate_publication_identity("project", &request).is_ok());
        assert!(validate_publication_identity("other-project", &request).is_err());
    }
}

#[cfg(test)]
mod delta_restriction_tests {
    use super::delta_paths_outside;

    /// What a regeneration may publish is what its rule's globs admit; every
    /// other path its delta changes is named, additions and deletions alike.
    #[test]
    fn a_delta_names_every_changed_path_its_restriction_refuses() {
        let repo = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(repo.path())
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8(out.stdout).unwrap().trim().to_string()
        };
        let write = |path: &str, text: &str| {
            let path = repo.path().join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        };
        git(&["init", "-q", "-b", "main"]);
        git(&["config", "user.email", "tests@cairn.local"]);
        git(&["config", "user.name", "Cairn tests"]);
        write("gen/out", "old\n");
        write("src/a", "a\n");
        write("src/gone", "gone\n");
        git(&["add", "-A"]);
        git(&["commit", "-qm", "base"]);
        let base = git(&["rev-parse", "HEAD"]);
        write("gen/out", "new\n");
        write("gen/added", "added\n");
        write("src/a", "a changed\n");
        std::fs::remove_file(repo.path().join("src/gone")).unwrap();
        git(&["add", "-A"]);
        git(&["commit", "-qm", "regenerated"]);
        let delta = crate::fleet::MutationDelta {
            base_commit: base,
            delta_commit: git(&["rev-parse", "HEAD"]),
            upload_receipt: None,
        };
        let admits = |path: &str| path.starts_with("gen/");
        assert_eq!(
            delta_paths_outside(repo.path(), &delta, &admits).unwrap(),
            ["src/a", "src/gone"]
        );
        let everything = |_: &str| true;
        assert!(delta_paths_outside(repo.path(), &delta, &everything)
            .unwrap()
            .is_empty());
    }
}

#[cfg(test)]
mod barrier_lock_scope_tests {
    /// The prepared barrier releases the store lock as soon as a routed
    /// publication has landed, been held, or been stranded, and the settlement
    /// arms that release staging files or push run only after it returned:
    /// housekeeping and network I/O stay outside the lock (I6). Pinned in source
    /// order because the barrier runs inside batch settlement, which has no
    /// harness of its own.
    #[test]
    fn the_barrier_releases_the_store_lock_before_any_routed_arm_finalizes() {
        let source = include_str!("publication.rs");
        let start = source
            .find("async fn prepared_barrier(")
            .expect("the prepared barrier");
        let body = &source[start..];
        let body = &body[..body.find("\n}\n").expect("the barrier's body ends")];
        let landing = body
            .find("land_prepared_slot_delta(")
            .expect("the barrier lands a prepared delta under its guard");
        let release = landing
            + body[landing..]
                .find("drop(guard);")
                .expect("the barrier releases its guard after landing");
        let returned = release
            + body[release..]
                .find("PreparedBarrier {")
                .expect("and only then returns");
        assert!(landing < release && release < returned);
        assert!(!body.contains("finalize_delta_receipt("));
        assert!(!body.contains("climb_landing_rungs("));
        let settlement = include_str!("batches/settlement.rs");
        let settle = settlement
            .find("let (routed, barrier_drained, barrier_sealed) = logical_commit_barrier(")
            .expect("settlement publishes through the prepared barrier");
        let arms = settle
            + settlement[settle..]
                .find("match routed {")
                .expect("the routed arms follow the barrier");
        let finalize = arms
            + settlement[arms..]
                .find("finalize_delta_receipt(")
                .expect("routed arms finalize receipts");
        assert!(settle < arms && arms < finalize);
    }
}
