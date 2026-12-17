//! Exact-lease publication of store refs to origin, atomic across refs.
//!
//! A landing publishes the target (the default or integration branch) and,
//! for a PR landing, the source branch too, all to one landing commit built on
//! the exact target commit `T` that validation judged. Two independent pushes
//! cannot carry that: the first can land while the second is refused, and
//! nothing makes the target's old value `T` rather than whatever origin
//! advertised at push time. This module is the one transport for it.
//!
//! The wire is one `git push --porcelain` with an explicit
//! `--force-with-lease=<ref>:<expected-old>` per ref (and `--atomic` when there
//! is more than one), run in the store's backing checkout. Each lease is an
//! exact compare-and-swap the receiver applies inside its ref transaction, and
//! `--atomic` makes that one transaction: every ref moves or none does. A
//! lease is not an unconditional overwrite: a ref whose origin value differs
//! from the expected old is refused. The target's fast-forward is proven
//! locally before anything is sent, because a matched lease waives git's own
//! fast-forward check.
//!
//! The push goes to origin's resolved push URL, not to the remote name. Pushing
//! to the name makes git update `refs/remotes/origin/<branch>` on success, and
//! the next store import would fold that into the tracked local bookmark:
//! the live branch would move before its owner decided to move it. Sending
//! leaves every local ref alone; recording origin's new value is
//! [`record_leased_push`]'s job alone.
//!
//! The phases are separate so a caller can hold the store lock only where the
//! store is touched:
//! - send (`*_unrecorded`): read-only local preconditions, then network. No
//!   store or ref write, including the probe that resolves an unknown outcome.
//! - [`readback_leased_push`]: network read only; origin still holds the heads.
//! - [`record_leased_push`]: local only, under the store lock; brings the
//!   store's `<branch>@origin` to the accepted commits.
//!
//! [`publish_landing_atomic`], [`push_bookmark_expecting`] and
//! [`push_refs_leased`] compose all three for callers that hold the lock
//! throughout and have already moved the store bookmarks.
//!
//! Measured on git 2.43 against local bare repositories, which the tests pin:
//! a lease mismatch rejects that ref `[rejected] (stale info)` and the others
//! `[rejected] (atomic push failed)`, leaving origin unchanged; a receiver that
//! does not advertise `atomic` fails before any ref command is sent; a
//! receiver-side refusal rejects every ref `[remote rejected]`; a ref already at
//! the new commit reports `=` and passes even with a stale lease, so re-sending
//! an accepted publication is idempotent; an empty lease means "must not
//! exist".
//!
//! GitHub can refuse a push `[remote rejected] (missing necessary objects)`
//! when its receiving replica has not yet caught up with objects a thin pack
//! was built against. With origin observed unchanged, the push is resent once,
//! after a short pause, under the same leases with `--no-thin`; a second such
//! refusal is reported as transient ([`LeasedPushError::MissingObjects`]).
use super::*;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// One ref to move on origin under an exact lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeasedRefUpdate {
    /// Branch name, without `refs/heads/`.
    pub branch: String,
    /// The commit origin must hold for this ref to move, or `None` when origin
    /// must not have the branch at all.
    pub expected_old: Option<String>,
    /// The commit the ref moves to, or `None` to delete it (a [`LeasedRefRole::Retire`]).
    pub new: Option<String>,
    pub role: LeasedRefRole,
}

/// What the ref is to the publication, which decides the proof it needs and
/// how a lease mismatch on it is reported.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeasedRefRole {
    /// The branch a landing advances. `expected_old` is required and `new` must
    /// be proven to satisfy `proof` against it before anything is sent.
    Target(TargetProof),
    /// The PR head. It may move sideways (a squash replaces its history), so
    /// its only guard is the lease.
    Source,
    /// A branch being deleted from origin. `new` is `None`, `expected_old` is
    /// required, and the lease on it is the only guard: origin's copy is
    /// removed only while it is still exactly that commit.
    Retire,
    /// A managed branch the store publishes as it stands (an agent branch, an
    /// integration branch): no landing proof, and `expected_old` may be `None`
    /// for its first publication. Origin's copy only fast-forwards, unless the
    /// send carries accepted evidence and the supersession proof passes.
    Managed,
}

/// The independent local proof that a target update is the landing that was
/// validated, and therefore a fast-forward.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TargetProof {
    /// The default squash landing: `new` has exactly one parent, the expected
    /// old target, and its tree is the validated tree.
    SquashOnto { tree: String },
    /// `new` descends from the expected old target.
    Descends,
}

/// Heads origin accepted, in request order. This is the durable record a
/// caller keeps to read back and record a publication; a caller that persists
/// it must persist each `expected_old` too, because recording judges every
/// local view against it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptedHeads {
    pub refs: Vec<AcceptedRef>,
}

/// One ref origin accepted: it moved from `expected_old` to `commit`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptedRef {
    pub branch: String,
    pub expected_old: Option<String>,
    /// `None` for a deletion origin accepted.
    pub commit: Option<String>,
}

fn render(commit: &Option<String>) -> &str {
    commit.as_deref().unwrap_or("<absent>")
}

impl AcceptedHeads {
    fn of(updates: &[&LeasedRefUpdate]) -> Self {
        Self {
            refs: updates
                .iter()
                .map(|update| AcceptedRef {
                    branch: update.branch.clone(),
                    expected_old: update.expected_old.clone(),
                    commit: update.new.clone(),
                })
                .collect(),
        }
    }
}

/// A publication origin accepted, from the composed (recording) entry points.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeasedPush {
    /// Origin accepted every ref, a read-back confirmed it, and the store
    /// recorded origin's new values.
    Accepted(AcceptedHeads),
    /// Origin accepted every ref, but read-back or recording did not complete.
    /// The publication HAPPENED: keep `heads` and retry
    /// [`confirm_leased_push`]; never treat this as a failure or roll back.
    AcceptedUnconfirmed { heads: AcceptedHeads, error: String },
}

impl LeasedPush {
    pub fn heads(&self) -> &AcceptedHeads {
        match self {
            Self::Accepted(heads) | Self::AcceptedUnconfirmed { heads, .. } => heads,
        }
    }
}

/// A publication origin did not accept, or whose fate is unknown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeasedPushError {
    /// A local precondition failed; nothing was sent.
    Precondition(String),
    /// The receiver cannot apply several refs atomically; nothing was sent.
    /// There is no fallback to independent pushes.
    AtomicUnsupported(String),
    /// The target's origin value was not the expected old commit. Origin is
    /// unchanged. This is a base move, not a defect of the source: re-prepare
    /// against the new target and validate again. Reported in preference to a
    /// source move when both refs moved.
    TargetMoved {
        branch: String,
        expected: Option<String>,
        /// Origin's value at the post-refusal probe; `None` when the branch is
        /// absent there or the probe could not run.
        observed: Option<String>,
    },
    /// The source's origin value was not the expected old commit (someone
    /// pushed to the PR head). Origin is unchanged.
    SourceMoved {
        branch: String,
        expected: Option<String>,
        observed: Option<String>,
    },
    /// A branch being retired was not the expected commit on origin. Origin is
    /// unchanged: its copy stays.
    RetireMoved {
        branch: String,
        expected: Option<String>,
        observed: Option<String>,
    },
    /// The receiver refused the update for another reason (a hook, branch
    /// protection). Origin is unchanged.
    Rejected(String),
    /// The receiver's connectivity check failed (`[remote rejected] (missing
    /// necessary objects)`) and origin was observed unchanged, even after one
    /// resend with a full pack. On GitHub this is a replica that has not yet
    /// caught up with objects the pack was built against: transient, not
    /// repository corruption, and a later retry is safe.
    MissingObjects(String),
    /// The merge host could not authenticate; readback proved origin unchanged.
    CredentialUnavailable(String),
    /// Origin's expected target is not an ancestor of the landing (the store
    /// rewrote the target since origin last took it), and the publication did
    /// not allow a rewrite. Nothing was sent.
    RemoteNotAncestor {
        branch: String,
        remote: String,
        landing: String,
    },
    /// A rewrite of origin's target was allowed, but the supersession proof did
    /// not establish that origin loses only what this store replaced or
    /// dropped. Nothing was sent.
    RemoteRewriteUnproven {
        branch: String,
        remote: String,
        landing: String,
        reason: String,
    },
    /// The push did not report an outcome (transport failure, timeout) and a
    /// probe did not show the publication on origin. Origin may or may not hold
    /// it: read back before deciding.
    Unknown(String),
}

impl std::fmt::Display for LeasedPushError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = |value: &Option<String>| value.clone().unwrap_or_else(|| "<absent>".into());
        match self {
            Self::Precondition(error) => write!(f, "leased push refused before sending: {error}"),
            Self::AtomicUnsupported(error) => write!(
                f,
                "origin cannot apply the landing's refs atomically, so nothing was pushed: {error}"
            ),
            Self::TargetMoved {
                branch,
                expected,
                observed,
            } => write!(
                f,
                "target moved: `{branch}` on origin is {}, not the {} this landing was validated \
                 against; nothing was pushed",
                name(observed),
                name(expected)
            ),
            Self::SourceMoved {
                branch,
                expected,
                observed,
            } => write!(
                f,
                "source moved: `{branch}` on origin is {}, not the expected {}; nothing was pushed",
                name(observed),
                name(expected)
            ),
            Self::RetireMoved {
                branch,
                expected,
                observed,
            } => write!(
                f,
                "not retired: `{branch}` on origin is {}, not the expected {}; it was left in place",
                name(observed),
                name(expected)
            ),
            Self::Rejected(error) => write!(f, "origin refused the publication: {error}"),
            Self::MissingObjects(error) => write!(
                f,
                "origin transiently refused the publication because it could not yet see objects \
                 the push depended on (a replication delay on the host's side, not repository \
                 corruption); a resend with a full pack was refused the same way. Origin is \
                 unchanged and nothing was published: retry the merge. {error}"
            ),
            Self::CredentialUnavailable(error) => write!(f, "{error}"),
            Self::RemoteNotAncestor {
                branch,
                remote,
                landing,
            } => write!(
                f,
                "origin's `{branch}` ({remote}) is not an ancestor of the landing {landing}; \
                 publishing it would rewrite origin's history, so nothing was pushed"
            ),
            Self::RemoteRewriteUnproven {
                branch,
                remote,
                landing,
                reason,
            } => write!(
                f,
                "origin's `{branch}` ({remote}) is not proven superseded by the landing {landing}, \
                 so it was not rewritten and nothing was pushed: {reason}"
            ),
            Self::Unknown(error) => write!(
                f,
                "the publication's outcome is unknown (origin may hold it): {error}"
            ),
        }
    }
}

/// A landing: the source and target branches both moved to `landing`.
#[derive(Debug, Clone)]
pub struct LandingPublication {
    pub source_branch: String,
    /// The source's ORIGIN value when the landing was prepared; `None` when
    /// the source was never published.
    pub source_expected_old: Option<String>,
    pub target_branch: String,
    /// The exact target commit `T` the landing was built on and validated
    /// against (on origin, and in the store until the landing is recorded).
    pub target_expected_old: String,
    pub landing: String,
    pub proof: TargetProof,
    /// Whether origin's target may be REWRITTEN rather than fast-forwarded,
    /// and on what evidence. `None` (every default-branch landing) never
    /// rewrites: an origin target the landing does not descend from is
    /// refused. `Some(accepted)` (a managed integration branch the store
    /// rewrote) allows it only when [`origin_copy_is_superseded_with_accepted`]
    /// proves every commit origin's target holds that the prepared target lacks
    /// was replaced or dropped by this store; the push stays leased on exactly
    /// `target_expected_old`. Only [`publish_landing_atomic_unrecorded`], which
    /// knows the prepared target, can carry it.
    pub remote_rewrite: Option<Vec<AcceptedAdvanceDrops>>,
}

/// A remote target rewrite a send is allowed to make: the store's prepared
/// target and the accepted evidence the supersession proof may use.
struct RemoteRewrite<'a> {
    prepared_target: &'a str,
    accepted: &'a [AcceptedAdvanceDrops],
}

/// The bound on one supersession proof; the engine also bounds its walk.
const REMOTE_REWRITE_PROOF_BUDGET: std::time::Duration = std::time::Duration::from_secs(30);

impl LandingPublication {
    fn updates(&self) -> [LeasedRefUpdate; 2] {
        [
            LeasedRefUpdate {
                branch: self.source_branch.clone(),
                expected_old: self.source_expected_old.clone(),
                new: Some(self.landing.clone()),
                role: LeasedRefRole::Source,
            },
            LeasedRefUpdate {
                branch: self.target_branch.clone(),
                expected_old: Some(self.target_expected_old.clone()),
                new: Some(self.landing.clone()),
                role: LeasedRefRole::Target(self.proof.clone()),
            },
        ]
    }
}

/// What the store's local bookmark must hold for a send to proceed.
#[derive(Debug, Clone, PartialEq, Eq)]
enum LocalExpectation {
    /// Already moved to the commit being published (the composed, recording
    /// entry points); for a deletion, already deleted.
    AtNew,
    /// Still at this commit: nothing local moves until origin accepts.
    At(String),
}

// ── Send (network; no local writes) ─────────────────────────────────────────

/// Fast-forward origin's `bookmark` from exactly `expected_old` to `new`,
/// touching nothing local.
///
/// Preconditions, read-only and checked before sending: the store bookmark
/// still names exactly `expected_old`; `new` is a full commit id present in the
/// backing repository; `new` descends from `expected_old`. On `Ok`, origin
/// accepted: move the store bookmark, then [`record_leased_push`] under the
/// store lock (and [`readback_leased_push`] off it when confirmation is
/// wanted).
pub fn push_commit_expecting_unrecorded(
    jj: &JjEnv,
    store: &Path,
    bookmark: &str,
    expected_old: &str,
    new: &str,
) -> Result<AcceptedHeads, LeasedPushError> {
    send_leased(
        jj,
        store,
        &[(
            LeasedRefUpdate {
                branch: bookmark.to_string(),
                expected_old: Some(expected_old.to_string()),
                new: Some(new.to_string()),
                role: LeasedRefRole::Target(TargetProof::Descends),
            },
            LocalExpectation::At(expected_old.to_string()),
        )],
        None,
    )
}

/// Move the store-owned `branch` from exactly `expected` to `target` in the
/// store alone: nothing is pushed, and no remote record is read or written.
/// `target` must descend from `expected` and from every commit in `contains`.
/// The move is one compare-and-swap through [`record_with_rollback`], so a
/// bookmark that moved since it was read refuses it and a failure before the
/// commit puts `refs/heads/<branch>` back.
///
/// The caller MUST hold the per-store lock.
pub fn advance_local_bookmark(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    expected: &str,
    target: &str,
    contains: &[&str],
) -> Result<(), String> {
    let repo = backing_checkout(store)?;
    for ancestor in std::iter::once(expected).chain(contains.iter().copied()) {
        if ancestor != target && !git_is_ancestor(jj, &repo, ancestor, target) {
            return Err(format!(
                "{target} does not descend from {ancestor}, so `{branch}` was not moved to it"
            ));
        }
    }
    let head = format!("refs/heads/{branch}");
    let prior = git_ref(jj, &repo, &head)?;
    let outcome = super::export::with_checkout_head_preserved(jj, store, || {
        record_with_rollback(
            jj,
            &repo,
            store,
            &[GitRefWrite {
                name: head,
                prior,
                written: Some(target.to_string()),
                by_transaction: true,
            }],
            StoreRecord::LocalMove {
                branch,
                expected,
                target,
            },
            &format!("move {branch} to {target}"),
        )
    })
    .map_err(|error| format!("move `{branch}` to {target}: {error}"))?;
    if let RecordOutcome::CommittedUnverified { note } = outcome {
        log::warn!("store bookmark `{branch}` moved to {target}, but unverified: {note}");
    }
    log::info!("store bookmark `{branch}` moved from {expected} to {target} in the store alone");
    Ok(())
}

// ── Combining a divergence ──────────────────────────────────────────────────

/// How the store's versions of a store-owned branch and origin's copy of it
/// combine, judged by [`plan_divergence_merge`] before anything is sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DivergenceMerge {
    /// Origin's copy already contains every version the store holds: taking it
    /// is a fast-forward, and there is nothing to merge.
    OriginContainsStore { sides: Vec<String> },
    /// The store's `local` already contains origin's copy: publishing it is a
    /// fast-forward, and there is nothing to merge.
    StoreContainsOrigin { local: String },
    /// `commit` merges the store's `store` (first parent) with origin's
    /// `origin` (second parent). It is written to the backing repository only;
    /// no ref names it yet. `sides` is every version the store's name recorded
    /// when it was planned, which [`push_divergence_merge_unrecorded`] re-checks.
    Merge {
        commit: String,
        store: String,
        origin: String,
        sides: Vec<String>,
    },
    /// The two sides change the same lines. Nothing was written.
    Conflicted {
        store: String,
        origin: String,
        paths: Vec<String>,
    },
    /// More than one store version remains beside origin's once every version
    /// another contains is set aside, so no two-parent merge holds them all.
    Unmergeable { versions: Vec<String> },
}

/// Plan the merge that combines the store's copy of `branch` with origin's
/// `origin` when each holds commits the other lacks: the one remedy for a
/// divergence that drops nothing and rewrites nothing.
///
/// The store's versions are its bookmark's targets: one for a settled name,
/// each side of a conflicted one. A version that another (or origin's copy)
/// contains is already accounted for. When exactly one store version and
/// origin's copy remain, their merge is computed with `git merge-tree` and,
/// when clean, written as a two-parent commit with the store's version first.
/// The commit is an object in the backing repository and nothing else: no ref,
/// bookmark or jj operation moves.
///
/// The caller holds the store lock, so the versions read here are the ones the
/// push re-checks. `message` writes the merge commit's whole message from the
/// store's side it merges.
pub fn plan_divergence_merge(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    origin: &str,
    message: impl FnOnce(&str) -> String,
) -> Result<DivergenceMerge, String> {
    let repo = backing_checkout(store)?;
    let sides = crate::local_bookmark_targets(store, branch)?;
    if sides.is_empty() {
        return Err(format!(
            "the store has no bookmark `{branch}` to merge origin's copy into"
        ));
    }
    run_git(
        jj,
        &repo,
        &["cat-file", "-e", &format!("{origin}^{{commit}}")],
        "git cat-file -e (origin's copy)",
    )
    .map_err(|error| format!("origin's {origin} is not in the backing repository: {error}"))?;
    let contains = |ancestor: &str, descendant: &str| {
        ancestor == descendant || git_is_ancestor(jj, &repo, ancestor, descendant)
    };
    if sides.iter().all(|side| contains(side, origin)) {
        return Ok(DivergenceMerge::OriginContainsStore { sides });
    }
    let mut candidates: Vec<&str> = sides.iter().map(String::as_str).collect();
    candidates.push(origin);
    candidates.sort_unstable();
    candidates.dedup();
    let heads: Vec<&str> = candidates
        .iter()
        .copied()
        .filter(|candidate| {
            !candidates
                .iter()
                .any(|other| other != candidate && git_is_ancestor(jj, &repo, candidate, other))
        })
        .collect();
    let store_heads: Vec<String> = heads
        .iter()
        .filter(|head| **head != origin)
        .map(|head| head.to_string())
        .collect();
    if !heads.contains(&origin) {
        return Ok(match store_heads.as_slice() {
            [local] => DivergenceMerge::StoreContainsOrigin {
                local: local.clone(),
            },
            _ => DivergenceMerge::Unmergeable {
                versions: store_heads,
            },
        });
    }
    let [store_side] = store_heads.as_slice() else {
        return Ok(DivergenceMerge::Unmergeable {
            versions: heads.iter().map(|head| head.to_string()).collect(),
        });
    };
    let tree = match git_merge_tree(jj, &repo, store_side, origin, "origin divergence").map_err(
        |error| format!("merge `{branch}`'s {store_side} with origin's {origin}: {error}"),
    )? {
        MergeTree::Clean(tree) => tree,
        MergeTree::Conflicted(paths) => {
            return Ok(DivergenceMerge::Conflicted {
                store: store_side.clone(),
                origin: origin.to_string(),
                paths,
            })
        }
    };
    let message = message(store_side);
    let commit = jj.command_output(
        cairn_platform::env::git()
            .args([
                "commit-tree",
                &tree,
                "-p",
                store_side,
                "-p",
                origin,
                "-m",
                &message,
            ])
            .current_dir(&repo)
            .env("GIT_AUTHOR_NAME", crate::MANAGED_IDENTITY_NAME)
            .env("GIT_AUTHOR_EMAIL", crate::MANAGED_IDENTITY_EMAIL)
            .env("GIT_COMMITTER_NAME", crate::MANAGED_IDENTITY_NAME)
            .env("GIT_COMMITTER_EMAIL", crate::MANAGED_IDENTITY_EMAIL),
        JJ_DEFAULT_TIMEOUT,
        "git commit-tree (origin divergence merge)",
    )?;
    if !commit.status.success() {
        return Err(format!(
            "write the merge of `{branch}`'s {store_side} and origin's {origin}: {}",
            String::from_utf8_lossy(&commit.stderr).trim()
        ));
    }
    Ok(DivergenceMerge::Merge {
        commit: String::from_utf8_lossy(&commit.stdout).trim().to_string(),
        store: store_side.clone(),
        origin: origin.to_string(),
        sides,
    })
}

/// What `git merge-tree --write-tree` made of two commits.
enum MergeTree {
    Clean(String),
    /// The conflicted paths, sorted and each named once.
    Conflicted(Vec<String>),
}

/// Merge `ours` and `theirs` in the backing repository `repo` without a
/// working tree, index or ref: `git merge-tree`, which resolves a criss-cross
/// history by merging its merge bases. A clean merge's tree is written as an
/// object and nothing else.
fn git_merge_tree(
    jj: &JjEnv,
    repo: &Path,
    ours: &str,
    theirs: &str,
    label: &str,
) -> Result<MergeTree, String> {
    let output = jj.command_output(
        cairn_platform::env::git()
            .args([
                "merge-tree",
                "--write-tree",
                "--no-messages",
                "-z",
                ours,
                theirs,
            ])
            .current_dir(repo),
        JJ_DEFAULT_TIMEOUT,
        &format!("git merge-tree ({label})"),
    )?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut sections = stdout.split('\0');
    let tree = sections.next().unwrap_or_default().trim().to_string();
    match output.status.code() {
        Some(0) if !tree.is_empty() => Ok(MergeTree::Clean(tree)),
        // Conflicted stages follow the tree, one `<mode> <object> <stage>\t<path>`
        // record each, so one path appears up to three times.
        Some(1) => {
            let mut paths: Vec<String> = sections
                .filter_map(|entry| entry.split_once('\t'))
                .map(|(_, path)| path.to_string())
                .collect();
            paths.sort();
            paths.dedup();
            Ok(MergeTree::Conflicted(paths))
        }
        _ => Err(String::from_utf8_lossy(&output.stderr).trim().to_string()),
    }
}

/// The tree `git merge-tree` makes of merging upstream's `upstream` into the
/// fork's `fork`: `Ok(tree)` when clean, `Err(paths)` naming the conflicted
/// paths. Deterministic for the same two commits, so it is also how a sealed
/// merge is proven to be exactly that merge.
pub fn upstream_merge_tree(
    jj: &JjEnv,
    store: &Path,
    fork: &str,
    upstream: &str,
) -> Result<Result<String, Vec<String>>, String> {
    let repo = backing_checkout(store)?;
    match git_merge_tree(jj, &repo, fork, upstream, "upstream sync")
        .map_err(|error| format!("merge upstream's {upstream} into {fork}: {error}"))?
    {
        MergeTree::Clean(tree) => Ok(Ok(tree)),
        MergeTree::Conflicted(paths) => Ok(Err(paths)),
    }
}

/// How a fork's default branch and upstream's tip combine, judged by
/// [`plan_upstream_merge`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpstreamMerge {
    /// `commit` merges the fork's tip (first parent) with upstream's tip
    /// (second parent). It is an object in the backing repository only; no
    /// ref, bookmark or jj operation names it.
    Clean { commit: String },
    /// The two sides change the same lines. Nothing was written.
    Conflicted { paths: Vec<String> },
}

/// Merge upstream's `upstream` into the fork's `fork` with `git merge-tree`
/// and, when clean, write the two-parent commit `fork`, `upstream` with
/// `message` under the managed identity. Writes no ref. The caller holds the
/// store lock and has judged that neither commit contains the other and that
/// they share a merge base.
pub fn plan_upstream_merge(
    jj: &JjEnv,
    store: &Path,
    fork: &str,
    upstream: &str,
    message: &str,
) -> Result<UpstreamMerge, String> {
    let repo = backing_checkout(store)?;
    let tree = match upstream_merge_tree(jj, store, fork, upstream)? {
        Ok(tree) => tree,
        Err(paths) => return Ok(UpstreamMerge::Conflicted { paths }),
    };
    let commit = jj.command_output(
        cairn_platform::env::git()
            .args([
                "commit-tree",
                &tree,
                "-p",
                fork,
                "-p",
                upstream,
                "-m",
                message,
            ])
            .current_dir(&repo)
            .env("GIT_AUTHOR_NAME", crate::MANAGED_IDENTITY_NAME)
            .env("GIT_AUTHOR_EMAIL", crate::MANAGED_IDENTITY_EMAIL)
            .env("GIT_COMMITTER_NAME", crate::MANAGED_IDENTITY_NAME)
            .env("GIT_COMMITTER_EMAIL", crate::MANAGED_IDENTITY_EMAIL),
        JJ_DEFAULT_TIMEOUT,
        "git commit-tree (upstream sync)",
    )?;
    if !commit.status.success() {
        return Err(format!(
            "write the merge of {fork} and upstream's {upstream}: {}",
            String::from_utf8_lossy(&commit.stderr).trim()
        ));
    }
    Ok(UpstreamMerge::Clean {
        commit: String::from_utf8_lossy(&commit.stdout).trim().to_string(),
    })
}

/// Send a planned divergence merge to origin as a fast-forward of exactly
/// `origin`, touching nothing local.
///
/// Read-only preconditions, checked before sending: the store's bookmark still
/// records exactly `sides`; `merge` is in the backing repository; and `merge`
/// descends from `origin` and from every side. The update is a
/// [`LeasedRefRole::Target`] proven to descend, so origin's history only ever
/// grows: origin moves only while it still holds `origin`, and only to a commit
/// that contains it. On `Ok` origin holds the merge; the store takes it as
/// origin's fast-forward ([`crate::fast_forward_branch_from_origin`]).
pub fn push_divergence_merge_unrecorded(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    sides: &[String],
    origin: &str,
    merge: &str,
) -> Result<AcceptedHeads, LeasedPushError> {
    let precondition = LeasedPushError::Precondition;
    let repo = backing_checkout(store).map_err(precondition)?;
    for commit in sides.iter().map(String::as_str).chain([origin, merge]) {
        if commit.len() < 40 || !commit.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(precondition(format!(
                "`{branch}`: `{commit}` is not a full commit id; a lease must be exact"
            )));
        }
    }
    let mut expected = sides.to_vec();
    expected.sort();
    expected.dedup();
    let now = crate::local_bookmark_targets(store, branch).map_err(precondition)?;
    if now != expected {
        return Err(precondition(format!(
            "the store bookmark `{branch}` is {}, not the {} the merge was planned from",
            if now.is_empty() {
                "<absent>".to_string()
            } else {
                now.join(" and ")
            },
            expected.join(" and ")
        )));
    }
    run_git(
        jj,
        &repo,
        &["cat-file", "-e", &format!("{merge}^{{commit}}")],
        "git cat-file -e (divergence merge)",
    )
    .map_err(precondition)?;
    if let Some(missing) = expected
        .iter()
        .map(String::as_str)
        .chain([origin])
        .find(|parent| !git_is_ancestor(jj, &repo, parent, merge))
    {
        return Err(precondition(format!(
            "the merge {merge} does not contain {missing}, so it would drop it"
        )));
    }
    let update = LeasedRefUpdate {
        branch: branch.to_string(),
        expected_old: Some(origin.to_string()),
        new: Some(merge.to_string()),
        role: LeasedRefRole::Target(TargetProof::Descends),
    };
    send_refs(jj, &repo, &[&update])
}

/// Delete origin's `branch` only while it is exactly `expected_old`, touching
/// nothing local.
///
/// The store's own bookmark must already be deleted (the caller removes it
/// first, under the store lock, by compare-and-swap), so the branch cannot be
/// recreated by this store between the decision and the push. On `Ok` origin
/// no longer has the branch: [`readback_leased_push`] off the store lock
/// confirms its absence, and [`record_leased_push`] under it retires the
/// store's record of origin's copy. A retry after origin already deleted it is
/// accepted.
pub fn push_managed_branch_unrecorded(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    expected_old: Option<&str>,
    new: &str,
    accepted: Option<&[AcceptedAdvanceDrops]>,
) -> Result<AcceptedHeads, LeasedPushError> {
    send_leased(
        jj,
        store,
        &[(
            LeasedRefUpdate {
                branch: branch.to_string(),
                expected_old: expected_old.map(str::to_string),
                new: Some(new.to_string()),
                role: LeasedRefRole::Managed,
            },
            LocalExpectation::At(new.to_string()),
        )],
        accepted.map(|accepted| RemoteRewrite {
            prepared_target: new,
            accepted,
        }),
    )
}

pub fn retire_remote_branch_unrecorded(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    expected_old: &str,
) -> Result<AcceptedHeads, LeasedPushError> {
    send_leased(
        jj,
        store,
        &[(
            LeasedRefUpdate {
                branch: branch.to_string(),
                expected_old: Some(expected_old.to_string()),
                new: None,
                role: LeasedRefRole::Retire,
            },
            LocalExpectation::AtNew,
        )],
        None,
    )
}

/// [`publish_landing_atomic`]'s send phase: source and target in one atomic
/// push, touching nothing local.
///
/// The store's views and origin's are separate expectations. The store's
/// source bookmark must still be at `source_local_expected` and its target at
/// `target_local_expected` (the prepared target `T`, which may be ahead of
/// origin, or the store's own rewrite of what origin holds); the landing's
/// proof is judged against `T`. Origin is leased on exactly
/// `landing.source_expected_old` and `landing.target_expected_old` (`O`), and
/// `O` must be an ancestor of the landing, so origin's target only ever
/// fast-forwards. For a default-branch landing `T` and `O` are the same commit.
pub fn publish_landing_atomic_unrecorded(
    jj: &JjEnv,
    store: &Path,
    landing: &LandingPublication,
    source_local_expected: &str,
    target_local_expected: &str,
) -> Result<AcceptedHeads, LeasedPushError> {
    let [source, target] = landing.updates();
    send_leased(
        jj,
        store,
        &[
            (
                source,
                LocalExpectation::At(source_local_expected.to_string()),
            ),
            (
                target,
                LocalExpectation::At(target_local_expected.to_string()),
            ),
        ],
        landing
            .remote_rewrite
            .as_deref()
            .map(|accepted| RemoteRewrite {
                prepared_target: target_local_expected,
                accepted,
            }),
    )
}

fn send_leased(
    jj: &JjEnv,
    store: &Path,
    updates: &[(LeasedRefUpdate, LocalExpectation)],
    rewrite: Option<RemoteRewrite<'_>>,
) -> Result<AcceptedHeads, LeasedPushError> {
    let repo = backing_checkout(store).map_err(LeasedPushError::Precondition)?;
    check_preconditions(jj, store, &repo, updates).map_err(LeasedPushError::Precondition)?;
    let updates: Vec<&LeasedRefUpdate> = updates.iter().map(|(update, _)| update).collect();
    refuse_remote_rewrite(jj, store, &repo, &updates, rewrite)?;
    send_refs(jj, &repo, &updates)
}

/// The remote half of a target's proof, independent of the store's: origin's
/// expected target must be an ancestor of the landing, so the leased update is
/// a fast-forward of origin's history whatever the store's target is, unless
/// the publication allowed a rewrite and the supersession proof establishes
/// that origin loses only what this store itself replaced or dropped.
fn refuse_remote_rewrite(
    jj: &JjEnv,
    store: &Path,
    repo: &Path,
    updates: &[&LeasedRefUpdate],
    rewrite: Option<RemoteRewrite<'_>>,
) -> Result<(), LeasedPushError> {
    for update in updates {
        if !matches!(
            update.role,
            LeasedRefRole::Target(_) | LeasedRefRole::Managed
        ) {
            continue;
        }
        let (Some(remote), Some(new)) = (update.expected_old.as_deref(), update.new.as_deref())
        else {
            continue;
        };
        if remote == new || git_is_ancestor(jj, repo, remote, new) {
            continue;
        }
        let Some(rewrite) = &rewrite else {
            return Err(LeasedPushError::RemoteNotAncestor {
                branch: update.branch.clone(),
                remote: remote.to_string(),
                landing: new.to_string(),
            });
        };
        let unproven = |reason: String| LeasedPushError::RemoteRewriteUnproven {
            branch: update.branch.clone(),
            remote: remote.to_string(),
            landing: new.to_string(),
            reason,
        };
        match origin_copy_is_superseded_with_accepted(
            jj,
            store,
            &update.branch,
            rewrite.prepared_target,
            remote,
            rewrite.accepted,
            REMOTE_REWRITE_PROOF_BUDGET,
        ) {
            Ok(true) => {}
            Ok(false) => {
                return Err(unproven(
                    "the store's tracked copy of origin's target is not the expected commit".into(),
                ))
            }
            Err(error) => return Err(unproven(error.to_string())),
        }
    }
    Ok(())
}

/// How long to wait before resending a push origin refused for missing objects,
/// giving the receiving replica time to catch up.
const MISSING_OBJECTS_RETRY_PAUSE: std::time::Duration = std::time::Duration::from_secs(3);

/// Whether the pack may be thin (deltas against objects the receiver is assumed
/// to have) or must carry its own bases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pack {
    Thin,
    Full,
}

/// The one network core: push the updates and classify the outcome. Writes no
/// local ref; every probe only reads origin.
///
/// A refusal for missing objects with origin observed unchanged is resent once,
/// after a pause, with the same leases and a full pack, so the resend is exactly
/// as safe as the first push and no longer depends on the receiver already
/// holding the thin pack's bases.
fn send_refs(
    jj: &JjEnv,
    repo: &Path,
    updates: &[&LeasedRefUpdate],
) -> Result<AcceptedHeads, LeasedPushError> {
    let url = run_git(
        jj,
        repo,
        &["remote", "get-url", "--push", "origin"],
        "git remote get-url --push origin",
    )
    .map_err(LeasedPushError::Precondition)?;
    reached_step("leased push: preconditions proven");
    match push_once(jj, repo, &url, updates, Pack::Thin) {
        Err(LeasedPushError::MissingObjects(error)) => {
            log::warn!(
                "leased push: origin refused for missing objects and is unchanged; resending \
                 once with a full pack: {error}"
            );
            std::thread::sleep(MISSING_OBJECTS_RETRY_PAUSE);
            push_once(jj, repo, &url, updates, Pack::Full)
        }
        outcome => outcome,
    }
}

fn push_args(url: &str, updates: &[&LeasedRefUpdate], pack: Pack) -> Vec<String> {
    let mut args = vec![
        "push".to_string(),
        "--porcelain".into(),
        // The store's pushes never run the user checkout's hooks (jj's own push
        // does not), and tags never ride along with a landing.
        "--no-verify".into(),
        "--no-follow-tags".into(),
    ];
    if updates.len() > 1 {
        args.push("--atomic".into());
    }
    if pack == Pack::Full {
        args.push("--no-thin".into());
    }
    for update in updates {
        args.push(format!(
            "--force-with-lease=refs/heads/{}:{}",
            update.branch,
            update.expected_old.as_deref().unwrap_or("")
        ));
    }
    args.push(url.to_string());
    for update in updates {
        args.push(format!(
            "{}:refs/heads/{}",
            update.new.as_deref().unwrap_or(""),
            update.branch
        ));
    }
    args
}

fn push_once(
    jj: &JjEnv,
    repo: &Path,
    url: &str,
    updates: &[&LeasedRefUpdate],
    pack: Pack,
) -> Result<AcceptedHeads, LeasedPushError> {
    let heads = AcceptedHeads::of(updates);
    let args = push_args(url, updates, pack);
    let output = match jj.command_output(
        cairn_platform::env::git()
            .env("GIT_TERMINAL_PROMPT", "0")
            .args(&args)
            .current_dir(repo),
        JJ_NETWORK_TIMEOUT,
        "git push (leased)",
    ) {
        Ok(output) => output,
        Err(error) => return resolve_unknown(jj, repo, heads, error),
    };
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    if stderr.contains("does not support --atomic") {
        return Err(LeasedPushError::AtomicUnsupported(stderr));
    }
    let statuses = parse_porcelain(&stdout);
    let status_of = |branch: &str| {
        let full = format!("refs/heads/{branch}");
        statuses.iter().find(|status| status.dst == full)
    };
    if output.status.success()
        && updates
            .iter()
            .all(|update| status_of(&update.branch).is_some_and(PorcelainStatus::accepted))
    {
        reached_step("leased push: accepted");
        return Ok(heads);
    }
    let rejections: Vec<&PorcelainStatus> = statuses
        .iter()
        .filter(|status| status.flag == '!')
        .collect();
    if rejections.is_empty() {
        let error = format!(
            "git push exited {} without reporting every ref: {}",
            output.status,
            if stderr.is_empty() {
                stdout.trim()
            } else {
                &stderr
            }
        );
        return resolve_exited_push(jj, repo, heads, error, &stderr);
    }
    classify_rejection(jj, repo, updates, &rejections, &stderr)
}

/// Authentication is refused before git sends any ref updates. Only classify
/// an exited push this way; a timeout still needs unknown-outcome recovery.
fn credential_failure(error: &str) -> bool {
    let error = error.to_ascii_lowercase();
    [
        "could not read username",
        "device not configured",
        "authentication failed",
    ]
    .iter()
    .any(|message| error.contains(message))
}

fn resolve_exited_push(
    jj: &JjEnv,
    repo: &Path,
    heads: AcceptedHeads,
    error: String,
    stderr: &str,
) -> Result<AcceptedHeads, LeasedPushError> {
    settle_exited_push(
        heads.clone(),
        error,
        stderr,
        observe_origin_heads(jj, repo, &heads),
    )
}

fn settle_exited_push(
    heads: AcceptedHeads,
    error: String,
    stderr: &str,
    observed: Result<HashMap<String, String>, String>,
) -> Result<AcceptedHeads, LeasedPushError> {
    let error = if credential_failure(stderr) {
        format!("no GitHub credential in the merge host's context: {error}")
    } else {
        error
    };
    match observed {
        Ok(observed) if holds_every_head(&observed, &heads) => Ok(heads),
        Ok(observed)
            if credential_failure(stderr)
                && heads
                    .refs
                    .iter()
                    .all(|head| observed.get(&head.branch) == head.expected_old.as_ref()) =>
        {
            Err(LeasedPushError::CredentialUnavailable(format!(
                "no GitHub credential in the merge host's context; the push exited and origin \
                 still holds every expected pre-push ref, so this landing is definitely not \
                 landed and no merge hold remains. Restore the merge host's GitHub credential \
                 helper (upgrade gh if its keychain read times out), then retry the merge; a \
                 successful executor-shell login alone does not verify the app's context. {error}"
            )))
        }
        Ok(observed) => Err(LeasedPushError::Unknown(format!(
            "{error}; origin after the push: {observed:?}; expected {:?}",
            heads.refs
        ))),
        Err(probe) => Err(LeasedPushError::Unknown(format!(
            "{error}; origin could not be probed afterwards: {probe}"
        ))),
    }
}

/// A push that reported no outcome. When origin already holds every head the
/// publication was accepted (by this push or an earlier one); otherwise its
/// state is not known to be either. Read-only.
fn resolve_unknown(
    jj: &JjEnv,
    repo: &Path,
    heads: AcceptedHeads,
    error: String,
) -> Result<AcceptedHeads, LeasedPushError> {
    match observe_origin_heads(jj, repo, &heads) {
        Ok(observed) if holds_every_head(&observed, &heads) => Ok(heads),
        Ok(observed) => Err(LeasedPushError::Unknown(format!(
            "{error}; origin after the push: {observed:?}; expected {:?}",
            heads.refs
        ))),
        Err(probe) => Err(LeasedPushError::Unknown(format!(
            "{error}; origin could not be probed afterwards: {probe}"
        ))),
    }
}

fn classify_rejection(
    jj: &JjEnv,
    repo: &Path,
    updates: &[&LeasedRefUpdate],
    rejections: &[&PorcelainStatus],
    stderr: &str,
) -> Result<AcceptedHeads, LeasedPushError> {
    // A lease can also lose on the receiver after a matching advertisement
    // (`[remote rejected]`), and only origin's value now says whether that ref
    // moved. Read-only.
    let heads = AcceptedHeads::of(updates);
    let observed = observe_origin_heads(jj, repo, &heads).ok();
    judge_rejection(updates, rejections, stderr, observed)
}

/// The verdict on a refused push given origin's post-refusal heads (`None`
/// when the probe could not run). Pure.
fn judge_rejection(
    updates: &[&LeasedRefUpdate],
    rejections: &[&PorcelainStatus],
    stderr: &str,
    observed: Option<HashMap<String, String>>,
) -> Result<AcceptedHeads, LeasedPushError> {
    let heads = AcceptedHeads::of(updates);
    // Origin already in exactly the requested state (a retry after an earlier
    // acceptance; git refuses to delete what is already gone) is the
    // postcondition, not a refusal.
    if observed
        .as_ref()
        .is_some_and(|observed| holds_every_head(observed, &heads))
    {
        return Ok(heads);
    }
    let reasons = || {
        let reasons: Vec<String> = rejections
            .iter()
            .filter(|status| !status.summary.contains("atomic push failed"))
            .map(|status| format!("{} {}", status.dst, status.summary))
            .collect();
        if stderr.is_empty() {
            reasons.join("; ")
        } else {
            format!("{} ({stderr})", reasons.join("; "))
        }
    };
    // Only a probe that saw every ref still at its lease proves the refusal
    // left origin untouched, which is what makes resending safe.
    let unchanged = observed.as_ref().is_some_and(|observed| {
        updates
            .iter()
            .all(|update| observed.get(&update.branch) == update.expected_old.as_ref())
    });
    if unchanged
        && rejections
            .iter()
            .any(|status| status.summary.contains("missing necessary objects"))
    {
        return Err(LeasedPushError::MissingObjects(reasons()));
    }
    let moved = |update: &&LeasedRefUpdate| {
        let stale = rejections.iter().any(|status| {
            status.dst == format!("refs/heads/{}", update.branch)
                && status.summary.contains("stale info")
        });
        let now = observed
            .as_ref()
            .and_then(|observed| observed.get(update.branch.as_str()).cloned());
        let differs = observed.is_some() && now != update.expected_old;
        (stale || differs).then(|| (update.branch.clone(), update.expected_old.clone(), now))
    };
    let target = updates
        .iter()
        .filter(|update| {
            matches!(
                update.role,
                LeasedRefRole::Target(_) | LeasedRefRole::Managed
            )
        })
        .find_map(moved);
    if let Some((branch, expected, observed)) = target {
        return Err(LeasedPushError::TargetMoved {
            branch,
            expected,
            observed,
        });
    }
    let source = updates
        .iter()
        .filter(|update| update.role == LeasedRefRole::Source)
        .find_map(moved);
    if let Some((branch, expected, observed)) = source {
        return Err(LeasedPushError::SourceMoved {
            branch,
            expected,
            observed,
        });
    }
    let retired = updates
        .iter()
        .filter(|update| update.role == LeasedRefRole::Retire)
        .find_map(moved);
    if let Some((branch, expected, observed)) = retired {
        return Err(LeasedPushError::RetireMoved {
            branch,
            expected,
            observed,
        });
    }
    Err(LeasedPushError::Rejected(reasons()))
}

// ── Read back (network read) and record (local) ─────────────────────────────

/// Confirm origin holds every accepted head, or a descendant of it (a later
/// publication that carries it), and no longer has any branch accepted as
/// deleted. A network READ only; run it without the store lock.
pub fn readback_leased_push(jj: &JjEnv, store: &Path, heads: &AcceptedHeads) -> Result<(), String> {
    readback_leased_push_exact(jj, store, heads).map(|_| ())
}

/// [`readback_leased_push`] that also says whether origin holds EXACTLY every
/// accepted head (`Ok(true)`) or has since moved at least one past it to a
/// descendant (`Ok(false)`, still confirmed). One network read; run it without
/// the store lock.
pub fn readback_leased_push_exact(
    jj: &JjEnv,
    store: &Path,
    heads: &AcceptedHeads,
) -> Result<bool, String> {
    if let Some(error) = take_injected_confirmation_failure() {
        return Err(error);
    }
    let repo = backing_checkout(store)?;
    let observed = observe_origin_heads(jj, &repo, heads)?;
    let mut exact = true;
    for AcceptedRef { branch, commit, .. } in &heads.refs {
        let Some(commit) = commit else {
            if let Some(actual) = observed.get(branch) {
                return Err(format!(
                    "origin accepted the deletion of `{branch}` but now holds it at {actual}"
                ));
            }
            continue;
        };
        match observed.get(branch) {
            Some(actual) if actual == commit => {}
            Some(actual) if git_is_ancestor(jj, &repo, commit, actual) => exact = false,
            Some(actual) => {
                return Err(format!(
                    "origin accepted `{branch}` at {commit} but now holds {actual}, which does not \
                     carry it"
                ))
            }
            None => {
                return Err(format!(
                    "origin accepted `{branch}` at {commit} but now has no such branch"
                ))
            }
        }
    }
    Ok(exact)
}

/// What recording one accepted ref would do, judged before anything is written.
#[derive(Debug, PartialEq, Eq)]
enum RecordStep {
    /// The store already records the accepted commit.
    Done,
    /// A newer observation already supersedes the accepted commit (it carries
    /// it, or the tracking ref was retired); writing would rewind it.
    Superseded { by: String },
    /// Record it: move the tracking ref from exactly `tracking`, and the
    /// store's `<branch>@origin` from exactly `recorded`, to the commit.
    Write {
        tracking: Option<String>,
        recorded: Option<String>,
    },
}

/// Record accepted heads as the store's `<branch>@origin`. Local only, no
/// network: run it under the store lock, after origin accepted and after the
/// store bookmarks were moved to the accepted commits. Idempotent, and safe to
/// retry late.
///
/// Every ref is judged before anything is written, so a refusal writes
/// nothing. Each of the store's views of the branch (the tracking ref and the
/// recorded `<branch>@origin`) must be the expected old commit, the accepted
/// commit, or older than the accepted commit. A view that already carries the
/// accepted commit is newer evidence, and that ref is skipped. Any other view
/// is an intervening observation the record refuses to overwrite. The tracking
/// ref is then moved by compare-and-swap against the value judged, and only
/// then imported, so the import folds into the local bookmark exactly the move
/// that was judged.
pub fn record_leased_push(jj: &JjEnv, store: &Path, heads: &AcceptedHeads) -> Result<(), String> {
    let repo = backing_checkout(store)?;
    let mut writes = Vec::new();
    for accepted in &heads.refs {
        match judge_record(jj, store, &repo, accepted)? {
            RecordStep::Done => {}
            RecordStep::Superseded { by } => log::info!(
                "leased push record: `{}` at {} is superseded by {by}; left as it is",
                accepted.branch,
                render(&accepted.commit)
            ),
            RecordStep::Write { tracking, recorded } => writes.push((accepted, tracking, recorded)),
        }
    }
    if writes.is_empty() {
        return Ok(());
    }
    let git_writes: Vec<GitRefWrite> = writes
        .iter()
        .map(|(accepted, tracking, _)| GitRefWrite {
            name: format!("refs/remotes/origin/{}", accepted.branch),
            prior: tracking.clone(),
            written: accepted.commit.clone(),
            by_transaction: false,
        })
        .collect();
    let records: Vec<crate::OriginRecord> = writes
        .iter()
        .map(|(accepted, _, recorded)| crate::OriginRecord {
            branch: accepted.branch.clone(),
            expected: recorded.clone(),
            target: accepted.commit.clone(),
            advance_local_from: None,
        })
        .collect();
    record_with_rollback(
        jj,
        &repo,
        store,
        &git_writes,
        StoreRecord::Origin(&records),
        "record origin's accepted heads",
    )
    .and_then(committed_or_unverified)
}

/// One git ref a record moves, and the value it held before.
#[derive(Debug, Clone)]
pub(crate) struct GitRefWrite {
    pub(crate) name: String,
    pub(crate) prior: Option<String>,
    pub(crate) written: Option<String>,
    /// Moved by the jj transaction's own export rather than before it.
    pub(crate) by_transaction: bool,
}

/// What one [`record_with_rollback`] commits to the store.
#[derive(Debug, Clone, Copy)]
pub(crate) enum StoreRecord<'a> {
    /// Origin's copy of branches, through [`crate::record_origin_bookmarks`].
    Origin(&'a [crate::OriginRecord]),
    /// A NEW local bookmark at `target`, imported from the `refs/heads/<branch>`
    /// git ref the record wrote, through [`crate::import_local_bookmark_ref`].
    /// No remote record is written: origin holds no such branch.
    LocalImport { branch: &'a str, target: &'a str },
    /// An EXISTING settled local bookmark moved from `expected` to `target`,
    /// exported to `refs/heads/<branch>` by the transaction, through
    /// [`crate::move_local_bookmark`]. No remote record is written.
    LocalMove {
        branch: &'a str,
        expected: &'a str,
        target: &'a str,
    },
}

/// The one way a record crosses git and the jj store; see [`RecordOutcome`].
/// A failure before the commit restores git; an ambiguous commit is settled
/// by re-reading the store; anything after the commit is committed.
///
/// The two cannot be written atomically together, so the order and the
/// failure contract are fixed here. First every pre-written git ref moves by
/// compare-and-swap. Then the one refs-only jj transaction
/// ([`crate::record_origin_bookmarks`] or [`crate::import_local_bookmark_ref`])
/// commits, and the result is verified.
/// If any step before the commit fails, every git ref already moved (including
/// one the transaction's own export moved) is put back by compare-and-swap.
/// A ref found at its prior value counts as restored. So a failed record
/// leaves git and the store as they were, and says so. Only when the restore
/// fails too is the error marked `PARTIAL`: git is then ahead of the store's
/// record, and the caller must retry this same record (it is idempotent and
/// re-reads every value) before anything imports. The caller holds the store
/// lock throughout.
pub(crate) fn record_with_rollback(
    jj: &JjEnv,
    repo: &Path,
    store: &Path,
    git_writes: &[GitRefWrite],
    record: StoreRecord<'_>,
    description: &str,
) -> Result<RecordOutcome, String> {
    let pre_writes: Vec<&GitRefWrite> = git_writes.iter().filter(|w| !w.by_transaction).collect();
    for (done, write) in pre_writes.iter().enumerate() {
        if let Err(error) = cas_git_ref(jj, repo, &write.name, &write.written, &write.prior) {
            return Err(restore_after(jj, repo, &pre_writes[..done], error));
        }
    }
    let moved: Vec<&GitRefWrite> = git_writes.iter().collect();
    let committed = match take_injected_record_failure() {
        Some(error) => Err(crate::OriginRecordError::BeforeCommit(error)),
        None => match record {
            StoreRecord::Origin(records) => {
                crate::record_origin_bookmarks(store, records, description)
            }
            StoreRecord::LocalImport { branch, target } => {
                crate::import_local_bookmark_ref(store, branch, target, description)
            }
            StoreRecord::LocalMove {
                branch,
                expected,
                target,
            } => crate::move_local_bookmark(store, branch, expected, target, description),
        },
    };
    let mut note = None;
    match committed {
        Ok(()) => {}
        Err(crate::OriginRecordError::BeforeCommit(error)) => {
            return Err(restore_after(jj, repo, &moved, error))
        }
        // The commit may have landed: only the settled store says which, and
        // restoring git under a committed view would recreate the very
        // disagreement an import folds into the local bookmarks.
        Err(crate::OriginRecordError::AtCommit(error)) => match settled_record(store, record) {
            Ok(Settled::Targets) => {
                note = Some(format!(
                    "the commit reported an error but the store shows it committed: {error}"
                ))
            }
            Ok(Settled::Priors) => return Err(restore_after(jj, repo, &moved, error)),
            Ok(Settled::Mixed(view)) => {
                return Err(format!(
                    "PARTIAL RECORD: {error}; the store shows {view}, neither the record nor its \
                     prior, so the git refs were left as written. Retry this same record (it is \
                     idempotent) before anything imports"
                ))
            }
            Err(read) => {
                return Err(format!(
                    "PARTIAL RECORD: {error}; the store could not be re-read ({read}), so the git \
                     refs were left as written. Retry this same record (it is idempotent) before \
                     anything imports"
                ))
            }
        },
    }
    // Committed from here on: nothing is restored, and a failure to verify is
    // reported as committed-but-unverified, never as a refusal.
    if let Some(error) = take_injected_verify_failure() {
        return Ok(RecordOutcome::CommittedUnverified { note: error });
    }
    let records = match record {
        StoreRecord::Origin(records) => records,
        StoreRecord::LocalImport { branch, target } => {
            let note = match (
                crate::local_bookmark_targets(store, branch),
                crate::recorded_origin_bookmark(store, branch),
            ) {
                (Ok(local), Ok((None, _))) if local.as_slice() == [target] => None,
                (Ok(local), Ok((recorded, _))) => Some(format!(
                    "`{branch}` was imported at {target}, but the store holds the bookmark at \
                     {} and `{branch}@origin` at {}",
                    if local.is_empty() {
                        "<absent>".to_string()
                    } else {
                        local.join(" and ")
                    },
                    render(&recorded)
                )),
                (Err(read), _) | (_, Err(read)) => Some(format!(
                    "the committed import could not be read back: {read}"
                )),
            };
            if let Some(note) = note {
                return Ok(RecordOutcome::CommittedUnverified { note });
            }
            &[]
        }
        StoreRecord::LocalMove { branch, target, .. } => {
            match crate::local_bookmark_targets(store, branch) {
                Ok(local) if local.as_slice() == [target] => {}
                Ok(local) => {
                    return Ok(RecordOutcome::CommittedUnverified {
                        note: format!(
                            "`{branch}` was moved to {target}, but the store holds it at {}",
                            if local.is_empty() {
                                "<absent>".to_string()
                            } else {
                                local.join(" and ")
                            }
                        ),
                    })
                }
                Err(read) => {
                    return Ok(RecordOutcome::CommittedUnverified {
                        note: format!("the committed move could not be read back: {read}"),
                    })
                }
            }
            &[]
        }
    };
    for record in records {
        match crate::recorded_origin_bookmark(store, &record.branch) {
            Ok((recorded, tracked))
                if recorded == record.target && (recorded.is_none() || tracked) => {}
            Ok((recorded, tracked)) => {
                return Ok(RecordOutcome::CommittedUnverified {
                    note: format!(
                        "origin holds `{}` at {}, but the store recorded `{}@origin` as {}{}",
                        record.branch,
                        render(&record.target),
                        record.branch,
                        render(&recorded),
                        if tracked { "" } else { " (untracked)" }
                    ),
                })
            }
            Err(read) => {
                return Ok(RecordOutcome::CommittedUnverified {
                    note: format!("the committed record could not be read back: {read}"),
                })
            }
        }
    }
    if let Some(note) = note {
        log::warn!("{description}: {note}");
    }
    Ok(RecordOutcome::Committed)
}

/// A record whose jj transaction committed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RecordOutcome {
    Committed,
    /// Committed, but reading it back failed or disagreed. The store did move;
    /// callers report it as done with a warning, never as a refusal.
    CommittedUnverified {
        note: String,
    },
}

/// The stable prefix a record function's error carries when its transaction
/// committed but could not be verified: the store DID record it.
pub const RECORD_COMMITTED_UNVERIFIED: &str = "COMMITTED (unverified)";

/// A record function's answer for callers that read it as done-or-not.
fn committed_or_unverified(outcome: RecordOutcome) -> Result<(), String> {
    match outcome {
        RecordOutcome::Committed => Ok(()),
        RecordOutcome::CommittedUnverified { note } => {
            Err(format!("{RECORD_COMMITTED_UNVERIFIED}: {note}"))
        }
    }
}

enum Settled {
    Targets,
    Priors,
    Mixed(String),
}

/// Where the store settled after an ambiguous commit; see [`settled_records`].
/// An imported bookmark's prior is absence.
fn settled_record(store: &Path, record: StoreRecord<'_>) -> Result<Settled, String> {
    match record {
        StoreRecord::Origin(records) => settled_records(store, records),
        StoreRecord::LocalImport { branch, target } => {
            let local = crate::local_bookmark_targets(store, branch)?;
            Ok(if local.as_slice() == [target] {
                Settled::Targets
            } else if local.is_empty() {
                Settled::Priors
            } else {
                Settled::Mixed(format!("`{branch}` at {}", local.join(" and ")))
            })
        }
        StoreRecord::LocalMove {
            branch,
            expected,
            target,
        } => {
            let local = crate::local_bookmark_targets(store, branch)?;
            Ok(if local.as_slice() == [target] {
                Settled::Targets
            } else if local.as_slice() == [expected] {
                Settled::Priors
            } else {
                Settled::Mixed(format!("`{branch}` at {}", local.join(" and ")))
            })
        }
    }
}

/// Where the store settled after an ambiguous commit: every record (and its
/// local bookmark, when the record advances it) at its target, at its prior,
/// or a mixture.
fn settled_records(store: &Path, records: &[crate::OriginRecord]) -> Result<Settled, String> {
    let (mut at_target, mut at_prior, mut views) = (true, true, Vec::new());
    for record in records {
        let (recorded, _) = crate::recorded_origin_bookmark(store, &record.branch)?;
        let local = match record.advance_local_from {
            Some(_) => Some(crate::local_bookmark_targets(store, &record.branch)?),
            None => None,
        };
        let local_at = |want: &Option<String>| match (&local, want) {
            (None, _) => true,
            (Some(local), Some(want)) => local.as_slice() == std::slice::from_ref(want),
            (Some(local), None) => local.is_empty(),
        };
        let local_at_prior = match (&local, &record.advance_local_from) {
            (Some(local), Some(prior)) => {
                let mut prior = prior.clone();
                prior.sort();
                prior.dedup();
                *local == prior
            }
            _ => true,
        };
        at_target &= recorded == record.target && local_at(&record.target);
        at_prior &= recorded == record.expected && local_at_prior;
        views.push(format!(
            "`{}@origin` at {}{}",
            record.branch,
            render(&recorded),
            local
                .map(|local| format!(" and the bookmark at {}", local.join(" and ")))
                .unwrap_or_default()
        ));
    }
    Ok(if at_target {
        Settled::Targets
    } else if at_prior {
        Settled::Priors
    } else {
        Settled::Mixed(views.join(", "))
    })
}

/// Move `name` from exactly `prior` to `written` (`None` deletes; a `None`
/// prior means it must not exist), within the store's packed-refs patience.
fn cas_git_ref(
    jj: &JjEnv,
    repo: &Path,
    name: &str,
    written: &Option<String>,
    prior: &Option<String>,
) -> Result<(), String> {
    super::packed_refs::with_packed_refs_patience_for(
        jj,
        PackedRefs::Checkout(repo),
        "git update-ref (record)",
        || {
            match (written, prior) {
                (Some(written), prior) => run_git(
                    jj,
                    repo,
                    &["update-ref", name, written, prior.as_deref().unwrap_or("")],
                    "git update-ref (record)",
                ),
                (None, Some(prior)) => run_git(
                    jj,
                    repo,
                    &["update-ref", "-d", name, prior],
                    "git update-ref -d (record)",
                ),
                (None, None) => Ok(String::new()),
            }
            .map(|_| ())
        },
    )
}

/// Put back git refs a failed record moved, and say truthfully what is left.
fn restore_after(jj: &JjEnv, repo: &Path, moved: &[&GitRefWrite], error: String) -> String {
    let mut stuck = Vec::new();
    for write in moved.iter().rev() {
        let restored = match git_ref(jj, repo, &write.name) {
            Ok(current) if current == write.prior => Ok(()),
            Ok(current) if current == write.written => {
                cas_git_ref(jj, repo, &write.name, &write.prior, &write.written)
            }
            Ok(current) => Err(format!(
                "it is at {}, neither the written {} nor the prior {}",
                render(&current),
                render(&write.written),
                render(&write.prior)
            )),
            Err(read) => Err(read),
        };
        if let Err(why) = restored {
            stuck.push(format!("{} ({why})", write.name));
        }
    }
    if stuck.is_empty() {
        format!("{error}; the git refs it had moved were restored, so nothing is recorded")
    } else {
        format!(
            "PARTIAL RECORD: {error}; restoring {} failed, so git is ahead of the store's record. \
             Retry this same record (it is idempotent) before anything imports",
            stuck.join(", ")
        )
    }
}

/// Record what origin was just observed to hold for `branch` (fetched into the
/// backing repository, e.g. under `refs/cairn/origin-observed/`) as the
/// store's tracked `<branch>@origin`, without importing and without touching
/// the local bookmark, which must be exactly `local_expected`. Local only, no
/// network: run it under the store lock. The tracking ref moves by
/// compare-and-swap from the value read here.
pub fn record_origin_observation(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    observed: &str,
    local_expected: &str,
) -> Result<(), String> {
    let repo = backing_checkout(store)?;
    let local = crate::local_bookmark_targets(store, branch)?;
    if local.as_slice() != [local_expected] {
        return Err(format!(
            "refusing to record origin's `{branch}`: the store bookmark is {}, not the expected \
             {local_expected}",
            if local.is_empty() {
                "<absent>".to_string()
            } else {
                local.join(" and ")
            }
        ));
    }
    run_git(
        jj,
        &repo,
        &["cat-file", "-e", &format!("{observed}^{{commit}}")],
        "git cat-file -e (origin observation)",
    )
    .map_err(|error| {
        format!("origin's observed {observed} is not in the backing repository: {error}")
    })?;
    let (recorded, _) = crate::recorded_origin_bookmark(store, branch)?;
    let tracking = git_ref(jj, &repo, &format!("refs/remotes/origin/{branch}"))?;
    record_with_rollback(
        jj,
        &repo,
        store,
        &[GitRefWrite {
            name: format!("refs/remotes/origin/{branch}"),
            prior: tracking,
            written: Some(observed.to_string()),
            by_transaction: false,
        }],
        StoreRecord::Origin(&[crate::OriginRecord {
            branch: branch.to_string(),
            expected: recorded,
            target: Some(observed.to_string()),
            advance_local_from: None,
        }]),
        "record origin's observed head",
    )
    .and_then(committed_or_unverified)
}

fn judge_record(
    jj: &JjEnv,
    store: &Path,
    repo: &Path,
    accepted: &AcceptedRef,
) -> Result<RecordStep, String> {
    let AcceptedRef {
        branch,
        expected_old,
        commit,
    } = accepted;
    let tracking = git_ref(jj, repo, &format!("refs/remotes/origin/{branch}"))?;
    let (recorded, _) = crate::recorded_origin_bookmark(store, branch)?;
    let Some(commit) = commit else {
        return judge_retire_record(store, branch, expected_old, tracking, recorded);
    };
    if tracking.as_ref() == Some(commit) && recorded.as_ref() == Some(commit) {
        return Ok(RecordStep::Done);
    }
    for view in [&tracking, &recorded].into_iter().flatten() {
        if view != commit && git_is_ancestor(jj, repo, commit, view) {
            return Ok(RecordStep::Superseded { by: view.clone() });
        }
    }
    if tracking.is_none() && expected_old.is_some() {
        return Ok(RecordStep::Superseded {
            by: "<retired tracking ref>".into(),
        });
    }
    let admissible = |view: &Option<String>| match view {
        None => true,
        Some(view) => {
            view == commit
                || Some(view) == expected_old.as_ref()
                || git_is_ancestor(jj, repo, view, commit)
        }
    };
    for (name, view) in [("tracking ref", &tracking), ("recorded copy", &recorded)] {
        if !admissible(view) {
            return Err(format!(
                "refusing to record `{branch}@origin` at {commit}: its {name} is {}, an intervening \
                 observation that is neither the expected {} nor older than the accepted commit",
                view.as_deref().unwrap_or("<absent>"),
                expected_old.as_deref().unwrap_or("<absent>")
            ));
        }
    }
    let local = crate::local_bookmark_targets(store, branch)?;
    if local.as_slice() != std::slice::from_ref(commit) {
        return Err(format!(
            "refusing to record `{branch}@origin` at {commit}: the store bookmark is {}, not the \
             accepted commit; move it first so the import has nothing to fold into it",
            if local.is_empty() {
                "<absent>".to_string()
            } else {
                local.join(" and ")
            }
        ));
    }
    Ok(RecordStep::Write { tracking, recorded })
}

/// Recording an accepted deletion. Every view must still be the expected old
/// commit or already gone; a branch recreated since (a local bookmark, or a
/// tracking or recorded copy at another commit) belongs to whoever recreated
/// it, so the record refuses and writes nothing.
fn judge_retire_record(
    store: &Path,
    branch: &str,
    expected_old: &Option<String>,
    tracking: Option<String>,
    recorded: Option<String>,
) -> Result<RecordStep, String> {
    for (name, view) in [("tracking ref", &tracking), ("recorded copy", &recorded)] {
        if view.is_some() && view != expected_old {
            return Err(format!(
                "refusing to record the deletion of `{branch}@origin`: its {name} is {}, not the \
                 retired {}; the branch was recreated, and is left as it is",
                render(view),
                render(expected_old)
            ));
        }
    }
    let local = crate::local_bookmark_targets(store, branch)?;
    if !local.is_empty() {
        return Err(format!(
            "refusing to record the deletion of `{branch}@origin`: the store bookmark exists \
             again at {}; it is left as it is",
            local.join(" and ")
        ));
    }
    if tracking.is_none() && recorded.is_none() {
        return Ok(RecordStep::Done);
    }
    Ok(RecordStep::Write { tracking, recorded })
}

pub(crate) fn git_ref(jj: &JjEnv, repo: &Path, name: &str) -> Result<Option<String>, String> {
    let output = jj.command_output(
        cairn_platform::env::git()
            .args([
                "rev-parse",
                "--verify",
                "--quiet",
                &format!("{name}^{{commit}}"),
            ])
            .current_dir(repo),
        JJ_DEFAULT_TIMEOUT,
        "git rev-parse (leased push record)",
    )?;
    let commit = String::from_utf8_lossy(&output.stdout).trim().to_string();
    Ok((output.status.success() && !commit.is_empty()).then_some(commit))
}

/// [`readback_leased_push`] then [`record_leased_push`], for a caller holding
/// the store lock across both. Idempotent.
pub fn confirm_leased_push(jj: &JjEnv, store: &Path, heads: &AcceptedHeads) -> Result<(), String> {
    readback_leased_push(jj, store, heads)?;
    record_leased_push(jj, store, heads)
}

// ── Composed entry points (caller holds the store lock throughout) ──────────

/// Publish a landing whose store bookmarks already name `landing`: source and
/// target in one atomic, exactly leased push, then confirm and record.
pub fn publish_landing_atomic(
    jj: &JjEnv,
    store: &Path,
    landing: &LandingPublication,
) -> Result<LeasedPush, LeasedPushError> {
    if landing.remote_rewrite.is_some() {
        return Err(LeasedPushError::Precondition(
            "a rewrite of origin's target is published only through \
             publish_landing_atomic_unrecorded, which knows the prepared target"
                .into(),
        ));
    }
    push_refs_leased(jj, store, &landing.updates())
}

/// Fast-forward one bookmark already moved to `new` on origin from exactly
/// `expected_old`, then confirm and record.
pub fn push_bookmark_expecting(
    jj: &JjEnv,
    store: &Path,
    bookmark: &str,
    expected_old: &str,
    new: &str,
) -> Result<LeasedPush, LeasedPushError> {
    push_refs_leased(
        jj,
        store,
        &[LeasedRefUpdate {
            branch: bookmark.to_string(),
            expected_old: Some(expected_old.to_string()),
            new: Some(new.to_string()),
            role: LeasedRefRole::Target(TargetProof::Descends),
        }],
    )
}

/// The composed leased push for bookmarks already moved to their new commits.
/// A single update is sent without `--atomic` (one ref is one transaction, and
/// a receiver without the capability can still take it).
pub fn push_refs_leased(
    jj: &JjEnv,
    store: &Path,
    updates: &[LeasedRefUpdate],
) -> Result<LeasedPush, LeasedPushError> {
    let updates: Vec<(LeasedRefUpdate, LocalExpectation)> = updates
        .iter()
        .map(|update| (update.clone(), LocalExpectation::AtNew))
        .collect();
    let heads = send_leased(jj, store, &updates, None)?;
    Ok(match confirm_leased_push(jj, store, &heads) {
        Ok(()) => LeasedPush::Accepted(heads),
        Err(error) => {
            log::error!(
                "leased push: origin accepted {:?} but confirmation failed; the publication stands \
                 and must be confirmed again: {error}",
                heads.refs
            );
            LeasedPush::AcceptedUnconfirmed { heads, error }
        }
    })
}

/// What [`push_release_tag`] found or did on origin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseTag {
    /// Origin did not have the tag, and now has it at the commit.
    Pushed,
    /// Origin already had the tag at exactly the commit: nothing was sent.
    AlreadyThere,
}

/// Publish the annotated release tag `tag` at `commit` to origin under the
/// lease "must not exist". A tag origin already holds at `commit` is a no-op,
/// and one at any other commit is refused: a release tag never moves.
///
/// The annotated tag object is made once in the store's backing checkout
/// (`refs/tags/<tag>`, as a fetch of origin's tags would also write) and
/// reused by a retry, so every retry pushes the same object. The push goes to
/// origin's push URL, as the branch pushes here do.
pub fn push_release_tag(
    jj: &JjEnv,
    store: &Path,
    tag: &str,
    commit: &str,
    message: &str,
) -> Result<ReleaseTag, String> {
    let repo = backing_checkout(store)?;
    let url = run_git(
        jj,
        &repo,
        &["remote", "get-url", "--push", "origin"],
        "git remote get-url --push origin",
    )?;
    let full = format!("refs/tags/{tag}");
    let refuse_moved = |held: &str| {
        format!("origin's {tag} names {held}, not {commit}: a release tag never moves")
    };
    match origin_tag_commit(jj, &repo, &url, &full)? {
        Some(held) if held == commit => return Ok(ReleaseTag::AlreadyThere),
        Some(held) => return Err(refuse_moved(&held)),
        None => {}
    }
    let local = jj.command_output(
        cairn_platform::env::git()
            .args([
                "rev-parse",
                "--verify",
                "--quiet",
                &format!("{full}^{{commit}}"),
            ])
            .current_dir(&repo),
        JJ_DEFAULT_TIMEOUT,
        "git rev-parse (release tag)",
    )?;
    let local = String::from_utf8_lossy(&local.stdout).trim().to_string();
    if local.is_empty() {
        run_git(
            jj,
            &repo,
            &[
                "-c",
                "user.name=Cairn",
                "-c",
                "user.email=cairn@local.invalid",
                "tag",
                "--annotate",
                "--message",
                message,
                tag,
                commit,
            ],
            "git tag (release tag)",
        )?;
    } else if local != commit {
        return Err(format!(
            "the store's own {tag} names {local}, not {commit}: a release tag never moves"
        ));
    }
    let output = jj.command_output(
        cairn_platform::env::git()
            .env("GIT_TERMINAL_PROMPT", "0")
            .args([
                "push",
                "--porcelain",
                "--no-verify",
                &format!("--force-with-lease={full}:"),
                &url,
                &format!("{full}:{full}"),
            ])
            .current_dir(&repo),
        JJ_NETWORK_TIMEOUT,
        "git push (release tag)",
    );
    let error = match output {
        Ok(output)
            if output.status.success()
                && parse_porcelain(&String::from_utf8_lossy(&output.stdout))
                    .iter()
                    .any(|status| status.dst == full && status.accepted()) =>
        {
            return Ok(ReleaseTag::Pushed)
        }
        Ok(output) => String::from_utf8_lossy(&output.stderr).trim().to_string(),
        Err(error) => error,
    };
    // The push's outcome is unknown or refused: origin's tag decides.
    match origin_tag_commit(jj, &repo, &url, &full)? {
        Some(held) if held == commit => Ok(ReleaseTag::Pushed),
        Some(held) => Err(refuse_moved(&held)),
        None => Err(format!("pushing {tag} to origin failed: {error}")),
    }
}

pub fn read_release_tag(
    jj: &JjEnv,
    store: &Path,
    tag: &str,
    commit: &str,
) -> Result<Vec<u8>, String> {
    let repo = backing_checkout(store)?;
    let full = format!("refs/tags/{tag}");
    let url = run_git(
        jj,
        &repo,
        &["remote", "get-url", "--push", "origin"],
        "git remote get-url --push origin",
    )?;
    let listing = origin_tag_listing(jj, &repo, &url, &full)?;
    let origin = listing
        .lines()
        .filter_map(|line| line.split_once('\t'))
        .find_map(|(oid, name)| (name == full).then_some(oid))
        .ok_or_else(|| format!("origin does not hold {full}"))?;
    let probe = jj.command_output(
        cairn_platform::env::git()
            .args(["show-ref", "--exists", &full])
            .current_dir(&repo),
        JJ_DEFAULT_TIMEOUT,
        "git show-ref (release tag)",
    )?;
    match probe.status.code() {
        Some(0) => {}
        Some(2) => {
            let output = jj.command_output(
                cairn_platform::env::git()
                    .env("GIT_TERMINAL_PROMPT", "0")
                    .args(["fetch", "--no-tags", &url, &format!("+{full}:{full}")])
                    .current_dir(&repo),
                JJ_NETWORK_TIMEOUT,
                "git fetch (release tag)",
            )?;
            if !output.status.success() {
                return Err(format!(
                    "fetching {full} from origin: {}",
                    String::from_utf8_lossy(&output.stderr).trim()
                ));
            }
        }
        _ => {
            return Err(format!(
                "could not probe {full}: {}",
                String::from_utf8_lossy(&probe.stderr).trim()
            ))
        }
    }
    let oid = run_git(
        jj,
        &repo,
        &["rev-parse", "--verify", &full],
        "resolve release tag",
    )?;
    if run_git(jj, &repo, &["cat-file", "-t", &oid], "release tag type")? != "tag" {
        return Err(format!("{full} is not an annotated tag"));
    }
    let peeled = run_git(
        jj,
        &repo,
        &["rev-parse", "--verify", &format!("{oid}^{{}}")],
        "peel release tag",
    )?;
    if peeled != commit {
        return Err(format!("{full} names {peeled}, not {commit}"));
    }
    if oid != origin {
        return Err(format!("local {full} is {oid}, but origin holds {origin}"));
    }
    let object = jj.command_output(
        cairn_platform::env::git()
            .args(["cat-file", "tag", &oid])
            .current_dir(&repo),
        JJ_DEFAULT_TIMEOUT,
        "git cat-file (release tag)",
    )?;
    if !object.status.success() {
        return Err(format!(
            "could not read {full}: {}",
            String::from_utf8_lossy(&object.stderr).trim()
        ));
    }
    Ok(object.stdout)
}

/// The commit origin's `full` tag ref names, peeled through an annotated tag.
fn origin_tag_commit(
    jj: &JjEnv,
    repo: &Path,
    url: &str,
    full: &str,
) -> Result<Option<String>, String> {
    Ok(peeled_tag_commit(
        &origin_tag_listing(jj, repo, url, full)?,
        full,
    ))
}

fn origin_tag_listing(jj: &JjEnv, repo: &Path, url: &str, full: &str) -> Result<String, String> {
    let output = jj.command_output(
        cairn_platform::env::git()
            .env("GIT_TERMINAL_PROMPT", "0")
            .args(["ls-remote", url, full, &format!("{full}^{{}}")])
            .current_dir(repo),
        JJ_NETWORK_TIMEOUT,
        "git ls-remote (release tag)",
    )?;
    if !output.status.success() {
        return Err(format!(
            "ls-remote could not reach origin: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    String::from_utf8(output.stdout).map_err(|error| format!("invalid origin tag listing: {error}"))
}

/// From `ls-remote` lines for `full` and `full^{}`: the peeled commit of an
/// annotated tag, else the lightweight tag's own target.
fn peeled_tag_commit(listing: &str, full: &str) -> Option<String> {
    let peeled = format!("{full}^{{}}");
    let mut direct = None;
    for line in listing.lines() {
        let Some((object, name)) = line.split_once('\t') else {
            continue;
        };
        let (object, name) = (object.trim(), name.trim());
        if name == peeled {
            return Some(object.to_string());
        }
        if name == full {
            direct = Some(object.to_string());
        }
    }
    direct
}

// ── Preconditions (read-only) ───────────────────────────────────────────────

fn check_preconditions(
    jj: &JjEnv,
    store: &Path,
    repo: &Path,
    updates: &[(LeasedRefUpdate, LocalExpectation)],
) -> Result<(), String> {
    if updates.is_empty() {
        return Err("no refs to publish".into());
    }
    let mut seen = std::collections::HashSet::new();
    for (update, local) in updates {
        if update.branch.is_empty() || !seen.insert(update.branch.as_str()) {
            return Err(format!(
                "branch `{}` is empty or named twice",
                update.branch
            ));
        }
        match (&update.role, &update.new, &update.expected_old) {
            (LeasedRefRole::Retire, None, Some(_)) => {}
            (LeasedRefRole::Retire, _, _) => {
                return Err(format!(
                    "retiring `{}` needs no new commit and an exact expected old one",
                    update.branch
                ))
            }
            (_, None, _) => {
                return Err(format!(
                    "`{}` has no commit to publish; only a retirement deletes",
                    update.branch
                ))
            }
            _ => {}
        }
        let local_commit = match local {
            LocalExpectation::At(commit) => Some(commit),
            LocalExpectation::AtNew => None,
        };
        for commit in update
            .new
            .iter()
            .chain(update.expected_old.iter())
            .chain(local_commit)
        {
            if commit.len() < 40 || !commit.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err(format!(
                    "`{}`: `{commit}` is not a full commit id; a lease must be exact",
                    update.branch
                ));
            }
        }
        let Some(new) = update.new.as_deref() else {
            // A retirement: the store's bookmark must already be gone, so this
            // store cannot recreate the branch behind the deletion.
            let local = crate::local_bookmark_targets(store, &update.branch)?;
            if !local.is_empty() || local_commit.is_some() {
                return Err(format!(
                    "the store bookmark `{}` still exists at {}; delete it before retiring \
                     origin's copy",
                    update.branch,
                    local.join(" and ")
                ));
            }
            continue;
        };
        // Read-only, like the rest of the send. The push names `new` by id, so
        // the backing checkout's `refs/heads/<branch>` is never what is sent and
        // its export is not this phase's to verify or repair; only the store's
        // bookmark and the object itself are.
        let expected = local_commit.map_or(new, String::as_str);
        let targets = crate::local_bookmark_targets(store, &update.branch)?;
        if targets.len() != 1 || targets[0] != expected {
            let found = if targets.is_empty() {
                "<absent>".to_string()
            } else {
                targets.join(" and ")
            };
            return Err(match local {
                LocalExpectation::AtNew => format!(
                    "the store bookmark `{}` is {found}, not the {new} to publish",
                    update.branch
                ),
                LocalExpectation::At(_) => format!(
                    "the store bookmark `{}` is {found}, not the {expected} this publication was \
                     prepared from",
                    update.branch
                ),
            });
        }
        run_git(
            jj,
            repo,
            &["cat-file", "-e", &format!("{new}^{{commit}}")],
            "git cat-file -e (leased push object)",
        )
        .map_err(|error| {
            format!(
                "`{}`: the commit {new} to publish is not in the backing repository: {error}",
                update.branch
            )
        })?;
        if let LeasedRefRole::Target(proof) = &update.role {
            let Some(remote) = update.expected_old.as_deref() else {
                return Err(format!(
                    "target `{}` has no expected old commit to fast-forward from",
                    update.branch
                ));
            };
            // The landing is proven against the target it was prepared on: the
            // store's, when that is named, else origin's (the same commit for a
            // caller whose bookmark already moved to the landing).
            let prepared = match local {
                LocalExpectation::At(commit) => commit.as_str(),
                LocalExpectation::AtNew => remote,
            };
            prove_target(jj, repo, &update.branch, prepared, new, proof)?;
        }
    }
    Ok(())
}

fn prove_target(
    jj: &JjEnv,
    repo: &Path,
    branch: &str,
    old: &str,
    new: &str,
    proof: &TargetProof,
) -> Result<(), String> {
    match proof {
        TargetProof::Descends => {
            if !git_is_ancestor(jj, repo, old, new) {
                return Err(format!(
                    "`{new}` does not descend from `{branch}`'s expected {old}; that is not a \
                     fast-forward"
                ));
            }
        }
        TargetProof::SquashOnto { tree } => {
            let parents = run_git(
                jj,
                repo,
                &["rev-list", "--parents", "-n", "1", new],
                "git rev-list --parents",
            )?;
            let parents: Vec<&str> = parents.split_whitespace().skip(1).collect();
            if parents != [old] {
                return Err(format!(
                    "the squash landing {new} has parents {parents:?}, not exactly `{branch}`'s \
                     validated {old}"
                ));
            }
            let actual = run_git(
                jj,
                repo,
                &["rev-parse", &format!("{new}^{{tree}}")],
                "git rev-parse tree",
            )?;
            if actual != *tree {
                return Err(format!(
                    "the squash landing {new} carries tree {actual}, not the validated {tree}"
                ));
            }
        }
    }
    Ok(())
}

// ── Helpers ─────────────────────────────────────────────────────────────────

fn backing_checkout(store: &Path) -> Result<PathBuf, String> {
    super::export::resolve_backing_checkout(store)
        .ok_or_else(|| format!("no backing git checkout resolved for {}", store.display()))
}

fn holds_every_head(observed: &HashMap<String, String>, heads: &AcceptedHeads) -> bool {
    heads
        .refs
        .iter()
        .all(|accepted| observed.get(&accepted.branch) == accepted.commit.as_ref())
}

/// Origin's current commit for each head's branch (absent branches omitted).
/// A network read; writes nothing.
fn observe_origin_heads(
    jj: &JjEnv,
    repo: &Path,
    heads: &AcceptedHeads,
) -> Result<HashMap<String, String>, String> {
    let branches: Vec<&str> = heads
        .refs
        .iter()
        .map(|accepted| accepted.branch.as_str())
        .collect();
    // Read the same endpoint that receives the push, including repositories
    // whose origin has a distinct push URL.
    let url = run_git(
        jj,
        repo,
        &["remote", "get-url", "--push", "origin"],
        "git remote get-url --push origin",
    )?;
    let mut args = vec!["ls-remote".to_string(), "--heads".into(), url];
    args.extend(branches.iter().map(|branch| format!("refs/heads/{branch}")));
    let output = jj.command_output(
        cairn_platform::env::git()
            .env("GIT_TERMINAL_PROMPT", "0")
            .args(&args)
            .current_dir(repo),
        JJ_NETWORK_TIMEOUT,
        "git ls-remote (leased push)",
    )?;
    if !output.status.success() {
        return Err(format!(
            "ls-remote could not reach origin: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| {
            let (commit, name) = line.split_once('\t')?;
            let branch = name.trim().strip_prefix("refs/heads/")?;
            branches
                .contains(&branch)
                .then(|| (branch.to_string(), commit.trim().to_string()))
        })
        .collect())
}

fn run_git(jj: &JjEnv, repo: &Path, args: &[&str], ctx: &str) -> Result<String, String> {
    let output = jj.command_output(
        cairn_platform::env::git().args(args).current_dir(repo),
        JJ_DEFAULT_TIMEOUT,
        ctx,
    )?;
    if !output.status.success() {
        return Err(format!(
            "{ctx}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

/// One `git push --porcelain` ref line: `<flag>\t<src>:<dst>\t<summary>`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PorcelainStatus {
    flag: char,
    dst: String,
    summary: String,
}

impl PorcelainStatus {
    /// Fast-forward, forced, new, or already up to date: origin holds `new`.
    /// Fast-forward, forced, new, deleted, or already up to date.
    fn accepted(&self) -> bool {
        matches!(self.flag, ' ' | '+' | '*' | '-' | '=')
    }
}

fn parse_porcelain(stdout: &str) -> Vec<PorcelainStatus> {
    stdout
        .lines()
        .filter_map(|line| {
            let mut fields = line.splitn(3, '\t');
            let flag = fields.next()?;
            let refspec = fields.next()?;
            let summary = fields.next().unwrap_or("");
            let mut chars = flag.chars();
            let flag = chars.next()?;
            if chars.next().is_some() {
                return None;
            }
            let (_, dst) = refspec.split_once(':')?;
            Some(PorcelainStatus {
                flag,
                dst: dst.to_string(),
                summary: summary.trim().to_string(),
            })
        })
        .collect()
}

#[cfg(test)]
static INJECTED_CONFIRMATION_FAILURE: std::sync::Mutex<Option<String>> =
    std::sync::Mutex::new(None);

/// Fail the next read-back with `error`, after origin has accepted.
#[cfg(test)]
pub(crate) fn fail_next_confirmation(error: &str) {
    *INJECTED_CONFIRMATION_FAILURE.lock().unwrap() = Some(error.to_string());
}

#[cfg(test)]
fn take_injected_confirmation_failure() -> Option<String> {
    INJECTED_CONFIRMATION_FAILURE.lock().unwrap().take()
}

#[cfg(not(test))]
fn take_injected_confirmation_failure() -> Option<String> {
    None
}

#[cfg(test)]
static INJECTED_RECORD_FAILURE: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

/// Fail the next record's jj transaction with `error`, after its git refs
/// have moved: the window between the two stores.
#[cfg(test)]
pub(crate) fn fail_next_record_transaction(error: &str) {
    *INJECTED_RECORD_FAILURE.lock().unwrap() = Some(error.to_string());
}

#[cfg(test)]
fn take_injected_record_failure() -> Option<String> {
    INJECTED_RECORD_FAILURE.lock().unwrap().take()
}

#[cfg(not(test))]
fn take_injected_record_failure() -> Option<String> {
    None
}

#[cfg(test)]
static INJECTED_VERIFY_FAILURE: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

#[cfg(test)]
fn take_injected_verify_failure() -> Option<String> {
    INJECTED_VERIFY_FAILURE.lock().unwrap().take()
}

#[cfg(not(test))]
fn take_injected_verify_failure() -> Option<String> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jj::testing::{git, git_stdout, init_project, jj_bin, push_bookmark_to_origin};
    use tempfile::TempDir;

    #[test]
    fn a_release_tag_reads_as_its_peeled_commit() {
        let full = "refs/tags/v1.2.3";
        let annotated = "aaaa\trefs/tags/v1.2.3\nbbbb\trefs/tags/v1.2.3^{}\n";
        assert_eq!(peeled_tag_commit(annotated, full).as_deref(), Some("bbbb"));
        let lightweight = "cccc\trefs/tags/v1.2.3\n";
        assert_eq!(
            peeled_tag_commit(lightweight, full).as_deref(),
            Some("cccc")
        );
        assert_eq!(peeled_tag_commit("", full), None);
        assert_eq!(peeled_tag_commit("dddd\trefs/tags/v1.2.30\n", full), None);
    }

    #[test]
    fn porcelain_lines_parse_into_flag_ref_and_summary() {
        let parsed = parse_porcelain(
            "To ../origin.git\n!\tabc:refs/heads/main\t[rejected] (stale info)\n=\tabc:refs/heads/src\t[up to date]\n \tabc:refs/heads/x\te6..82\nDone\n",
        );
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].flag, '!');
        assert_eq!(parsed[0].dst, "refs/heads/main");
        assert!(parsed[0].summary.contains("stale info"));
        assert!(parsed[1].accepted() && parsed[2].accepted());
    }

    #[test]
    fn credential_refusal_with_unchanged_origin_is_definitely_not_landed() {
        let heads = AcceptedHeads {
            refs: vec![
                AcceptedRef {
                    branch: "main".into(),
                    expected_old: Some("old".into()),
                    commit: Some("landing".into()),
                },
                AcceptedRef {
                    branch: "source".into(),
                    expected_old: Some("source-old".into()),
                    commit: Some("landing".into()),
                },
            ],
        };
        let unchanged = HashMap::from([
            ("main".into(), "old".into()),
            ("source".into(), "source-old".into()),
        ]);
        for stderr in [
            "fatal: could not read Username for 'https://github.com': Device not configured",
            "fatal: Authentication failed for 'https://github.com/org/repo'",
        ] {
            let error = settle_exited_push(
                heads.clone(),
                format!("git push exited 128 without reporting every ref: {stderr}"),
                stderr,
                Ok(unchanged.clone()),
            )
            .unwrap_err();
            assert!(
                matches!(error, LeasedPushError::CredentialUnavailable(_)),
                "{error}"
            );
        }
        let credential = "could not read Username";
        assert!(matches!(
            settle_exited_push(
                heads.clone(),
                "exit".into(),
                credential,
                Err("offline".into())
            ),
            Err(LeasedPushError::Unknown(_))
        ));
        let mut moved = unchanged.clone();
        moved.insert("main".into(), "other".into());
        assert!(matches!(
            settle_exited_push(heads.clone(), "exit".into(), credential, Ok(moved)),
            Err(LeasedPushError::Unknown(_))
        ));
        assert!(matches!(
            settle_exited_push(
                heads.clone(),
                "exit".into(),
                "connection lost",
                Ok(unchanged)
            ),
            Err(LeasedPushError::Unknown(_))
        ));
        let landed = HashMap::from([
            ("main".into(), "landing".into()),
            ("source".into(), "landing".into()),
        ]);
        assert_eq!(
            settle_exited_push(heads.clone(), "exit".into(), credential, Ok(landed)),
            Ok(heads)
        );
    }

    #[test]
    fn missing_objects_with_unchanged_origin_is_transient_and_resent_with_a_full_pack() {
        let target = LeasedRefUpdate {
            branch: "main".into(),
            expected_old: Some("old".into()),
            new: Some("landing".into()),
            role: LeasedRefRole::Target(TargetProof::Descends),
        };
        let source = LeasedRefUpdate {
            branch: "source".into(),
            expected_old: Some("source-old".into()),
            new: Some("landing".into()),
            role: LeasedRefRole::Source,
        };
        let updates = [&target, &source];
        let statuses = parse_porcelain(
            "To https://github.com/org/repo\n\
             !\tlanding:refs/heads/main\t[remote rejected] (missing necessary objects)\n\
             !\tlanding:refs/heads/source\t[remote rejected] (atomic push failed)\nDone\n",
        );
        let rejections: Vec<&PorcelainStatus> = statuses.iter().collect();
        let stderr = "error: failed to push some refs to 'https://github.com/org/repo'";
        let unchanged = HashMap::from([
            ("main".into(), "old".into()),
            ("source".into(), "source-old".into()),
        ]);

        let error =
            judge_rejection(&updates, &rejections, stderr, Some(unchanged.clone())).unwrap_err();
        let LeasedPushError::MissingObjects(reason) = &error else {
            panic!("expected a transient refusal, got {error:?}");
        };
        assert!(reason.contains("refs/heads/main [remote rejected] (missing necessary objects)"));
        assert!(!reason.contains("atomic push failed"));
        let message = error.to_string();
        assert!(message.contains("not repository corruption"), "{message}");
        assert!(message.contains("Origin is unchanged"), "{message}");
        assert!(message.contains("retry the merge"), "{message}");

        // Without proof that origin is unchanged it is not resent.
        assert!(matches!(
            judge_rejection(&updates, &rejections, stderr, None),
            Err(LeasedPushError::Rejected(_))
        ));
        let mut moved = unchanged;
        moved.insert("main".into(), "other".into());
        assert!(matches!(
            judge_rejection(&updates, &rejections, stderr, Some(moved)),
            Err(LeasedPushError::TargetMoved { .. })
        ));

        // The resend keeps every lease and refspec and adds only `--no-thin`.
        let thin = push_args("url", &updates, Pack::Thin);
        let full = push_args("url", &updates, Pack::Full);
        assert!(!thin.iter().any(|arg| arg == "--no-thin"));
        assert_eq!(
            full.iter()
                .filter(|arg| arg.as_str() != "--no-thin")
                .collect::<Vec<_>>(),
            thin.iter().collect::<Vec<_>>()
        );
        assert!(full.iter().any(|arg| arg == "--no-thin"));
        assert!(full
            .iter()
            .any(|arg| arg == "--force-with-lease=refs/heads/main:old"));
    }

    /// A store whose `source` branch is published with real work and then
    /// squashed onto `main` locally: both store bookmarks name the landing,
    /// origin still holds the pre-landing values.
    struct Landing {
        _home: TempDir,
        project: TempDir,
        origin: TempDir,
        _workspaces: TempDir,
        jj: JjEnv,
        store: PathBuf,
        source: String,
        source_old: String,
        target_old: String,
        landing: String,
        tree: String,
    }

    impl Landing {
        fn publication(&self) -> LandingPublication {
            LandingPublication {
                source_branch: self.source.clone(),
                source_expected_old: Some(self.source_old.clone()),
                target_branch: "main".into(),
                target_expected_old: self.target_old.clone(),
                landing: self.landing.clone(),
                proof: TargetProof::SquashOnto {
                    tree: self.tree.clone(),
                },
                remote_rewrite: None,
            }
        }

        fn origin_head(&self, branch: &str) -> String {
            git_stdout(
                self.origin.path(),
                &["rev-parse", &format!("refs/heads/{branch}")],
            )
        }

        fn tracking_ref(&self, branch: &str) -> String {
            git_stdout(
                self.project.path(),
                &["rev-parse", &format!("refs/remotes/origin/{branch}")],
            )
        }

        fn set_bookmark(&self, branch: &str, commit: &str) {
            self.jj
                .run(
                    &self.store,
                    &[
                        "bookmark",
                        "set",
                        branch,
                        "-r",
                        commit,
                        "--allow-backwards",
                        "--ignore-working-copy",
                    ],
                    "test: set bookmark",
                )
                .unwrap();
        }

        /// The two-phase shape: the landing commit exists, but the store
        /// bookmarks are back at their pre-landing commits.
        fn unmove_bookmarks(&self) {
            self.set_bookmark("main", &self.target_old);
            self.set_bookmark(&self.source, &self.source_old);
        }

        /// Move origin's `branch` to a new commit on top of it, outside the
        /// store, as another landing would between observation and push.
        fn advance_origin(&self, branch: &str) -> String {
            let old = self.origin_head(branch);
            let tree = git_stdout(
                self.origin.path(),
                &["rev-parse", &format!("{old}^{{tree}}")],
            );
            let moved = git_stdout(
                self.origin.path(),
                &[
                    "-c",
                    "user.name=O",
                    "-c",
                    "user.email=o@e.com",
                    "commit-tree",
                    "-p",
                    &old,
                    "-m",
                    "outside",
                    &tree,
                ],
            );
            git(
                self.origin.path(),
                &["update-ref", &format!("refs/heads/{branch}"), &moved],
            );
            moved
        }
    }

    fn landing_fixture() -> Option<Landing> {
        let bin = jj_bin()?;
        let home = TempDir::new().unwrap();
        let project = TempDir::new().unwrap();
        let origin = TempDir::new().unwrap();
        let workspaces = TempDir::new().unwrap();
        git(origin.path(), &["init", "-q", "--bare", "-b", "main"]);
        init_project(project.path());
        git(
            project.path(),
            &["remote", "add", "origin", &origin.path().to_string_lossy()],
        );
        git(project.path(), &["push", "-q", "origin", "main"]);
        let jj = JjEnv::resolve(&bin, home.path());
        let store = home.path().join("jj-stores").join("landing");
        ensure_project_store(&jj, &store, project.path()).unwrap();
        let source = "agent/cairn-5387-builder-1".to_string();
        let workspace = workspaces.path().join("builder");
        add_workspace(&jj, &store, &workspace, &source, "main", None).unwrap();
        std::fs::write(workspace.join("one.txt"), "one\n").unwrap();
        seal(&jj, &workspace, "first change", None).unwrap();
        std::fs::write(workspace.join("two.txt"), "two\n").unwrap();
        seal(&jj, &workspace, "second change", None).unwrap();
        export_bookmark_advance(&jj, &store, true, &source, "landing fixture").unwrap();
        let _ = track_bookmark(&jj, &store, &source);
        push_bookmark_to_origin(&jj, &store, &source);
        let _ = track_bookmark(&jj, &store, "main");

        let source_old = bookmark_commit(&jj, &store, &source).unwrap();
        let target_old = bookmark_commit(&jj, &store, "main").unwrap();
        squash_branch_onto(&jj, &store, &source, &source_old, "main", "Land the change").unwrap();
        merge_into_bookmark(&jj, &store, "main", &source).unwrap();
        let landing = bookmark_commit(&jj, &store, &source).unwrap();
        assert_eq!(bookmark_commit(&jj, &store, "main"), Some(landing.clone()));
        let tree = git_stdout(
            project.path(),
            &["rev-parse", &format!("{landing}^{{tree}}")],
        );
        Some(Landing {
            _home: home,
            project,
            origin,
            _workspaces: workspaces,
            jj,
            store,
            source,
            source_old,
            target_old,
            landing,
            tree,
        })
    }

    #[test]
    fn release_tag_handoff_preserves_origin_object_on_push_and_retry() {
        use std::io::Write;
        use std::process::Stdio;

        let Some(fx) = landing_fixture() else { return };
        let repo = backing_checkout(&fx.store).unwrap();
        let tag = "v1.2.3";
        let full = "refs/tags/v1.2.3";
        let commit = &fx.landing;
        let push = || {
            push_release_tag(
                &fx.jj,
                &fx.store,
                tag,
                commit,
                "Cairn test\n\nRelease notes",
            )
        };
        let read = || read_release_tag(&fx.jj, &fx.store, tag, commit);
        assert_eq!(push().unwrap(), ReleaseTag::Pushed);
        let origin_oid = git_stdout(fx.origin.path(), &["rev-parse", full]);
        let bytes = read().unwrap();

        git(&repo, &["update-ref", "-d", full]);
        assert_eq!(push().unwrap(), ReleaseTag::AlreadyThere);
        assert_eq!(read().unwrap(), bytes);
        assert_eq!(git_stdout(&repo, &["rev-parse", full]), origin_oid);

        let mut replay = cairn_platform::env::git()
            .args(["mktag"])
            .current_dir(&repo)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        replay.stdin.take().unwrap().write_all(&bytes).unwrap();
        let replay = replay.wait_with_output().unwrap();
        assert!(replay.status.success());
        let oid = String::from_utf8(replay.stdout).unwrap();
        assert_eq!(oid.trim(), origin_oid);
        assert_eq!(
            git_stdout(&repo, &["rev-parse", &format!("{}^{{}}", oid.trim())]),
            *commit
        );

        git(&repo, &["update-ref", full, commit]);
        assert!(read().unwrap_err().contains("not an annotated tag"));
        for target in [&fx.target_old, commit] {
            git(
                &repo,
                &[
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                    "tag",
                    "-fa",
                    tag,
                    "-m",
                    "Different annotation",
                    target,
                ],
            );
            let local_oid = git_stdout(&repo, &["rev-parse", full]);
            let error = read().unwrap_err();
            assert!(
                error.contains(if target == commit {
                    "but origin holds"
                } else {
                    "names"
                }),
                "{error}"
            );
            assert_eq!(git_stdout(&repo, &["rev-parse", full]), local_oid);
        }
    }

    /// Create an empty child of `parent` in the store without moving anything,
    /// and return its commit id.
    fn new_child(fx: &Landing, parent: &str, message: &str) -> String {
        let children = || -> std::collections::HashSet<String> {
            fx.jj
                .run(
                    &fx.store,
                    &[
                        "log",
                        "-r",
                        &format!("children({parent})"),
                        "--no-graph",
                        "-T",
                        "commit_id ++ \"\\n\"",
                        "--ignore-working-copy",
                    ],
                    "test: children",
                )
                .unwrap()
                .lines()
                .map(str::to_string)
                .collect()
        };
        let before = children();
        fx.jj
            .run(
                &fx.store,
                &[
                    "new",
                    "--no-edit",
                    "-r",
                    parent,
                    "-m",
                    message,
                    "--ignore-working-copy",
                ],
                "test: new child",
            )
            .unwrap();
        let added: Vec<String> = children().difference(&before).cloned().collect();
        assert_eq!(added.len(), 1, "{added:?}");
        export_git_preserving_checkout(&fx.jj, &fx.store, true, "test: new child").unwrap();
        added.into_iter().next().unwrap()
    }

    fn tracked_origin(fx: &Landing, branch: &str) -> Option<String> {
        revset_commit_checked(
            &fx.jj,
            &fx.store,
            &format!("tracked_remote_bookmarks(exact:{branch:?}, remote=exact:\"origin\")"),
        )
        .unwrap()
    }

    /// The fixture's source branch is the managed rewrite case: origin holds
    /// the published head `H` (tracked), and the store rewrote the branch to a
    /// commit that does not carry `H`.
    ///
    /// The fixture's squash `L` records `H` and its parent as predecessor
    /// receipts, which already prove `L` supersedes origin's copy. The sends
    /// therefore use a rewrite `R` with no receipts, so only accepted evidence
    /// can account for `H`.
    #[test]
    #[serial_test::serial(jj)]
    fn a_managed_rewrite_publishes_only_on_a_proof_and_never_over_a_moved_origin() {
        let Some(fx) = landing_fixture() else { return };
        // Keep `H` visible, so only evidence can account for it.
        fx.set_bookmark("keep-published-head", &fx.source_old);
        let first = git_stdout(
            fx.project.path(),
            &["rev-parse", &format!("{}^", fx.source_old)],
        );
        assert!(
            origin_copy_is_superseded_with_accepted(
                &fx.jj,
                &fx.store,
                &fx.source,
                &fx.landing,
                &fx.source_old,
                &[],
                REMOTE_REWRITE_PROOF_BUDGET,
            )
            .unwrap(),
            "the squash's predecessor receipts are proof"
        );
        let rewrite = new_child(&fx, &fx.target_old, "rewrite without receipts");
        fx.set_bookmark(&fx.source, &rewrite);
        let send = |accepted: Option<&[AcceptedAdvanceDrops]>| {
            push_managed_branch_unrecorded(
                &fx.jj,
                &fx.store,
                &fx.source,
                Some(&fx.source_old),
                &rewrite,
                accepted,
            )
        };
        assert!(
            matches!(
                send(None).unwrap_err(),
                LeasedPushError::RemoteNotAncestor { .. }
            ),
            "no evidence offered: only fast-forwards"
        );
        assert!(
            matches!(
                send(Some(&[])).unwrap_err(),
                LeasedPushError::RemoteRewriteUnproven { .. }
            ),
            "origin's visible commits are unaccounted"
        );
        let evidence = [AcceptedAdvanceDrops {
            head_after: rewrite.clone(),
            dropped_commit_ids: vec![fx.source_old.clone(), first],
        }];
        let moved = fx.advance_origin(&fx.source);
        let error = send(Some(&evidence)).unwrap_err();
        assert!(
            matches!(&error, LeasedPushError::TargetMoved { observed: Some(o), .. } if *o == moved),
            "an origin that moved is never overwritten: {error:?}"
        );
        git(
            fx.origin.path(),
            &[
                "update-ref",
                &format!("refs/heads/{}", fx.source),
                &fx.source_old,
            ],
        );
        assert_eq!(fx.origin_head(&fx.source), fx.source_old);
        let heads = send(Some(&evidence)).unwrap();
        assert_eq!(fx.origin_head(&fx.source), rewrite);
        assert_eq!(fx.tracking_ref(&fx.source), fx.source_old, "nothing local");
        record_leased_push(&fx.jj, &fx.store, &heads).unwrap();
        assert_eq!(tracked_origin(&fx, &fx.source), Some(rewrite.clone()));
    }

    /// The record touches only the accepted refs: a tracking ref another
    /// writer moved in git, and one jj has never seen, are neither imported
    /// nor folded into their local bookmarks.
    #[test]
    #[serial_test::serial(jj)]
    fn a_record_writes_only_its_own_refs_and_never_merges_a_local_bookmark() {
        let Some(fx) = landing_fixture() else { return };
        fx.unmove_bookmarks();
        let heads = push_commit_expecting_unrecorded(
            &fx.jj,
            &fx.store,
            "main",
            &fx.target_old,
            &fx.landing,
        )
        .unwrap();
        // Concurrent writes the record must not pick up.
        git(
            fx.project.path(),
            &[
                "update-ref",
                &format!("refs/remotes/origin/{}", fx.source),
                &fx.landing,
            ],
        );
        git(
            fx.project.path(),
            &[
                "update-ref",
                "refs/remotes/origin/unrelated",
                &fx.target_old,
            ],
        );
        fx.set_bookmark("main", &fx.landing);
        record_leased_push(&fx.jj, &fx.store, &heads).unwrap();
        assert_eq!(recorded_origin(&fx, "main"), Some(fx.landing.clone()));
        assert_eq!(tracked_origin(&fx, "main"), Some(fx.landing.clone()));
        assert_eq!(
            recorded_origin(&fx, &fx.source),
            Some(fx.source_old.clone()),
            "another branch's moved tracking ref was not imported"
        );
        assert_eq!(
            bookmark_commit(&fx.jj, &fx.store, &fx.source),
            Some(fx.source_old.clone()),
            "nor folded into its local bookmark"
        );
        assert_eq!(recorded_origin(&fx, "unrelated"), None);
        assert_eq!(bookmark_commit(&fx.jj, &fx.store, "unrelated"), None);
        // jj's record of the git ref matches, so an ordinary import of `main`
        // later finds nothing to fold in.
        import_git(&fx.jj, &fx.store).unwrap();
        assert_eq!(
            bookmark_commit(&fx.jj, &fx.store, "main"),
            Some(fx.landing.clone())
        );
    }

    /// The window between the two stores: the git tracking ref has moved and
    /// the jj transaction then fails. The record restores git, so a whole
    /// import afterwards finds nothing to fold into the diverged local branch,
    /// and a retry records it.
    #[test]
    #[serial_test::serial(jj)]
    fn a_record_whose_transaction_fails_restores_git_so_no_import_can_fold_it_in() {
        let Some(fx) = landing_fixture() else { return };
        let moved = fx.advance_origin(&fx.source);
        // The store's own observation fetch, which leaves the tracking ref alone.
        assert_eq!(
            fetch_origin_observation(&fx.store, &fx.source).unwrap(),
            Some(moved.clone())
        );
        let before = fx.tracking_ref(&fx.source);
        fail_next_record_transaction("injected: the jj transaction did not commit");
        record_origin_observation(&fx.jj, &fx.store, &fx.source, &moved, &fx.landing).unwrap_err();
        assert_eq!(fx.tracking_ref(&fx.source), before, "git was restored");
        assert_eq!(
            recorded_origin(&fx, &fx.source),
            Some(fx.source_old.clone())
        );
        import_git(&fx.jj, &fx.store).unwrap();
        assert_eq!(
            crate::local_bookmark_targets(&fx.store, &fx.source).unwrap(),
            vec![fx.landing.clone()],
            "a whole import afterwards folds nothing into the local branch"
        );
        record_origin_observation(&fx.jj, &fx.store, &fx.source, &moved, &fx.landing).unwrap();
        assert_eq!(recorded_origin(&fx, &fx.source), Some(moved));
    }

    /// An origin observation ready to record: origin's source moved, and the
    /// store fetched it the way it does, leaving the tracking ref alone.
    fn observed_source_move(fx: &Landing) -> String {
        let moved = fx.advance_origin(&fx.source);
        assert_eq!(
            fetch_origin_observation(&fx.store, &fx.source).unwrap(),
            Some(moved.clone())
        );
        moved
    }

    /// The ambiguous commit that did land: git is not restored, the record is
    /// reported done, and a whole import afterwards moves nothing.
    #[test]
    #[serial_test::serial(jj)]
    fn a_commit_that_reports_an_error_after_landing_is_kept_not_rolled_back() {
        let Some(fx) = landing_fixture() else { return };
        let moved = observed_source_move(&fx);
        crate::inject_origin_record_commit_failure(true, "injected: publishing the op head failed");
        record_origin_observation(&fx.jj, &fx.store, &fx.source, &moved, &fx.landing).unwrap();
        assert_eq!(fx.tracking_ref(&fx.source), moved, "git was kept");
        assert_eq!(recorded_origin(&fx, &fx.source), Some(moved.clone()));
        import_git(&fx.jj, &fx.store).unwrap();
        assert_eq!(
            crate::local_bookmark_targets(&fx.store, &fx.source).unwrap(),
            vec![fx.landing.clone()]
        );
        assert_eq!(recorded_origin(&fx, &fx.source), Some(moved));
    }

    fn delete_bookmark(fx: &Landing, branch: &str) {
        fx.jj
            .run(
                &fx.store,
                &["bookmark", "delete", branch, "--ignore-working-copy"],
                "test: delete bookmark",
            )
            .unwrap();
    }

    /// A landed source branch: published by an accepted landing, then deleted
    /// from the store, so origin's copy is what is left to retire.
    fn landed_and_deleted_locally(fx: &Landing) {
        let pushed = publish_landing_atomic(&fx.jj, &fx.store, &fx.publication()).unwrap();
        assert!(matches!(pushed, LeasedPush::Accepted(_)), "{pushed:?}");
        let error = retire_remote_branch_unrecorded(&fx.jj, &fx.store, &fx.source, &fx.landing)
            .unwrap_err();
        assert!(
            matches!(&error, LeasedPushError::Precondition(e) if e.contains("delete it before")),
            "a branch the store still has is never retired: {error:?}"
        );
        delete_bookmark(fx, &fx.source);
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_late_retirement_record_never_erases_a_recreated_branch() {
        let Some(fx) = landing_fixture() else { return };
        landed_and_deleted_locally(&fx);
        let heads =
            retire_remote_branch_unrecorded(&fx.jj, &fx.store, &fx.source, &fx.landing).unwrap();
        // The branch is recreated before the deletion is recorded.
        let recreated = fx.target_old.clone();
        fx.set_bookmark(&fx.source, &recreated);
        git(
            fx.project.path(),
            &[
                "update-ref",
                &format!("refs/remotes/origin/{}", fx.source),
                &recreated,
            ],
        );
        record_leased_push(&fx.jj, &fx.store, &heads).unwrap_err();
        assert_eq!(fx.tracking_ref(&fx.source), recreated);
        assert_eq!(
            bookmark_commit(&fx.jj, &fx.store, &fx.source),
            Some(recreated)
        );
    }

    fn recorded_origin(fx: &Landing, branch: &str) -> Option<String> {
        let revset = format!("remote_bookmarks(exact:{branch:?}, remote=exact:\"origin\")");
        revset_commit_checked(&fx.jj, &fx.store, &revset).unwrap()
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_target_moved_after_observation_rejects_both_refs_and_preserves_the_source() {
        let Some(fx) = landing_fixture() else { return };
        let moved = fx.advance_origin("main");
        let error = publish_landing_atomic(&fx.jj, &fx.store, &fx.publication()).unwrap_err();
        assert_eq!(
            error,
            LeasedPushError::TargetMoved {
                branch: "main".into(),
                expected: Some(fx.target_old.clone()),
                observed: Some(moved.clone()),
            }
        );
        assert_eq!(
            fx.origin_head("main"),
            moved,
            "origin's target is untouched"
        );
        assert_eq!(
            fx.origin_head(&fx.source),
            fx.source_old,
            "the atomic refusal left origin's source ref where it was"
        );
        assert_eq!(
            bookmark_commit(&fx.jj, &fx.store, &fx.source),
            Some(fx.landing.clone())
        );
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_confirmation_failure_after_acceptance_is_accepted_unconfirmed_and_recoverable() {
        let Some(fx) = landing_fixture() else { return };
        fail_next_confirmation("injected: origin unreachable after the push");
        let pushed = publish_landing_atomic(&fx.jj, &fx.store, &fx.publication()).unwrap();
        let LeasedPush::AcceptedUnconfirmed { heads, error } = pushed else {
            panic!("expected AcceptedUnconfirmed, got {pushed:?}");
        };
        assert!(error.contains("injected"), "{error}");
        assert_eq!(fx.origin_head("main"), fx.landing, "the acceptance stands");
        assert_eq!(fx.origin_head(&fx.source), fx.landing);
        confirm_leased_push(&fx.jj, &fx.store, &heads).unwrap();
        confirm_leased_push(&fx.jj, &fx.store, &heads).unwrap();
    }

    #[test]
    #[serial_test::serial(jj)]
    fn preconditions_refuse_before_sending() {
        let Some(fx) = landing_fixture() else { return };
        let mut wrong_tree = fx.publication();
        wrong_tree.proof = TargetProof::SquashOnto {
            tree: "0".repeat(40),
        };
        let error = publish_landing_atomic(&fx.jj, &fx.store, &wrong_tree).unwrap_err();
        assert!(
            matches!(error, LeasedPushError::Precondition(_)),
            "{error:?}"
        );

        let mut not_ff = fx.publication();
        not_ff.target_expected_old = fx.source_old.clone();
        let error = publish_landing_atomic(&fx.jj, &fx.store, &not_ff).unwrap_err();
        assert!(
            matches!(error, LeasedPushError::Precondition(_)),
            "{error:?}"
        );

        let error =
            push_bookmark_expecting(&fx.jj, &fx.store, "main", &fx.target_old, &fx.source_old)
                .unwrap_err();
        assert!(
            matches!(&error, LeasedPushError::Precondition(e) if e.contains("store bookmark")),
            "{error:?}"
        );
        assert_eq!(fx.origin_head("main"), fx.target_old);
        assert_eq!(fx.origin_head(&fx.source), fx.source_old);
    }

    #[test]
    #[serial_test::serial(jj)]
    fn an_unrecorded_atomic_landing_moves_both_refs_on_origin_only() {
        let Some(fx) = landing_fixture() else { return };
        // Fetch and push can address different repositories. Confirmation must
        // read the one that received the landing, not the empty fetch remote.
        let fetch_origin = TempDir::new().unwrap();
        git(fetch_origin.path(), &["init", "-q", "--bare", "-b", "main"]);
        git(
            fx.project.path(),
            &[
                "config",
                "remote.origin.pushurl",
                &fx.origin.path().to_string_lossy(),
            ],
        );
        git(
            fx.project.path(),
            &[
                "config",
                "remote.origin.url",
                &fetch_origin.path().to_string_lossy(),
            ],
        );
        fx.unmove_bookmarks();
        let heads = publish_landing_atomic_unrecorded(
            &fx.jj,
            &fx.store,
            &fx.publication(),
            &fx.source_old,
            &fx.target_old,
        )
        .unwrap();
        assert_eq!(fx.origin_head("main"), fx.landing);
        assert_eq!(fx.origin_head(&fx.source), fx.landing);
        assert_eq!(fx.tracking_ref("main"), fx.target_old);
        assert_eq!(
            bookmark_commit(&fx.jj, &fx.store, &fx.source),
            Some(fx.source_old.clone())
        );
        fx.set_bookmark("main", &fx.landing);
        fx.set_bookmark(&fx.source, &fx.landing);
        confirm_leased_push(&fx.jj, &fx.store, &heads).unwrap();
        assert_eq!(recorded_origin(&fx, &fx.source), Some(fx.landing.clone()));
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_record_refuses_an_unmoved_bookmark_or_an_intervening_observation_and_writes_nothing() {
        let Some(fx) = landing_fixture() else { return };
        fx.unmove_bookmarks();
        let heads = push_commit_expecting_unrecorded(
            &fx.jj,
            &fx.store,
            "main",
            &fx.target_old,
            &fx.landing,
        )
        .unwrap();
        record_leased_push(&fx.jj, &fx.store, &heads).unwrap_err();
        assert_eq!(fx.tracking_ref("main"), fx.target_old);

        fx.set_bookmark("main", &fx.landing);
        let tree = git_stdout(
            fx.project.path(),
            &["rev-parse", &format!("{}^{{tree}}", fx.target_old)],
        );
        let sideways = git_stdout(
            fx.project.path(),
            &["commit-tree", "-p", &fx.target_old, "-m", "sideways", &tree],
        );
        git(
            fx.project.path(),
            &["update-ref", "refs/remotes/origin/main", &sideways],
        );
        record_leased_push(&fx.jj, &fx.store, &heads).unwrap_err();
        assert_eq!(fx.tracking_ref("main"), sideways, "nothing was overwritten");
    }
}
