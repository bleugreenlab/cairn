//! Runner-only publication of validated executor trees into jj history.
//!
//! ## The publication ladder
//!
//! Advancing a managed branch is three rungs, not one, and they live in
//! different places:
//!
//! 1. **The jj bookmark.** [`crate::publish_logical_head`] /
//!    [`crate::publish_logical_mutations`] write a commit and move the
//!    bookmark inside one store transaction. That transaction is deliberately
//!    CLI-free and touches nothing but the jj operation log.
//! 2. **The git ref.** `refs/heads/<branch>` in the backing checkout is a
//!    separate ref that only `jj git export` writes. Everything outside jj —
//!    `git rev-parse`, a push, a child branch cut from the ref, GitHub's view of
//!    a PR head — reads that ref and nothing else.
//! 3. **`origin`.** A push, required while a remote PR is open on the branch.
//!
//! [`publish_logical_head_exported`] joins rungs 1 and 2 into one operation, and
//! is the ONLY sanctioned caller of `crate::publish_logical_*`. Rung 3 is the
//! leased push (`super::leased_push`), which the host drives through its managed
//! publication funnel. A publication that climbs only the
//! first rung looks entirely successful — it reports a real commit on a real
//! branch — while the git ref stays frozen at whatever it last held, so the
//! failure is invisible until something downstream reads the stale tip.

use std::io::Write as _;
use std::path::Path;
use std::path::PathBuf;
use std::process::Stdio;

use super::export::{export_bookmark_advance, export_landed_head};
use super::packed_refs::{with_packed_refs_patience, PackedRefs};
use super::JjEnv;

/// The description carried by an integration commit. The object is
/// intermediate — [`crate::publish_logical_head`] writes a fresh jj commit
/// from its tree with the publication identity and the batch's own message — so
/// this text never reaches history. `git commit-tree` still requires one.
const INTEGRATION_DESCRIPTION: &str = "cairn: integrate straddled delta onto the moved branch head";

/// The tree a batch proposes for its branch's logical head.
#[derive(Clone)]
pub enum ProposedPublication {
    /// A validated delta commit whose tree becomes the published tree.
    DeltaCommit(ProposedDelta),
    /// Ordered path mutations applied to the current head's tree without
    /// materializing it in any workspace.
    Mutations(Vec<crate::LogicalTreeMutation>),
    /// A reachable commit whose inverse is applied to the current head.
    Revert(String),
}

/// A delta commit proposed for a branch's logical head, and the key its landing
/// is recorded under, if any (see [`crate::find_keyed_publication`]).
#[derive(Clone, Debug)]
pub struct ProposedDelta {
    pub commit: String,
    pub key: Option<String>,
}

impl From<String> for ProposedDelta {
    fn from(commit: String) -> Self {
        Self { commit, key: None }
    }
}

/// A logical-head publication together with the export leg that makes it
/// visible outside jj.
pub struct PublishedLogicalHead {
    /// The commit the transaction landed. Real and durable whatever `export`
    /// says: the store transaction committed before the export ran.
    pub landed: crate::LogicalHeadPublication,
    /// The jj→git export. `Err` means the bookmark advanced but
    /// `refs/heads/<branch>` in the backing checkout did not, so the commit is
    /// sealed locally and unpublished. Callers MUST NOT report such a
    /// publication as committed; the whole point of carrying the result here
    /// rather than logging it is that a discarded export result is what made
    /// this class of failure invisible.
    pub export: Result<(), String>,
    /// How long each leg took, for the caller's store-lock trace.
    pub timings: PublicationTimings,
}

/// The duration of each leg of [`publish_logical_head_exported`], and the part
/// of each spent waiting out `packed-refs.lock`. The legs run on a blocking
/// worker the caller's phase timers cannot see into, so they are measured here
/// and handed back.
#[derive(Debug, Clone, Copy)]
pub struct PublicationTimings {
    pub land_started: std::time::Instant,
    pub land: std::time::Duration,
    pub land_packed_refs: std::time::Duration,
    pub export_started: std::time::Instant,
    pub export: std::time::Duration,
    pub export_packed_refs: std::time::Duration,
}

/// Publish a batch at a branch's logical head and export the advanced bookmark
/// into the backing checkout's `refs/heads/<branch>`.
///
/// The single sanctioned entry point for `crate::publish_logical_*`. See the
/// module docs for why the two legs are one operation.
///
/// The two legs are two jj operations on purpose: the landing's operation
/// (bookmark plus publication key) is durable before the export moves the git
/// ref, which is the order crash recovery relies on. What they share is the
/// landing's repository: [`super::export::export_landed_head`] exports from it
/// directly while the landing is still the store's only operation head, instead
/// of reloading the store and re-reading the bookmark it just wrote. It then
/// verifies that the git ref moved, repairs a frozen export, and reattaches a
/// checkout HEAD the export detached using the host's checkout repair policy.
///
/// Both legs run under the caller's already-held store lock: the export must
/// observe exactly the bookmark this transaction wrote, with no other writer in
/// between. They run through [`super::in_place_blocking`], with no `.await`
/// anywhere in the body, so the future completes in the poll that starts it. A caller
/// that is cancelled therefore cannot release its guard while either leg is
/// still writing, which a detached `spawn_blocking` task would allow. Keep the
/// body free of `.await`; the first-poll tests pin it.
pub async fn publish_logical_head_exported(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    expected_head: &str,
    proposed: ProposedPublication,
    identity: Option<crate::PublicationIdentity>,
    mode: crate::PublicationMode,
) -> Result<PublishedLogicalHead, String> {
    super::in_place_blocking(|| {
        // jj-lib protects every commit it writes with a `refs/jj/keep/<id>`
        // ref whose update gix checks against `packed-refs`, so this in-process
        // transaction contends for `packed-refs.lock` exactly like the export
        // leg does, and gix gives up after about a second.
        //
        // Repeating it is safe: each attempt reloads the operation head and
        // re-checks the bookmark against `expected_head`, and an attempt that
        // fails on the keep ref has committed no operation, so the bookmark
        // moves at most once. The only residue of a failed attempt is an
        // unreferenced commit object, which git gc reclaims.
        let _ = super::packed_refs::take_packed_refs_waited();
        let land_started = std::time::Instant::now();
        let landed =
            with_packed_refs_patience(PackedRefs::JjStore(store), "publish logical head", || {
                land_logical_head(
                    store,
                    branch,
                    expected_head,
                    proposed.clone(),
                    identity.clone(),
                    mode.clone(),
                )
            })?;
        let land = land_started.elapsed();
        let land_packed_refs = super::packed_refs::take_packed_refs_waited();
        #[cfg(any(test, feature = "test-utils"))]
        super::testing::publication_landed(store);
        let export_started = std::time::Instant::now();
        let export = export_landed_head(
            jj,
            store,
            branch,
            &landed,
            &format!("publish `{branch}` at the logical head"),
        );
        let timings = PublicationTimings {
            land_started,
            land,
            land_packed_refs,
            export_started,
            export: export_started.elapsed(),
            export_packed_refs: super::packed_refs::take_packed_refs_waited(),
        };
        Ok(PublishedLogicalHead {
            landed: landed.publication,
            export,
            timings,
        })
    })
}

/// Export `branch` as the store holds it now into the backing checkout's
/// `refs/heads/<branch>`: the second rung alone, for a publication whose first
/// rung a process that has since ended already climbed. Runs under the
/// caller's store lock, like the export leg of
/// [`publish_logical_head_exported`].
pub async fn export_branch_head(jj: &JjEnv, store: &Path, branch: &str) -> Result<(), String> {
    let jj = jj.clone();
    let store = store.to_path_buf();
    let branch = branch.to_string();
    tokio::task::spawn_blocking(move || {
        export_bookmark_advance(
            &jj,
            &store,
            true,
            &branch,
            &format!("re-export `{branch}` after a publication found already landed"),
        )
    })
    .await
    .map_err(|error| format!("branch export worker failed: {error}"))?
}

/// The first rung: one store transaction that writes the commit and moves the
/// bookmark.
fn land_logical_head(
    store: &Path,
    branch: &str,
    expected_head: &str,
    proposed: ProposedPublication,
    identity: Option<crate::PublicationIdentity>,
    mode: crate::PublicationMode,
) -> Result<crate::LandedPublication, String> {
    let proposed = match proposed {
        ProposedPublication::DeltaCommit(delta) => crate::ProposedTree::DeltaCommit {
            commit: delta.commit,
            key: delta.key,
        },
        ProposedPublication::Mutations(mutations) => crate::ProposedTree::Mutations(mutations),
        ProposedPublication::Revert(commit) => {
            if !matches!(mode, crate::PublicationMode::Child { .. }) {
                return Err("logical revert must publish a child commit".to_string());
            }
            crate::ProposedTree::Revert(commit)
        }
    };
    crate::land_logical_head(store, branch, expected_head, proposed, identity, mode)
}

/// What reconciling a sealed delta with the branch head it must land on found.
///
/// A delta declares the commit it was built on as its parent, and the logical
/// head transaction refuses a parent the bookmark no longer holds. When the
/// bookmark moved between routing and publication — a sibling landed, or the
/// base-advance reconciler rebased the branch — that refusal strands the
/// batch's work with no route back into the branch. Integration answers the
/// question the refusal asks: what would this batch's changes look like sitting
/// on the head the branch actually holds?
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Integration {
    /// The bookmark still holds the commit the batch built on. The sealed delta
    /// publishes exactly as it is.
    Unmoved,
    /// The branch already carries the batch's content: merging changes nothing
    /// about the head's tree. Publishing would add an empty commit.
    AlreadyLanded,
    /// A commit parented at the current head whose tree carries both the
    /// advance and the batch's work.
    Commit(String),
    /// The advance and the batch changed the same region. Nothing was written
    /// to any ref; the batch's edits stay where they are.
    Conflicted { paths: Vec<String> },
}

/// Reconcile a sealed delta with the branch head it must land on.
///
/// A real three-way merge with `delta_base` as the *explicit* merge base. The
/// explicit base is load-bearing: after a rebase advance, `head` and
/// `delta_commit` share only the pre-rebase base, so git's own merge-base
/// computation answers a different question than the one being asked.
/// `delta_base` is what the batch actually built on, which is the definition of
/// the base for this merge.
///
/// A merge rather than a replay of the delta's own diff, because a replay
/// silently takes the batch's side wherever the advance also changed a path —
/// a lost update. The merge takes both sides where they are disjoint and
/// conflicts only where they genuinely diverge.
///
/// Fails closed: a merge that cannot be computed, or one that conflicts, writes
/// nothing to any ref and returns without proposing a commit.
pub fn integrate_delta_onto_head(
    repository: &Path,
    delta_base: &str,
    delta_commit: &str,
    head: &str,
) -> Result<Integration, String> {
    if head.eq_ignore_ascii_case(delta_base) {
        return Ok(Integration::Unmoved);
    }
    let output = cairn_platform::env::git()
        .args([
            "merge-tree",
            "--write-tree",
            "--no-messages",
            "-z",
            &format!("--merge-base={delta_base}"),
            head,
            delta_commit,
        ])
        .current_dir(repository)
        .output()
        .map_err(|error| format!("integrate delta {delta_commit} onto {head}: {error}"))?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut sections = stdout.split('\0');
    let tree = sections.next().unwrap_or_default().trim().to_string();
    match output.status.code() {
        Some(0) => {}
        // Conflicted file info follows the tree, one NUL-terminated
        // `<mode> <object> <stage>\t<path>` record per conflicted stage, so one
        // path appears up to three times.
        Some(1) => {
            let mut paths = sections
                .filter_map(|entry| entry.split_once('\t'))
                .map(|(_, path)| path.to_string())
                .collect::<Vec<_>>();
            paths.sort();
            paths.dedup();
            return Ok(Integration::Conflicted { paths });
        }
        _ => {
            return Err(format!(
                "integrate delta {delta_commit} onto {head}: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ))
        }
    }
    if tree.is_empty() {
        return Err(format!(
            "integrate delta {delta_commit} onto {head}: the merge reported success without a tree"
        ));
    }
    if tree
        == git_capture(
            repository,
            &["rev-parse", &format!("{head}^{{tree}}")],
            "read the logical head tree for integration",
        )?
    {
        return Ok(Integration::AlreadyLanded);
    }
    let commit = git_capture_with_identity(
        repository,
        &[
            "commit-tree",
            &tree,
            "-p",
            head,
            "-m",
            INTEGRATION_DESCRIPTION,
        ],
        "write the integrated delta commit",
    )?;
    Ok(Integration::Commit(commit))
}

/// Re-root a delta's tree onto `head` as a new commit.
///
/// For a delta whose own parent is a commit the branch never held (one its
/// batch's execution home carried forward unpublished) when that commit is to
/// be published together with the delta. The tree is the delta's whole claim.
pub fn reparent_delta_onto_head(
    repository: &Path,
    delta_commit: &str,
    head: &str,
) -> Result<String, String> {
    let tree = git_capture(
        repository,
        &["rev-parse", &format!("{delta_commit}^{{tree}}")],
        "read the delta tree to re-root",
    )?;
    git_capture_with_identity(
        repository,
        &[
            "commit-tree",
            &tree,
            "-p",
            head,
            "-m",
            INTEGRATION_DESCRIPTION,
        ],
        "re-root the delta onto the logical head",
    )
}

/// What withholding some paths from a delta left of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WithheldDelta {
    /// The delta changes none of the withheld paths; it publishes as it is.
    Untouched,
    /// Every path the delta changes is withheld: nothing is left to publish.
    Everything { paths: Vec<String> },
    /// `commit` is the delta with `paths` put back as its base had them, on
    /// the same parent and with the delta's own author, committer, dates and
    /// message, so withholding the same paths again names the same commit.
    Narrowed { commit: String, paths: Vec<String> },
}

/// The delta `base..delta_commit` without its changes to `withheld`: each
/// withheld path it changes is restored to `base`'s content, or removed when
/// `base` did not have it.
///
/// A check's fix is computed from the tree it ran on. Some paths of that tree
/// are not the fixer's to rewrite at the moment, so its change to them is left
/// out while the rest of the fix still lands.
pub fn withhold_delta_paths(
    repository: &Path,
    base: &str,
    delta_commit: &str,
    withheld: &std::collections::BTreeSet<String>,
) -> Result<WithheldDelta, String> {
    let listing = git_capture(
        repository,
        &[
            "diff",
            "--no-renames",
            "--name-only",
            "-z",
            base,
            delta_commit,
        ],
        "list the delta's changed paths",
    )?;
    let changed: Vec<&str> = listing
        .split('\0')
        .filter(|path| !path.is_empty())
        .collect();
    let paths: Vec<String> = changed
        .iter()
        .filter(|path| withheld.contains(**path))
        .map(|path| path.to_string())
        .collect();
    if paths.is_empty() {
        return Ok(WithheldDelta::Untouched);
    }
    if paths.len() == changed.len() {
        return Ok(WithheldDelta::Everything { paths });
    }
    let index = tempfile::NamedTempFile::new()
        .map_err(|error| format!("create a scratch index to withhold delta paths: {error}"))?;
    let with_index = |args: &[&str], context: &str| {
        capture(
            cairn_platform::env::git()
                .args(args)
                .current_dir(repository)
                .env("GIT_INDEX_FILE", index.path()),
            context,
        )
    };
    with_index(&["read-tree", delta_commit], "read the delta tree")?;
    let mut entries = String::new();
    for path in &paths {
        let listed = git_capture(
            repository,
            &["ls-tree", "-z", base, "--", path],
            "read the withheld path at the delta's base",
        )?;
        // `<mode> <type> <object>\t<path>`; nothing when the base lacks it, and
        // mode 0 with the null object removes the entry.
        match listed
            .split('\0')
            .next()
            .and_then(|entry| entry.split_once('\t'))
        {
            Some((meta, _)) => {
                let mut fields = meta.split_whitespace();
                let (Some(mode), Some(_), Some(object)) =
                    (fields.next(), fields.next(), fields.next())
                else {
                    return Err(format!(
                        "unreadable tree entry for `{path}` at {base}: {meta}"
                    ));
                };
                entries.push_str(&format!("{mode} {object}\t{path}\n"));
            }
            None => entries.push_str(&format!("0 {}\t{path}\n", "0".repeat(40))),
        }
    }
    let mut child = cairn_platform::env::git()
        .args(["update-index", "--index-info"])
        .current_dir(repository)
        .env("GIT_INDEX_FILE", index.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("restore the withheld paths: {error}"))?;
    child
        .stdin
        .take()
        .expect("piped stdin")
        .write_all(entries.as_bytes())
        .map_err(|error| format!("restore the withheld paths: {error}"))?;
    let restored = child
        .wait_with_output()
        .map_err(|error| format!("restore the withheld paths: {error}"))?;
    if !restored.status.success() {
        return Err(format!(
            "restore the withheld paths: {}",
            String::from_utf8_lossy(&restored.stderr).trim()
        ));
    }
    let tree = with_index(&["write-tree"], "write the narrowed delta tree")?;
    let meta = git_capture(
        repository,
        &[
            "log",
            "-1",
            "--date=raw",
            "--format=%an%x00%ae%x00%ad%x00%cn%x00%ce%x00%cd",
            delta_commit,
        ],
        "read the delta commit's identity",
    )?;
    let fields: Vec<&str> = meta.split('\0').collect();
    let [author, author_email, author_date, committer, committer_email, committer_date] =
        fields[..]
    else {
        return Err(format!(
            "unreadable identity on delta {delta_commit}: {meta}"
        ));
    };
    let message = git_capture(
        repository,
        &["log", "-1", "--format=%B", delta_commit],
        "read the delta commit's message",
    )?;
    let commit = capture(
        cairn_platform::env::git()
            .args(["commit-tree", &tree, "-p", base, "-m", &message])
            .current_dir(repository)
            .env("GIT_AUTHOR_NAME", author)
            .env("GIT_AUTHOR_EMAIL", author_email)
            .env("GIT_AUTHOR_DATE", author_date)
            .env("GIT_COMMITTER_NAME", committer)
            .env("GIT_COMMITTER_EMAIL", committer_email)
            .env("GIT_COMMITTER_DATE", committer_date),
        "write the narrowed delta commit",
    )?;
    Ok(WithheldDelta::Narrowed { commit, paths })
}

/// The commits that merges in `from..to` brought in through a second or later
/// parent and that `from` does not already contain, reduced to the newest of
/// each line of history.
///
/// Publication lands a batch as one commit on the branch head, so a carried
/// commit that is (or descends from) a hand-made merge reaches the branch with
/// one parent. These are the commits that flattening would otherwise forget,
/// and that the published commit records with `Integrates:` trailers.
pub fn flattened_merge_parents(
    repository: &Path,
    from: &str,
    to: &str,
) -> Result<Vec<String>, String> {
    let listing = git_capture(
        repository,
        &[
            "rev-list",
            "--min-parents=2",
            "--parents",
            &format!("{from}..{to}"),
        ],
        "list the merges a carried commit holds",
    )?;
    let mut merged: Vec<String> = Vec::new();
    for line in listing.lines() {
        // `<merge> <first parent> <other parents...>`
        for parent in line.split_whitespace().skip(2) {
            if !merged.iter().any(|seen| seen == parent)
                && !git_is_ancestor(repository, parent, from)?
            {
                merged.push(parent.to_string());
            }
        }
    }
    let mut newest = Vec::new();
    for commit in &merged {
        let mut superseded = false;
        for other in &merged {
            if other != commit && git_is_ancestor(repository, commit, other)? {
                superseded = true;
                break;
            }
        }
        if !superseded {
            newest.push(commit.clone());
        }
    }
    Ok(newest)
}

fn git_is_ancestor(repository: &Path, ancestor: &str, descendant: &str) -> Result<bool, String> {
    let status = cairn_platform::env::git()
        .args(["merge-base", "--is-ancestor", ancestor, descendant])
        .current_dir(repository)
        .status()
        .map_err(|error| format!("compare {ancestor} with {descendant}: {error}"))?;
    match status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => Err(format!(
            "compare {ancestor} with {descendant}: git merge-base exited with {status}"
        )),
    }
}

fn git_capture(repository: &Path, args: &[&str], context: &str) -> Result<String, String> {
    capture(
        cairn_platform::env::git()
            .args(args)
            .current_dir(repository),
        context,
    )
}

/// `git commit-tree` refuses to run without a configured identity, and the
/// repository's own config is the user's rather than Cairn's. The managed
/// identity is supplied explicitly, the same one every other Cairn-authored
/// object falls back to.
fn git_capture_with_identity(
    repository: &Path,
    args: &[&str],
    context: &str,
) -> Result<String, String> {
    capture(
        cairn_platform::env::git()
            .args(args)
            .current_dir(repository)
            .env("GIT_AUTHOR_NAME", crate::MANAGED_IDENTITY_NAME)
            .env("GIT_AUTHOR_EMAIL", crate::MANAGED_IDENTITY_EMAIL)
            .env("GIT_COMMITTER_NAME", crate::MANAGED_IDENTITY_NAME)
            .env("GIT_COMMITTER_EMAIL", crate::MANAGED_IDENTITY_EMAIL),
        context,
    )
}

fn capture(command: &mut std::process::Command, context: &str) -> Result<String, String> {
    let output = command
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

/// A Git pack protected from pruning while a ref-less delta is being folded.
#[derive(Debug)]
pub struct DeltaObjectPin {
    keep_path: PathBuf,
    owned: bool,
}

impl Drop for DeltaObjectPin {
    fn drop(&mut self) {
        if !self.owned {
            return;
        }
        if let Err(error) = std::fs::remove_file(&self.keep_path) {
            if error.kind() != std::io::ErrorKind::NotFound {
                log::warn!(
                    "failed to release delta object pin {}: {error}",
                    self.keep_path.display()
                );
            }
        }
    }
}

/// Refuse a commit whose tree root carries jj conflict scaffolding.
///
/// The publish boundary is the last place a poisoned tree can be stopped before
/// it becomes history. A tree that needs sidecars is not a resolved merge: its
/// top-level content silently holds one side of every conflicted file, and
/// committing it onward is how half a design lands on the default branch. Fails
/// closed — an unreadable tree here is "could not check", which on a publication
/// path is not "checked and fine".
fn refuse_conflict_scaffolding(repository: &Path, commit: &str) -> Result<(), String> {
    let entries = super::export::root_conflict_scaffolding(None, repository, commit)
        .map_err(|error| format!("delta {error}"))?;
    if entries.is_empty() {
        return Ok(());
    }
    log::error!(
        "publish refused in {}: delta commit {commit} carries jj conflict scaffolding ({}). The \
         branch this delta sits on needs repair in the store.",
        repository.display(),
        entries.join(", ")
    );
    Err(
        cairn_common::conflict_scaffolding::conflict_scaffolding_refusal(
            "publish", commit, &entries,
        ),
    )
}

/// Protect a validated delta from even immediate Git pruning until its tree is
/// committed into jj. Managed packs pass their installed path directly;
/// colocated loose objects are copied into a dedicated non-thin pack first.
///
/// Guarded first by [`refuse_conflict_scaffolding`]: a delta whose tree carries
/// jj conflict sidecars never gets pinned, so it never gets folded into history.
pub fn pin_validated_delta(
    repository: &Path,
    base_commit: &str,
    delta_commit: &str,
    installed_pack: Option<&Path>,
) -> Result<DeltaObjectPin, String> {
    refuse_conflict_scaffolding(repository, delta_commit)?;
    let pack_path = if let Some(pack_path) = installed_pack {
        pack_path.to_path_buf()
    } else {
        let output = cairn_platform::env::git()
            .args(["rev-parse", "--git-path", "objects"])
            .current_dir(repository)
            .output()
            .map_err(|error| format!("resolve delta pin object database: {error}"))?;
        if !output.status.success() {
            return Err(format!(
                "resolve delta pin object database: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        let objects = PathBuf::from(String::from_utf8_lossy(&output.stdout).trim());
        let objects = if objects.is_absolute() {
            objects
        } else {
            repository.join(objects)
        };
        let prefix = objects.join("pack").join("cairn-delta-pin");
        std::fs::create_dir_all(prefix.parent().expect("pack prefix has parent"))
            .map_err(|error| format!("create delta pin pack directory: {error}"))?;
        let mut child = cairn_platform::env::git()
            .args(["pack-objects", "--revs"])
            .arg(&prefix)
            .current_dir(repository)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| format!("start delta pin pack construction: {error}"))?;
        write!(
            child.stdin.take().expect("piped stdin"),
            "{delta_commit}\n^{base_commit}\n"
        )
        .map_err(|error| format!("write delta pin revision set: {error}"))?;
        let output = child
            .wait_with_output()
            .map_err(|error| format!("wait for delta pin pack construction: {error}"))?;
        if !output.status.success() {
            return Err(format!(
                "construct delta pin pack: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        let checksum = String::from_utf8_lossy(&output.stdout).trim().to_string();
        prefix.with_file_name(format!("cairn-delta-pin-{checksum}.pack"))
    };
    let keep_path = pack_path.with_extension("keep");
    let owned = match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&keep_path)
    {
        Ok(mut file) => {
            if let Err(error) = file.write_all(b"Cairn validated delta publication\n") {
                let _ = std::fs::remove_file(&keep_path);
                return Err(format!(
                    "write delta object pin {}: {error}",
                    keep_path.display()
                ));
            }
            true
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => false,
        Err(error) => {
            return Err(format!(
                "create delta object pin {}: {error}",
                keep_path.display()
            ))
        }
    };
    Ok(DeltaObjectPin { keep_path, owned })
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt as _;

    /// Run a publication the store refuses before writing anything, polling
    /// it exactly once. `None` means the first poll left it pending.
    fn refused_amend_in_one_poll() -> Option<Result<PublishedLogicalHead, String>> {
        let temp = tempfile::tempdir().unwrap();
        let jj = JjEnv::resolve("jj", temp.path());
        publish_logical_head_exported(
            &jj,
            temp.path(),
            "feature",
            &"a".repeat(40),
            ProposedPublication::Revert("b".repeat(40)),
            None,
            crate::PublicationMode::Amend,
        )
        .now_or_never()
    }

    /// A batch built on a hand-made merge of main names main's commit, and only
    /// the newest one when the merge brought in a line of history; a merge the
    /// base already holds names nothing.
    #[test]
    fn a_carried_merge_names_the_commit_it_brought_in() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        let git = |args: &[&str]| -> String {
            let output = cairn_platform::env::git()
                .args([
                    "-c",
                    "user.name=Fixture",
                    "-c",
                    "user.email=fixture@example.com",
                ])
                .args(args)
                .current_dir(repo)
                .output()
                .unwrap();
            assert!(output.status.success(), "git {args:?}: {output:?}");
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        let commit = |message: &str| {
            git(&["commit", "--allow-empty", "-q", "-m", message]);
            git(&["rev-parse", "HEAD"])
        };
        git(&["init", "-q", "-b", "main"]);
        let fork = commit("fork");
        git(&["checkout", "-q", "-b", "feature"]);
        let own = commit("own");
        git(&["checkout", "-q", "main"]);
        commit("main one");
        let main_two = commit("main two");
        git(&["checkout", "-q", "feature"]);
        git(&["merge", "-q", "--no-edit", "main"]);
        let after = commit("after the merge");

        assert_eq!(
            flattened_merge_parents(repo, &own, &after).unwrap(),
            vec![main_two.clone()]
        );
        assert!(flattened_merge_parents(repo, &fork, &own)
            .unwrap()
            .is_empty());
        assert!(
            flattened_merge_parents(repo, &main_two, &after)
                .unwrap()
                .is_empty(),
            "a base that already holds the merged commit records nothing"
        );
    }

    /// A fix that rewrites a withheld path loses exactly that change: an edited
    /// path returns to the base, a created one disappears, and every other
    /// change keeps its content, on the same parent, reproducibly.
    #[test]
    fn withholding_restores_only_the_named_paths_to_the_base() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        let git = |args: &[&str]| -> String {
            let output = cairn_platform::env::git()
                .args([
                    "-c",
                    "user.name=Fixture",
                    "-c",
                    "user.email=fixture@example.com",
                ])
                .args(args)
                .current_dir(repo)
                .output()
                .unwrap();
            assert!(output.status.success(), "git {args:?}: {output:?}");
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        let write = |path: &str, content: &str| {
            let path = repo.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        };
        git(&["init", "-q", "-b", "main"]);
        write("docs/inventory.json", "resolved\n");
        write("src/lib.rs", "fn a(){}\n");
        git(&["add", "-A"]);
        git(&["commit", "-q", "-m", "resolution"]);
        let base = git(&["rev-parse", "HEAD"]);
        write("docs/inventory.json", "recorded tip\n");
        write("docs/new.md", "generated\n");
        write("src/lib.rs", "fn a() {}\n");
        git(&["add", "-A"]);
        git(&["commit", "-q", "-m", "fix: apply checks"]);
        let delta = git(&["rev-parse", "HEAD"]);
        let set = |paths: &[&str]| -> std::collections::BTreeSet<String> {
            paths.iter().map(|path| path.to_string()).collect()
        };

        assert_eq!(
            withhold_delta_paths(repo, &base, &delta, &set(&["other.txt"])).unwrap(),
            WithheldDelta::Untouched
        );
        let withheld = set(&["docs/inventory.json", "docs/new.md"]);
        let WithheldDelta::Narrowed { commit, paths } =
            withhold_delta_paths(repo, &base, &delta, &withheld).unwrap()
        else {
            panic!("the fix to src/lib.rs remains");
        };
        assert_eq!(paths, vec!["docs/inventory.json", "docs/new.md"]);
        assert_eq!(git(&["rev-parse", &format!("{commit}^")]), base);
        assert_eq!(
            git(&["diff", "--name-only", &base, &commit]),
            "src/lib.rs",
            "only the unwithheld fix remains"
        );
        assert_eq!(git(&["show", &format!("{commit}:src/lib.rs")]), "fn a() {}");
        assert_eq!(
            withhold_delta_paths(repo, &base, &delta, &withheld).unwrap(),
            WithheldDelta::Narrowed {
                commit: commit.clone(),
                paths: paths.clone()
            },
            "withholding again names the same commit"
        );
        assert_eq!(
            withhold_delta_paths(
                repo,
                &base,
                &delta,
                &set(&["docs/inventory.json", "docs/new.md", "src/lib.rs"])
            )
            .unwrap(),
            WithheldDelta::Everything {
                paths: vec![
                    "docs/inventory.json".into(),
                    "docs/new.md".into(),
                    "src/lib.rs".into()
                ]
            }
        );
    }

    #[tokio::test]
    async fn revert_publication_refuses_amend_before_touching_the_store() {
        refused_amend_in_one_poll()
            .expect("finished in one poll")
            .err()
            .expect("amend must be refused");
    }

    /// Both legs run inside the poll that starts the publication, so no await
    /// point exists where a cancelled caller could drop its store guard while
    /// the writer runs on. On a current-thread runtime the work runs on a
    /// thread the poll joins.
    #[test]
    fn a_publication_finishes_in_its_first_poll_on_a_current_thread_runtime() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let polled = runtime.block_on(async { refused_amend_in_one_poll() });
        assert!(polled.is_some(), "the publication awaited mid-write");
    }
}
