//! Repair mechanics for a checkout an export left behind its branch.
//!
//! The shared jj store's git backend is the project checkout's `.git`, so a
//! `jj git export` that moves the branch HEAD is a symref to detaches HEAD at
//! the pre-move commit. [`repair_checkout`] is the one repair for that and for
//! the residue a half-finished repair can leave behind.
use cairn_platform::services::{GitClient, GitOutput};
use std::path::Path;
use std::time::Duration;

/// The Git operations checkout repair needs. Keeping this boundary narrow
/// lets callers supply a deadline-bound driver without reimplementing repair.
pub trait CheckoutGit {
    fn checkout_status(&self, repo: &Path) -> Result<String, String>;
    fn checkout_run(&self, repo: &Path, args: Vec<String>) -> Result<GitOutput, String>;
}

impl<T: GitClient + ?Sized> CheckoutGit for T {
    fn checkout_status(&self, repo: &Path) -> Result<String, String> {
        self.status(repo)
    }

    fn checkout_run(&self, repo: &Path, args: Vec<String>) -> Result<GitOutput, String> {
        self.run(repo, args)
    }
}

/// Tracked generated paths the host permits checkout repair to discard.
/// The default preserves every tracked edit.
#[derive(Clone, Copy, Debug, Default)]
pub struct CheckoutRepairPolicy {
    pub regenerable_paths: &'static [&'static str],
}

/// The reflog message jj writes for every ref an export moves. An entry with it
/// on `refs/heads/<branch>` records a commit a Cairn export moved the branch
/// away from.
pub const JJ_EXPORT_REFLOG_MESSAGE: &str = "export from jj";

/// How long a repair step waits out another process's `.lock` file before
/// giving up: about five seconds in total. An editor's git integration takes
/// `index.lock` for a moment whenever it sees `.git` change, which is exactly
/// when an export has just moved a ref.
pub const LOCK_PATIENCE: &[Duration] = &[
    Duration::from_millis(50),
    Duration::from_millis(100),
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_millis(1000),
    Duration::from_millis(1500),
    Duration::from_millis(1600),
];

/// How many of the branch's most recent export origins are compared against the
/// index. A residue older than this many landings is named, never reset.
const EXPORT_ORIGINS_CONSIDERED: usize = 8;

pub fn dirty_tracked_paths_from_porcelain(status: &str) -> Vec<String> {
    porcelain_entries(status)
        .filter_map(|entry| (!entry.untracked).then(|| entry.path.to_string()))
        .collect()
}

struct PorcelainEntry<'a> {
    /// The index column: `' '` when the index matches HEAD for this path.
    staged: char,
    /// The working-tree column: `' '` when the file matches the index.
    worktree: char,
    untracked: bool,
    path: &'a str,
}

fn porcelain_entries(status: &str) -> impl Iterator<Item = PorcelainEntry<'_>> {
    status.lines().filter_map(|line| {
        if line.len() < 4 || line.starts_with("!!") {
            return None;
        }
        let mut columns = line.chars();
        let staged = columns.next()?;
        let worktree = columns.next()?;
        let path = line[3..].rsplit(" -> ").next().unwrap_or_default().trim();
        (!path.is_empty()).then_some(PorcelainEntry {
            staged,
            worktree,
            untracked: line.starts_with("??"),
            path,
        })
    })
}

pub(crate) fn is_object_id(text: &str) -> bool {
    matches!(text.len(), 40 | 64) && text.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// What a checkout's tracked changes are, judged against the repair policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckoutChanges {
    /// No tracked change beyond the policy's regenerable paths.
    Clean,
    /// The residue of an interrupted repair: the index is exactly the tree of
    /// `from`, a commit a jj export moved the branch away from, and the working
    /// tree matches the index. The "changes" are the reverse of what Cairn
    /// landed, and resetting to the branch tip loses nothing.
    StaleAfterLanding { from: String, paths: Vec<String> },
    /// The same stale index, but the user has also edited `edits` (or has an
    /// untracked file where the reset would write). Never reset.
    StaleWithEdits {
        from: String,
        paths: Vec<String>,
        edits: Vec<String>,
    },
    /// Ordinary uncommitted changes to `paths`. Never reset.
    Edits(Vec<String>),
}

/// Classify the checkout's tracked changes, recognising the stale index an
/// interrupted export repair leaves.
///
/// The stale case is proven, not guessed: every blocking change must be staged
/// only, and the index must equal the tree of a commit that an
/// [`JJ_EXPORT_REFLOG_MESSAGE`] entry in `refs/heads/<branch>`'s reflog moved the
/// branch away from. Anything less is [`CheckoutChanges::Edits`].
pub fn classify_checkout_changes<G: CheckoutGit + ?Sized>(
    git: &G,
    repo: &Path,
    branch: &str,
    policy: CheckoutRepairPolicy,
) -> Result<CheckoutChanges, String> {
    let status = git.checkout_status(repo)?;
    let regenerable = |path: &str| policy.regenerable_paths.contains(&path);
    let untracked: Vec<&str> = porcelain_entries(&status)
        .filter(|entry| entry.untracked)
        .map(|entry| entry.path)
        .collect();
    let blocking: Vec<PorcelainEntry<'_>> = porcelain_entries(&status)
        .filter(|entry| !entry.untracked && !regenerable(entry.path))
        .collect();
    if blocking.is_empty() {
        return Ok(CheckoutChanges::Clean);
    }
    let paths: Vec<String> = blocking
        .iter()
        .map(|entry| entry.path.to_string())
        .collect();
    // A stale index is a difference between the index and HEAD. Without one
    // staged change the index is HEAD's tree and there is nothing to recognise.
    if blocking.iter().all(|entry| entry.staged == ' ') {
        return Ok(CheckoutChanges::Edits(paths));
    }
    let Some(from) = index_matches_export_origin(git, repo, branch, policy)? else {
        return Ok(CheckoutChanges::Edits(paths));
    };
    let edits: Vec<String> = blocking
        .iter()
        .filter(|entry| entry.worktree != ' ' || untracked.contains(&entry.path))
        .map(|entry| entry.path.to_string())
        .collect();
    Ok(if edits.is_empty() {
        CheckoutChanges::StaleAfterLanding { from, paths }
    } else {
        CheckoutChanges::StaleWithEdits { from, paths, edits }
    })
}

/// The export origin whose tree the index holds, if any, comparing the
/// branch's most recent export origins newest first.
fn index_matches_export_origin<G: CheckoutGit + ?Sized>(
    git: &G,
    repo: &Path,
    branch: &str,
    policy: CheckoutRepairPolicy,
) -> Result<Option<String>, String> {
    for origin in export_origins(git, repo, branch)? {
        let mut args: Vec<String> = ["diff-index", "--cached", "--quiet", &origin, "--", "."]
            .into_iter()
            .map(String::from)
            .collect();
        args.extend(
            policy
                .regenerable_paths
                .iter()
                .map(|path| format!(":(exclude){path}")),
        );
        // Exit 0 means no difference; 1 means a difference, and anything else
        // (an unreadable commit) is no match either.
        if git.checkout_run(repo, args)?.success {
            return Ok(Some(origin));
        }
    }
    Ok(None)
}

/// The commits jj exports most recently moved `refs/heads/<branch>` away from,
/// newest first, read from the branch's reflog. A missing reflog is no origins.
fn export_origins<G: CheckoutGit + ?Sized>(
    git: &G,
    repo: &Path,
    branch: &str,
) -> Result<Vec<String>, String> {
    let located = git.checkout_run(
        repo,
        vec![
            "rev-parse".into(),
            "--git-path".into(),
            format!("logs/refs/heads/{branch}"),
        ],
    )?;
    if !located.success {
        return Ok(Vec::new());
    }
    let reflog = repo.join(located.stdout.trim());
    let text = match std::fs::read_to_string(&reflog) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(format!("read {}: {error}", reflog.display())),
    };
    let mut origins: Vec<String> = Vec::new();
    for line in text.lines().rev() {
        let Some((entry, message)) = line.split_once('\t') else {
            continue;
        };
        if message.trim() != JJ_EXPORT_REFLOG_MESSAGE {
            continue;
        }
        let Some(old) = entry.split_whitespace().next() else {
            continue;
        };
        if is_object_id(old)
            && old.bytes().any(|byte| byte != b'0')
            && !origins.iter().any(|o| o == old)
        {
            origins.push(old.to_string());
            if origins.len() == EXPORT_ORIGINS_CONSIDERED {
                break;
            }
        }
    }
    Ok(origins)
}

/// Outcome of a [`repair_checkout`] attempt, made explicit so callers can tell
/// a repaired or already-current checkout from one the repair declined. A
/// declined repair must NOT be followed by a `git pull`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepairOutcome {
    /// HEAD was attached to the branch with no stale index: nothing to repair.
    Current,
    /// HEAD is now attached to the branch and the tree is at its tip.
    Repaired,
    /// The checkout carries the user's own uncommitted edits, so it was left
    /// exactly as it was (a warning named the state and the manual repair).
    DeclinedDirty,
    /// HEAD is attached to a different branch, which no export detaches.
    OnOtherBranch,
}

/// Bring a checkout an export left behind `branch` up to the branch tip, with
/// HEAD attached: the ONE canonical repair. Used by the export wrapper
/// (`crate::jj::export_git_preserving_checkout`, synchronously at the export
/// choke point) and by the host's checkout reconciliation and merge gate, which
/// finish any repair a lost race left undone.
///
/// It repairs two states:
/// - HEAD detached (by the export) with a clean tree.
/// - The stale index an interrupted repair leaves, detached or attached: see
///   [`CheckoutChanges::StaleAfterLanding`].
///
/// The tree moves FIRST. While HEAD is detached, `reset --hard` moves HEAD and
/// the tree together, so if it fails (another process holds `index.lock`) HEAD
/// stays detached at a commit whose tree matches the checkout: behind, never
/// showing the landing's reverse as staged changes. Only then does
/// `symbolic-ref` attach HEAD, which needs `HEAD.lock`, not `index.lock`. Each
/// step waits out lock contention for [`LOCK_PATIENCE`] and never removes a
/// lock file.
///
/// Clean-tree guard: any other tracked change beyond the policy's regenerable
/// paths is the user's work, so the checkout is left untouched and a warning
/// names the manual repair. A failing step surfaces as an error (the export
/// wrapper downgrades it to a warning; the next reconcile pass retries).
pub fn repair_checkout<G: CheckoutGit + ?Sized>(
    git: &G,
    repo: &Path,
    branch: &str,
    policy: CheckoutRepairPolicy,
) -> Result<RepairOutcome, String> {
    repair_checkout_patiently(git, repo, branch, policy, LOCK_PATIENCE)
}

/// [`repair_checkout`] with an explicit lock-contention schedule: one retry per
/// delay. Tests pass a short or empty schedule.
pub fn repair_checkout_patiently<G: CheckoutGit + ?Sized>(
    git: &G,
    repo: &Path,
    branch: &str,
    policy: CheckoutRepairPolicy,
    patience: &[Duration],
) -> Result<RepairOutcome, String> {
    let detached = match checkout_head_branch(git, repo)? {
        None => true,
        Some(current) if current == branch => false,
        Some(_) => return Ok(RepairOutcome::OnOtherBranch),
    };
    match classify_checkout_changes(git, repo, branch, policy)? {
        CheckoutChanges::Clean if !detached => return Ok(RepairOutcome::Current),
        CheckoutChanges::Clean => {}
        CheckoutChanges::StaleAfterLanding { from, .. } => log::info!(
            "Checkout {} holds the tree of {from}, which a Cairn landing moved '{branch}' away \
             from, with no other edits; updating it to the branch tip",
            repo.display()
        ),
        CheckoutChanges::StaleWithEdits { from, edits, .. } => {
            log::warn!(
                "Checkout {repo}'s index still holds the tree of {from}, from before a Cairn \
                 landing moved '{branch}', and its files also carry edits to {files}; leaving it \
                 untouched to preserve them. {recovery}",
                repo = repo.display(),
                files = edits.join(", "),
                recovery = stale_with_edits_recovery(repo, branch),
            );
            return Ok(RepairOutcome::DeclinedDirty);
        }
        CheckoutChanges::Edits(paths) => {
            log::warn!(
                "Checkout {repo} is behind '{branch}' but has uncommitted changes to {files}; \
                 leaving it untouched to preserve them. Repair manually with \
                 `git -C {repo} reset --hard {branch}` then \
                 `git -C {repo} symbolic-ref HEAD refs/heads/{branch}` once they are saved.",
                repo = repo.display(),
                files = paths.join(", "),
            );
            return Ok(RepairOutcome::DeclinedDirty);
        }
    }

    let tip = format!("refs/heads/{branch}");
    run_git_patiently(
        git,
        repo,
        &["reset", "--hard", &tip],
        "update checkout to branch tip",
        patience,
    )?;
    if detached {
        run_git_patiently(
            git,
            repo,
            &["symbolic-ref", "HEAD", &tip],
            "re-attach HEAD to branch",
            patience,
        )?;
    }
    log::info!("Brought checkout HEAD to '{branch}' at its tip");
    Ok(RepairOutcome::Repaired)
}

/// The manual recovery for [`CheckoutChanges::StaleWithEdits`]: keep the edits
/// as a patch against the stale index, move to the tip, and re-apply them.
pub fn stale_with_edits_recovery(repo: &Path, branch: &str) -> String {
    let repo = repo.display();
    format!(
        "Do not commit the staged changes: they are the reverse of commits Cairn landed. To keep \
         your edits, run `git -C {repo} diff > edits.patch`, `git -C {repo} reset --hard {branch}`, \
         then `git -C {repo} apply edits.patch`."
    )
}

/// The branch HEAD is attached to, or `None` when it is detached.
fn checkout_head_branch<G: CheckoutGit + ?Sized>(
    git: &G,
    repo: &Path,
) -> Result<Option<String>, String> {
    let out = git.checkout_run(
        repo,
        vec!["symbolic-ref".into(), "--quiet".into(), "HEAD".into()],
    )?;
    if out.success {
        let reference = out.stdout.trim();
        // A symref outside refs/heads is not a branch an export moves; report it
        // by its full name so it never equals a branch.
        return Ok(Some(
            reference
                .strip_prefix("refs/heads/")
                .unwrap_or(reference)
                .to_string(),
        ));
    }
    // `--quiet` makes a detached HEAD a silent non-zero exit; anything said on
    // stderr is a real failure.
    if out.stderr.trim().is_empty() {
        Ok(None)
    } else {
        Err(format!("read checkout HEAD failed: {}", out.stderr.trim()))
    }
}

/// Whether git refused because another process holds one of its `.lock` files.
fn is_lock_contention(stderr: &str) -> bool {
    stderr.contains(".lock")
        && (stderr.contains("File exists") || stderr.contains("Another git process"))
}

/// Run a git subcommand, retrying through lock contention once per `patience`
/// delay, and fail (with stderr) on any other non-zero exit.
fn run_git_patiently<G: CheckoutGit + ?Sized>(
    git: &G,
    repo: &Path,
    args: &[&str],
    ctx: &str,
    patience: &[Duration],
) -> Result<(), String> {
    let mut delays = patience.iter();
    loop {
        let out = git.checkout_run(repo, args.iter().map(|arg| arg.to_string()).collect())?;
        if out.success {
            return Ok(());
        }
        let stderr = out.stderr.trim();
        match delays.next() {
            Some(delay) if is_lock_contention(stderr) => {
                log::debug!("{ctx}: git lock held by another process; retrying in {delay:?}");
                std::thread::sleep(*delay);
            }
            _ => return Err(format!("{ctx} failed: {stderr}")),
        }
    }
}

#[cfg(test)]
mod tests;
