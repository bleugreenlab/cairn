use cairn_platform::services::{GitClient, GitOutput};
use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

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

#[derive(Clone, Copy, Debug, Default)]
pub struct CheckoutRepairPolicy {
    pub regenerable_paths: &'static [&'static str],
}

pub const JJ_EXPORT_REFLOG_MESSAGE: &str = "export from jj";

// WHY: editors' git integrations take `index.lock` briefly whenever `.git` changes, as an export does.
pub const LOCK_PATIENCE: &[Duration] = &[
    Duration::from_millis(50),
    Duration::from_millis(100),
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_millis(1000),
    Duration::from_millis(1500),
    Duration::from_millis(1600),
];

const EXPORT_ORIGINS_CONSIDERED: usize = 8;

pub fn dirty_tracked_paths_from_porcelain(status: &str) -> Vec<String> {
    porcelain_entries(status)
        .filter_map(|entry| (!entry.untracked).then(|| entry.path.to_string()))
        .collect()
}

struct PorcelainEntry<'a> {
    staged: char,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckoutChanges {
    Clean,
    StaleAfterLanding {
        from: String,
        paths: Vec<String>,
    },
    StaleWithEdits {
        from: String,
        paths: Vec<String>,
        edits: Vec<String>,
    },
    Edits(Vec<String>),
}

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
        if git.checkout_run(repo, args)?.success {
            return Ok(Some(origin));
        }
    }
    Ok(None)
}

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
        let mut fields = entry.split_whitespace();
        let (Some(old), Some(new)) = (fields.next(), fields.next()) else {
            break;
        };
        if !is_object_id(old)
            || !old.bytes().any(|byte| byte != b'0')
            || !is_object_id(new)
            || old == new
            || !is_ancestor(git, repo, old, new)
            || !is_ancestor(git, repo, new, &format!("refs/heads/{branch}"))
        {
            break;
        }
        if !origins.iter().any(|o| o == old) {
            origins.push(old.to_string());
            if origins.len() == EXPORT_ORIGINS_CONSIDERED {
                break;
            }
        }
    }
    Ok(origins)
}

fn is_ancestor<G: CheckoutGit + ?Sized>(git: &G, repo: &Path, old: &str, new: &str) -> bool {
    git.checkout_run(
        repo,
        vec![
            "merge-base".into(),
            "--is-ancestor".into(),
            old.into(),
            new.into(),
        ],
    )
    .is_ok_and(|output| output.success)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RepairOutcome {
    Current,
    Repaired,
    DeclinedDirty,
    OnOtherBranch,
    DeclinedUntracked(Vec<String>),
    DeclinedUnknown(String),
}

pub fn repair_checkout<G: CheckoutGit + ?Sized>(
    git: &G,
    repo: &Path,
    branch: &str,
    policy: CheckoutRepairPolicy,
) -> Result<RepairOutcome, String> {
    repair_checkout_patiently(git, repo, branch, policy, LOCK_PATIENCE)
}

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
    let holds = match classify_checkout_changes(git, repo, branch, policy)? {
        CheckoutChanges::Clean if !detached => return Ok(RepairOutcome::Current),
        CheckoutChanges::Clean => "HEAD".to_string(),
        CheckoutChanges::StaleAfterLanding { from, .. } => {
            log::info!(
                "Checkout {} holds the tree of {from}, which a Cairn landing moved '{branch}' \
                 away from, with no other edits; updating it to the branch tip",
                repo.display()
            );
            from
        }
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
    };

    match untracked_collisions(git, repo, &holds, branch) {
        Ok(paths) if paths.is_empty() => {}
        Ok(paths) => {
            log::info!(
                "Left checkout {} behind '{branch}': the branch adds {}, which it holds \
                 untracked with other contents",
                repo.display(),
                paths.join(", ")
            );
            return Ok(RepairOutcome::DeclinedUntracked(paths));
        }
        Err(why) => {
            log::warn!(
                "Left checkout {} behind '{branch}': could not tell whether the branch adds a \
                 path it holds untracked ({why})",
                repo.display()
            );
            return Ok(RepairOutcome::DeclinedUnknown(why));
        }
    }

    let tip = format!("refs/heads/{branch}");
    if !is_ancestor(git, repo, &holds, &tip) {
        return Ok(RepairOutcome::DeclinedUnknown(
            "the checkout's prior tip is not an ancestor of the branch".into(),
        ));
    }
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

pub fn stale_with_edits_recovery(repo: &Path, branch: &str) -> String {
    let repo = repo.display();
    format!(
        "Do not commit the staged changes: they are the reverse of commits Cairn landed. To keep \
         your edits, run `git -C {repo} diff > edits.patch`, `git -C {repo} reset --hard {branch}`, \
         then `git -C {repo} apply edits.patch`."
    )
}

// WHY: under Windows' 32,767-character command line, with room for the command itself.
const ARGUMENT_BYTES: usize = 24_000;

fn batches<T: AsRef<str>>(items: &[T], overhead: usize) -> Vec<&[T]> {
    let mut runs = Vec::new();
    let (mut start, mut bytes) = (0, 0);
    for (index, item) in items.iter().enumerate() {
        let length = item.as_ref().len() + overhead;
        if index > start && bytes + length > ARGUMENT_BYTES {
            runs.push(&items[start..index]);
            (start, bytes) = (index, 0);
        }
        bytes += length;
    }
    if start < items.len() {
        runs.push(&items[start..]);
    }
    runs
}

pub fn untracked_collisions<G: CheckoutGit + ?Sized>(
    git: &G,
    repo: &Path,
    holds: &str,
    branch: &str,
) -> Result<Vec<String>, String> {
    let run = |args: Vec<String>| -> Result<String, String> {
        let verb = args.first().cloned().unwrap_or_default();
        let out = git.checkout_run(repo, args)?;
        if out.success {
            Ok(out.stdout)
        } else {
            Err(format!("git {verb} failed: {}", out.stderr.trim()))
        }
    };
    let words = |words: &[&str]| {
        words
            .iter()
            .map(|word| word.to_string())
            .collect::<Vec<_>>()
    };
    let nul_separated = |text: &str| -> Vec<String> {
        text.split('\0')
            .filter(|path| !path.is_empty())
            .map(str::to_string)
            .collect()
    };
    let added = nul_separated(&run(words(&[
        "diff",
        "--name-only",
        "--no-renames",
        "-z",
        "--diff-filter=A",
        holds,
        branch,
    ]))?);
    if added.is_empty() {
        return Ok(Vec::new());
    }
    let folders = |path: &str| -> Vec<String> {
        Path::new(path)
            .ancestors()
            .skip(1)
            .filter(|ancestor| !ancestor.as_os_str().is_empty())
            .map(|ancestor| ancestor.to_string_lossy().replace('\\', "/"))
            .collect()
    };
    let standing: BTreeSet<String> = added
        .iter()
        .flat_map(|path| folders(path))
        .filter(|folder| {
            std::fs::symlink_metadata(repo.join(folder)).is_ok_and(|meta| !meta.is_dir())
        })
        .collect();
    let mut others = BTreeSet::new();
    let asked: Vec<&String> = added.iter().chain(standing.iter()).collect();
    for batch in batches(&asked, ":(literal)".len() + 1) {
        let mut args = words(&["ls-files", "-z", "--others", "--"]);
        args.extend(batch.iter().map(|path| format!(":(literal){path}")));
        others.extend(nul_separated(&run(args)?));
    }
    if others.is_empty() {
        return Ok(Vec::new());
    }
    let mut blocking = BTreeSet::new();
    let mut compare = Vec::new();
    for path in &added {
        let beneath = format!("{path}/");
        let in_the_way: Vec<String> = others
            .range(beneath.clone()..)
            .take_while(|other| other.starts_with(&beneath))
            .chain(folders(path).iter().filter_map(|folder| others.get(folder)))
            .cloned()
            .collect();
        if !in_the_way.is_empty() {
            blocking.extend(in_the_way);
        } else if others.contains(path) {
            if std::fs::symlink_metadata(repo.join(path)).is_ok_and(|meta| meta.is_file()) {
                compare.push(path.clone());
            } else {
                blocking.insert(path.clone());
            }
        }
    }
    for batch in batches(&compare, branch.len() + 2) {
        let mut here = words(&["hash-object", "--"]);
        here.extend(batch.iter().cloned());
        let mut there = words(&["rev-parse"]);
        there.extend(batch.iter().map(|path| format!("{branch}:{path}")));
        let (here, there) = (run(here)?, run(there)?);
        let (here, there): (Vec<&str>, Vec<&str>) =
            (here.lines().collect(), there.lines().collect());
        if here.len() != batch.len() || there.len() != batch.len() {
            return Err("git did not name an object for every file".to_string());
        }
        for ((path, here), there) in batch.iter().zip(here).zip(there) {
            if here.trim() != there.trim() {
                blocking.insert(path.clone());
            }
        }
    }
    Ok(blocking.into_iter().collect())
}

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
        return Ok(Some(
            reference
                .strip_prefix("refs/heads/")
                .unwrap_or(reference)
                .to_string(),
        ));
    }
    if out.stderr.trim().is_empty() {
        Ok(None)
    } else {
        Err(format!("read checkout HEAD failed: {}", out.stderr.trim()))
    }
}

fn is_lock_contention(stderr: &str) -> bool {
    stderr.contains(".lock")
        && (stderr.contains("File exists") || stderr.contains("Another git process"))
}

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
#[cfg(test)]
mod untracked_tests;
