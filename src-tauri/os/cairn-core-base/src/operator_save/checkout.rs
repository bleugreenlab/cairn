use super::*;
use crate::checkout_fs::PathError;

pub(super) enum CheckoutState {
    Unversioned,
    OnBranch { root: PathBuf, branch: String },
}

pub(super) const LITERAL_PATHSPECS: (&str, &str) = ("GIT_LITERAL_PATHSPECS", "1");

pub(super) fn git_in(dir: &Path, args: &[&str]) -> Result<std::process::Output, String> {
    cairn_platform::env::git()
        .env(LITERAL_PATHSPECS.0, LITERAL_PATHSPECS.1)
        .args(args)
        .current_dir(dir)
        .output()
        .map_err(|error| format!("run git {}: {error}", args.join(" ")))
}

pub(super) fn git_text(dir: &Path, args: &[&str]) -> Option<String> {
    let output = git_in(dir, args).ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
}

pub(super) fn checkout_state(checkout: &Path) -> Result<CheckoutState, String> {
    let Some(root) = git_text(checkout, &["rev-parse", "--show-toplevel"]) else {
        if checkout
            .ancestors()
            .any(|parent| parent.join(".git").exists())
        {
            return Err(
                "could not be read with git, so there was no safe way to commit the change."
                    .to_string(),
            );
        }
        return Ok(CheckoutState::Unversioned);
    };
    let git_dir = git_text(checkout, &["rev-parse", "--absolute-git-dir"])
        .map(PathBuf::from)
        .ok_or_else(|| {
            "could not be read with git, so there was no safe way to commit the change.".to_string()
        })?;
    for (marker, operation) in [
        ("MERGE_HEAD", "merge"),
        ("rebase-merge", "rebase"),
        ("rebase-apply", "rebase"),
        ("CHERRY_PICK_HEAD", "cherry-pick"),
        ("REVERT_HEAD", "revert"),
    ] {
        if git_dir.join(marker).exists() {
            return Err(format!(
                "is in the middle of a {operation}. Finish or abort it in your git client, then save again."
            ));
        }
    }
    if git_text(checkout, &["ls-files", "--unmerged"]).is_some_and(|out| !out.is_empty()) {
        return Err(
            "has unresolved merge conflicts. Resolve them in your git client, then save again."
                .to_string(),
        );
    }
    let Some(branch) = git_text(checkout, &["symbolic-ref", "--quiet", "--short", "HEAD"]) else {
        return Err("isn't on a branch (its HEAD is detached), so there is no branch to commit the change to. Check out a branch in your git client, then save again.".to_string());
    };
    Ok(CheckoutState::OnBranch {
        root: PathBuf::from(root),
        branch,
    })
}

#[derive(Clone)]
pub(super) struct RepoFile {
    pub(super) path: String,
    pub(super) bytes: Option<Vec<u8>>,
    pub(super) base: Option<Vec<u8>>,
    pub(super) kind: FileKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FileKind {
    Tracked,
    Untracked,
    Ignored,
}

pub(super) fn classify(root: &Path, files: &mut [RepoFile]) -> Result<(), String> {
    for file in files {
        let listed = git_in(root, &["ls-files", "--error-unmatch", "--", &file.path])
            .map_err(|error| format!("could not be read with git ({error})."))?;
        let tracked = match listed.status.code() {
            Some(0) => true,
            Some(1) => false,
            _ => {
                return Err(format!(
                    "could not be read with git ({}).",
                    String::from_utf8_lossy(&listed.stderr).trim()
                ))
            }
        };
        file.kind = if tracked {
            FileKind::Tracked
        } else if git_ignores(root, &file.path)? {
            FileKind::Ignored
        } else {
            FileKind::Untracked
        };
    }
    Ok(())
}

pub(super) fn check_local_provenance(
    project: &ProjectSourceContext,
    root: &Path,
    files: &mut [RepoFile],
) -> Result<(), String> {
    for file in files.iter() {
        checkout_fs::ensure_link_free(root, &file.path)
            .map_err(|error| link_refusal(&project.project_key, error))?;
    }
    classify(root, files).map_err(|why| format!("Not saved: the checkout {why}"))?;
    if let Some(file) = files.iter().find(|file| file.kind != FileKind::Ignored) {
        return Err(format!(
            "Not saved: {} is no longer an untracked, ignored file in {}. Save again.",
            file.path, project.project_key
        ));
    }
    moved_under_the_save(
        project,
        files,
        |file| checkout_fs::read(root, &file.path).ok().flatten(),
        "local files",
    )
}

// WHY: Git check-ignore rejects literal pathspec mode; its operands are already literal paths.
pub(super) fn git_ignores(dir: &Path, path: &str) -> Result<bool, String> {
    let output = cairn_platform::env::git()
        .args(["check-ignore", "-q", "--", path])
        .current_dir(dir)
        .output()
        .map_err(|error| format!("could not be read with git ({error})."))?;
    match output.status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => Err(format!(
            "could not be read with git ({}).",
            String::from_utf8_lossy(&output.stderr).trim()
        )),
    }
}

pub(super) fn link_refusal(project_key: &str, error: PathError) -> String {
    match error {
        PathError::Link(component) => format!(
            "Not saved: {component} in {project_key} is a link. Settings does not follow links, because the file behind one can be anywhere, chosen by whoever made the link; edit the file by hand. Nothing was changed."
        ),
        PathError::Io(why) => format!(
            "Not saved: Cairn could not read your checkout of {project_key} ({why}). Nothing was changed."
        ),
    }
}

pub(super) fn path_phrase(error: PathError) -> String {
    match error {
        PathError::Link(component) => {
            format!("{component} is a link, which Settings does not follow")
        }
        PathError::Io(why) => why,
    }
}

#[derive(Default)]
pub(super) struct LocalWrites {
    pub(super) done: Vec<String>,
    pub(super) moved: Vec<String>,
    pub(super) failed: Vec<(String, String)>,
    pub(super) left: Vec<String>,
}

impl LocalWrites {
    fn nothing_written(&self, project_key: &str) -> String {
        match self.moved.first() {
            Some(path) => format!(
                "Not saved: {path} changed in {project_key} since this save began. Nothing was changed; save again."
            ),
            None => format!(
                "Not saved: Cairn could not write {}. Nothing was changed.",
                failures(&self.failed)
            ),
        }
    }

    fn warnings(&self, project_key: &str) -> Vec<String> {
        let mut warnings: Vec<String> = self
            .moved
            .iter()
            .map(|path| {
                format!(
                    "{path} changed in {project_key} since this save began, so it was left as it is; save again to change it."
                )
            })
            .collect();
        if !self.failed.is_empty() {
            warnings.push(format!("Cairn could not write {}.", failures(&self.failed)));
        }
        warnings.extend(self.left.iter().map(|folder| {
            format!(
                "{folder} still holds files this save did not read (such as ignored files or links), so the folder was left in place."
            )
        }));
        warnings
    }
}

pub(super) fn failures(failed: &[(String, String)]) -> String {
    failed
        .iter()
        .map(|(path, why)| format!("{path} ({why})"))
        .collect::<Vec<_>>()
        .join(", ")
}

pub(super) fn write_repo_files(root: &Path, files: &[RepoFile]) -> LocalWrites {
    let mut writes = LocalWrites::default();
    for file in files {
        match write_repo_file(root, file) {
            Ok(true) => writes.done.push(file.path.clone()),
            Ok(false) => writes.moved.push(file.path.clone()),
            Err(why) => writes.failed.push((file.path.clone(), why)),
        }
    }
    writes
}

pub(super) fn write_repo_file(root: &Path, file: &RepoFile) -> Result<bool, String> {
    let create = file.bytes.is_some() && file.base.is_none();
    let Some((folder, name)) =
        checkout_fs::parent_of(root, &file.path, create).map_err(path_phrase)?
    else {
        return Ok(file.base.is_none());
    };
    if folder.read(&name).map_err(path_phrase)? != file.base {
        return Ok(false);
    }
    match &file.bytes {
        Some(bytes) => folder.replace(&name, bytes),
        None => folder.remove(&name),
    }
    .map_err(path_phrase)?;
    Ok(true)
}

pub(super) fn sweep_save_temporaries(checkout: &Path) {
    checkout_fs::sweep_temporaries(
        checkout,
        cairn_config::project_source::PROJECT_DIR,
        &["node_modules", ".git"],
    );
}

pub(super) fn local_receipt(
    committed: Option<OperatorSaveReceipt>,
    local: &[RepoFile],
    written: LocalWrites,
    project: &ProjectSourceContext,
) -> Result<OperatorSaveReceipt, String> {
    let key = project.project_key.as_str();
    if committed.is_none() && written.done.is_empty() && !local.is_empty() {
        return Err(written.nothing_written(key));
    }
    let done = |file: &&RepoFile| written.done.contains(&file.path);
    let saved: Vec<&str> = local
        .iter()
        .filter(done)
        .filter(|file| file.bytes.is_some())
        .map(|file| file.path.as_str())
        .collect();
    let removed: Vec<&str> = local
        .iter()
        .filter(done)
        .filter(|file| file.bytes.is_none())
        .map(|file| file.path.as_str())
        .collect();
    let mut sentences = Vec::new();
    if !saved.is_empty() {
        let (it, was) = if saved.len() == 1 {
            ("it", "it was")
        } else {
            ("them", "they were")
        };
        sentences.push(format!(
            "Saved {} in {key}. git ignores {it} here, so {was} written and not committed.",
            saved.join(", ")
        ));
    }
    if !removed.is_empty() {
        let it = if removed.len() == 1 { "it" } else { "them" };
        sentences.push(format!(
            "Deleted {} in {key}. git does not track {it}, so there was nothing to commit.",
            removed.join(", ")
        ));
    }
    let warnings = written.warnings(key);
    let mut receipt = match committed {
        Some(receipt) if receipt.outcome != SaveOutcome::Unchanged || written.done.is_empty() => {
            receipt
        }
        _ => OperatorSaveReceipt {
            outcome: SaveOutcome::Written,
            warnings: Vec::new(),
            files: Vec::new(),
            branch: None,
            commit: None,
            published: false,
            settings_revision: None,
            included_uncommitted: Vec::new(),
            summary: String::new(),
        },
    };
    receipt.files.extend(written.done.iter().cloned());
    let mut parts = vec![receipt.summary.clone()];
    parts.extend(sentences);
    parts.extend(warnings.iter().cloned());
    receipt.summary = parts.join(" ").trim().to_string();
    receipt.warnings.extend(warnings);
    Ok(receipt)
}

pub(super) fn ignored_refusal(dir: &Path, project_key: &str, path: &str) -> String {
    let in_folder = Path::new(path)
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .is_some_and(|parent| git_ignores(dir, &parent.to_string_lossy()) == Ok(true));
    let place = if in_folder {
        "in a folder git ignores"
    } else {
        "as a file git ignores"
    };
    format!(
        "Not saved: {path} already exists in {project_key} {place}, and this save would have replaced it without reading it. Edit that definition instead, or change the file directly. Nothing was changed."
    )
}

pub(super) fn repo_checkout_prefix(checkout: &Path, root: &Path) -> Result<PathBuf, String> {
    let canonical = |path: &Path| {
        path.canonicalize()
            .map_err(|error| format!("resolve {}: {error}", path.display()))
    };
    canonical(checkout)?
        .strip_prefix(canonical(root)?)
        .map(Path::to_path_buf)
        .map_err(|_| format!("{} is not inside its git work tree", checkout.display()))
}

pub(super) fn repo_paths(
    checkout: &Path,
    root: &Path,
    effects: &[(String, Option<Vec<u8>>)],
    before: &BTreeMap<String, Vec<u8>>,
) -> Result<Vec<RepoFile>, String> {
    let library =
        repo_checkout_prefix(checkout, root)?.join(cairn_config::project_source::PROJECT_DIR);
    Ok(effects
        .iter()
        .map(|(path, bytes)| RepoFile {
            path: library.join(path).to_string_lossy().replace('\\', "/"),
            bytes: bytes.clone(),
            base: before.get(path).cloned(),
            kind: FileKind::Tracked,
        })
        .collect())
}

pub(super) fn moved_under_the_save(
    project: &ProjectSourceContext,
    files: &[RepoFile],
    now: impl Fn(&RepoFile) -> Option<Vec<u8>>,
    at: &str,
) -> Result<(), String> {
    match files.iter().find(|file| now(file) != file.base) {
        Some(file) => Err(moved_message(project, &file.path, at)),
        None => Ok(()),
    }
}

pub(super) fn moved_message(project: &ProjectSourceContext, path: &str, at: &str) -> String {
    format!(
        "Not saved: {path} changed in {} since this save began ({}). Nothing was changed; save again.",
        project.project_key,
        short(at)
    )
}

pub(super) fn blob_at(root: &Path, commit: &str, path: &str) -> Option<Vec<u8>> {
    let output = git_in(root, &["cat-file", "blob", &format!("{commit}:{path}")]).ok()?;
    output.status.success().then_some(output.stdout)
}

pub(super) fn listing<'a>(files: impl IntoIterator<Item = &'a RepoFile>) -> String {
    files
        .into_iter()
        .map(|file| file.path.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

pub(super) fn short(commit: &str) -> &str {
    &commit[..commit.len().min(10)]
}

pub(super) fn dirty_paths(root: &Path, files: &[RepoFile]) -> Result<Vec<String>, String> {
    let mut args = vec!["status", "--porcelain=v1", "--untracked-files=all", "--"];
    args.extend(files.iter().map(|file| file.path.as_str()));
    let output = git_in(root, &args)?;
    if !output.status.success() {
        return Err(format!(
            "could not be read with git ({}).",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(files
        .iter()
        .filter(|file| {
            String::from_utf8_lossy(&output.stdout).lines().any(|line| {
                line.get(3..)
                    .is_some_and(|path| path.trim_matches('"') == file.path)
            })
        })
        .map(|file| file.path.clone())
        .collect())
}

pub(super) fn write_unversioned(
    project: &ProjectSourceContext,
    effects: &[(String, Option<Vec<u8>>)],
) -> Result<OperatorSaveReceipt, String> {
    apply_effects(project, effects)?;
    let files: Vec<String> = effects
        .iter()
        .map(|(path, _)| format!("{}/{path}", cairn_config::project_source::PROJECT_DIR))
        .collect();
    Ok(OperatorSaveReceipt {
        outcome: SaveOutcome::Written,
        warnings: Vec::new(),
        summary: format!(
            "Saved {} in {}. The folder isn't a git checkout, so nothing was committed.",
            files.join(", "),
            project.project_key
        ),
        files,
        branch: None,
        commit: None,
        published: false,
        settings_revision: None,
        included_uncommitted: Vec::new(),
    })
}

pub(super) fn apply_effects(
    project: &ProjectSourceContext,
    effects: &[(String, Option<Vec<u8>>)],
) -> Result<(), String> {
    let refused = |error| link_refusal(&project.project_key, error);
    for (path, bytes) in effects {
        let rel = format!("{}/{path}", cairn_config::project_source::PROJECT_DIR);
        let Some((folder, name)) =
            checkout_fs::parent_of(&project.checkout, &rel, bytes.is_some()).map_err(refused)?
        else {
            continue;
        };
        match bytes {
            Some(bytes) => folder.replace(&name, bytes),
            None => folder.remove(&name),
        }
        .map_err(refused)?;
    }
    Ok(())
}

pub(super) fn commit_on_branch(
    project: &ProjectSourceContext,
    root: &Path,
    branch: &str,
    default: &str,
    files: &[RepoFile],
    message: &str,
) -> Result<OperatorSaveReceipt, String> {
    let included_uncommitted = dirty_paths(root, files).map_err(|why| {
        format!(
            "Not saved: your checkout of {} at {} {why} Nothing was changed.",
            project.project_key,
            project.checkout.display()
        )
    })?;
    let written = write_repo_files(root, files);
    if written.done.is_empty() {
        return Err(written.nothing_written(&project.project_key));
    }
    let warnings = written.warnings(&project.project_key);
    let files: Vec<&RepoFile> = files
        .iter()
        .filter(|file| written.done.contains(&file.path))
        .collect();
    let included_uncommitted: Vec<String> = included_uncommitted
        .into_iter()
        .filter(|path| written.done.contains(path))
        .collect();
    let paths: Vec<PathBuf> = files.iter().map(|file| root.join(&file.path)).collect();
    let commit = cairn_config::commit_config_paths(&paths, message)
        .into_iter()
        .map(|(_, sha)| sha)
        .next();
    let listed = listing(files.iter().copied());
    let mut summary = match &commit {
        Some(sha) => {
            let mut summary = format!(
                "On branch {branch} (not {default}): saved {listed} and committed it as {} in your checkout of {}.",
                short(sha),
                project.project_key
            );
            if !included_uncommitted.is_empty() {
                summary.push_str(&format!(
                    " The commit also includes your earlier uncommitted edits to {}.",
                    included_uncommitted.join(", ")
                ));
            }
            summary
        }
        None => format!(
            "On branch {branch} (not {default}): saved {listed} in your checkout of {}, but git did not make the commit, so the change is uncommitted. Commit it in your git client.",
            project.project_key
        ),
    };
    for warning in &warnings {
        summary.push(' ');
        summary.push_str(warning);
    }
    Ok(OperatorSaveReceipt {
        outcome: if commit.is_some() {
            SaveOutcome::Committed
        } else {
            SaveOutcome::Written
        },
        warnings,
        files: files.iter().map(|file| file.path.clone()).collect(),
        branch: commit.as_ref().map(|_| branch.to_string()),
        commit,
        published: false,
        settings_revision: None,
        included_uncommitted,
        summary,
    })
}
