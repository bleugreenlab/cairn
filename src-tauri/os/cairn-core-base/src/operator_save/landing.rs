use super::*;
use crate::merge_requests::landing_journal::request_publication_pending;
use crate::storage::RowExt;

pub(super) const SAVE_BRANCH_PREFIX: &str = "request/operator-save-";

pub(super) const SAVE_BRANCH_GRACE_SECS: u64 = 24 * 60 * 60;

pub(super) enum Earlier {
    Nothing,
    Finished { note: String, files: Vec<String> },
    Explains(String),
}

pub(super) async fn earlier_saves(
    host: &dyn OperatorSaveHost,
    project: &ProjectSourceContext,
) -> Result<Earlier, String> {
    let Some(root) =
        git_text(&project.checkout, &["rev-parse", "--show-toplevel"]).map(PathBuf::from)
    else {
        return Ok(Earlier::Nothing);
    };
    let store = crate::jj::project_store_dir(host.config_dir(), &project.checkout);
    let markers: Vec<String> = crate::jj::local_bookmark_names(&store)
        .unwrap_or_default()
        .into_iter()
        .filter(|name| name.starts_with(SAVE_BRANCH_PREFIX))
        .collect();
    if markers.is_empty() {
        return Ok(Earlier::Nothing);
    }
    let default = default_branch(host, project).await?;
    let jj = host.jj();
    let detached = git_text(&root, &["symbolic-ref", "--quiet", "HEAD"]).is_none();
    let head = git_text(&root, &["rev-parse", "HEAD"]).unwrap_or_default();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());
    let mut earlier = Earlier::Nothing;
    for name in markers {
        let Some(commit) = crate::jj::bookmark_commit(&jj, &store, &name) else {
            continue;
        };
        let landed = crate::jj::bookmark_landed_in(&jj, &store, &name, &default);
        let parent = git_text(&root, &["rev-parse", &format!("{commit}^")]).unwrap_or_default();
        let retire = || host.retire_request_branch(&project.project_id, &name, &default, &commit);
        if detached
            && landed
            && !head.is_empty()
            && head == parent
            && !matches!(earlier, Earlier::Finished { .. })
        {
            let files: Vec<String> = git_text(&root, &["diff", "--name-only", &parent, &commit])
                .unwrap_or_default()
                .lines()
                .map(str::to_string)
                .collect();
            let checked: Vec<RepoFile> = files
                .iter()
                .map(|path| RepoFile {
                    path: path.clone(),
                    bytes: None,
                    base: None,
                    kind: FileKind::Tracked,
                })
                .collect();
            let dirty = dirty_paths(&root, &checked)?;
            if !dirty.is_empty() {
                return Err(format!(
                    "isn't on a branch because a previous Settings save landed on {default} as {} but was interrupted before your checkout moved, and you have uncommitted changes to {}, which that save changed. Commit or discard them, run `git checkout {default}`, then save again.",
                    short(&commit),
                    dirty.join(", ")
                ));
            }
            switch_checkout(&root, &default, &parent, &commit, &[]).map_err(|why| {
                format!(
                    "isn't on a branch because a previous Settings save landed on {default} as {} but was interrupted before your checkout moved, and git could not move it ({why}). Run `git checkout {default}`, then save again.",
                    short(&commit)
                )
            })?;
            if let Err(error) = retire().await {
                log::warn!(
                    "operator save: the finished save's branch {name} was not retired: {error}"
                );
            }
            let tip = git_text(&root, &["rev-parse", "HEAD"]).unwrap_or_default();
            earlier = Earlier::Finished {
                note: format!(
                    "Finished the previous save that was interrupted: your checkout moved to {default} at {}.",
                    short(&tip)
                ),
                files,
            };
            continue;
        }
        let committed_at = git_text(&root, &["log", "-1", "--format=%ct", &commit])
            .and_then(|at| at.parse::<u64>().ok());
        let old = committed_at.is_some_and(|at| now.saturating_sub(at) > SAVE_BRANCH_GRACE_SECS);
        if old && landed {
            if let Err(error) = retire().await {
                log::warn!("operator save: the landed save branch {name} was not swept: {error}");
            }
            continue;
        }
        if old {
            let attempt = crate::jj::request_attempt_of(&name).unwrap_or_default();
            let settled =
                match crate::routing::owning_db_for_project(host.db(), &project.project_id).await {
                    Ok(db) => request_publication_pending(&db, attempt).await == Ok(false),
                    Err(_) => false,
                };
            if settled {
                if let Err(error) = host
                    .discard_request_branch(&project.project_id, &name, &commit)
                    .await
                {
                    log::warn!(
                        "operator save: the unlanded save branch {name} was not swept: {error}"
                    );
                }
                continue;
            }
        }
        if detached && matches!(earlier, Earlier::Nothing) {
            earlier = Earlier::Explains(if landed {
                format!(
                    "isn't on a branch: a previous Settings save landed on {default} as {} but was interrupted before your checkout moved. Run `git checkout {default}` in it, then save again.",
                    short(&commit)
                )
            } else {
                format!(
                    "isn't on a branch, and a previous Settings save ({name}) was interrupted before it reached {default}, so nothing from it landed. Check out a branch in your git client, then save again."
                )
            });
        }
    }
    Ok(earlier)
}

pub(super) async fn left_behind(
    host: &dyn OperatorSaveHost,
    project: &ProjectSourceContext,
) -> Option<String> {
    if git_text(&project.checkout, &["symbolic-ref", "--quiet", "HEAD"]).is_some() {
        return None;
    }
    let root = PathBuf::from(git_text(
        &project.checkout,
        &["rev-parse", "--show-toplevel"],
    )?);
    let default = default_branch(host, project).await.ok()?;
    let files =
        cairn_vcs::checkout::untracked_collisions(host.git(), &root, "HEAD", &default).ok()?;
    if files.is_empty() {
        return None;
    }
    host.untracked_left_behind(&default, files)
}

pub(super) async fn default_branch(
    host: &dyn OperatorSaveHost,
    project: &ProjectSourceContext,
) -> Result<String, String> {
    let db = crate::routing::owning_db_for_project(host.db(), &project.project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let stored = db
        .query_opt(
            "SELECT default_branch FROM projects WHERE id = ?1",
            (project.project_id.clone(),),
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| format!("the project is unreadable: {error}"))?
        .flatten()
        .unwrap_or_else(|| "main".to_string());
    let mut context = project.clone();
    context.stored_default_branch = Some(stored);
    context.effective_live_default_branch(host.config_dir())
}

pub(super) async fn land_on_default(
    host: &dyn OperatorSaveHost,
    project: &ProjectSourceContext,
    root: &Path,
    default: &str,
    files: &[RepoFile],
    message: &str,
    recorded: Option<&RecordedAuthority>,
) -> Result<OperatorSaveReceipt, String> {
    let tracked: Vec<&str> = files
        .iter()
        .filter(|file| file.kind == FileKind::Tracked)
        .map(|file| file.path.as_str())
        .collect();
    if recorded.is_none() && !tracked.is_empty() {
        let mut args = vec!["diff", "--name-only", "HEAD", "--"];
        args.extend(tracked.iter().copied());
        let changed = git_text(root, &args).ok_or_else(|| {
            "could not be read with git, so there was no safe way to commit the change.".to_string()
        })?;
        if !changed.is_empty() {
            return Err(format!(
                "has uncommitted changes to {}, which this save would replace. Run `git stash` in it (or commit them), then save again.",
                changed.lines().collect::<Vec<_>>().join(", ")
            ));
        }
    }
    let started = recorded.is_none().then(|| {
        let start = git_text(root, &["rev-parse", "HEAD"]).unwrap_or_default();
        files
            .iter()
            .map(|file| blob_at(root, &start, &file.path))
            .collect::<Vec<_>>()
    });
    let store = recorded.map_or_else(
        || crate::jj::project_store_dir(host.config_dir(), &project.checkout),
        |recorded| recorded.store.clone(),
    );
    let git_dir = recorded
        .map(|_| {
            crate::jj::store_git_dir(&store)
                .ok_or_else(|| format!("could not resolve the Git backing store for `{default}`"))
        })
        .transpose()?;
    let _object_lease = git_dir
        .as_deref()
        .map(crate::jj::StoreObjectLease::for_git_dir)
        .transpose()?;
    let jj = host.jj();
    let edits_settings = recorded.is_some_and(|source| source.origin_authority)
        && files.iter().any(|file| file.path == CONFIG_REL_PATH);
    let mut moved = String::new();
    for _ in 0..MAX_LANDING_ATTEMPTS {
        let replanned;
        let (tip, files) = if let (Some(recorded), Some(git_dir)) = (recorded, git_dir.as_deref()) {
            let current = crate::jj::recorded_default_base(&store, default)?;
            if current.origin_authority != recorded.origin_authority {
                return Err(
                    "the source of the recorded default changed during the save. Save again."
                        .to_string(),
                );
            }
            replanned = replan_recorded_files(project, recorded, git_dir, &current.commit, files)?;
            (current.commit, replanned.as_slice())
        } else {
            let tip = crate::jj::default_base_commit(&jj, &store, default)
                .map_err(|error| format!("could not read `{default}`: {error}"))?
                .ok_or_else(|| {
                    format!("has no `{default}` that Cairn knows, so the change could not be placed on it.")
                })?;
            let head = git_text(root, &["rev-parse", "HEAD"]).unwrap_or_default();
            if head != tip {
                return Err(format!(
                    "is at {} on {default}, but Cairn's {default} is at {}, so the change could not be placed on top of your checkout safely. Bring {default} up to date in your git client (or land your local commits through a pull request), then save again.",
                    short(&head), short(&tip)
                ));
            }
            moved_under_the_save(
                project,
                files,
                |file| checkout_fs::read(root, &file.path).ok().flatten(),
                &tip,
            )?;
            if let Some(file) = files
                .iter()
                .zip(started.as_deref().unwrap_or_default())
                .find(|(file, start)| blob_at(root, &tip, &file.path) != **start)
                .map(|(file, _)| file)
            {
                return Err(moved_message(project, &file.path, &tip));
            }
            (tip, files)
        };
        let attempt = format!("operator-save-{}", uuid::Uuid::new_v4().simple());
        let branch = crate::jj::request_branch(&attempt);
        let sealed = format!(
            "{message}\n{}",
            crate::jj::request_attempt_trailer(&attempt)
        );
        let Some(commit) = build_commit(root, git_dir.as_deref(), &tip, files, &sealed)? else {
            let mut receipt = unchanged_receipt(format!(
                "Nothing changed on {default}, so nothing was committed."
            ));
            receipt.settings_revision = edits_settings.then_some(tip);
            return Ok(receipt);
        };
        host.create_request_branch(&project.project_id, &store, &branch, &commit)
            .await?;
        #[cfg(any(test, feature = "test-utils"))]
        before_landing::reached();
        let title = message.lines().next().unwrap_or(message);
        match host
            .land(
                &project.project_id,
                &attempt,
                &branch,
                title,
                match recorded {
                    Some(_) => LandingCheckout::RecordedLibrary {
                        expected_branch: default,
                        expected_base: &tip,
                    },
                    None => LandingCheckout::ChangedFilesChecked,
                },
            )
            .await
        {
            Ok(landed_commit) => {
                if let Err(error) = host
                    .retire_request_branch(&project.project_id, &branch, default, &landed_commit)
                    .await
                {
                    log::warn!("operator save {attempt}: the landed request branch was not retired: {error}");
                }
                let untracked: Vec<&RepoFile> = files
                    .iter()
                    .filter(|file| file.kind == FileKind::Untracked)
                    .collect();
                let switched = recorded
                    .is_none()
                    .then(|| switch_checkout(root, default, &tip, &landed_commit, &untracked));
                if switched == Some(Ok(Switched::OnBranch)) {
                    host.release_stranded(&project.project_id);
                }
                let mut warnings = Vec::new();
                let has_remote = recorded.map_or_else(
                    || crate::git::has_remote(&project.checkout),
                    |recorded| recorded.origin_authority,
                );
                let pending = if has_remote {
                    match crate::routing::owning_db_for_project(host.db(), &project.project_id)
                        .await
                    {
                        Ok(db) => request_publication_pending(&db, &attempt).await.ok(),
                        Err(_) => None,
                    }
                } else {
                    Some(false)
                };
                // WHY: A failed origin publication returns Err before this journal check; not pending alone is not proof.
                let published = has_remote && pending == Some(false);
                let listed = listing(files);
                let mut summary = format!(
                    "Saved {listed} on {}'s {default} as {}",
                    project.project_key,
                    short(&landed_commit)
                );
                summary.push_str(if published {
                    " and published it to origin."
                } else {
                    "."
                });
                match (has_remote, pending) {
                    (true, Some(true)) => warnings.push(
                        "Cairn is still recording its publication to origin and will finish it on its own."
                            .to_string(),
                    ),
                    (true, None) => {
                        warnings.push("Cairn could not confirm it reached origin yet.".to_string())
                    }
                    _ => {}
                }
                for file in &untracked {
                    if file.base.is_some() {
                        summary.push_str(&format!(
                            " This is the first commit of {}; it includes what was already in it.",
                            file.path
                        ));
                    }
                }
                match switched {
                    None | Some(Ok(Switched::OnBranch)) => {}
                    Some(Ok(Switched::AtLandedCommit)) => summary.push_str(&format!(
                        " Your checkout is detached at {}, the saved commit on {default}, where you put it; Cairn left it there.",
                        short(&landed_commit)
                    )),
                    Some(Err(why)) => warnings.push(format!(
                        "Your checkout was left on the previous commit ({why}); run `git checkout {default}` to bring it up to date."
                    )),
                }
                for warning in &warnings {
                    summary.push(' ');
                    summary.push_str(warning);
                }
                return Ok(OperatorSaveReceipt {
                    outcome: SaveOutcome::Committed,
                    warnings,
                    files: files.iter().map(|file| file.path.clone()).collect(),
                    branch: Some(default.to_string()),
                    settings_revision: (published && edits_settings).then(|| landed_commit.clone()),
                    commit: Some(landed_commit),
                    published,
                    included_uncommitted: Vec::new(),
                    summary,
                });
            }
            Err(LandingRefusal::BaseMoved(why)) => {
                host.discard_request_branch(&project.project_id, &branch, &commit)
                    .await
                    .map_err(|error| {
                        format!("could not be tidied up after {default} moved: {error}")
                    })?;
                moved = why;
            }
            Err(LandingRefusal::PolicyRefused) => {
                let _ = host
                    .discard_request_branch(&project.project_id, &branch, &commit)
                    .await;
                return Err(format!(
                    "belongs to a project that requires approval on your phone for every change to {default}, and a Settings save can't ask for it. Make the change on a branch and merge it, or turn off phone approval for this project, then save again."
                ));
            }
            Err(LandingRefusal::Failed(why)) => {
                let db =
                    crate::routing::owning_db_for_project(host.db(), &project.project_id).await;
                let pending = match db {
                    Ok(db) => request_publication_pending(&db, &attempt)
                        .await
                        .unwrap_or(true),
                    Err(_) => true,
                };
                if pending {
                    return Err(format!(
                        "could not confirm that the change reached {default} ({why}). Cairn is settling it and will finish or roll it back on its own; check {default} before saving again."
                    ));
                }
                let _ = host
                    .discard_request_branch(&project.project_id, &branch, &commit)
                    .await;
                return Err(format!("could not take the change onto {default}: {why}"));
            }
        }
    }
    Err(format!(
        "saw {default} change on every try while saving ({moved}). Save again in a moment."
    ))
}

pub(super) fn unchanged_receipt(summary: String) -> OperatorSaveReceipt {
    OperatorSaveReceipt {
        outcome: SaveOutcome::Unchanged,
        warnings: Vec::new(),
        files: Vec::new(),
        branch: None,
        commit: None,
        published: false,
        settings_revision: None,
        included_uncommitted: Vec::new(),
        summary,
    }
}

pub(super) fn replan_recorded_files(
    project: &ProjectSourceContext,
    authority: &RecordedAuthority,
    git_dir: &Path,
    tip: &str,
    files: &[RepoFile],
) -> Result<Vec<RepoFile>, String> {
    use cairn_config::project_settings::{rebase_project_settings, SettingsRebaseError};

    let mut result = Vec::new();
    for file in files {
        if !authority.origin_authority || file.path != CONFIG_REL_PATH {
            result.push(file.clone());
            continue;
        }
        let head = read_recorded_settings(&authority.store, tip)?;
        let mut file = file.clone();
        if head != file.base {
            let conflict = |keys: &[String]| {
                format!(
                    "Not saved: Settings conflict on {} at {}: {}. Review the latest values before reapplying.\nCairn-Settings-Conflict: {}",
                    authority.branch,
                    short(tip),
                    keys.join(", "),
                    serde_json::json!({"keys": keys, "branch": authority.branch, "revision": tip})
                )
            };
            let ours = file
                .bytes
                .as_deref()
                .ok_or_else(|| conflict(&[SETTINGS_FILE.into()]))?;
            file.bytes = match rebase_project_settings(
                &project.checkout.join(CONFIG_REL_PATH),
                file.base.as_deref(),
                ours,
                head.as_deref(),
            ) {
                Ok(Some(bytes)) => Some(bytes),
                Ok(None) => continue,
                Err(SettingsRebaseError::Conflict(keys)) => return Err(conflict(&keys)),
                Err(SettingsRebaseError::Invalid(error)) => return Err(error.to_string()),
            };
        }
        result.push(file);
    }
    let library: Vec<_> = result
        .iter()
        .filter(|file| !authority.origin_authority || file.path != CONFIG_REL_PATH)
        .cloned()
        .collect();
    if !library.is_empty() {
        check_recorded_paths(project, git_dir, &authority.commit, tip, &library)?;
    }
    Ok(result)
}

pub(super) fn check_recorded_paths(
    project: &ProjectSourceContext,
    git_dir: &Path,
    pinned: &str,
    tip: &str,
    files: &[RepoFile],
) -> Result<(), String> {
    if pinned == tip {
        return Ok(());
    }
    let mut args = vec![
        "diff-tree",
        "-r",
        "--no-renames",
        "--no-commit-id",
        "--name-only",
        "-z",
        pinned,
        tip,
        "--",
    ];
    args.extend(files.iter().map(|file| file.path.as_str()));
    let output = cairn_platform::env::git()
        .arg("--git-dir")
        .arg(git_dir)
        .env(LITERAL_PATHSPECS.0, LITERAL_PATHSPECS.1)
        .args(args)
        .output()
        .map_err(|error| format!("compare the staged and current recorded default: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "compare the staged and current recorded default: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    if let Some(path) = output
        .stdout
        .split(|byte| *byte == 0)
        .find(|path| !path.is_empty())
    {
        return Err(moved_message(project, &String::from_utf8_lossy(path), tip));
    }
    Ok(())
}

pub(super) fn build_commit(
    root: &Path,
    git_dir: Option<&Path>,
    base: &str,
    files: &[RepoFile],
    message: &str,
) -> Result<Option<String>, String> {
    use std::io::Write as _;
    let index_dir = tempfile::tempdir().map_err(|error| format!("stage the commit: {error}"))?;
    let index = index_dir.path().join("index");
    let plumb = |args: &[&str], input: Option<&[u8]>| -> Result<String, String> {
        let mut command = cairn_platform::env::git();
        if let Some(git_dir) = git_dir {
            command.arg("--git-dir").arg(git_dir);
        }
        let mut child = command
            .env(LITERAL_PATHSPECS.0, LITERAL_PATHSPECS.1)
            .args(args)
            .env("GIT_INDEX_FILE", &index)
            .env("GIT_AUTHOR_NAME", cairn_vcs::MANAGED_IDENTITY_NAME)
            .env("GIT_AUTHOR_EMAIL", cairn_vcs::MANAGED_IDENTITY_EMAIL)
            .env("GIT_COMMITTER_NAME", cairn_vcs::MANAGED_IDENTITY_NAME)
            .env("GIT_COMMITTER_EMAIL", cairn_vcs::MANAGED_IDENTITY_EMAIL)
            .current_dir(root)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .map_err(|error| format!("run git {}: {error}", args.join(" ")))?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin
                .write_all(input.unwrap_or_default())
                .map_err(|error| format!("feed git {}: {error}", args.join(" ")))?;
        }
        let output = child
            .wait_with_output()
            .map_err(|error| format!("run git {}: {error}", args.join(" ")))?;
        if !output.status.success() {
            return Err(format!(
                "git {} failed: {}",
                args.join(" "),
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
    };
    plumb(&["read-tree", base], None)?;
    for file in files {
        match &file.bytes {
            Some(bytes) => {
                let blob = plumb(&["hash-object", "-w", "--stdin"], Some(bytes))?;
                let mode = plumb(
                    &["ls-tree", "--format=%(objectmode)", base, "--", &file.path],
                    None,
                )
                .ok()
                .filter(|mode| mode.starts_with("100"))
                .unwrap_or_else(|| "100644".to_string());
                plumb(
                    &[
                        "update-index",
                        "--add",
                        "--cacheinfo",
                        &format!("{mode},{blob},{}", file.path),
                    ],
                    None,
                )?;
            }
            None => {
                let removal = format!("0 {}\t{}\0", "0".repeat(base.len()), file.path);
                plumb(
                    &["update-index", "-z", "--index-info"],
                    Some(removal.as_bytes()),
                )?;
            }
        }
    }
    let tree = plumb(&["write-tree"], None)?;
    if plumb(&["rev-parse", &format!("{base}^{{tree}}")], None)? == tree {
        return Ok(None);
    }
    plumb(&["commit-tree", &tree, "-p", base, "-m", message], None).map(Some)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Switched {
    OnBranch,
    AtLandedCommit,
}

pub(super) fn stage_untracked_files(root: &Path, untracked: &[&RepoFile]) -> Result<(), String> {
    for file in untracked {
        let written = write_repo_files(root, std::slice::from_ref(*file));
        if let Some(path) = written.moved.first() {
            return Err(format!(
                "{path} changed while the save was landing, so your copy was kept; move it aside first"
            ));
        }
        if !written.failed.is_empty() {
            return Err(format!(
                "Cairn could not write {}",
                failures(&written.failed)
            ));
        }
        if file.bytes.is_some() {
            let added = git_in(root, &["update-index", "--add", "--", &file.path])?;
            if !added.status.success() {
                return Err(String::from_utf8_lossy(&added.stderr).trim().to_string());
            }
        }
    }
    Ok(())
}

pub(super) fn fast_forward_default_ref(
    root: &Path,
    default: &str,
    base: &str,
    landed: &str,
) -> Result<(), String> {
    let expected_ref = format!("refs/heads/{default}");
    let ref_tip = git_text(root, &["rev-parse", "--verify", &expected_ref]).unwrap_or_default();
    if ref_tip == landed {
        return Ok(());
    }
    if ref_tip != base {
        return Err(format!("{default} moved to {} meanwhile", short(&ref_tip)));
    }
    let ff = git_in(root, &["merge-base", "--is-ancestor", base, landed])?;
    if !ff.status.success() {
        return Err(format!(
            "{} is not a fast-forward from {}",
            short(landed),
            short(base)
        ));
    }
    let advance = git_in(root, &["update-ref", &expected_ref, landed, base])?;
    if advance.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&advance.stderr).trim().to_string())
    }
}

pub(super) fn switch_checkout(
    root: &Path,
    default: &str,
    base: &str,
    landed: &str,
    untracked: &[&RepoFile],
) -> Result<Switched, String> {
    let attached = git_text(root, &["symbolic-ref", "--quiet", "HEAD"]);
    let head = git_text(root, &["rev-parse", "HEAD"]).unwrap_or_default();
    let expected_ref = format!("refs/heads/{default}");
    if attached.as_deref() == Some(expected_ref.as_str()) {
        if head == landed {
            return Ok(Switched::OnBranch);
        }
        if head != base {
            return Err(format!("it moved to {} meanwhile", short(&head)));
        }
        stage_untracked_files(root, untracked)?;
        let detach = git_in(root, &["checkout", "--quiet", "--detach", "HEAD"])?;
        if !detach.status.success() {
            return Err(String::from_utf8_lossy(&detach.stderr).trim().to_string());
        }
        if let Err(error) = fast_forward_default_ref(root, default, base, landed) {
            let _ = git_in(root, &["checkout", "--quiet", default]);
            return Err(error);
        }
        let output = git_in(root, &["checkout", "--quiet", default])?;
        return if output.status.success() {
            Ok(Switched::OnBranch)
        } else {
            Err(String::from_utf8_lossy(&output.stderr).trim().to_string())
        };
    }
    if attached.is_some() {
        return Ok(Switched::OnBranch);
    }
    if head == landed {
        return Ok(Switched::AtLandedCommit);
    }
    if head != base {
        return Err(format!("it moved to {} meanwhile", short(&head)));
    }
    stage_untracked_files(root, untracked)?;
    fast_forward_default_ref(root, default, base, landed)?;
    let output = git_in(root, &["checkout", "--quiet", default])?;
    if output.status.success() {
        Ok(Switched::OnBranch)
    } else {
        Err(String::from_utf8_lossy(&output.stderr).trim().to_string())
    }
}
