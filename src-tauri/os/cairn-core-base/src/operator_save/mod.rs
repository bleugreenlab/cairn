use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use cairn_common::identity::PrincipalRef;
use cairn_config::agents::{AgentFenceGate, AgentFenceWidening};
use cairn_config::library::{LibraryRoots, Origin, RecordedProjectLibrary};

use crate::checkout_fs;
use crate::project_source_context::ProjectSourceContext;
use cairn_config::project_source::CONFIG_REL_PATH;

mod checkout;
mod host;
mod landing;
mod staged;

use checkout::*;
pub use host::{LandingCheckout, LandingRefusal, OperatorSaveHost};
use landing::*;
use staged::{
    checkout_files, files_under, prune_emptied_folders, stage_files, stage_settings_file,
};
pub use staged::{stage_ignored, IGNORED_READ_LIMIT_BYTES, IGNORED_READ_LIMIT_FILES};

pub const OPERATOR_SAVE_TRAILER: &str = "Cairn-Operator-Save";

const MAX_LANDING_ATTEMPTS: usize = 3;
const SETTINGS_FILE: &str = "config.yaml";

tokio::task_local! {
    static OPERATOR_SAVE: Arc<OperatorSave>;
    static AGENT_FENCE: AgentFenceMode;
}

enum AgentFenceMode {
    Inspect(Arc<OnceLock<Option<AgentFenceWidening>>>),
    Verified(AgentFenceWidening),
}

pub async fn inspect_agent_fence<F: Future>(
    future: F,
) -> (F::Output, Option<Option<AgentFenceWidening>>) {
    let observed = Arc::new(OnceLock::new());
    let result = AGENT_FENCE
        .scope(AgentFenceMode::Inspect(observed.clone()), future)
        .await;
    (result, observed.get().cloned())
}

pub fn is_inspecting_agent_fence() -> bool {
    AGENT_FENCE
        .try_with(|mode| matches!(mode, AgentFenceMode::Inspect(_)))
        .unwrap_or(false)
}

pub async fn with_verified_agent_fence<F: Future>(
    verified: AgentFenceWidening,
    future: F,
) -> F::Output {
    AGENT_FENCE
        .scope(AgentFenceMode::Verified(verified), future)
        .await
}

pub fn with_agent_fence_gate<T>(apply: impl FnOnce(AgentFenceGate<'_>) -> T) -> T {
    let mut apply = Some(apply);
    match AGENT_FENCE.try_with(|mode| {
        let gate = match mode {
            AgentFenceMode::Inspect(observed) => AgentFenceGate::Inspect(observed),
            AgentFenceMode::Verified(expected) => AgentFenceGate::Verified(expected),
        };
        apply.take().expect("fence gate invoked once")(gate)
    }) {
        Ok(result) => result,
        Err(_) => apply.expect("fence gate not invoked")(AgentFenceGate::Unverified),
    }
}

static SAVE_SERIAL: std::sync::LazyLock<Arc<tokio::sync::Mutex<()>>> =
    std::sync::LazyLock::new(|| Arc::new(tokio::sync::Mutex::new(())));

struct Deferred {
    what: String,
    effect: std::pin::Pin<Box<dyn Future<Output = Result<Option<String>, String>> + Send>>,
}

const DEFERRED_EFFECT_LIMIT: std::time::Duration = std::time::Duration::from_secs(120);

pub struct OperatorSave {
    principal: PrincipalRef,
    staged: Mutex<Option<Staged>>,
    deferred: Mutex<Vec<Deferred>>,
    _serial: tokio::sync::OwnedMutexGuard<()>,
}

type Effects = Vec<(String, Option<Vec<u8>>)>;

struct Staged {
    project: ProjectSourceContext,
    dir: tempfile::TempDir,
    before: BTreeMap<String, Vec<u8>>,
    packages: BTreeSet<String>,
    authority: Option<RecordedAuthority>,
    recorded: Option<RecordedStage>,
    settings_revision: Option<String>,
}

#[derive(Clone, PartialEq, Eq)]
struct RecordedAuthority {
    branch: String,
    commit: String,
    store: PathBuf,
    origin_authority: bool,
}

impl From<&RecordedProjectLibrary> for RecordedAuthority {
    fn from(source: &RecordedProjectLibrary) -> Self {
        Self {
            branch: source.branch.clone(),
            commit: source.commit.clone(),
            store: source.store.clone(),
            origin_authority: source.origin_authority,
        }
    }
}

struct RecordedSettings {
    revision: String,
    bytes: Option<Vec<u8>>,
}

fn read_recorded_settings(store: &Path, commit: &str) -> Result<Option<Vec<u8>>, String> {
    crate::jj::ObjectReader::open(store)?.read_regular_commit_file(commit, CONFIG_REL_PATH)
}

struct RecordedStage {
    source: RecordedProjectLibrary,
    effective_root: PathBuf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SaveOutcome {
    Committed,
    Written,
    Unchanged,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorSaveReceipt {
    pub outcome: SaveOutcome,
    pub warnings: Vec<String>,
    pub files: Vec<String>,
    pub branch: Option<String>,
    pub commit: Option<String>,
    pub published: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub settings_revision: Option<String>,
    pub included_uncommitted: Vec<String>,
    pub summary: String,
}

pub async fn scope<F: Future>(
    principal: PrincipalRef,
    future: F,
) -> (F::Output, Arc<OperatorSave>) {
    let serial = SAVE_SERIAL.clone().lock_owned().await;
    let save = Arc::new(OperatorSave {
        principal,
        staged: Mutex::new(None),
        deferred: Mutex::new(Vec::new()),
        _serial: serial,
    });
    let output = OPERATOR_SAVE.scope(save.clone(), future).await;
    (output, save)
}

fn current() -> Option<Arc<OperatorSave>> {
    OPERATOR_SAVE.try_with(Arc::clone).ok()
}

pub fn in_scope() -> bool {
    current().is_some()
}

pub fn defer<F>(what: &str, effect: F) -> Result<(), F>
where
    F: Future<Output = Result<Option<String>, String>> + Send + 'static,
{
    match current() {
        Some(save) => {
            save.deferred
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(Deferred {
                    what: what.to_string(),
                    effect: Box::pin(effect),
                });
            Ok(())
        }
        None => Err(effect),
    }
}

pub fn describe_reset(
    id: &str,
    resolve: impl FnOnce() -> Result<Option<Origin>, String> + Send + 'static,
) {
    let id = id.to_owned();
    let _ = defer("determine which definition now applies", async move {
        let note = match resolve()? {
            Some(Origin::Workspace) => format!("The workspace definition of `{id}` now applies."),
            Some(Origin::Pack { id: pack }) => {
                format!("The definition of `{id}` from pack `{pack}` now applies.")
            }
            Some(Origin::Project { key }) => {
                format!("Project `{key}` still defines `{id}`.")
            }
            None => format!("Nothing defines `{id}` anymore."),
        };
        Ok(Some(note))
    });
}

pub fn staged_settings_checkout(
    home: &Path,
    project: &ProjectSourceContext,
    observed_revision: Option<&str>,
) -> Result<Option<PathBuf>, String> {
    let origin = project.has_origin(home)?;
    if !origin && observed_revision.is_some() {
        return Err("Not saved: the project's origin Settings source changed. Reload Settings before reapplying the draft.".into());
    }
    if project.is_workspace() {
        return Ok(None);
    }
    let Some(save) = current() else {
        if origin {
            return Err(
                "Not saved: origin settings require an authenticated Settings save.".into(),
            );
        }
        return Ok(None);
    };
    if !origin {
        return save.stage_with(project, None, None, None).map(Some);
    }
    let live = project.live_config(home)?;
    let branch = live
        .origin_branch()
        .ok_or("Not saved: the project's origin Settings source changed during the save.")?;
    let cairn_config::project_source::ConfigRevision::InTreeCommit(commit) =
        &live.resolved().governing
    else {
        return Err("Not saved: the recorded default did not resolve to a commit.".into());
    };
    let store = crate::jj::project_store_dir(home, &project.checkout);
    let authority = RecordedAuthority {
        branch: branch.into(),
        commit: commit.clone(),
        store,
        origin_authority: true,
    };
    if observed_revision.is_none()
        && save.lock().as_ref().is_some_and(|staged| {
            staged.project.project_id == project.project_id && staged.settings_revision.is_some()
        })
    {
        return save
            .stage_with(project, Some(authority), None, None)
            .map(Some);
    }
    let revision = observed_revision.unwrap_or(commit);
    let bytes = if revision == commit {
        live.resolved().bytes.clone()
    } else {
        let git = crate::jj::StoreGit::of(&authority.store)?;
        if !git.has_commit(revision)? || !git.is_ancestor(revision, commit)? {
            return Err(format!(
                "Not saved: the Settings revision is no longer on recorded origin/{branch}. Reload Settings before reapplying the draft."
            ));
        }
        read_recorded_settings(&authority.store, revision)?
    };
    save.stage_with(
        project,
        Some(authority),
        None,
        Some(RecordedSettings {
            revision: revision.into(),
            bytes,
        }),
    )
    .map(Some)
}

pub fn is_staged(path: &Path) -> bool {
    current().is_some_and(|save| {
        save.lock()
            .as_ref()
            .is_some_and(|staged| path.starts_with(staged.dir.path()))
    })
}

pub fn staged_roots(
    project: &ProjectSourceContext,
    mut roots: LibraryRoots,
) -> Result<Option<(LibraryRoots, PathBuf)>, String> {
    let Some(save) = current().filter(|_| !project.is_workspace()) else {
        return Ok(None);
    };
    let recorded = roots
        .recorded_project
        .as_ref()
        .zip(roots.project.as_ref())
        .map(|(source, layer)| RecordedStage {
            source: source.clone(),
            effective_root: layer.definitions_root.clone(),
        });
    if let Some((_, error)) = &roots.unavailable_project {
        return Err(error.clone());
    }
    if recorded.is_none() && project.has_origin(&roots.workspace)? {
        return Err(
            "Not saved: the project has an origin but no writable recorded library is available."
                .into(),
        );
    }
    let authority = recorded.as_ref().map(|stage| (&stage.source).into());
    let staged = save.stage_with(project, authority, recorded, None)?;
    if let Some(layer) = roots.project.as_mut() {
        layer.definitions_root = cairn_config::project_source::library_dir(&staged);
        layer.pinned = false;
    }
    Ok(Some((roots, staged)))
}

pub fn mutate_in_tree_settings_at_revision<T>(
    home: &Path,
    project: &ProjectSourceContext,
    observed_revision: Option<&str>,
    mutate: impl FnOnce(&mut cairn_config::project_settings::ProjectSettingsFile) -> Result<T, String>,
) -> Result<T, String> {
    let Some(staged) = staged_settings_checkout(home, project, observed_revision)? else {
        return cairn_config::project_settings::mutate_project_settings(&project.source(), mutate)
            .map_err(|error| error.to_string());
    };
    let source = project.source_for_checkout(&staged);
    let prepared = cairn_config::project_settings::prepare_project_settings(&source, mutate)
        .map_err(|error| error.to_string())?;
    if let Some(bytes) = prepared.bytes {
        let path = cairn_config::project_source::live_config_path(&staged);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| format!("stage the project settings save: {error}"))?;
        }
        std::fs::write(&path, bytes)
            .map_err(|error| format!("stage the project settings save: {error}"))?;
    }
    Ok(prepared.output)
}

pub fn ensure_write_allowed(project_path: Option<&Path>) -> Result<(), String> {
    if let (Some(path), Some(save)) = (project_path, current()) {
        if save.covers(path) {
            return Ok(());
        }
        return cairn_config::ensure_project_config_write_allowed(Some(path)).map_err(|_| {
            "Not saved: this setting can't be saved from Settings into a git checkout yet. Edit the file under the project's .cairn folder in your editor and commit it. Nothing was changed.".to_string()
        });
    }
    cairn_config::ensure_project_config_write_allowed(project_path)
}

impl OperatorSave {
    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Staged>> {
        self.staged
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn stage_with(
        &self,
        project: &ProjectSourceContext,
        authority: Option<RecordedAuthority>,
        library: Option<RecordedStage>,
        settings: Option<RecordedSettings>,
    ) -> Result<PathBuf, String> {
        let mut staged = self.lock();
        if let Some(existing) = staged.as_mut() {
            if existing.project.project_id != project.project_id {
                return Err(
                    "Not saved: one save can change only one project's settings. Nothing was changed."
                        .to_string(),
                );
            }
            if existing.authority != authority {
                return Err("Not saved: the recorded source changed or the edits use different config sources. Save again.".into());
            }
            if let Some(library) = library {
                if let Some(old) = &existing.recorded {
                    if old.effective_root != library.effective_root {
                        return Err("Not saved: the effective library changed during this save. Save again.".into());
                    }
                } else {
                    let files = files_under(&library.effective_root)?;
                    stage_files(existing.dir.path(), &files)?;
                    existing.before.extend(files);
                    existing.recorded = Some(library);
                }
            }
            if let Some(settings) = settings {
                existing.stage_settings(settings)?;
            }
            return Ok(existing.dir.path().to_path_buf());
        }
        let dir = tempfile::Builder::new()
            .prefix("cairn-operator-save-")
            .tempdir()
            .map_err(|error| format!("stage the project settings save: {error}"))?;
        let before = if let Some(library) = &library {
            files_under(&library.effective_root)?
        } else if authority.is_some() {
            BTreeMap::new()
        } else {
            checkout_fs::ensure_link_free(
                &project.checkout,
                cairn_config::project_source::PROJECT_DIR,
            )
            .map_err(|error| link_refusal(&project.project_key, error))?;
            sweep_save_temporaries(&project.checkout);
            checkout_files(&project.checkout, &project.project_key)?
        };
        stage_files(dir.path(), &before)?;
        let mut fresh = Staged {
            project: project.clone(),
            dir,
            before,
            packages: BTreeSet::new(),
            authority,
            recorded: library,
            settings_revision: None,
        };
        if let Some(settings) = settings {
            fresh.stage_settings(settings)?;
        } else if let Some(authority) = fresh.authority.as_ref().filter(|a| a.origin_authority) {
            if let Some(bytes) = read_recorded_settings(&authority.store, &authority.commit)? {
                stage_settings_file(fresh.dir.path(), Some(&bytes))?;
                fresh.before.insert(SETTINGS_FILE.into(), bytes);
            }
        }
        let path = fresh.dir.path().to_path_buf();
        *staged = Some(fresh);
        Ok(path)
    }

    fn covers(&self, path: &Path) -> bool {
        self.lock().as_ref().is_some_and(|staged| {
            path.starts_with(staged.dir.path())
                || (!staged
                    .authority
                    .as_ref()
                    .is_some_and(|authority| authority.origin_authority)
                    && path.starts_with(&staged.project.checkout))
        })
    }

    pub async fn finish(
        &self,
        host: &dyn OperatorSaveHost,
        subject: &str,
    ) -> Result<Option<OperatorSaveReceipt>, String> {
        let made = self.make_real(host, subject).await;
        let deferred = std::mem::take(
            &mut *self
                .deferred
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let receipt = made?;
        let mut notes = Vec::new();
        let mut warnings = Vec::new();
        for Deferred { what, effect } in deferred {
            match tokio::time::timeout(DEFERRED_EFFECT_LIMIT, effect).await {
                Ok(Ok(Some(note))) => notes.push(note),
                Ok(Ok(None)) => {}
                Ok(Err(error)) => warnings.push(format!(
                    "The save stands, but Cairn could not {what}: {error}."
                )),
                Err(_) => warnings.push(format!(
                    "The save stands, but Cairn stopped waiting to {what} after {} seconds, so it may not have happened.",
                    DEFERRED_EFFECT_LIMIT.as_secs()
                )),
            }
        }
        if notes.is_empty() && warnings.is_empty() {
            return Ok(receipt);
        }
        let mut receipt = receipt.unwrap_or(OperatorSaveReceipt {
            outcome: SaveOutcome::Unchanged,
            warnings: Vec::new(),
            files: Vec::new(),
            branch: None,
            commit: None,
            published: false,
            settings_revision: None,
            included_uncommitted: Vec::new(),
            summary: String::new(),
        });
        let mut sentences = vec![receipt.summary.clone()];
        sentences.extend(notes);
        sentences.extend(warnings.iter().cloned());
        receipt.summary = sentences.join(" ").trim().to_string();
        receipt.warnings.extend(warnings);
        Ok(Some(receipt))
    }

    async fn make_recorded_real(
        &self,
        host: &dyn OperatorSaveHost,
        subject: &str,
        staged: &Staged,
        source: &RecordedAuthority,
    ) -> Result<OperatorSaveReceipt, String> {
        let project = &staged.project;
        let effects = staged.effects()?;
        if effects.is_empty() {
            let mut receipt =
                unchanged_receipt("Nothing changed, so nothing was committed.".to_string());
            receipt.settings_revision = staged.settings_revision.clone();
            return Ok(receipt);
        }
        let root = git_text(&project.checkout, &["rev-parse", "--show-toplevel"])
            .map(PathBuf::from)
            .ok_or_else(|| {
                "Not saved: the registered checkout's repository could not be resolved.".to_string()
            })?;
        let (mut local, versioned) = staged.recorded_files(&root, &effects)?;
        check_local_provenance(project, &root, &mut local)?;
        let committed = if versioned.is_empty() {
            None
        } else {
            let principal = serde_json::to_string(&self.principal)
                .map_err(|error| format!("name the saving operator: {error}"))?;
            let message = format!("{subject}\n\n{OPERATOR_SAVE_TRAILER}: {principal}");
            Some(
                land_on_default(
                    host,
                    project,
                    &root,
                    &source.branch,
                    &versioned,
                    &message,
                    Some(source),
                )
                .await
                .map_err(|why| {
                    if why.starts_with("Not saved:") {
                        why
                    } else {
                        format!(
                            "Not saved on {}'s {}: {why}",
                            project.project_key, source.branch
                        )
                    }
                })?,
            )
        };
        let mut written = LocalWrites::default();
        for mut file in local.iter().cloned() {
            match check_local_provenance(project, &root, std::slice::from_mut(&mut file)) {
                Ok(()) => match write_repo_file(&root, &file) {
                    Ok(true) => written.done.push(file.path),
                    Ok(false) => written.moved.push(file.path),
                    Err(why) => written.failed.push((file.path, why)),
                },
                Err(why) => written.failed.push((file.path, why)),
            }
        }
        prune_emptied_folders(&root, &local, &written.done);
        written.left = staged.packages_left_behind(&root, written.done.iter());
        let settings_revision = if versioned.iter().any(|file| file.path == CONFIG_REL_PATH) {
            committed
                .as_ref()
                .and_then(|receipt| receipt.settings_revision.clone())
        } else {
            staged.settings_revision.clone()
        };
        let mut receipt = local_receipt(committed, &local, written, project)?;
        receipt.settings_revision = settings_revision;
        Ok(receipt)
    }

    async fn make_real(
        &self,
        host: &dyn OperatorSaveHost,
        subject: &str,
    ) -> Result<Option<OperatorSaveReceipt>, String> {
        let Some(staged) = self.lock().take() else {
            return Ok(None);
        };
        if let Some(authority) = &staged.authority {
            return self
                .make_recorded_real(host, subject, &staged, authority)
                .await
                .map(Some);
        }
        let project = staged.project.clone();
        let refused = |why: String| {
            format!(
                "Not saved: your checkout of {} at {} {why}",
                project.project_key,
                project.checkout.display()
            )
        };
        let earlier = earlier_saves(host, &project).await.map_err(refused)?;
        let effects = staged.effects()?;
        let finished = match &earlier {
            Earlier::Finished { note, files } => {
                if effects.iter().any(|(path, _)| {
                    files.iter().any(|file| {
                        file.ends_with(&format!(
                            "{}/{path}",
                            cairn_config::project_source::PROJECT_DIR
                        ))
                    })
                }) {
                    return Err(format!(
                        "Not saved: {note} This save changes the same settings, so save again to apply it on top."
                    ));
                }
                Some(note.clone())
            }
            _ => None,
        };
        let made = async {
            if effects.is_empty() {
                return Ok(OperatorSaveReceipt {
                    outcome: SaveOutcome::Unchanged,
                    warnings: Vec::new(),
                    files: Vec::new(),
                    branch: None,
                    commit: None,
                    published: false,
                    settings_revision: None,
                    included_uncommitted: Vec::new(),
                    summary: "Nothing changed, so nothing was committed.".to_string(),
                });
            }
            let principal = serde_json::to_string(&self.principal)
                .map_err(|error| format!("name the saving operator: {error}"))?;
            let message = format!("{subject}\n\n{OPERATOR_SAVE_TRAILER}: {principal}");
            let checkout = project.checkout.clone();
            let state = tokio::task::spawn_blocking(move || checkout_state(&checkout))
                .await
                .map_err(|error| format!("read the checkout's git state: {error}"))?;
            let state = match state {
                Ok(state) => state,
                Err(why) => {
                    return Err(match &earlier {
                        Earlier::Explains(explained) => refused(explained.clone()),
                        _ => match left_behind(host, &project).await {
                            Some(because) => refused(format!(
                            "was left on the previous commit because {because}, then save again."
                        )),
                            None => refused(why),
                        },
                    })
                }
            };
            match state {
                CheckoutState::Unversioned => write_unversioned(&project, &effects),
                CheckoutState::OnBranch { root, branch } => {
                    let mut files = repo_paths(&project.checkout, &root, &effects, &staged.before)?;
                    for file in &files {
                        checkout_fs::ensure_link_free(&root, &file.path)
                            .map_err(|error| link_refusal(&project.project_key, error))?;
                    }
                    classify(&root, &mut files).map_err(refused)?;
                    if let Some(file) = files.iter().find(|file| {
                        file.kind == FileKind::Ignored
                            && file.base.is_none()
                            && std::fs::symlink_metadata(root.join(&file.path)).is_ok()
                    }) {
                        return Err(ignored_refusal(&root, &project.project_key, &file.path));
                    }
                    let head = git_text(&root, &["rev-parse", "HEAD"]).unwrap_or_default();
                    moved_under_the_save(
                        &project,
                        &files,
                        |file| checkout_fs::read(&root, &file.path).ok().flatten(),
                        &head,
                    )?;
                    let (local, versioned): (Vec<RepoFile>, Vec<RepoFile>) =
                        files.into_iter().partition(|file| match file.kind {
                            FileKind::Ignored => true,
                            FileKind::Untracked => file.bytes.is_none(),
                            FileKind::Tracked => false,
                        });
                    let default = default_branch(host, &project).await?;
                    let committed = if versioned.is_empty() {
                        None
                    } else if branch == default {
                        Some(
                            land_on_default(
                                host, &project, &root, &default, &versioned, &message, None,
                            )
                            .await
                            .map_err(|why| {
                                if why.starts_with("Not saved:") {
                                    why
                                } else {
                                    refused(why)
                                }
                            })?,
                        )
                    } else {
                        let receipt = commit_on_branch(
                            &project, &root, &branch, &default, &versioned, &message,
                        )?;
                        prune_emptied_folders(&root, &versioned, &receipt.files);
                        Some(receipt)
                    };
                    let mut written = write_repo_files(&root, &local);
                    prune_emptied_folders(&root, &local, &written.done);
                    let changed = written
                        .done
                        .iter()
                        .chain(committed.iter().flat_map(|receipt| &receipt.files));
                    written.left = staged.packages_left_behind(&root, changed);
                    local_receipt(committed, &local, written, &project)
                }
            }
        }
        .await;
        match (made, finished) {
            (Ok(receipt), None) => Ok(Some(receipt)),
            (Ok(mut receipt), Some(note)) => {
                receipt.summary = format!("{note} {}", receipt.summary);
                receipt.warnings.insert(0, note);
                Ok(Some(receipt))
            }
            (Err(why), None) => Err(why),
            (Err(why), Some(note)) => Err(format!("{why} {note}")),
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod before_landing {
    use std::sync::Mutex;

    type Hook = Box<dyn FnMut() + Send>;
    static HOOK: Mutex<Option<Hook>> = Mutex::new(None);

    pub fn set(hook: impl FnMut() + Send + 'static) {
        *HOOK.lock().unwrap() = Some(Box::new(hook));
    }

    pub fn clear() {
        *HOOK.lock().unwrap() = None;
    }

    pub(super) fn reached() {
        if let Some(hook) = HOOK.lock().unwrap().as_mut() {
            hook();
        }
    }
}

#[cfg(test)]
mod tests;
