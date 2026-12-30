use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use cairn_common::identity::PrincipalRef;
use cairn_config::agents::{AgentFenceGate, AgentFenceWidening};
use cairn_config::library::{LibraryRoots, Origin, RecordedProjectLibrary};

use super::checkout_fs::{self, PathError};
use super::project_source::CONFIG_REL_PATH;
use super::project_source_context::ProjectSourceContext;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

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
    cairn_core_base::jj::ObjectReader::open(store)?
        .read_regular_commit_file(commit, CONFIG_REL_PATH)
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
    let store = cairn_core_base::jj::project_store_dir(home, &project.checkout);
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
        let git = cairn_core_base::jj::StoreGit::of(&authority.store)?;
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
    mutate: impl FnOnce(&mut super::project_settings::ProjectSettingsFile) -> Result<T, String>,
) -> Result<T, String> {
    let Some(staged) = staged_settings_checkout(home, project, observed_revision)? else {
        return super::project_settings::mutate_project_settings(&project.source(), mutate)
            .map_err(|error| error.to_string());
    };
    let source = project.source_for_checkout(&staged);
    let prepared = super::project_settings::prepare_project_settings(&source, mutate)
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
        return super::ensure_project_config_write_allowed(Some(path)).map_err(|_| {
            "Not saved: this setting can't be saved from Settings into a git checkout yet. Edit the file under the project's .cairn folder in your editor and commit it. Nothing was changed.".to_string()
        });
    }
    super::ensure_project_config_write_allowed(project_path)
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
        orch: &Orchestrator,
        subject: &str,
    ) -> Result<Option<OperatorSaveReceipt>, String> {
        let made = self.make_real(orch, subject).await;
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
        orch: &Orchestrator,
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
                    orch,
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
        orch: &Orchestrator,
        subject: &str,
    ) -> Result<Option<OperatorSaveReceipt>, String> {
        let Some(staged) = self.lock().take() else {
            return Ok(None);
        };
        if let Some(authority) = &staged.authority {
            return self
                .make_recorded_real(orch, subject, &staged, authority)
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
        let earlier = earlier_saves(orch, &project).await.map_err(refused)?;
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
                        _ => match left_behind(orch, &project).await {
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
                    let default = default_branch(orch, &project).await?;
                    let committed = if versioned.is_empty() {
                        None
                    } else if branch == default {
                        Some(
                            land_on_default(
                                orch, &project, &root, &default, &versioned, &message, None,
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

const SAVE_BRANCH_PREFIX: &str = "request/operator-save-";

const SAVE_BRANCH_GRACE_SECS: u64 = 24 * 60 * 60;

enum Earlier {
    Nothing,
    Finished { note: String, files: Vec<String> },
    Explains(String),
}

async fn earlier_saves(
    orch: &Orchestrator,
    project: &ProjectSourceContext,
) -> Result<Earlier, String> {
    use crate::orchestrator::landing::request_branch::{
        discard_request_branch, retire_request_branch,
    };
    use cairn_core_base::merge_requests::landing_journal::request_publication_pending;
    let Some(root) =
        git_text(&project.checkout, &["rev-parse", "--show-toplevel"]).map(PathBuf::from)
    else {
        return Ok(Earlier::Nothing);
    };
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &project.checkout);
    let markers: Vec<String> = cairn_core_base::jj::local_bookmark_names(&store)
        .unwrap_or_default()
        .into_iter()
        .filter(|name| name.starts_with(SAVE_BRANCH_PREFIX))
        .collect();
    if markers.is_empty() {
        return Ok(Earlier::Nothing);
    }
    let default = default_branch(orch, project).await?;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let detached = git_text(&root, &["symbolic-ref", "--quiet", "HEAD"]).is_none();
    let head = git_text(&root, &["rev-parse", "HEAD"]).unwrap_or_default();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());
    let mut earlier = Earlier::Nothing;
    for name in markers {
        let Some(commit) = cairn_core_base::jj::bookmark_commit(&jj, &store, &name) else {
            continue;
        };
        let landed = cairn_core_base::jj::bookmark_landed_in(&jj, &store, &name, &default);
        let parent = git_text(&root, &["rev-parse", &format!("{commit}^")]).unwrap_or_default();
        let retire = || retire_request_branch(orch, &project.project_id, &name, &default, &commit);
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
            let attempt = cairn_core_base::jj::request_attempt_of(&name).unwrap_or_default();
            let settled = match cairn_core_base::routing::owning_db_for_project(
                &orch.db,
                &project.project_id,
            )
            .await
            {
                Ok(db) => request_publication_pending(&db, attempt).await == Ok(false),
                Err(_) => false,
            };
            if settled {
                if let Err(error) =
                    discard_request_branch(orch, &project.project_id, &name, &commit).await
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

fn stage_files(checkout: &Path, files: &BTreeMap<String, Vec<u8>>) -> Result<(), String> {
    let target = cairn_config::project_source::library_dir(checkout);
    std::fs::create_dir_all(&target)
        .map_err(|error| format!("stage the project settings save: {error}"))?;
    for (path, bytes) in files {
        let staged_file = target.join(path);
        if let Some(parent) = staged_file.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| format!("stage the project settings save: {error}"))?;
        }
        std::fs::write(&staged_file, bytes)
            .map_err(|error| format!("stage the project settings save: {error}"))?;
    }
    Ok(())
}

fn stage_settings_file(checkout: &Path, bytes: Option<&[u8]>) -> Result<(), String> {
    let path = cairn_config::project_source::live_config_path(checkout);
    match bytes {
        Some(bytes) => std::fs::write(path, bytes),
        None => match std::fs::remove_file(path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            result => result,
        },
    }
    .map_err(|error| format!("stage the project settings save: {error}"))
}

impl Staged {
    fn stage_settings(&mut self, settings: RecordedSettings) -> Result<(), String> {
        if let Some(existing) = &self.settings_revision {
            if existing != &settings.revision {
                return Err("Not saved: one save cannot edit Settings from two revisions.".into());
            }
            return Ok(());
        }
        stage_settings_file(self.dir.path(), settings.bytes.as_deref())?;
        match settings.bytes {
            Some(bytes) => self.before.insert(SETTINGS_FILE.into(), bytes),
            None => self.before.remove(SETTINGS_FILE),
        };
        self.settings_revision = Some(settings.revision);
        Ok(())
    }

    fn recorded_files(
        &self,
        root: &Path,
        effects: &Effects,
    ) -> Result<(Vec<RepoFile>, Vec<RepoFile>), String> {
        let mut local = Vec::new();
        let mut versioned = Vec::new();
        for ((path, _), mut file) in effects.iter().zip(repo_paths(
            &self.project.checkout,
            root,
            effects,
            &self.before,
        )?) {
            if path == SETTINGS_FILE && self.authority.as_ref().is_some_and(|a| a.origin_authority)
            {
                if file.path != CONFIG_REL_PATH {
                    return Err("Not saved: recorded Settings require the registered checkout to be at the repository root.".into());
                }
                versioned.push(file);
                continue;
            }
            let path = Path::new(path);
            let source = &self
                .recorded
                .as_ref()
                .ok_or_else(|| {
                    format!(
                        "Not saved: {} was not staged as a library definition.",
                        file.path
                    )
                })?
                .source;
            if let Some(broken) = source.broken_at(path) {
                return Err(format!(
                    "Not saved: {}. Replace it with a regular file, or remove it, on a branch and land that. Nothing was changed.",
                    broken.error
                ));
            }
            let committed_package = path.ancestors().any(|part| {
                part.components().count() == 2 && source.committed_root.join(part).is_dir()
            });
            if source.ignored_files.contains(path) {
                local.push(file);
            } else if file.base.is_none()
                && !committed_package
                && git_ignores(root, &file.path)
                    .map_err(|why| format!("Not saved: {} {why}", file.path))?
            {
                checkout_fs::ensure_link_free(root, &file.path)
                    .map_err(|error| link_refusal(&self.project.project_key, error))?;
                match std::fs::symlink_metadata(root.join(&file.path)) {
                    Ok(_) => {
                        return Err(ignored_refusal(root, &self.project.project_key, &file.path))
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => {
                        return Err(format!("Not saved: could not check {}: {error}", file.path))
                    }
                }
                file.kind = FileKind::Ignored;
                local.push(file);
            } else {
                versioned.push(file);
            }
        }
        Ok((local, versioned))
    }

    fn effects(&self) -> Result<Effects, String> {
        let root = cairn_config::project_source::library_dir(self.dir.path());
        let after = if root.is_dir() {
            files_under(&root)?
        } else {
            BTreeMap::new()
        };
        let mut effects: Vec<(String, Option<Vec<u8>>)> = self
            .before
            .keys()
            .filter(|path| !after.contains_key(*path))
            .map(|path| (path.clone(), None))
            .collect();
        effects.extend(
            after
                .into_iter()
                .filter(|(path, bytes)| self.before.get(path) != Some(bytes))
                .map(|(path, bytes)| (path, Some(bytes))),
        );
        effects.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(effects)
    }

    fn stage_ignored(&mut self, path: &Path) -> Result<(), String> {
        let checkout = self.project.checkout.clone();
        let real_library = cairn_config::project_source::library_dir(&checkout);
        let staged_library = cairn_config::project_source::library_dir(self.dir.path());
        let Some(relative) = path
            .strip_prefix(&real_library)
            .or_else(|_| path.strip_prefix(&staged_library))
            .ok()
            .or_else(|| {
                self.recorded
                    .as_ref()
                    .and_then(|recorded| path.strip_prefix(&recorded.effective_root).ok())
            })
            .filter(|relative| {
                !relative.as_os_str().is_empty()
                    && relative
                        .components()
                        .all(|part| matches!(part, std::path::Component::Normal(_)))
            })
            .map(Path::to_path_buf)
        else {
            return Ok(());
        };
        let key = relative.to_string_lossy().replace('\\', "/");
        if self.authority.is_some() {
            if staged_library.join(&relative).is_dir() {
                self.packages.insert(key);
            }
            return Ok(());
        }
        let real = real_library.join(&relative);
        let Ok(meta) = std::fs::symlink_metadata(&real) else {
            return Ok(());
        };
        if meta.is_dir() {
            self.packages.insert(key.clone());
        }
        let inside = format!("{key}/");
        if self
            .before
            .keys()
            .any(|staged| *staged == key || staged.starts_with(&inside))
        {
            return Ok(());
        }
        if git_text(&checkout, &["rev-parse", "--show-toplevel"]).is_none() {
            return Ok(());
        }
        let shown = format!("{}/{key}", cairn_config::project_source::PROJECT_DIR);
        let project_key = self.project.project_key.clone();
        let refused = |why: String| format!("Not saved: {why} Nothing was changed.");
        checkout_fs::ensure_link_free(&checkout, &shown)
            .map_err(|error| link_refusal(&project_key, error))?;
        if !git_ignores(&checkout, &shown).map_err(|why| refused(format!("{shown} {why}")))? {
            return Ok(());
        }
        let mut files = Vec::new();
        if meta.is_file() {
            files.push((key.clone(), meta.len()));
        } else if meta.is_dir() {
            ignored_package_files(&real_library, &real, &mut files)
                .map_err(|error| refused(format!("Cairn could not read {shown} ({error}).")))?;
        } else {
            return Ok(());
        }
        let total: u64 = files.iter().map(|(_, len)| len).sum();
        if files.len() > IGNORED_READ_LIMIT_FILES || total > IGNORED_READ_LIMIT_BYTES {
            return Err(ignored_limit_refusal(&shown, &project_key));
        }
        for (file, _) in &files {
            let rel = format!("{}/{file}", cairn_config::project_source::PROJECT_DIR);
            let bytes = checkout_fs::read(&checkout, &rel)
                .map_err(|error| link_refusal(&project_key, error))?
                .ok_or_else(|| refused(format!("{rel} disappeared while Cairn read it.")))?;
            let target = staged_library.join(file);
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|error| format!("stage the project settings save: {error}"))?;
            }
            std::fs::write(&target, &bytes)
                .map_err(|error| format!("stage the project settings save: {error}"))?;
            self.before.insert(file.clone(), bytes);
        }
        Ok(())
    }

    fn packages_left_behind<'a>(
        &self,
        root: &Path,
        changed: impl Iterator<Item = &'a String>,
    ) -> Vec<String> {
        let changed: BTreeSet<&Path> = changed.map(Path::new).collect();
        let Ok(prefix) = repo_checkout_prefix(&self.project.checkout, root) else {
            return Vec::new();
        };
        let project_dir = cairn_config::project_source::PROJECT_DIR;
        let staged = cairn_config::project_source::library_dir(self.dir.path());
        self.packages
            .iter()
            .filter(|package| !staged.join(package).exists())
            .filter_map(|package| {
                let shown = format!("{project_dir}/{package}");
                let relative = prefix.join(&shown);
                if !changed.iter().any(|path| path.starts_with(&relative)) {
                    return None;
                }
                checkout_fs::ensure_link_free(&self.project.checkout, &shown).ok()?;
                let library = cairn_config::project_source::library_dir(&self.project.checkout);
                if self.before.keys().any(|path| {
                    Path::new(path).starts_with(package)
                        && !matches!(
                            std::fs::symlink_metadata(library.join(path)),
                            Err(error) if error.kind() == std::io::ErrorKind::NotFound
                        )
                }) {
                    return None;
                }
                holds_files(&self.project.checkout.join(&shown)).then_some(shown)
            })
            .collect()
    }
}

fn holds_files(folder: &Path) -> bool {
    let mut folders = vec![folder.to_path_buf()];
    while let Some(folder) = folders.pop() {
        let Ok(entries) = std::fs::read_dir(folder) else {
            continue;
        };
        for entry in entries.flatten() {
            match entry.file_type() {
                Ok(kind) if kind.is_dir() => folders.push(entry.path()),
                Ok(_) => return true,
                Err(_) => {}
            }
        }
    }
    false
}

pub const IGNORED_READ_LIMIT_BYTES: u64 = 4 * 1024 * 1024;

pub const IGNORED_READ_LIMIT_FILES: usize = 200;

const UNREAD_FOLDERS: &[&str] = &["node_modules", ".git", ".venv", "__pycache__"];

pub fn stage_ignored(path: &Path) -> Result<(), String> {
    let Some(save) = current() else {
        return Ok(());
    };
    let mut guard = save.lock();
    match guard.as_mut() {
        Some(staged) => staged.stage_ignored(path),
        None => Ok(()),
    }
}

fn ignored_limit_refusal(shown: &str, project_key: &str) -> String {
    format!(
        "Not saved: git ignores {shown} in {project_key}, and changing it from Settings would mean reading more than {} MB or {IGNORED_READ_LIMIT_FILES} files from it, the most one save reads from files git does not version. Edit it directly. Nothing was changed.",
        IGNORED_READ_LIMIT_BYTES / (1024 * 1024)
    )
}

fn ignored_package_files(
    library: &Path,
    dir: &Path,
    files: &mut Vec<(String, u64)>,
) -> std::io::Result<()> {
    let mut pending = vec![dir.to_path_buf()];
    let mut total = 0u64;
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() {
                let name = entry.file_name();
                if !UNREAD_FOLDERS.iter().any(|unread| name == *unread) {
                    pending.push(entry.path());
                }
            } else if kind.is_file() {
                let len = entry.metadata()?.len();
                let path = entry.path();
                let relative = path
                    .strip_prefix(library)
                    .map_err(|_| std::io::Error::other("a file outside the project's .cairn"))?
                    .to_string_lossy()
                    .replace('\\', "/");
                total = total.saturating_add(len);
                files.push((relative, len));
                if files.len() > IGNORED_READ_LIMIT_FILES || total > IGNORED_READ_LIMIT_BYTES {
                    return Ok(());
                }
            }
        }
    }
    files.sort();
    Ok(())
}

fn prune_emptied_folders(root: &Path, files: &[RepoFile], done: &[String]) {
    for file in files
        .iter()
        .filter(|file| file.bytes.is_none() && done.contains(&file.path))
    {
        checkout_fs::prune_empty_folders(
            root,
            &file.path,
            cairn_config::project_source::PROJECT_DIR,
        );
    }
}

fn checkout_files(checkout: &Path, project_key: &str) -> Result<BTreeMap<String, Vec<u8>>, String> {
    let library = cairn_config::project_source::library_dir(checkout);
    if !library.is_dir() {
        return Ok(BTreeMap::new());
    }
    if git_text(checkout, &["rev-parse", "--show-toplevel"]).is_none() {
        return files_under(&library);
    }
    let listed = git_in(
        checkout,
        &[
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
            "--",
            cairn_config::project_source::PROJECT_DIR,
        ],
    )?;
    if !listed.status.success() {
        return Err(format!(
            "Not saved: Cairn could not list the files under {} ({}).",
            library.display(),
            String::from_utf8_lossy(&listed.stderr).trim()
        ));
    }
    let prefix = format!("{}/", cairn_config::project_source::PROJECT_DIR);
    let mut files = BTreeMap::new();
    for listed in listed.stdout.split(|byte| *byte == 0) {
        let path = String::from_utf8_lossy(listed);
        let Some(relative) = path.strip_prefix(&prefix) else {
            continue;
        };
        let full = checkout.join(path.as_ref());
        if !std::fs::symlink_metadata(&full).is_ok_and(|meta| meta.is_file()) {
            continue;
        }
        let Some(bytes) =
            checkout_fs::read(checkout, &path).map_err(|error| link_refusal(project_key, error))?
        else {
            continue;
        };
        files.insert(relative.to_string(), bytes);
    }
    let config = cairn_config::project_source::live_config_path(checkout);
    if let Ok(relative) = config.strip_prefix(&library) {
        let relative = relative.to_string_lossy().replace('\\', "/");
        let shown = format!("{prefix}{relative}");
        if let std::collections::btree_map::Entry::Vacant(slot) = files.entry(relative) {
            if let Some(bytes) = checkout_fs::read(checkout, &shown)
                .map_err(|error| link_refusal(project_key, error))?
            {
                slot.insert(bytes);
            }
        }
    }
    Ok(files)
}

fn files_under(root: &Path) -> Result<BTreeMap<String, Vec<u8>>, String> {
    fn visit(root: &Path, dir: &Path, files: &mut BTreeMap<String, Vec<u8>>) -> Result<(), String> {
        let entries =
            std::fs::read_dir(dir).map_err(|error| format!("read {}: {error}", dir.display()))?;
        for entry in entries {
            let entry = entry.map_err(|error| error.to_string())?;
            let kind = entry.file_type().map_err(|error| error.to_string())?;
            let path = entry.path();
            if kind.is_dir() {
                visit(root, &path, files)?;
            } else if kind.is_file() {
                let relative = path
                    .strip_prefix(root)
                    .map_err(|error| error.to_string())?
                    .to_string_lossy()
                    .replace('\\', "/");
                let bytes = std::fs::read(&path)
                    .map_err(|error| format!("read {}: {error}", path.display()))?;
                files.insert(relative, bytes);
            }
        }
        Ok(())
    }
    let mut files = BTreeMap::new();
    visit(root, root, &mut files)?;
    Ok(files)
}

enum CheckoutState {
    Unversioned,
    OnBranch { root: PathBuf, branch: String },
}

const LITERAL_PATHSPECS: (&str, &str) = ("GIT_LITERAL_PATHSPECS", "1");

fn git_in(dir: &Path, args: &[&str]) -> Result<std::process::Output, String> {
    crate::env::git()
        .env(LITERAL_PATHSPECS.0, LITERAL_PATHSPECS.1)
        .args(args)
        .current_dir(dir)
        .output()
        .map_err(|error| format!("run git {}: {error}", args.join(" ")))
}

fn git_text(dir: &Path, args: &[&str]) -> Option<String> {
    let output = git_in(dir, args).ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn checkout_state(checkout: &Path) -> Result<CheckoutState, String> {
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

async fn left_behind(orch: &Orchestrator, project: &ProjectSourceContext) -> Option<String> {
    if git_text(&project.checkout, &["symbolic-ref", "--quiet", "HEAD"]).is_some() {
        return None;
    }
    let root = PathBuf::from(git_text(
        &project.checkout,
        &["rev-parse", "--show-toplevel"],
    )?);
    let default = default_branch(orch, project).await.ok()?;
    let files =
        cairn_vcs::checkout::untracked_collisions(&*orch.services.git, &root, "HEAD", &default)
            .ok()?;
    if files.is_empty() {
        return None;
    }
    crate::orchestrator::stranded_checkout::because(
        &default,
        &cairn_core_base::merge_requests::checkout::LeftBehind::Untracked(files),
    )
}

async fn default_branch(
    orch: &Orchestrator,
    project: &ProjectSourceContext,
) -> Result<String, String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &project.project_id)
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
    context.effective_live_default_branch(&orch.config_dir)
}

#[derive(Clone)]
struct RepoFile {
    path: String,
    bytes: Option<Vec<u8>>,
    base: Option<Vec<u8>>,
    kind: FileKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FileKind {
    Tracked,
    Untracked,
    Ignored,
}

fn classify(root: &Path, files: &mut [RepoFile]) -> Result<(), String> {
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

fn check_local_provenance(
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
fn git_ignores(dir: &Path, path: &str) -> Result<bool, String> {
    let output = crate::env::git()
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

fn link_refusal(project_key: &str, error: PathError) -> String {
    match error {
        PathError::Link(component) => format!(
            "Not saved: {component} in {project_key} is a link. Settings does not follow links, because the file behind one can be anywhere, chosen by whoever made the link; edit the file by hand. Nothing was changed."
        ),
        PathError::Io(why) => format!(
            "Not saved: Cairn could not read your checkout of {project_key} ({why}). Nothing was changed."
        ),
    }
}

fn path_phrase(error: PathError) -> String {
    match error {
        PathError::Link(component) => {
            format!("{component} is a link, which Settings does not follow")
        }
        PathError::Io(why) => why,
    }
}

#[derive(Default)]
struct LocalWrites {
    done: Vec<String>,
    moved: Vec<String>,
    failed: Vec<(String, String)>,
    left: Vec<String>,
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

fn failures(failed: &[(String, String)]) -> String {
    failed
        .iter()
        .map(|(path, why)| format!("{path} ({why})"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn write_repo_files(root: &Path, files: &[RepoFile]) -> LocalWrites {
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

fn write_repo_file(root: &Path, file: &RepoFile) -> Result<bool, String> {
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

fn sweep_save_temporaries(checkout: &Path) {
    checkout_fs::sweep_temporaries(
        checkout,
        cairn_config::project_source::PROJECT_DIR,
        &["node_modules", ".git"],
    );
}

fn local_receipt(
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

fn ignored_refusal(dir: &Path, project_key: &str, path: &str) -> String {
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

fn repo_checkout_prefix(checkout: &Path, root: &Path) -> Result<PathBuf, String> {
    let canonical = |path: &Path| {
        path.canonicalize()
            .map_err(|error| format!("resolve {}: {error}", path.display()))
    };
    canonical(checkout)?
        .strip_prefix(canonical(root)?)
        .map(Path::to_path_buf)
        .map_err(|_| format!("{} is not inside its git work tree", checkout.display()))
}

fn repo_paths(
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

fn moved_under_the_save(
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

fn moved_message(project: &ProjectSourceContext, path: &str, at: &str) -> String {
    format!(
        "Not saved: {path} changed in {} since this save began ({}). Nothing was changed; save again.",
        project.project_key,
        short(at)
    )
}

fn blob_at(root: &Path, commit: &str, path: &str) -> Option<Vec<u8>> {
    let output = git_in(root, &["cat-file", "blob", &format!("{commit}:{path}")]).ok()?;
    output.status.success().then_some(output.stdout)
}

fn listing<'a>(files: impl IntoIterator<Item = &'a RepoFile>) -> String {
    files
        .into_iter()
        .map(|file| file.path.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

fn short(commit: &str) -> &str {
    &commit[..commit.len().min(10)]
}

fn dirty_paths(root: &Path, files: &[RepoFile]) -> Result<Vec<String>, String> {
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

fn write_unversioned(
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

fn apply_effects(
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

fn commit_on_branch(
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
    let commit = super::commit_config_paths(&paths, message)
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

async fn land_on_default(
    orch: &Orchestrator,
    project: &ProjectSourceContext,
    root: &Path,
    default: &str,
    files: &[RepoFile],
    message: &str,
    recorded: Option<&RecordedAuthority>,
) -> Result<OperatorSaveReceipt, String> {
    use crate::orchestrator::landing::request_branch::{
        discard_request_branch, retire_request_branch,
    };
    use crate::orchestrator::landing::transaction::{
        land_request_commit, RequestCheckout, RequestLandingError,
    };
    use cairn_core_base::merge_requests::landing_journal::request_publication_pending;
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
        || cairn_core_base::jj::project_store_dir(&orch.config_dir, &project.checkout),
        |recorded| recorded.store.clone(),
    );
    let git_dir = recorded
        .map(|_| {
            cairn_core_base::jj::store_git_dir(&store)
                .ok_or_else(|| format!("could not resolve the Git backing store for `{default}`"))
        })
        .transpose()?;
    let _object_lease = git_dir
        .as_deref()
        .map(cairn_core_base::jj::StoreObjectLease::for_git_dir)
        .transpose()?;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let edits_settings = recorded.is_some_and(|source| source.origin_authority)
        && files.iter().any(|file| file.path == CONFIG_REL_PATH);
    let mut moved = String::new();
    for _ in 0..MAX_LANDING_ATTEMPTS {
        let replanned;
        let (tip, files) = if let (Some(recorded), Some(git_dir)) = (recorded, git_dir.as_deref()) {
            let current = cairn_core_base::jj::recorded_default_base(&store, default)?;
            if current.origin_authority != recorded.origin_authority {
                return Err(
                    "the source of the recorded default changed during the save. Save again."
                        .to_string(),
                );
            }
            replanned = replan_recorded_files(project, recorded, git_dir, &current.commit, files)?;
            (current.commit, replanned.as_slice())
        } else {
            let tip = cairn_core_base::jj::default_base_commit(&jj, &store, default)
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
        let branch = cairn_core_base::jj::request_branch(&attempt);
        let sealed = format!(
            "{message}\n{}",
            cairn_core_base::jj::request_attempt_trailer(&attempt)
        );
        let Some(commit) = build_commit(root, git_dir.as_deref(), &tip, files, &sealed)? else {
            let mut receipt = unchanged_receipt(format!(
                "Nothing changed on {default}, so nothing was committed."
            ));
            receipt.settings_revision = edits_settings.then_some(tip);
            return Ok(receipt);
        };
        create_request_branch(orch, &project.project_id, &store, &branch, &commit).await?;
        #[cfg(any(test, feature = "test-utils"))]
        before_landing::reached();
        let title = message.lines().next().unwrap_or(message);
        match land_request_commit(
            orch,
            &project.project_id,
            &attempt,
            &branch,
            title,
            match recorded {
                Some(_) => RequestCheckout::RecordedLibrary {
                    expected_branch: default,
                    expected_base: &tip,
                },
                None => RequestCheckout::ChangedFilesChecked,
            },
        )
        .await
        {
            Ok(landing) => {
                if let Err(error) = retire_request_branch(
                    orch,
                    &project.project_id,
                    &branch,
                    default,
                    &landing.landed_commit,
                )
                .await
                {
                    log::warn!("operator save {attempt}: the landed request branch was not retired: {error}");
                }
                let untracked: Vec<&RepoFile> = files
                    .iter()
                    .filter(|file| file.kind == FileKind::Untracked)
                    .collect();
                let switched = recorded.is_none().then(|| {
                    switch_checkout(root, default, &tip, &landing.landed_commit, &untracked)
                });
                if switched == Some(Ok(Switched::OnBranch)) {
                    crate::orchestrator::stranded_checkout::release(orch, &project.project_id);
                }
                let mut warnings = Vec::new();
                let has_remote = recorded.map_or_else(
                    || cairn_core_base::git::has_remote(&project.checkout),
                    |recorded| recorded.origin_authority,
                );
                let pending = if has_remote {
                    match cairn_core_base::routing::owning_db_for_project(
                        &orch.db,
                        &project.project_id,
                    )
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
                    short(&landing.landed_commit)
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
                        short(&landing.landed_commit)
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
                    settings_revision: (published && edits_settings)
                        .then(|| landing.landed_commit.clone()),
                    commit: Some(landing.landed_commit),
                    published,
                    included_uncommitted: Vec::new(),
                    summary,
                });
            }
            Err(RequestLandingError::BaseMoved(why)) => {
                discard_request_branch(orch, &project.project_id, &branch, &commit)
                    .await
                    .map_err(|error| {
                        format!("could not be tidied up after {default} moved: {error}")
                    })?;
                moved = why;
            }
            Err(RequestLandingError::PolicyRefused(_)) => {
                let _ = discard_request_branch(orch, &project.project_id, &branch, &commit).await;
                return Err(format!(
                    "belongs to a project that requires approval on your phone for every change to {default}, and a Settings save can't ask for it. Make the change on a branch and merge it, or turn off phone approval for this project, then save again."
                ));
            }
            Err(RequestLandingError::Failed(why)) => {
                let db =
                    cairn_core_base::routing::owning_db_for_project(&orch.db, &project.project_id)
                        .await;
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
                let _ = discard_request_branch(orch, &project.project_id, &branch, &commit).await;
                return Err(format!("could not take the change onto {default}: {why}"));
            }
        }
    }
    Err(format!(
        "saw {default} change on every try while saving ({moved}). Save again in a moment."
    ))
}

fn unchanged_receipt(summary: String) -> OperatorSaveReceipt {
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

fn replan_recorded_files(
    project: &ProjectSourceContext,
    authority: &RecordedAuthority,
    git_dir: &Path,
    tip: &str,
    files: &[RepoFile],
) -> Result<Vec<RepoFile>, String> {
    use super::project_settings::{rebase_project_settings, SettingsRebaseError};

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

fn check_recorded_paths(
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
    let output = crate::env::git()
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

fn build_commit(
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
        let mut command = crate::env::git();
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

async fn create_request_branch(
    orch: &Orchestrator,
    project_id: &str,
    store: &Path,
    branch: &str,
    commit: &str,
) -> Result<(), String> {
    let unplaced = |error: String| format!("could not be prepared for the save: {error}");
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| unplaced(error.to_string()))?;
    let reservation = orch
        .reserve_branches(
            store,
            &[branch],
            "place an operator settings save",
            crate::orchestrator::STORE_LOCK_TIMEOUT,
        )
        .await
        .map_err(unplaced)?;
    let guard = orch
        .acquire_jj_store_lock(
            store,
            crate::orchestrator::StoreLockClass::Foreground,
            format!("place an operator settings save: {branch}"),
        )
        .await;
    let _lease = cairn_core_base::jj::StoreObjectLease::for_store(store).map_err(unplaced)?;
    let _permit = guard
        .branch_write_permit(
            &db,
            &reservation,
            project_id,
            branch,
            crate::orchestrator::BatchAdmission::None,
        )
        .await
        .map_err(|refusal| unplaced(refusal.to_string()))?;
    guard
        .blocking_phase("create an operator save's request branch", || {
            cairn_core_base::jj::create_bookmark_expecting_absent(store, branch, commit)
        })
        .map_err(unplaced)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Switched {
    OnBranch,
    AtLandedCommit,
}

fn stage_untracked_files(root: &Path, untracked: &[&RepoFile]) -> Result<(), String> {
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

fn fast_forward_default_ref(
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

fn switch_checkout(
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
#[path = "operator_save_tests.rs"]
mod tests;
