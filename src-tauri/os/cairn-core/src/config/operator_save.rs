//! The operator's own save of an in-tree project's configuration from Settings.
//!
//! An in-tree project's `.cairn/` is part of its code. An agent changes it on
//! its own branch and the change arrives by review, so every direct write into
//! a versioned checkout is refused ([`super::ensure_project_config_write_allowed`]).
//! The operator is the reviewer, so a save he makes from Settings is carried
//! out, but never as a commit on the default branch that no landing produced:
//! the unlanded-default guard and base carry treat such a commit as foreign and
//! stall every merge into the project (cairn/8430).
//!
//! The transport opens a save [`scope`] only for an invoke that carries
//! operator authority. Inside it, a write into an
//! in-tree project is staged in a private copy of the checkout's `.cairn/`
//! (the writers run unchanged against it), and [`OperatorSave::finish`] then
//! makes the staged change real, according to the checkout:
//!
//! - on the project's default branch: one commit on the store's default tip,
//!   built through a side index, landed through the operator-request landing
//!   (published to origin under the landing lease and journaled like any
//!   other), after which the checkout is moved onto the landed commit with an
//!   ordinary `git checkout`, carrying the operator's unrelated uncommitted
//!   edits across;
//! - on another branch: the files are written and committed on that branch;
//! - not a git checkout: the files are written.
//!
//! The staged copy starts from the files git tracks or would track, never
//! from everything under `.cairn/` (a project's `.cairn/` can hold an
//! ignored `node_modules` of hundreds of megabytes). A definition that lives
//! where git ignores it is read in only when a writer is about to edit or
//! delete it ([`stage_ignored`]): that definition's own file or package
//! folder and nothing else, bounded by [`IGNORED_READ_LIMIT_BYTES`] and
//! [`IGNORED_READ_LIMIT_FILES`]. What the save then changes there is written
//! in place, after the same check that the working file still holds what was
//! read, and never committed.
//!
//! Outside a scope nothing here applies and the refusal stands.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use cairn_common::identity::PrincipalRef;
use cairn_config::agents::{AgentFenceGate, AgentFenceWidening};
use cairn_config::library::LibraryRoots;

use super::checkout_fs::{self, PathError};
use super::project_source_context::ProjectSourceContext;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

/// The trailer naming who made an operator save, as the canonical text of
/// the principal the invoke was attributed to.
pub const OPERATOR_SAVE_TRAILER: &str = "Cairn-Operator-Save";

/// How many times a default-branch save is rebuilt on a tip that moved under
/// it before it gives up.
const MAX_LANDING_ATTEMPTS: usize = 3;

tokio::task_local! {
    static OPERATOR_SAVE: Arc<OperatorSave>;
    static AGENT_FENCE: AgentFenceMode;
}

enum AgentFenceMode {
    Inspect(Arc<OnceLock<Option<AgentFenceWidening>>>),
    Verified(AgentFenceWidening),
}

/// Inspect an agent definition save by stopping at the existing write guard.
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

/// Scope the acknowledgement to one save and one resolved widening.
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

/// One operator save at a time on this runner, from the first write it stages
/// to the end of [`OperatorSave::finish`]: two saves that staged the same file
/// from the same bytes would otherwise each land their own copy over the other.
static SAVE_SERIAL: std::sync::LazyLock<Arc<tokio::sync::Mutex<()>>> =
    std::sync::LazyLock::new(|| Arc::new(tokio::sync::Mutex::new(())));

/// An effect a save's command could not take back (revoking a credential,
/// cloning a repository, recording a column), run only once the save stands.
struct Deferred {
    what: String,
    /// `Ok(Some(note))` adds a sentence to the reply.
    effect: std::pin::Pin<Box<dyn Future<Output = Result<Option<String>, String>> + Send>>,
}

/// How long a deferred effect (a revocation at a provider, a clone) may run
/// before the reply stops waiting for it and says so.
const DEFERRED_EFFECT_LIMIT: std::time::Duration = std::time::Duration::from_secs(120);

/// One operator save in progress: who is saving, the project write it staged,
/// if any, and the effects waiting on it.
pub struct OperatorSave {
    principal: PrincipalRef,
    staged: Mutex<Option<Staged>>,
    deferred: Mutex<Vec<Deferred>>,
    _serial: tokio::sync::OwnedMutexGuard<()>,
}

/// Changed files under `.cairn/`, by `/`-separated path: new bytes, or `None`
/// for a deletion.
type Effects = Vec<(String, Option<Vec<u8>>)>;

struct Staged {
    project: ProjectSourceContext,
    /// Checkout-shaped: its `.cairn/` is the staged copy.
    dir: tempfile::TempDir,
    /// The checkout's `.cairn/` files as staged, by `/`-separated path: the
    /// bytes each change is judged against when the save is made real.
    before: BTreeMap<String, Vec<u8>>,
    /// Package folders git ignores that [`stage_ignored`] read in, by path
    /// under `.cairn/`.
    ignored_packages: Vec<String>,
}

/// What a save came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SaveOutcome {
    /// Written and committed (or landed).
    Committed,
    /// Written but not committed; the summary says why.
    Written,
    /// Nothing in the project changed.
    Unchanged,
}

/// What an operator save did, for the reply the operator reads.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorSaveReceipt {
    pub outcome: SaveOutcome,
    /// Effects after the save that did not complete, one sentence each.
    pub warnings: Vec<String>,
    /// The files the save changed, relative to the repository root.
    pub files: Vec<String>,
    /// The branch the save was committed on; `None` when nothing was committed.
    pub branch: Option<String>,
    /// The commit the save made.
    pub commit: Option<String>,
    /// Whether the commit was published to origin.
    pub published: bool,
    /// Changed files whose earlier uncommitted edits the commit also carries.
    pub included_uncommitted: Vec<String>,
    /// One plain sentence saying all of the above.
    pub summary: String,
}

/// Run `future` as one operator save by `principal`, and hand back the save so
/// the caller can [`OperatorSave::finish`] it.
///
/// The caller is the authority check: it opens a scope only for an invoke
/// with operator authority. Saves run one at a time; this waits its turn.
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

/// Whether the current task is an operator save.
pub fn in_scope() -> bool {
    current().is_some()
}

/// Hold `effect` until the operator save in scope stands, so a save that is
/// refused leaves it undone. Outside a save, hands `effect` back to be run now.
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

/// The checkout-shaped staging directory that stands in for `project`'s
/// checkout during an operator save, or `None` outside one or for a project
/// whose configuration is held in the workspace config store.
pub fn staged_checkout(project: &ProjectSourceContext) -> Result<Option<PathBuf>, String> {
    if project.is_workspace() {
        return Ok(None);
    }
    match current() {
        Some(save) => save.stage(project).map(Some),
        None => Ok(None),
    }
}

/// Whether `path` lies in the staged copy of the operator save in scope.
pub fn is_staged(path: &Path) -> bool {
    current().is_some_and(|save| {
        save.lock()
            .as_ref()
            .is_some_and(|staged| path.starts_with(staged.dir.path()))
    })
}

/// [`staged_checkout`] as library roots: `roots` with its project layer read
/// and written at the staged copy.
pub fn staged_roots(
    project: &ProjectSourceContext,
    mut roots: LibraryRoots,
) -> Result<Option<(LibraryRoots, PathBuf)>, String> {
    let Some(staged) = staged_checkout(project)? else {
        return Ok(None);
    };
    if let Some(layer) = roots.project.as_mut() {
        layer.definitions_root = cairn_config::project_source::library_dir(&staged);
        // A private staging copy, not a committed view.
        layer.pinned = false;
    }
    Ok(Some((roots, staged)))
}

/// Mutate an in-tree project's settings: in the operator save's staged copy
/// when one is in scope, else under the checkout's own rules (which refuse a
/// versioned checkout).
pub fn mutate_in_tree_settings<T>(
    project: &ProjectSourceContext,
    mutate: impl FnOnce(&mut super::project_settings::ProjectSettingsFile) -> Result<T, String>,
) -> Result<T, String> {
    let Some(staged) = staged_checkout(project)? else {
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

/// The in-tree write guard, aware of an operator save: a path inside the
/// checkout of the project this save stages is the operator's to change (the
/// write itself goes to the staged copy). Anything else is judged as before.
pub fn ensure_write_allowed(project_path: Option<&Path>) -> Result<(), String> {
    if let (Some(path), Some(save)) = (project_path, current()) {
        if save.covers(path) {
            return Ok(());
        }
        // The operator reached a project config writer this save cannot
        // stage: refuse in his words, not an agent's.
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

    fn stage(&self, project: &ProjectSourceContext) -> Result<PathBuf, String> {
        let mut staged = self.lock();
        if let Some(existing) = staged.as_ref() {
            if existing.project.project_id != project.project_id {
                return Err(
                    "Not saved: one save can change only one project's settings. Nothing was changed."
                        .to_string(),
                );
            }
            return Ok(existing.dir.path().to_path_buf());
        }
        let dir = tempfile::Builder::new()
            .prefix("cairn-operator-save-")
            .tempdir()
            .map_err(|error| format!("stage the project settings save: {error}"))?;
        let target = cairn_config::project_source::library_dir(dir.path());
        std::fs::create_dir_all(&target)
            .map_err(|error| format!("stage the project settings save: {error}"))?;
        // Nothing below is read or swept through a linked `.cairn`.
        checkout_fs::ensure_link_free(&project.checkout, cairn_config::project_source::PROJECT_DIR)
            .map_err(|error| link_refusal(&project.project_key, error))?;
        sweep_save_temporaries(&project.checkout);
        let before = {
            let files = checkout_files(&project.checkout, &project.project_key)?;
            for (path, bytes) in &files {
                let staged_file = target.join(path);
                if let Some(parent) = staged_file.parent() {
                    std::fs::create_dir_all(parent)
                        .map_err(|error| format!("stage the project settings save: {error}"))?;
                }
                std::fs::write(&staged_file, bytes)
                    .map_err(|error| format!("stage the project settings save: {error}"))?;
            }
            files
        };
        let path = dir.path().to_path_buf();
        *staged = Some(Staged {
            project: project.clone(),
            dir,
            before,
            ignored_packages: Vec::new(),
        });
        Ok(path)
    }

    fn covers(&self, path: &Path) -> bool {
        self.lock().as_ref().is_some_and(|staged| {
            path.starts_with(&staged.project.checkout) || path.starts_with(staged.dir.path())
        })
    }

    /// Make the staged change real (see the module doc), then run the effects
    /// the save's command deferred; a refused save runs none of them. `None`
    /// when the save wrote no in-tree project file and every effect completed.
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

    async fn make_real(
        &self,
        orch: &Orchestrator,
        subject: &str,
    ) -> Result<Option<OperatorSaveReceipt>, String> {
        let Some(staged) = self.lock().take() else {
            return Ok(None);
        };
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
                // The staged copy was taken before the checkout moved, so it
                // holds the interrupted save's files as they were before it.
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
                    // A linked folder is refused before git is asked about the
                    // path (git refuses a path behind a link without saying
                    // which component) and before anything lands or is
                    // written.
                    for file in &files {
                        checkout_fs::ensure_link_free(&root, &file.path)
                            .map_err(|error| link_refusal(&project.project_key, error))?;
                    }
                    classify(&root, &mut files).map_err(refused)?;
                    // An existing file git ignores was never read (only an
                    // ignored config.yaml is), so the change was made from
                    // nothing: say that, not that it moved.
                    if let Some(file) = files.iter().find(|file| {
                        file.kind == FileKind::Ignored
                            && file.base.is_none()
                            && std::fs::symlink_metadata(root.join(&file.path)).is_ok()
                    }) {
                        return Err(ignored_refusal(&root, &project.project_key, &file.path));
                    }
                    // Nothing the save did not read may be overwritten, on
                    // either branch, whatever git thinks of the file.
                    let head = git_text(&root, &["rev-parse", "HEAD"]).unwrap_or_default();
                    moved_under_the_save(
                        &project,
                        &files,
                        |file| checkout_fs::read(&root, &file.path).ok().flatten(),
                        &head,
                    )?;
                    // A file git does not track is the operator's own: it is
                    // written (ignored) or removed (ignored or untracked) in
                    // place, and never committed.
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
                            land_on_default(orch, &project, &root, &default, &versioned, &message)
                                .await
                                .map_err(|why| {
                                    // A file that moved under the save says so itself.
                                    if why.starts_with("Not saved:") {
                                        why
                                    } else {
                                        refused(why)
                                    }
                                })?,
                        )
                    } else {
                        Some(commit_on_branch(
                            &project, &root, &branch, &default, &versioned, &message,
                        )?)
                    };
                    let mut written = write_repo_files(&root, &local);
                    prune_emptied_folders(&root, &local, &written.done);
                    written.left = staged.packages_left_behind(&written.done);
                    local_receipt(committed, &local, written, &project)
                }
            }
        }
        .await;
        match (made, finished) {
            (Ok(receipt), None) => Ok(Some(receipt)),
            // The earlier save was finished whatever happens to this one, so
            // the reply always says the checkout moved, and asks for a look.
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

/// The branch name every operator save lands through.
const SAVE_BRANCH_PREFIX: &str = "request/operator-save-";

/// How long a landed save's branch may stay before any save sweeps it.
const SAVE_BRANCH_GRACE_SECS: u64 = 24 * 60 * 60;

/// What the start of a save found of earlier saves' branches.
enum Earlier {
    Nothing,
    /// An interrupted save was finished: the receipt's note, and the files
    /// (from the repository root) it changed.
    Finished {
        note: String,
        files: Vec<String>,
    },
    /// Why the checkout is detached, when an earlier save explains it.
    Explains(String),
}

/// Look at the branches earlier saves left. A save that landed but was cut
/// off before the checkout moved leaves its branch, a checkout detached at
/// the branch commit's parent, and that commit on the default branch: that
/// state is finished here (the same per-file check and plain checkout a save
/// makes after its own landing) and its branch retired. Branches older than a
/// day are swept: a landed one is retired; an unlanded one belongs to a save
/// that was refused or failed and was reported as such, so once landing
/// recovery holds nothing unsettled for it, it is discarded. Anything else is
/// left as it is and, when the checkout is detached, named in the refusal.
async fn earlier_saves(
    orch: &Orchestrator,
    project: &ProjectSourceContext,
) -> Result<Earlier, String> {
    use crate::merge_requests::landing_journal::request_publication_pending;
    use crate::orchestrator::landing::request_branch::{
        discard_request_branch, retire_request_branch,
    };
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
        // Two failed `rev-parse`s are not a match.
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

impl Staged {
    /// What the staged copy changes relative to the checkout it was copied
    /// from, by path under `.cairn/`: new bytes, or `None` for a deletion.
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

    /// See [`stage_ignored`].
    fn stage_ignored(&mut self, path: &Path) -> Result<(), String> {
        let checkout = self.project.checkout.clone();
        let real_library = cairn_config::project_source::library_dir(&checkout);
        let staged_library = cairn_config::project_source::library_dir(self.dir.path());
        // Only a path naming something inside `.cairn/`, by plain names: a
        // writer's id must never reach a file outside it.
        let Some(relative) = path
            .strip_prefix(&real_library)
            .or_else(|_| path.strip_prefix(&staged_library))
            .ok()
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
        let inside = format!("{key}/");
        if self
            .before
            .keys()
            .any(|staged| *staged == key || staged.starts_with(&inside))
        {
            return Ok(());
        }
        let real = real_library.join(&relative);
        let Ok(meta) = std::fs::symlink_metadata(&real) else {
            return Ok(());
        };
        // Outside a git work tree the staged copy already holds every file.
        if git_text(&checkout, &["rev-parse", "--show-toplevel"]).is_none() {
            return Ok(());
        }
        let shown = format!("{}/{key}", cairn_config::project_source::PROJECT_DIR);
        let project_key = self.project.project_key.clone();
        let refused = |why: String| format!("Not saved: {why} Nothing was changed.");
        // Before asking git, which answers "not ignored" for a path behind a
        // link: the definition, its kind folder and `.cairn` are each refused
        // when linked.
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
        if meta.is_dir() {
            self.ignored_packages.push(key);
        }
        Ok(())
    }

    /// The ignored package folders this save deleted (some of whose files it
    /// removed, `done`) that are still on disk because they hold files the
    /// save never read, by repository-style path.
    fn packages_left_behind(&self, done: &[String]) -> Vec<String> {
        let real = cairn_config::project_source::library_dir(&self.project.checkout);
        let staged = cairn_config::project_source::library_dir(self.dir.path());
        self.ignored_packages
            .iter()
            .filter(|package| !staged.join(package).exists() && real.join(package).exists())
            .map(|package| format!("{}/{package}", cairn_config::project_source::PROJECT_DIR))
            .filter(|shown| {
                let inside = format!("{shown}/");
                done.iter().any(|path| path.contains(&inside))
            })
            .collect()
    }
}

/// The most bytes one save reads from files git ignores: the one definition
/// it edits or deletes. A definition bigger than this is edited directly.
pub const IGNORED_READ_LIMIT_BYTES: u64 = 4 * 1024 * 1024;

/// The most files one save reads from a package folder git ignores.
pub const IGNORED_READ_LIMIT_FILES: usize = 200;

/// Folders inside a package that hold installed dependencies or another
/// repository, never a definition's own files: not read, not written, and
/// left as they are.
const UNREAD_FOLDERS: &[&str] = &["node_modules", ".git", ".venv", "__pycache__"];

/// Read into the operator save in scope the one project definition at `path`
/// when git ignores it, so the writer edits or deletes it starting from what
/// is on disk, and the save writes the result back in place, uncommitted.
/// `path` is a definition file (an agent, recipe, route or response) or a
/// package folder (a skill or workflow), in the checkout or in the staged
/// copy.
///
/// Only that definition is read: a file is read alone; a package folder is
/// read file by file, never following a link and never entering
/// [`UNREAD_FOLDERS`]. Nothing beside it in the same ignored folder is read.
/// More than [`IGNORED_READ_LIMIT_BYTES`] or [`IGNORED_READ_LIMIT_FILES`] is
/// refused before anything is read, and a definition that is itself a link is
/// refused rather than followed.
///
/// Does nothing outside a save, before the save has staged its project, for a
/// path outside the project's `.cairn/`, for one already staged (versioned,
/// or read in earlier), or for one that does not exist.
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

/// The refusal for an ignored definition larger than one save reads.
fn ignored_limit_refusal(shown: &str, project_key: &str) -> String {
    format!(
        "Not saved: git ignores {shown} in {project_key}, and changing it from Settings would mean reading more than {} MB or {IGNORED_READ_LIMIT_FILES} files from it, the most one save reads from files git does not version. Edit it directly. Nothing was changed.",
        IGNORED_READ_LIMIT_BYTES / (1024 * 1024)
    )
}

/// Every regular file in the package folder `dir`, as its `/`-separated path
/// under `library` and its size. Links are skipped, never followed, and
/// [`UNREAD_FOLDERS`] are not entered. Stops early once past either read
/// limit, so a huge folder is never walked to the end.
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

/// Remove the folders that deleting `files` in place left empty (a deleted
/// package's own folder and its subfolders), stopping at the definition
/// kind's folder (`.cairn/skills`), which stays.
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

/// The checkout's `.cairn/` files a save starts from, keyed by their path under
/// `.cairn/`: in a git work tree, the files git tracks or would track, so an
/// ignored folder (a workflow package's `node_modules`) is never read; outside
/// one, every regular file. Symlinks are not followed or copied: no writer
/// edits one, and a save leaves them as they are.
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
        // A tracked file deleted in the working tree, or a symlink.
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
    // A project may have git ignore its config file (a `.cairn/` ignore);
    // the settings writers must still start from it, never from nothing.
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

/// Every regular file under `root`, keyed by its `/`-separated path. Symlinks
/// and special files are left out, not followed.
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
    /// Not inside a git work tree.
    Unversioned,
    /// Attached to `branch`, with nothing in progress.
    OnBranch { root: PathBuf, branch: String },
}

/// Every path handed to git here is a file name, never a pattern: a definition
/// named `[x].md` must not match `x.md`.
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

/// The checkout's git state, or the reason (completing "your checkout of P at
/// D ...") a save into it is refused. Refused only where a commit would be
/// lost or would tangle with work the operator has in progress.
fn checkout_state(checkout: &Path) -> Result<CheckoutState, String> {
    let Some(root) = git_text(checkout, &["rev-parse", "--show-toplevel"]) else {
        // A missing or broken git must not turn a checkout into an
        // unversioned folder.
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

/// Why `project`'s checkout is detached behind its default branch, when a
/// landing left it there because the default branch now adds files the
/// operator holds that git does not: the hold in his notification center
/// says the same (`crate::orchestrator::stranded_checkout`). Worked out from
/// the checkout itself, so it holds across a restart.
async fn left_behind(orch: &Orchestrator, project: &ProjectSourceContext) -> Option<String> {
    if git_text(&project.checkout, &["symbolic-ref", "--quiet", "HEAD"]).is_some() {
        return None;
    }
    let root = PathBuf::from(git_text(
        &project.checkout,
        &["rev-parse", "--show-toplevel"],
    )?);
    let default = default_branch(orch, project).await.ok()?;
    // Detached, so HEAD is the commit the checkout holds.
    let files =
        cairn_vcs::checkout::untracked_collisions(&*orch.services.git, &root, "HEAD", &default)
            .ok()?;
    if files.is_empty() {
        return None;
    }
    crate::orchestrator::stranded_checkout::because(
        &default,
        &crate::merge_requests::helpers::LeftBehind::Untracked(files),
    )
}

/// The project's default branch as every landing resolves it.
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
    Ok(crate::config::project_settings::effective_default_branch(
        Some(&project.source()),
        Some(&stored),
    ))
}

/// One changed file: its path from the repository root, its new bytes (`None`
/// deletes it), the bytes the save started from (`None`: it was absent), and
/// what the project's git makes of it.
struct RepoFile {
    path: String,
    bytes: Option<Vec<u8>>,
    base: Option<Vec<u8>>,
    kind: FileKind,
}

/// What a changed file is to the project's git.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FileKind {
    Tracked,
    /// Not tracked, not ignored: its first commit carries it whole.
    Untracked,
    /// The operator chose not to version it: written in place, never
    /// committed, never touched by a checkout.
    Ignored,
}

/// What the project's git makes of each changed file. Refused (completing
/// "your checkout of P at D") when git cannot say: guessing would put a file
/// on the wrong side of the commit.
fn classify(root: &Path, files: &mut [RepoFile]) -> Result<(), String> {
    for file in files {
        let listed = git_in(root, &["ls-files", "--error-unmatch", "--", &file.path])
            .map_err(|error| format!("could not be read with git ({error})."))?;
        // 1 is "not tracked"; anything else is git failing to answer.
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

/// Whether git ignores `path` (from `dir`). `check-ignore` takes path names,
/// not patterns, and refuses the literal-pathspec setting every other call
/// here carries, so it runs without it.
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

/// The refusal for a save that would reach a file through a link: the file
/// behind it could be anywhere, chosen by whoever made the link (a cloned
/// repository can carry one), so it is never followed.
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

/// [`PathError`] as the reason one file was not written.
fn path_phrase(error: PathError) -> String {
    match error {
        PathError::Link(component) => {
            format!("{component} is a link, which Settings does not follow")
        }
        PathError::Io(why) => why,
    }
}

/// What writing a save's files into the checkout came to, by repository path.
#[derive(Default)]
struct LocalWrites {
    /// Written or removed as the save asked.
    done: Vec<String>,
    /// Left as they are: they changed on disk after the save read them.
    moved: Vec<String>,
    /// Not written, each with why.
    failed: Vec<(String, String)>,
    /// Deleted package folders still on disk, holding files the save never
    /// read.
    left: Vec<String>,
}

impl LocalWrites {
    /// The refusal when none of the files could be written.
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

    /// One sentence for each file that was not written.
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
                "{folder} still holds files this save did not read (links, or dependency folders such as node_modules), so the folder was left in place; remove it yourself if you no longer need it."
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

/// Write (or remove) `files` in the checkout, each only while it still holds
/// the bytes the save read: it is re-read immediately before it is replaced,
/// so nothing the save did not read is overwritten. One file that cannot be
/// written does not stop the others.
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

/// Write or remove one file, only while it holds the bytes the save read;
/// `Ok(false)` when it changed. The folder holding it is reached without
/// following a link, and the comparison and the change are both made
/// relative to that folder's handle, so a folder swapped for a link in
/// between cannot send the write elsewhere.
fn write_repo_file(root: &Path, file: &RepoFile) -> Result<bool, String> {
    let create = file.bytes.is_some() && file.base.is_none();
    let Some((folder, name)) =
        checkout_fs::parent_of(root, &file.path, create).map_err(path_phrase)?
    else {
        // A folder on its way is gone, so the file is too.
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

/// Remove the temporary files a save cut off between writing and renaming left
/// under `library`. Package dependency folders are not walked.
fn sweep_save_temporaries(checkout: &Path) {
    checkout_fs::sweep_temporaries(
        checkout,
        cairn_config::project_source::PROJECT_DIR,
        &["node_modules", ".git"],
    );
}

/// The reply for a save: whatever was committed, then what was done in place
/// to files git does not track, then each file that was not written. Refused
/// when nothing was committed and nothing could be written.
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
        // A landing that changed nothing says nothing once files were written.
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

/// The refusal for a write that would replace an existing file git ignores
/// that the save never read (`path` from `dir`, which git runs in): a create
/// or copy over a definition already there. An edit or delete reads its
/// definition first ([`stage_ignored`]) and never meets this.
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

fn repo_paths(
    checkout: &Path,
    root: &Path,
    effects: &[(String, Option<Vec<u8>>)],
    before: &BTreeMap<String, Vec<u8>>,
) -> Result<Vec<RepoFile>, String> {
    let canonical = |path: &Path| {
        path.canonicalize()
            .map_err(|error| format!("resolve {}: {error}", path.display()))
    };
    let prefix = canonical(checkout)?
        .strip_prefix(canonical(root)?)
        .map(Path::to_path_buf)
        .map_err(|_| format!("{} is not inside its git work tree", checkout.display()))?;
    let library = prefix.join(cairn_config::project_source::PROJECT_DIR);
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

/// The refusal for a save whose file changed since it was staged: writing the
/// staged bytes would silently undo that change.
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

/// `path`'s bytes in `commit`, or `None` where the commit has no such file.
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

/// Which of `files` have uncommitted changes (staged or not) in the checkout.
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
        included_uncommitted: Vec::new(),
    })
}

/// Write the staged changes into a checkout that is not a git work tree,
/// never through a link.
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

/// A checkout on a branch other than the default one: the files are written
/// and committed on that branch, which arrives on the default branch only by
/// review like any other.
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
        included_uncommitted,
        summary,
    })
}

/// A checkout on the project's default branch: land the change there the way
/// every other change reaches it. Errors complete "your checkout of P at D".
async fn land_on_default(
    orch: &Orchestrator,
    project: &ProjectSourceContext,
    root: &Path,
    default: &str,
    files: &[RepoFile],
    message: &str,
) -> Result<OperatorSaveReceipt, String> {
    use crate::merge_requests::landing_journal::request_publication_pending;
    use crate::orchestrator::landing::request_branch::{
        discard_request_branch, retire_request_branch,
    };
    use crate::orchestrator::landing::transaction::{
        land_request_commit, RequestCheckout, RequestLandingError,
    };
    // A tracked file with uncommitted edits is refused: landing it whole would
    // carry those edits onto the default branch behind the operator's back,
    // and the checkout repair afterwards cannot keep them beside the landing.
    // An untracked file is committed whole instead, which is said below.
    let tracked: Vec<&str> = files
        .iter()
        .filter(|file| file.kind == FileKind::Tracked)
        .map(|file| file.path.as_str())
        .collect();
    if !tracked.is_empty() {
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
    let start = git_text(root, &["rev-parse", "HEAD"]).unwrap_or_default();
    let started: Vec<Option<Vec<u8>>> = files
        .iter()
        .map(|file| blob_at(root, &start, &file.path))
        .collect();
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &project.checkout);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let mut moved = String::new();
    for _ in 0..MAX_LANDING_ATTEMPTS {
        let tip = cairn_core_base::jj::bookmark_commit(&jj, &store, default).ok_or_else(|| {
            format!("has no `{default}` that Cairn knows, so the change could not be placed on it.")
        })?;
        let head = git_text(root, &["rev-parse", "HEAD"]).unwrap_or_default();
        if head != tip {
            return Err(format!(
                "is at {} on {default}, but Cairn's {default} is at {}, so the change could not be placed on top of your checkout safely. Bring {default} up to date in your git client (or land your local commits through a pull request), then save again.",
                short(&head),
                short(&tip)
            ));
        }
        // Judged on every try: a retry onto a moved tip must not land bytes
        // staged from the file as it was before the tip moved, and the
        // working file must still be what the save read.
        moved_under_the_save(
            project,
            files,
            |file| checkout_fs::read(root, &file.path).ok().flatten(),
            &tip,
        )?;
        if let Some(file) = files
            .iter()
            .zip(&started)
            .find(|(file, start)| blob_at(root, &tip, &file.path) != **start)
            .map(|(file, _)| file)
        {
            return Err(moved_message(project, &file.path, &tip));
        }
        let attempt = format!("operator-save-{}", uuid::Uuid::new_v4().simple());
        let branch = cairn_core_base::jj::request_branch(&attempt);
        let sealed = format!(
            "{message}\n{}",
            cairn_core_base::jj::request_attempt_trailer(&attempt)
        );
        let Some(commit) = build_commit(root, &tip, files, &sealed)? else {
            return Ok(OperatorSaveReceipt {
                outcome: SaveOutcome::Unchanged,
                warnings: Vec::new(),
                files: Vec::new(),
                branch: None,
                commit: None,
                published: false,
                included_uncommitted: Vec::new(),
                summary: format!("Nothing changed on {default}, so nothing was committed."),
            });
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
            RequestCheckout::ChangedFilesChecked,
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
                let switched =
                    switch_checkout(root, default, &tip, &landing.landed_commit, &untracked);
                if switched == Ok(Switched::OnBranch) {
                    crate::orchestrator::stranded_checkout::release(orch, &project.project_id);
                }
                let mut warnings = Vec::new();
                // Published only once the landing's own journal says origin's
                // acceptance is recorded; landing recovery settles one that
                // is still pending.
                let has_remote = cairn_core_base::git::has_remote(&project.checkout);
                // `Some(true)` pending, `Some(false)` recorded, `None` unreadable.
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
                // "Not pending" reads as "origin accepted it" only because a
                // landing whose publication failed returns `Err` from
                // `land_request_commit` and never reaches this line. If that
                // error shape changes, this needs a positive check for the
                // accepted state.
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
                    Ok(Switched::OnBranch) => {}
                    Ok(Switched::AtLandedCommit) => summary.push_str(&format!(
                        " Your checkout is detached at {}, the saved commit on {default}, where you put it; Cairn left it there.",
                        short(&landing.landed_commit)
                    )),
                    Err(why) => warnings.push(format!(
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
                    // An unreadable journal counts as pending: discarding the
                    // branch under a publication that landed would lose it.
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

/// One commit on `base` changing exactly `files`, built through a side index
/// so the operator's index and working tree are untouched. `None` when the
/// result is `base`'s own tree.
fn build_commit(
    root: &Path,
    base: &str,
    files: &[RepoFile],
    message: &str,
) -> Result<Option<String>, String> {
    use std::io::Write as _;
    let index_dir = tempfile::tempdir().map_err(|error| format!("stage the commit: {error}"))?;
    let index = index_dir.path().join("index");
    let plumb = |args: &[&str], input: Option<&[u8]>| -> Result<String, String> {
        let mut child = crate::env::git()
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
                plumb(&["update-index", "--force-remove", "--", &file.path], None)?;
            }
        }
    }
    let tree = plumb(&["write-tree"], None)?;
    if plumb(&["rev-parse", &format!("{base}^{{tree}}")], None)? == tree {
        return Ok(None);
    }
    plumb(&["commit-tree", &tree, "-p", base, "-m", message], None).map(Some)
}

/// Place `commit` on the request branch `branch`, under the branch's
/// reservation, the store lock and its write permit.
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

/// Where [`switch_checkout`] left the checkout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Switched {
    /// On the default branch.
    OnBranch,
    /// Detached at the landed commit, where the operator himself put it, and
    /// left there.
    AtLandedCommit,
}

/// Move the checkout onto the landed commit when the landing left it detached
/// at `base`, the commit it was on. A plain `git checkout`
/// keeps every uncommitted edit outside the landed files, which the save
/// checked clean. git refuses to check out over an `untracked` file the
/// landing now tracks, even one with the same bytes, so each such file is
/// first replaced by its landed bytes in one rename (old file or new, never
/// neither), only while it still holds what the save read, and entered in the
/// index, which the checkout then finds already matching. Nothing is changed
/// until HEAD is known to be where the landing left it.
fn switch_checkout(
    root: &Path,
    default: &str,
    base: &str,
    landed: &str,
    untracked: &[&RepoFile],
) -> Result<Switched, String> {
    if git_text(root, &["symbolic-ref", "--quiet", "HEAD"]).is_some() {
        return Ok(Switched::OnBranch);
    }
    let head = git_text(root, &["rev-parse", "HEAD"]).unwrap_or_default();
    // No landing leaves HEAD detached at `landed`: the export detaches it at
    // the commit it was on, and the repair either attaches it or leaves it
    // there. Only the operator can have put it there, and his checkout
    // already holds the save, so it stays where he put it. Only HEAD at the
    // pre-landing base is Cairn's to move.
    if head == landed {
        return Ok(Switched::AtLandedCommit);
    }
    if head != base {
        return Err(format!("it moved to {} meanwhile", short(&head)));
    }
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
    let output = git_in(root, &["checkout", "--quiet", default])?;
    if output.status.success() {
        Ok(Switched::OnBranch)
    } else {
        Err(String::from_utf8_lossy(&output.stderr).trim().to_string())
    }
}

/// A test's hook between a save's commit and its landing, where a tip that
/// moves sends the landing back as `BaseMoved`.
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
