use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use cairn_core_base::jj::{
    self, ConflictFingerprint, MergeBaseline, StoreGit, TreeEdit, TreeEntry,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::landing::transaction::{advance_landing_bookmarks, Store};
use super::{BatchAdmission, Orchestrator, StoreLockClass, STORE_LOCK_TIMEOUT};

pub(crate) const REMEDY: &str =
    "Read cairn:~/upstream-sync and patch it to seal the resolution, then submit the branch again.";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Coordinate {
    episode_id: String,
    issue_head: String,
    fork_tip: String,
    upstream_tip: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Apply {
    coordinate: Coordinate,
    #[serde(default)]
    resolutions: BTreeMap<String, Decision>,
    #[serde(default)]
    edits: BTreeMap<String, DeclaredEdit>,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
enum Decision {
    Text {
        content: String,
        executable: Option<bool>,
    },
    Delete,
    IssueHead,
    Automatic,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeclaredEdit {
    decision: Decision,
    reason: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct EditEvidence {
    before: Option<TreeEntry>,
    reason: String,
}

#[derive(Deserialize, Serialize)]
struct Seal {
    coordinate: Coordinate,
    branch: String,
    upstream_repository: String,
    upstream_branch: String,
    head: String,
    tree: String,
    conflicts: BTreeMap<String, ConflictFingerprint>,
    edits: BTreeMap<String, EditEvidence>,
}

struct Owner {
    db: Arc<LocalDb>,
    project: String,
    issue: String,
    branch: String,
    default: String,
    upstream_repository: String,
    upstream_branch: String,
    store: Store,
}

impl Owner {
    async fn load(orch: &Orchestrator, job_id: &str) -> Result<Self, String> {
        let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
            .await
            .map_err(|error| error.to_string())?;
        let (project, issue, branch, repository, upstream_repository, upstream_branch) = db
            .query_opt(
                "SELECT j.project_id, j.issue_id, j.branch, p.repo_path,
                        p.upstream_full_name, p.upstream_default_branch
                   FROM jobs j JOIN projects p ON p.id = j.project_id
                   JOIN issues i ON i.id = j.issue_id AND i.project_id = j.project_id
                   JOIN upstream_sync_episodes e ON e.project_id = p.id AND e.issue_id = i.id
                  WHERE j.id = ?1 AND j.branch IS NOT NULL AND e.closed_at IS NULL
                    AND i.status NOT IN ('merged', 'closed', 'done')
                    AND p.upstream_tracking = 1 AND p.upstream_auto_sync = 1
                    AND p.upstream_full_name IS NOT NULL AND p.upstream_default_branch IS NOT NULL",
                params![job_id],
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.text(3)?,
                        row.text(4)?,
                        row.text(5)?,
                    ))
                },
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or(
                "Only the managed builder of an open Sync with upstream issue can resolve it.",
            )?;
        let default =
            super::base_advance::load_project_default_branch(&db, &orch.config_dir, &project)
                .await?
                .ok_or("The fork has no recorded default branch.")?;
        if branch == default || !branch.starts_with("agent/") {
            return Err("The sync builder does not own a managed issue branch.".into());
        }
        let store = Store {
            path: jj::project_store_dir(&orch.config_dir, Path::new(&repository)),
            jj: jj::environment(&orch.jj_binary_path, &orch.config_dir),
        };
        Ok(Self {
            db,
            project,
            issue,
            branch,
            default,
            upstream_repository,
            upstream_branch,
            store,
        })
    }

    async fn coordinate(&self) -> Result<Coordinate, String> {
        let episode_id = self
            .db
            .query_opt_text(
                "SELECT id FROM upstream_sync_episodes
              WHERE project_id = ?1 AND issue_id = ?2 AND closed_at IS NULL",
                params![self.project.as_str(), self.issue.as_str()],
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or("The sync episode is no longer open.")?;
        let issue_head =
            jj::bookmark_commit_checked(&self.store.jj, &self.store.path, &self.branch)?
                .ok_or("The sync issue's branch is not in the store.")?;
        let fork_tip = jj::default_base_commit(&self.store.jj, &self.store.path, &self.default)?
            .ok_or("The fork's default tip is not in the store.")?;
        let upstream_tip = jj::remote_bookmark_target(
            &self.store.path,
            super::upstream_sync::UPSTREAM_REMOTE,
            &self.upstream_branch,
        )?
        .ok_or("The store has not observed the followed upstream tip.")?;
        Ok(Coordinate {
            episode_id,
            issue_head,
            fork_tip,
            upstream_tip,
        })
    }

    fn same_upstream(&self, seal: &Seal) -> bool {
        self.upstream_repository == seal.upstream_repository
            && self.upstream_branch == seal.upstream_branch
    }
}

async fn seal_at(
    db: &LocalDb,
    episode_id: &str,
    git: &StoreGit,
    branch: &str,
    head: &str,
) -> Result<Option<Seal>, String> {
    let Some(encoded) = db.query_opt_text(
        "SELECT resolution_seals_json FROM upstream_sync_episodes WHERE id = ?1 AND closed_at IS NULL",
        params![episode_id],
    ).await.map_err(|error| error.to_string())? else { return Ok(None) };
    let seals: Vec<Seal> = serde_json::from_str(&encoded).map_err(|error| error.to_string())?;
    for seal in seals {
        if seal.branch == branch
            && git.has_commit(&seal.head)?
            && git.is_ancestor(&seal.head, head)?
        {
            return Ok(Some(seal));
        }
    }
    Ok(None)
}

fn reusable_edits(
    git: &StoreGit,
    baseline: &MergeBaseline,
    previous: Option<&Seal>,
) -> Result<BTreeMap<String, EditEvidence>, String> {
    let mut reused = BTreeMap::new();
    if let Some(previous) = previous {
        for (path, edit) in &previous.edits {
            if !baseline.conflicts.contains_key(path)
                && git.tree_entry(&baseline.tree, path)? == edit.before
            {
                reused.insert(
                    path.clone(),
                    EditEvidence {
                        before: edit.before.clone(),
                        reason: edit.reason.clone(),
                    },
                );
            }
        }
    }
    Ok(reused)
}

fn tree_of_commit(git: &StoreGit, commit: &str) -> Result<String, String> {
    git.output(&["rev-parse", &format!("{commit}^{{tree}}")])
        .map(|tree| tree.trim().to_owned())
}

fn unsealed_paths(
    git: &StoreGit,
    coordinate: &Coordinate,
    seal: Option<&Seal>,
) -> Result<Vec<String>, String> {
    let before = match seal {
        Some(seal) => seal.tree.clone(),
        None => {
            let bases = git.output(&[
                "merge-base",
                "--all",
                &coordinate.issue_head,
                &coordinate.fork_tip,
            ])?;
            let [base] = bases.lines().collect::<Vec<_>>()[..] else {
                return Err("The sync issue's branch has no unique fork point.".into());
            };
            tree_of_commit(git, base)?
        }
    };
    git.tree_diff_paths(&before, &tree_of_commit(git, &coordinate.issue_head)?)
}

fn describe(
    git: &StoreGit,
    coordinate: &Coordinate,
    previous: Option<&Seal>,
) -> Result<Value, String> {
    let baseline = git.merge_baseline(&coordinate.fork_tip, &coordinate.upstream_tip)?;
    let reused = reusable_edits(git, &baseline, previous)?;
    let mut invalidated = Vec::new();
    let conflicts = baseline
        .conflicts
        .iter()
        .map(|(path, inputs)| {
            let reuse = previous.is_some_and(|seal| seal.conflicts.get(path) == Some(inputs));
            (path, json!({ "inputs": inputs, "reusesResolution": reuse }))
        })
        .collect::<BTreeMap<_, _>>();
    if let Some(previous) = previous {
        invalidated.extend(previous.conflicts.iter().filter_map(|(path, inputs)| {
            (baseline.conflicts.get(path) != Some(inputs)).then_some(path)
        }));
        invalidated.extend(
            previous
                .edits
                .keys()
                .filter(|path| !reused.contains_key(*path)),
        );
    }
    Ok(json!({
        "coordinate": coordinate,
        "conflicts": conflicts,
        "reusedEdits": reused.iter().map(|(p, e)| (p, &e.reason)).collect::<BTreeMap<_, _>>(),
        "invalidatedDecisions": invalidated,
    }))
}

pub async fn status(orch: &Orchestrator, job_id: &str) -> Result<Value, String> {
    let owner = Owner::load(orch, job_id).await?;
    let _gate = orch.upstream_sync.gate(&owner.project).lock_owned().await;
    let owner = Owner::load(orch, job_id).await?;
    let guard = orch
        .acquire_jj_store_lock(
            &owner.store.path,
            StoreLockClass::Foreground,
            "inspect upstream resolution",
        )
        .await;
    let coordinate = owner.coordinate().await?;
    let git = StoreGit::of(&owner.store.path)?;
    let old = seal_at(
        &owner.db,
        &coordinate.episode_id,
        &git,
        &owner.branch,
        &coordinate.issue_head,
    )
    .await?;
    let previous = old.as_ref().filter(|seal| owner.same_upstream(seal));
    guard.blocking_phase("inspect upstream resolution", || {
        let mut view = describe(&git, &coordinate, previous)?;
        view["unsealedPaths"] = json!(unsealed_paths(&git, &coordinate, old.as_ref())?);
        if let Some(seal) = previous {
            view["sealedHead"] = json!(seal.head);
            if seal.coordinate.upstream_tip != coordinate.upstream_tip {
                let mut earlier_pair = coordinate.clone();
                earlier_pair
                    .upstream_tip
                    .clone_from(&seal.coordinate.upstream_tip);
                view["keepSealedUpstream"] = describe(&git, &earlier_pair, previous)?;
            }
        }
        Ok(view)
    })
}

fn tree_edit(git: &StoreGit, tree: &str, path: &str) -> Result<TreeEdit, String> {
    Ok(git
        .tree_entry(tree, path)?
        .map_or(TreeEdit::Delete, TreeEdit::Use))
}

fn resolve(
    git: &StoreGit,
    head: &str,
    baseline_tree: &str,
    path: &str,
    decision: Decision,
) -> Result<TreeEdit, String> {
    match decision {
        Decision::Text {
            content,
            executable,
        } => {
            if !cairn_common::conflict_scaffolding::conflict_markers_in_content(
                path,
                content.as_bytes(),
            )
            .is_empty()
            {
                return Err(format!(
                    "Resolution for {path:?} contains conflict markers."
                ));
            }
            let mode = match executable {
                Some(true) => 0o100755,
                Some(false) => 0o100644,
                None => git
                    .tree_entry(baseline_tree, path)?
                    .map_or(0o100644, |entry| entry.mode),
            };
            Ok(TreeEdit::Write {
                mode,
                bytes: content.into_bytes(),
            })
        }
        Decision::Delete => Ok(TreeEdit::Delete),
        Decision::IssueHead => tree_edit(git, head, path),
        Decision::Automatic => Err("kind `automatic` is only available for declared edits.".into()),
    }
}

fn merge_resolutions(
    git: &StoreGit,
    coordinate: &Coordinate,
    baseline: &MergeBaseline,
    previous: Option<&Seal>,
    resolutions: BTreeMap<String, Decision>,
    edits: BTreeMap<String, DeclaredEdit>,
) -> Result<(String, BTreeMap<String, EditEvidence>), String> {
    let mut overlay = BTreeMap::new();
    for (path, decision) in resolutions {
        if !baseline.conflicts.contains_key(&path) {
            return Err(format!(
                "{path:?} does not conflict. Declare the edit with a reason instead."
            ));
        }
        overlay.insert(
            path.clone(),
            resolve(git, &coordinate.issue_head, &baseline.tree, &path, decision)?,
        );
    }
    let mut missing = Vec::new();
    for (path, inputs) in &baseline.conflicts {
        if !overlay.contains_key(path) {
            match previous.filter(|seal| seal.conflicts.get(path) == Some(inputs)) {
                Some(seal) => {
                    overlay.insert(path.clone(), tree_edit(git, &seal.tree, path)?);
                }
                None => missing.push(path.as_str()),
            }
        }
    }
    if !missing.is_empty() {
        return Err(format!(
            "Supply a resolution or deletion for: {}.",
            missing.join(", ")
        ));
    }
    let mut evidence = reusable_edits(git, baseline, previous)?;
    if let Some(previous) = previous {
        let stale_edits: Vec<_> = previous
            .edits
            .keys()
            .filter(|path| {
                !baseline.conflicts.contains_key(*path)
                    && !evidence.contains_key(*path)
                    && !edits.contains_key(*path)
            })
            .collect();
        if !stale_edits.is_empty() {
            return Err(format!("Revisit these declared edits: {stale_edits:?}. To keep the automatic merge entry, use kind `automatic`."));
        }
    }
    for path in evidence.keys() {
        let seal = previous.ok_or("The reused decision has no seal.")?;
        overlay.insert(path.clone(), tree_edit(git, &seal.tree, path)?);
    }
    for (path, edit) in edits {
        if baseline.conflicts.contains_key(&path) {
            return Err(format!(
                "{path:?} conflicts. Supply its resolution under resolutions."
            ));
        }
        if matches!(edit.decision, Decision::Automatic) {
            overlay.remove(&path);
            evidence.remove(&path);
            continue;
        }
        let reason = edit.reason.as_deref().unwrap_or_default().trim();
        if reason.is_empty() || reason.len() > 4096 || reason.contains(['\r', '\n']) {
            return Err(format!(
                "Declare a one-line reason for editing {path:?} (1 to 4096 bytes)."
            ));
        }
        let before = git.tree_entry(&baseline.tree, &path)?;
        overlay.insert(
            path.clone(),
            resolve(
                git,
                &coordinate.issue_head,
                &baseline.tree,
                &path,
                edit.decision,
            )?,
        );
        evidence.insert(
            path,
            EditEvidence {
                before,
                reason: reason.into(),
            },
        );
    }
    let tree = git.overlay_tree(&baseline.tree, &overlay)?;
    let changed = git.tree_diff_paths(&baseline.tree, &tree)?;
    for path in &changed {
        if !baseline.conflicts.contains_key(path) && !evidence.contains_key(path) {
            return Err(format!(
                "Resolution also changes undeclared path {path:?}. {REMEDY}"
            ));
        }
    }
    evidence.retain(|path, _| changed.contains(path));
    Ok((tree, evidence))
}

pub async fn apply(
    orch: &Orchestrator,
    job_id: &str,
    input: Apply,
    dry_run: bool,
) -> Result<Value, String> {
    let owner = Owner::load(orch, job_id).await?;
    let reservation = orch
        .reserve_branches(
            &owner.store.path,
            &[&owner.branch, &owner.default],
            "seal upstream resolution",
            STORE_LOCK_TIMEOUT,
        )
        .await?;
    let _gate = orch.upstream_sync.gate(&owner.project).lock_owned().await;
    let reloaded = Owner::load(orch, job_id).await?;
    if reloaded.store.path != owner.store.path
        || reloaded.branch != owner.branch
        || reloaded.default != owner.default
        || reloaded.project != owner.project
    {
        return Err(format!("The issue's branch or fork moved. {REMEDY}"));
    }
    let owner = reloaded;
    let guard = orch
        .acquire_jj_store_lock(
            &owner.store.path,
            StoreLockClass::Foreground,
            "seal upstream resolution",
        )
        .await;
    let mut coordinate = owner.coordinate().await?;
    let git = StoreGit::of(&owner.store.path)?;
    let old = seal_at(
        &owner.db,
        &coordinate.episode_id,
        &git,
        &owner.branch,
        &coordinate.issue_head,
    )
    .await?;
    let previous = old.as_ref().filter(|seal| owner.same_upstream(seal));
    if previous.is_some_and(|seal| seal.coordinate.upstream_tip == input.coordinate.upstream_tip) {
        coordinate
            .upstream_tip
            .clone_from(&input.coordinate.upstream_tip);
    }
    if coordinate != input.coordinate {
        return Err(format!("The sync coordinate changed. {REMEDY}"));
    }
    let (tree, edits, conflicts) = guard.blocking_phase("assemble upstream resolution", || {
        if git.is_ancestor(&coordinate.upstream_tip, &coordinate.fork_tip)? {
            return Err(
                "The fork already contains this upstream commit. Read the current sync pair."
                    .into(),
            );
        }
        let undeclared: Vec<_> = unsealed_paths(&git, &coordinate, old.as_ref())?
            .into_iter()
            .filter(|path| !input.resolutions.contains_key(path) && !input.edits.contains_key(path))
            .collect();
        if !undeclared.is_empty() {
            return Err(format!(
                "Account for the issue branch's unsealed changes at {undeclared:?}: include them as resolutions or declared edits, or choose the automatic entry for a non-conflicting path."
            ));
        }
        let baseline = git.merge_baseline(&coordinate.fork_tip, &coordinate.upstream_tip)?;
        let (tree, edits) = merge_resolutions(
            &git,
            &coordinate,
            &baseline,
            previous,
            input.resolutions,
            input.edits,
        )?;
        Ok::<_, String>((tree, edits, baseline.conflicts))
    })?;
    if dry_run {
        return Ok(json!({ "coordinate": coordinate, "tree": tree, "wouldSeal": true }));
    }
    guard
        .branch_write_permit(
            &owner.db,
            &reservation,
            &owner.project,
            &owner.branch,
            BatchAdmission::None,
        )
        .await
        .map_err(|error| error.to_string())?;
    let head = guard.blocking_phase("write upstream resolution commit", || {
        let date = format!("@{} +0000", orch.services.clock.now());
        let merged = git.commit_merge_tree(
            &tree,
            &coordinate.fork_tip,
            &coordinate.upstream_tip,
            "Resolve upstream sync",
            &date,
        )?;
        if git.is_ancestor(&coordinate.issue_head, &merged)? {
            Ok(merged)
        } else if git.is_ancestor(&merged, &coordinate.issue_head)?
            && git
                .output(&["rev-parse", &format!("{}^{{tree}}", coordinate.issue_head)])?
                .trim()
                == tree
        {
            Ok(coordinate.issue_head.clone())
        } else {
            git.commit_merge_tree(
                &tree,
                &coordinate.issue_head,
                &merged,
                "Integrate resolved upstream sync",
                &date,
            )
        }
    })?;
    let seal = Seal {
        coordinate,
        branch: owner.branch.clone(),
        upstream_repository: owner.upstream_repository,
        upstream_branch: owner.upstream_branch,
        head,
        tree,
        conflicts,
        edits,
    };
    let seals = serde_json::to_string(
        &[Some(&seal), old.as_ref()]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>(),
    )
    .map_err(|error| error.to_string())?;
    let updated = owner
        .db
        .execute(
            "UPDATE upstream_sync_episodes SET resolution_seals_json = ?1
          WHERE id = ?2 AND issue_id = ?3 AND closed_at IS NULL",
            params![
                seals,
                seal.coordinate.episode_id.as_str(),
                owner.issue.as_str()
            ],
        )
        .await
        .map_err(|error| error.to_string())?;
    if updated != 1 {
        return Err("The sync episode closed before the resolution was sealed.".into());
    }
    if seal.coordinate.issue_head != seal.head {
        guard.blocking_phase("install upstream resolution", || {
            advance_landing_bookmarks(
                &owner.store,
                &[(&owner.branch, &seal.coordinate.issue_head, &seal.head)],
            )
        })?;
    }
    Ok(json!({
        "head": seal.head, "tree": seal.tree,
        "forkTip": seal.coordinate.fork_tip, "upstreamTip": seal.coordinate.upstream_tip,
        "declaredEdits": seal.edits,
        "next": "Run the checks on this branch and submit the resulting head with create-pr.",
    }))
}

async fn linked_seal(
    db: &LocalDb,
    store: &Store,
    project: &str,
    issue: &str,
    branch: &str,
    head: &str,
) -> Result<Option<Seal>, String> {
    let linked = db.query_opt(
        "SELECT e.id, p.upstream_full_name, p.upstream_default_branch, p.upstream_tracking, p.upstream_auto_sync
           FROM upstream_sync_episodes e JOIN projects p ON p.id = e.project_id
           JOIN issues i ON i.id = e.issue_id
          WHERE e.project_id = ?1 AND e.issue_id = ?2 AND e.closed_at IS NULL
            AND i.status NOT IN ('merged', 'closed', 'done')",
        params![project, issue],
        |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?, row.i64(3)?, row.i64(4)?)),
    ).await.map_err(|error| error.to_string())?;
    let Some((episode, repository, upstream, tracking, sync)) = linked else {
        return Ok(None);
    };
    if tracking == 0 || sync == 0 {
        return Err("Sync with upstream is off for this project.".into());
    }
    let git = StoreGit::of(&store.path)?;
    let seal = seal_at(db, &episode, &git, branch, head)
        .await?
        .ok_or_else(|| format!("This branch has no sealed upstream resolution. {REMEDY}"))?;
    if repository.as_deref() != Some(&seal.upstream_repository)
        || upstream.as_deref() != Some(&seal.upstream_branch)
    {
        return Err(format!("The followed upstream changed. {REMEDY}"));
    }
    let actual = tree_of_commit(&git, head)?;
    if actual != seal.tree {
        let paths = git.tree_diff_paths(&seal.tree, &actual)?;
        return Err(format!("The submitted tree differs from the sealed upstream resolution at: {}. To keep these changes, run the same upstream-sync action again and declare non-conflicting edits with reasons. {REMEDY}", paths.join(", ")));
    }
    Ok(Some(seal))
}

pub(crate) async fn landing_parent(
    orch: &Orchestrator,
    store: &Store,
    subject: &cairn_core_base::merge_requests::context::LandingSubject,
    head: &str,
    fork: &str,
) -> Result<String, String> {
    let issue = subject
        .issue_id
        .as_deref()
        .ok_or("Upstream-sync landing requires a linked issue.")?;
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &subject.project_id)
        .await
        .map_err(|error| error.to_string())?;
    let seal = linked_seal(
        &db,
        store,
        &subject.project_id,
        issue,
        &subject.source_branch,
        head,
    )
    .await?
    .ok_or("The upstream sync issue is no longer open.")?;
    if fork != seal.coordinate.fork_tip {
        return Err(format!(
            "The fork moved from {} to {fork}. {REMEDY}",
            seal.coordinate.fork_tip
        ));
    }
    Ok(seal.coordinate.upstream_tip)
}

pub async fn disclosure(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &str,
    issue: Option<&str>,
    repo: &Path,
    branch: &str,
) -> Result<Option<String>, String> {
    let Some(issue) = issue else { return Ok(None) };
    if !super::upstream_merge::is_sync_issue(db, project, issue).await? {
        return Ok(None);
    }
    let store = Store {
        path: jj::project_store_dir(&orch.config_dir, repo),
        jj: jj::environment(&orch.jj_binary_path, &orch.config_dir),
    };
    let head = jj::bookmark_commit_checked(&store.jj, &store.path, branch)?
        .ok_or("The upstream sync branch has no head.")?;
    let Some(seal) = linked_seal(db, &store, project, issue, branch, &head).await? else {
        return Ok(None);
    };
    let mut prose = format!(
        "### Cairn upstream sync\n\nFork: `{}` · Upstream: `{}`\n",
        seal.coordinate.fork_tip, seal.coordinate.upstream_tip,
    );
    if !seal.edits.is_empty() {
        prose.push_str("\nEdits outside Git's conflicted paths:\n\n");
        for (path, edit) in seal.edits {
            prose.push_str(&format!("- {path:?}: {}\n", edit.reason));
        }
    }
    Ok(Some(prose))
}

pub(super) async fn recorded_issue_landing(
    db: &LocalDb,
    store: &Path,
    episode: &str,
    project: &str,
    issue: &str,
    default_branch: &str,
    fork: &str,
) -> Result<bool, String> {
    let Some(encoded) = db
        .query_opt_text(
            "SELECT resolution_seals_json FROM upstream_sync_episodes
          WHERE id = ?1 AND project_id = ?2 AND issue_id = ?3 AND closed_at IS NULL",
            params![episode, project, issue],
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(false);
    };
    let seals: Vec<Seal> = serde_json::from_str(&encoded).map_err(|error| error.to_string())?;
    if seals.is_empty() {
        return Ok(false);
    }
    let landed = db
        .query_all(
            "SELECT source_branch, merged_commit FROM merge_requests
          WHERE project_id = ?1 AND issue_id = ?2 AND target_branch = ?3
            AND status = 'merged' AND merged_commit IS NOT NULL",
            params![project, issue, default_branch],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let git = StoreGit::of(store)?;
    for (branch, commit) in landed {
        if !seals.iter().any(|seal| seal.branch == branch)
            || !git.has_commit(&commit)?
            || !git.is_ancestor(&commit, fork)?
        {
            continue;
        }
        let shape_of = |commit: &str| git.output(&["show", "-s", "--format=%T %P", commit]);
        let shape = shape_of(&commit)?;
        // WHY: GitHub merges the sealed commit under a merge of its own, so the seal is either the
        // landed commit or the second parent of one that adds nothing to it.
        let wrapped = match shape.split_whitespace().collect::<Vec<_>>().as_slice() {
            [tree, first, second] => Some((*tree, *first, shape_of(second)?)),
            _ => None,
        };
        if seals
            .iter()
            .filter(|seal| seal.branch == branch)
            .any(|seal| {
                let sealed = [
                    seal.tree.as_str(),
                    seal.coordinate.fork_tip.as_str(),
                    seal.coordinate.upstream_tip.as_str(),
                ];
                shape.split_whitespace().eq(sealed)
                    || wrapped.as_ref().is_some_and(|(tree, first, second)| {
                        *tree == sealed[0]
                            && *first == sealed[1]
                            && second.split_whitespace().eq(sealed)
                    })
            })
        {
            return Ok(true);
        }
    }
    Ok(false)
}
