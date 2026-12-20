use super::*;
use std::path::Path;

use crate::PublicationIdentity;

// WHY: markers live in `.jj`, which jj never snapshots, so they stay out of the working-copy
// commit.
pub const BRANCH_MARKER: &str = "cairn-branch";

const BASE_MARKER: &str = "cairn-base";

const PROJECT_ROOT_MARKER: &str = "cairn-project-root";

pub fn workspace_name_for_branch(branch: &str) -> String {
    branch.replace('/', "-")
}

pub fn with_transient_workspace<T>(
    jj: &JjEnv,
    store_dir: &Path,
    rev: &str,
    operation: impl FnOnce(&Path) -> Result<T, String>,
) -> Result<T, String> {
    let temp = tempfile::Builder::new()
        .prefix("cairn-jj-repair-")
        .tempdir()
        .map_err(|error| format!("create transient jj workspace directory: {error}"))?;
    let workspace_name = format!("cairn-repair-{}", uuid::Uuid::new_v4());
    let path = temp.path();
    run_needing_store_workspace(
        jj,
        store_dir,
        &[
            "workspace",
            "add",
            "--name",
            &workspace_name,
            "-r",
            rev,
            &path.to_string_lossy(),
        ],
        "jj transient workspace add",
    )?;

    let result = operation(path);
    let cleanup = forget_workspace_name(jj, store_dir, &workspace_name);
    match (result, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) => Err(error),
        (Ok(_), Err(cleanup)) => Err(format!(
            "transient jj repair completed but its workspace registration could not be forgotten: {cleanup}"
        )),
        (Err(error), Err(cleanup)) => Err(format!(
            "{error}; additionally, transient workspace cleanup failed: {cleanup}"
        )),
    }
}

pub fn add_workspace(
    jj: &JjEnv,
    store_dir: &Path,
    ws_path: &Path,
    branch: &str,
    base_rev: &str,
    author: Option<&PublicationIdentity>,
) -> Result<(), String> {
    add_workspace_with_marker_writer(
        jj,
        store_dir,
        ws_path,
        branch,
        base_rev,
        author,
        write_branch_marker,
    )
}

fn rollback_created_workspace(
    jj: &JjEnv,
    store_dir: &Path,
    ws_path: &Path,
    name: &str,
    branch: &str,
    delete_created_bookmark: bool,
) {
    let _ = forget_workspace_name(jj, store_dir, name);
    if delete_created_bookmark {
        let _ = jj.run(
            store_dir,
            &["bookmark", "delete", branch, "--ignore-working-copy"],
            "jj bookmark delete",
        );
    }
    let _ = std::fs::remove_dir_all(ws_path);
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn add_workspace_with_marker_writer(
    jj: &JjEnv,
    store_dir: &Path,
    ws_path: &Path,
    branch: &str,
    base_rev: &str,
    author: Option<&PublicationIdentity>,
    marker_writer: impl FnOnce(&Path, &str) -> Result<(), String>,
) -> Result<(), String> {
    let name = workspace_name_for_branch(branch);
    let base_rev = super::store_base_revision(store_dir, base_rev);

    // WHY: retry cleanup needs the orchestration layer's proof that this job owns the registration
    // and path, so this add never forgets or removes pre-existing state itself.
    let mut args: Vec<String> = JjEnv::author_args(author);
    args.extend([
        "workspace".into(),
        "add".into(),
        "--name".into(),
        name,
        "-r".into(),
        base_rev.to_string(),
        ws_path.to_string_lossy().to_string(),
    ]);
    let argref: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
    run_needing_store_workspace(jj, store_dir, &argref, "jj workspace add")?;
    if let Err(error) = marker_writer(ws_path, branch) {
        rollback_created_workspace(
            jj,
            store_dir,
            ws_path,
            &workspace_name_for_branch(branch),
            branch,
            false,
        );
        return Err(error);
    }

    // WHY: a Coordinator never seals, so without this its integration bookmark would never exist
    // for a child's `jj workspace add -r`. `bookmark create` errors on an existing name and
    // `bookmark set` refuses backwards or sideways moves, so create only when absent.
    if bookmark_commit(jj, store_dir, branch).is_none() {
        if let Err(error) = jj.run(
            store_dir,
            &[
                "bookmark",
                "create",
                branch,
                "-r",
                base_rev.as_ref(),
                "--ignore-working-copy",
            ],
            "jj bookmark create",
        ) {
            rollback_created_workspace(
                jj,
                store_dir,
                ws_path,
                &workspace_name_for_branch(branch),
                branch,
                true,
            );
            return Err(error);
        }
    }
    Ok(())
}

pub fn revset_resolves(jj: &JjEnv, store: &Path, rev: &str) -> bool {
    jj.run(
        store,
        &[
            "log",
            "-r",
            rev,
            "--no-graph",
            "-T",
            "commit_id",
            "--ignore-working-copy",
        ],
        "jj log resolve",
    )
    .map(|s| !s.trim().is_empty())
    .unwrap_or(false)
}

// WHY: the store-revset probe must precede the `HEAD` fallback, or a coordinator branch would
// silently re-base onto the default tip.
pub fn resolve_base_rev<F>(jj: &JjEnv, store: &Path, base_ref: &str, git_rev_parse: F) -> String
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(upstream) = cairn_common::upstream_base::UpstreamBase::parse(base_ref) {
        return super::export::remote_bookmark_target(store, READ_ONLY_REMOTE, upstream.branch())
            .ok()
            .flatten()
            .unwrap_or_else(|| base_ref.to_string());
    }
    let coordinate = super::store_base_revision(store, base_ref);
    if coordinate.as_ref() != base_ref {
        return super::revset_commit(jj, store, &coordinate)
            .unwrap_or_else(|| coordinate.into_owned());
    }
    if let Some(sha) = git_rev_parse(base_ref).filter(|s| !s.trim().is_empty()) {
        return sha.trim().to_string();
    }
    if revset_resolves(jj, store, base_ref) {
        return base_ref.to_string();
    }
    if let Some(sha) = git_rev_parse("HEAD").filter(|s| !s.trim().is_empty()) {
        return sha.trim().to_string();
    }
    "root()".to_string()
}

pub fn cleanup_workspace_retry(
    jj: &JjEnv,
    store_dir: &Path,
    ws_path: &Path,
    workspace_name: &str,
) -> Result<(), String> {
    let _ = forget_workspace_name(jj, store_dir, workspace_name);
    if ws_path.exists() {
        std::fs::remove_dir_all(ws_path)
            .map_err(|e| format!("clear proven retry workspace dir: {e}"))?;
    }
    Ok(())
}

pub(crate) fn forget_workspace_name(
    jj: &JjEnv,
    store_dir: &Path,
    workspace_name: &str,
) -> Result<(), String> {
    jj.run(
        store_dir,
        &[
            "workspace",
            "forget",
            workspace_name,
            "--ignore-working-copy",
        ],
        "jj workspace forget",
    )
    .map(|_| ())
}

pub fn forget_workspace(jj: &JjEnv, store_dir: &Path, branch: &str) -> Result<(), String> {
    forget_workspace_name(jj, store_dir, &workspace_name_for_branch(branch))
}

pub fn write_branch_marker(ws_path: &Path, branch: &str) -> Result<(), String> {
    let p = ws_path.join(".jj").join(BRANCH_MARKER);
    std::fs::write(&p, format!("{branch}\n")).map_err(|e| format!("write branch marker: {e}"))
}

pub fn read_branch_marker(ws_path: &Path) -> Option<String> {
    std::fs::read_to_string(ws_path.join(".jj").join(BRANCH_MARKER))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

pub fn write_base_marker(ws_path: &Path, base_branch: &str, base_rev: &str) -> Result<(), String> {
    let p = ws_path.join(".jj").join(BASE_MARKER);
    std::fs::write(&p, format!("{base_branch}\n{base_rev}\n"))
        .map_err(|e| format!("write base marker: {e}"))
}

pub fn read_base_marker(ws_path: &Path) -> Option<(String, String)> {
    let content = std::fs::read_to_string(ws_path.join(".jj").join(BASE_MARKER)).ok()?;
    let mut lines = content.lines();
    let branch = lines.next().map(str::trim).filter(|s| !s.is_empty())?;
    let rev = lines.next().map(str::trim).unwrap_or("");
    Some((branch.to_string(), rev.to_string()))
}

pub fn write_project_root_marker(ws_path: &Path, repo_path: &Path) -> Result<(), String> {
    let p = ws_path.join(".jj").join(PROJECT_ROOT_MARKER);
    std::fs::write(&p, format!("{}\n", repo_path.display()))
        .map_err(|e| format!("write project root marker: {e}"))
}
