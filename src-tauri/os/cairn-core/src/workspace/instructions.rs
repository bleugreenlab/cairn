pub use cairn_packs::instructions::seed_default_workspace_instructions;
/// Best-effort read of the workspace-level instruction file (`~/.cairn/AGENTS.md`).
///
/// Returns `None` when the file is absent, empty, or unreadable — never errors.
pub(crate) fn read_workspace_instructions() -> Option<String> {
    let path = cairn_common::paths::cairn_home().join("AGENTS.md");
    let content = std::fs::read_to_string(&path).ok()?;
    let trimmed = content.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

/// Read instruction-file bytes for the Settings editor. Missing files and
/// whitespace-only files are represented by an empty document.
pub fn read_instructions_for_editor(root: &std::path::Path) -> Result<String, String> {
    let path = root.join("AGENTS.md");
    match std::fs::read_to_string(&path) {
        Ok(content) if content.trim().is_empty() => Ok(String::new()),
        Ok(content) => Ok(content),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        Err(error) => Err(format!("failed to read {}: {error}", path.display())),
    }
}

/// Persist an instruction document and commit only `AGENTS.md` in its owning
/// repository. Exact-content saves are semantic no-ops.
pub fn save_instructions(
    root: &std::path::Path,
    content: &str,
    push_workspace: bool,
) -> Result<bool, String> {
    let path = root.join("AGENTS.md");
    match std::fs::read_to_string(&path) {
        Ok(existing) if existing == content => return Ok(false),
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && content.is_empty() => {
            return Ok(false);
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("failed to read {}: {error}", path.display())),
    }

    std::fs::create_dir_all(root)
        .map_err(|error| format!("failed to create {}: {error}", root.display()))?;
    std::fs::write(&path, content)
        .map_err(|error| format!("failed to write {}: {error}", path.display()))?;
    crate::config::commit_and_maybe_push(
        std::slice::from_ref(&path),
        "cairn: update instructions",
        push_workspace.then_some(root),
    );
    Ok(true)
}

/// A project's instruction document as one commit holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProjectInstructions {
    pub(crate) text: String,
    /// The coordinate the run reads from: its own branch, else its base, else
    /// the project default.
    pub(crate) rev: String,
    pub(crate) commit_id: String,
}

/// The repository-root `AGENTS.md` at the run's own coordinate, read from the
/// project's object store. No host directory takes part: a session's working
/// directory is a scratch residence, never a checkout.
///
/// The coordinate is the one every `file:` read of the run resolves
/// ([`crate::runs::branch::resolve_current_for_run`]): the job's
/// branch, else its base branch, else the project default branch. A thread
/// session has no branch, so it reads its base or the project default head.
///
/// `Ok(None)` when the commit has no `AGENTS.md` or it is whitespace only.
/// `Err` when the coordinate or the store cannot be read.
pub(crate) async fn read_project_instructions(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
) -> Result<Option<ProjectInstructions>, String> {
    let resolution = crate::runs::branch::resolve_current_for_run(orch, run_id).await?;
    let text = agents_md_at_commit(&resolution.object_repository_path, &resolution.commit_id)?;
    Ok(text.map(|text| ProjectInstructions {
        text,
        rev: resolution.rev,
        commit_id: resolution.commit_id,
    }))
}

/// Git stores a symlink as a blob holding its target path. A checkout follows
/// it, and a project may keep `AGENTS.md` as a link to another file (to
/// `CLAUDE.md`, say), so the store read follows it too, within the commit.
const SYMLINK_MODE: u16 = 0o120000;
const MAX_LINK_HOPS: usize = 8;

fn agents_md_at_commit(
    repository: &std::path::Path,
    commit_id: &str,
) -> Result<Option<String>, String> {
    use cairn_codec::objects::{ObjectReadError, ObjectReadLimits, ObjectStore, TreeEntryKind};
    let store = ObjectStore::new(repository, None)
        .map_err(|error| format!("open repository object store: {error}"))?;
    // The whole file, however long: only the wall clock bounds this read.
    let limits = ObjectReadLimits::new(None, None, None, std::time::Duration::from_secs(30));
    let mut path = "AGENTS.md".to_string();
    for hop in 0..=MAX_LINK_HOPS {
        let (directory, name) = match path.rsplit_once('/') {
            Some((directory, name)) => (directory, name),
            None => ("", path.as_str()),
        };
        let entries = match store.entries_at_commit(commit_id, directory, &limits) {
            Ok(entries) => entries,
            Err(ObjectReadError::PathNotFound(_)) if hop == 0 => return Ok(None),
            Err(error) => return Err(format!("read {path} at {commit_id}: {error}")),
        };
        let Some(entry) = entries.into_iter().find(|entry| entry.name == name) else {
            if hop == 0 {
                return Ok(None);
            }
            return Err(format!(
                "AGENTS.md links to {path}, which {commit_id} does not hold"
            ));
        };
        if entry.kind != TreeEntryKind::Blob {
            return Err(format!("{path} at {commit_id} is a directory"));
        }
        let bytes = store
            .blob(&entry.oid, &limits)
            .map_err(|error| format!("read {path} at {commit_id}: {error}"))?;
        let content = String::from_utf8_lossy(&bytes);
        if entry.mode != SYMLINK_MODE {
            let trimmed = content.trim();
            return Ok((!trimmed.is_empty()).then(|| trimmed.to_string()));
        }
        path = link_target(&path, &content)?;
    }
    Err(format!(
        "AGENTS.md at {commit_id} is a chain of more than {MAX_LINK_HOPS} symlinks"
    ))
}

/// The repository path a symlink at `link` names, or why it names none: an
/// absolute target or one that climbs out of the repository is a host path, and
/// the store holds no host paths.
fn link_target(link: &str, target: &str) -> Result<String, String> {
    let target = target.trim_end_matches('\n');
    if target.starts_with('/') {
        return Err(format!("{link} links outside the repository, to {target}"));
    }
    let mut parts: Vec<&str> = link.split('/').collect();
    parts.pop();
    for part in target.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if parts.pop().is_none() {
                    return Err(format!("{link} links outside the repository, to {target}"));
                }
            }
            name => parts.push(name),
        }
    }
    Ok(parts.join("/"))
}

/// The project segment's body for a launch of `run_id`, or `None`. A read that
/// fails never fails the launch: the session starts without the segment and
/// the log says why. Each launch reads afresh, so a resumed session carries the
/// file as its coordinate holds it now, not as it stood at the first launch.
pub(crate) fn project_instructions_for_launch(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
) -> Option<String> {
    let short = &run_id[..run_id.len().min(8)];
    match cairn_core_base::storage::run_db_blocking(|| read_project_instructions(orch, run_id)) {
        Ok(Some(found)) => {
            log::info!(
                "run {short}: project instructions AGENTS.md at {} ({}): {} bytes, about {} tokens",
                found.rev,
                &found.commit_id[..found.commit_id.len().min(12)],
                found.text.len(),
                found.text.len().div_ceil(4),
            );
            Some(found.text)
        }
        Ok(None) => {
            log::debug!("run {short}: the project has no AGENTS.md at its coordinate");
            None
        }
        Err(error) => {
            log::warn!("run {short}: launching without project instructions: {error}");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;
    use std::sync::{Mutex, OnceLock};

    fn env_lock() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(())).lock().unwrap()
    }

    fn clear_env() {
        std::env::remove_var("CAIRN_HOME");
    }

    fn git(repo: &std::path::Path, args: &[&str]) -> String {
        let output = Command::new("git")
            .args(args)
            .current_dir(repo)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    fn init_repo(repo: &std::path::Path) {
        git(repo, &["init", "-b", "main"]);
        git(repo, &["commit", "--allow-empty", "-m", "initial"]);
    }

    #[test]
    fn reads_present_workspace_instructions_from_cairn_home() {
        let _guard = env_lock();
        clear_env();
        let dir = tempfile::tempdir().unwrap();
        std::env::set_var("CAIRN_HOME", dir.path());
        std::fs::write(dir.path().join("AGENTS.md"), "\n  workspace doctrine\n\n").unwrap();

        assert_eq!(
            read_workspace_instructions(),
            Some("workspace doctrine".to_string())
        );

        clear_env();
    }

    #[test]
    fn absent_workspace_instructions_are_noop() {
        let _guard = env_lock();
        clear_env();
        let dir = tempfile::tempdir().unwrap();
        std::env::set_var("CAIRN_HOME", dir.path());

        assert_eq!(read_workspace_instructions(), None);

        clear_env();
    }

    #[test]
    fn empty_workspace_instructions_are_noop() {
        let _guard = env_lock();
        clear_env();
        let dir = tempfile::tempdir().unwrap();
        std::env::set_var("CAIRN_HOME", dir.path());
        std::fs::write(dir.path().join("AGENTS.md"), "  \n\t\n").unwrap();

        assert_eq!(read_workspace_instructions(), None);

        clear_env();
    }

    /// A project whose store holds `main` with one `AGENTS.md`, a builder
    /// branch that rewrites it, and a branch that deletes it; a run of a
    /// builder on each branch, of a thread (no branch, no base), and of a
    /// builder whose branch the store does not hold. The orchestrator's
    /// residence for every run is a scratch directory, never this checkout.
    struct StoreFixture {
        _root: tempfile::TempDir,
        orch: crate::orchestrator::Orchestrator,
    }

    const BASE_DOCTRINE: &str = "base doctrine: the map on main";
    const BRANCH_DOCTRINE: &str = "branch doctrine: the map as the builder rewrote it";
    const LINKED_DOCTRINE: &str = "linked doctrine: the map AGENTS.md points at";

    async fn store_fixture(bin: &str) -> StoreFixture {
        use cairn_core_base::jj::testing::{git, git_stdout, init_project};
        let root = tempfile::tempdir().unwrap();
        let repo = root.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        init_project(&repo);
        std::fs::write(repo.join("AGENTS.md"), format!("\n{BASE_DOCTRINE}\n")).unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-q", "-m", "map"]);
        git(&repo, &["checkout", "-q", "-b", "agent/rewrite"]);
        std::fs::write(repo.join("AGENTS.md"), BRANCH_DOCTRINE).unwrap();
        git(&repo, &["commit", "-q", "-am", "rewrite the map"]);
        git(&repo, &["checkout", "-q", "main"]);
        git(&repo, &["checkout", "-q", "-b", "agent/unmapped"]);
        git(&repo, &["rm", "-q", "AGENTS.md"]);
        git(&repo, &["commit", "-q", "-m", "drop the map"]);
        git(&repo, &["checkout", "-q", "main"]);
        // AGENTS.md as a symlink to docs/MAP.md, written as git stores one (a
        // blob holding the target, mode 120000) so no platform symlink is needed.
        git(&repo, &["checkout", "-q", "-b", "agent/linked"]);
        std::fs::create_dir_all(repo.join("docs")).unwrap();
        std::fs::write(repo.join("docs/MAP.md"), LINKED_DOCTRINE).unwrap();
        git(&repo, &["add", "docs/MAP.md"]);
        let link_file = root.path().join("link-target");
        std::fs::write(&link_file, "docs/./MAP.md").unwrap();
        let link = git_stdout(&repo, &["hash-object", "-w", link_file.to_str().unwrap()]);
        git(
            &repo,
            &[
                "update-index",
                "--cacheinfo",
                &format!("120000,{link},AGENTS.md"),
            ],
        );
        git(&repo, &["commit", "-q", "-m", "link the map"]);
        git(&repo, &["checkout", "-q", "-f", "main"]);
        // What is checked out on the host plays no part: a launch reads the
        // store, so the working tree disagreeing with every branch is harmless.
        std::fs::write(repo.join("AGENTS.md"), "host working tree, never read").unwrap();

        let db = cairn_core_base::storage::migrated_test_db("project-instructions.db").await;
        let repo_path = repo.to_string_lossy();
        db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','w','P','proj','{repo_path}','main',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',7,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('j-rewrite','p','i','e','running','builder','rewriter','agent/rewrite','main',1,1),
                     ('j-unmapped','p','i','e','running','builder','unmapper','agent/unmapped','main',1,1),
                     ('j-lost','p','i','e','running','builder','loser','agent/lost','main',1,1),
                     ('j-linked','p','i','e','running','builder','linker','agent/linked','main',1,1),
                     ('j-thread','p',NULL,NULL,'running','thread','thread',NULL,NULL,1,1);
             INSERT INTO runs(id,issue_id,project_id,job_id,status,created_at,updated_at)
               VALUES('run-rewrite','i','p','j-rewrite','running',1,1),
                     ('run-unmapped','i','p','j-unmapped','running',1,1),
                     ('run-lost','i','p','j-lost','running',1,1),
                     ('run-linked','i','p','j-linked','running',1,1),
                     ('run-thread',NULL,'p','j-thread','running',1,1);"
        ))
        .await
        .unwrap();

        let config_dir = root.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let search = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(config_dir.join("search"))
                .unwrap(),
        );
        let orch = crate::orchestrator::Orchestrator::builder(
            std::sync::Arc::new(cairn_core_base::db::DbState::new(
                std::sync::Arc::new(db),
                search,
            )),
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
            ),
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .fixture_compute_budgets()
        .jj_binary_path(bin.to_string())
        .build();
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
        cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
        StoreFixture { _root: root, orch }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn project_instructions_are_read_from_the_store_at_the_runs_coordinate() {
        let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
            return;
        };
        let fx = store_fixture(&bin).await;
        let read = |run: &'static str| {
            let orch = fx.orch.clone();
            async move {
                tokio::task::spawn_blocking(move || project_instructions_for_launch(&orch, run))
                    .await
                    .unwrap()
            }
        };

        // A builder reads its own branch, not the base it was cut from.
        assert_eq!(read("run-rewrite").await.as_deref(), Some(BRANCH_DOCTRINE));
        // A thread has no branch: it reads the project default's head.
        assert_eq!(read("run-thread").await.as_deref(), Some(BASE_DOCTRINE));
        let thread = read_project_instructions(&fx.orch, "run-thread")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(thread.rev, "main");
        // A commit with no AGENTS.md is no segment and no error.
        assert_eq!(
            read_project_instructions(&fx.orch, "run-unmapped").await,
            Ok(None)
        );
        assert_eq!(read("run-unmapped").await, None);
        // A symlinked AGENTS.md is read through to its target in the commit.
        assert_eq!(read("run-linked").await.as_deref(), Some(LINKED_DOCTRINE));
        // A coordinate the store cannot resolve is an error to log, and the
        // launch goes ahead without the segment.
        assert!(read_project_instructions(&fx.orch, "run-lost")
            .await
            .is_err());
        assert_eq!(read("run-lost").await, None);
    }

    #[test]
    fn a_link_resolves_within_the_repository_or_not_at_all() {
        assert_eq!(link_target("AGENTS.md", "CLAUDE.md").unwrap(), "CLAUDE.md");
        assert_eq!(
            link_target("docs/AGENTS.md", "../map/./MAP.md\n").unwrap(),
            "map/MAP.md"
        );
        assert!(link_target("AGENTS.md", "../outside.md").is_err());
        assert!(link_target("AGENTS.md", "/etc/passwd").is_err());
    }

    #[test]
    fn editor_read_treats_missing_and_whitespace_only_as_empty() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(read_instructions_for_editor(dir.path()).unwrap(), "");
        std::fs::write(dir.path().join("AGENTS.md"), " \n\t").unwrap();
        assert_eq!(read_instructions_for_editor(dir.path()).unwrap(), "");
    }

    #[test]
    fn project_save_commits_only_agents_file_once_and_unchanged_save_is_noop() {
        let dir = tempfile::tempdir().unwrap();
        init_repo(dir.path());
        assert!(!save_instructions(dir.path(), "", false).unwrap());
        assert!(!dir.path().join("AGENTS.md").exists());
        assert_eq!(git(dir.path(), &["rev-list", "--count", "HEAD"]), "1");

        std::fs::write(dir.path().join("unrelated.txt"), "staged").unwrap();
        git(dir.path(), &["add", "unrelated.txt"]);

        assert!(save_instructions(dir.path(), "# Project\n", false).unwrap());
        assert_eq!(git(dir.path(), &["rev-list", "--count", "HEAD"]), "2");
        assert_eq!(
            git(
                dir.path(),
                &["diff-tree", "--no-commit-id", "--name-only", "-r", "HEAD"]
            ),
            "AGENTS.md"
        );
        assert!(git(dir.path(), &["diff", "--cached", "--name-only"]).contains("unrelated.txt"));

        assert!(!save_instructions(dir.path(), "# Project\n", false).unwrap());
        assert_eq!(git(dir.path(), &["rev-list", "--count", "HEAD"]), "2");
    }
}
