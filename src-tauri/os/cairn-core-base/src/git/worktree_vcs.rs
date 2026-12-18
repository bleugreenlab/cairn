use std::path::Path;

use super::CommitResult;
use cairn_vcs::PublicationIdentity;

#[derive(Debug, Clone)]
pub struct VcsSnapshot(pub String);

impl VcsSnapshot {
    pub fn raw(&self) -> &str {
        &self.0
    }
}

pub trait WorktreeVcs: Send + Sync {
    fn snapshot(&self, worktree: &Path) -> Result<VcsSnapshot, String>;
    fn changed_since(&self, worktree: &Path, before: &VcsSnapshot) -> Result<bool, String>;
    fn is_dirty(&self, worktree: &Path) -> Result<bool, String>;
    fn seal_all(
        &self,
        worktree: &Path,
        msg: &str,
        author: Option<&PublicationIdentity>,
    ) -> Result<CommitResult, String>;
    fn capture_patch(&self, worktree: &Path) -> Option<String> {
        let _ = worktree;
        None
    }
}

pub struct JjBackend {
    jj: crate::jj::JjEnv,
}

impl JjBackend {
    pub fn new(jj: crate::jj::JjEnv) -> Self {
        Self { jj }
    }
}

impl WorktreeVcs for JjBackend {
    fn snapshot(&self, worktree: &Path) -> Result<VcsSnapshot, String> {
        Ok(VcsSnapshot(crate::jj::snapshot_change_id(
            &self.jj, worktree,
        )?))
    }

    fn changed_since(&self, worktree: &Path, _before: &VcsSnapshot) -> Result<bool, String> {
        crate::jj::is_working_copy_dirty(&self.jj, worktree)
    }

    fn is_dirty(&self, worktree: &Path) -> Result<bool, String> {
        crate::jj::is_working_copy_dirty(&self.jj, worktree)
    }

    fn seal_all(
        &self,
        worktree: &Path,
        msg: &str,
        author: Option<&PublicationIdentity>,
    ) -> Result<CommitResult, String> {
        Ok(crate::jj::seal_paths(&self.jj, worktree, msg, author, &[], None)?.into())
    }

    fn capture_patch(&self, worktree: &Path) -> Option<String> {
        crate::jj::working_copy_diff(&self.jj, worktree)
            .ok()
            .filter(|patch| !patch.trim().is_empty())
    }
}

const NON_WORKTREE_SEAL_ERROR: &str =
    "Changes can only be made in a worktree. This agent runs on the project's live \
     checkout (no worktree) and cannot commit.";

pub struct NonWorktreeVcs;

fn checkout_status(worktree: &Path) -> Option<String> {
    let output = cairn_platform::env::git()
        .arg("-C")
        .arg(worktree)
        .args(["status", "--porcelain"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&output.stdout).to_string())
}

impl WorktreeVcs for NonWorktreeVcs {
    fn snapshot(&self, worktree: &Path) -> Result<VcsSnapshot, String> {
        Ok(VcsSnapshot(checkout_status(worktree).unwrap_or_default()))
    }

    fn changed_since(&self, worktree: &Path, before: &VcsSnapshot) -> Result<bool, String> {
        let Some(after) = checkout_status(worktree) else {
            return Ok(false);
        };
        let before_lines: std::collections::HashSet<&str> = before.0.lines().collect();
        Ok(after.lines().any(|line| !before_lines.contains(line)))
    }

    fn is_dirty(&self, _worktree: &Path) -> Result<bool, String> {
        Ok(false)
    }

    fn seal_all(
        &self,
        _worktree: &Path,
        _msg: &str,
        _author: Option<&PublicationIdentity>,
    ) -> Result<CommitResult, String> {
        Err(NON_WORKTREE_SEAL_ERROR.to_string())
    }
}

const CAIRN_RESIDENCE: &str = "This checkout is a Cairn-managed agent workspace";

pub fn is_cairn_residence_refusal(error: &str) -> bool {
    error.starts_with(CAIRN_RESIDENCE)
}

// WHY: Even read-only jj commands can snapshot the checkout and mutate the shared store without its lock.
pub struct CairnResidenceVcs {
    branch: Option<String>,
}

impl CairnResidenceVcs {
    fn detect(worktree: &Path, stores_root: &Path) -> Option<Self> {
        let branch = crate::jj::read_branch_marker(worktree);
        (branch.is_some() || repository_is_under(worktree, stores_root)).then_some(Self { branch })
    }

    fn refusal(&self, consequence: &str) -> String {
        let branch = self
            .branch
            .as_deref()
            .map(|branch| format!(" for `{branch}`"))
            .unwrap_or_default();
        format!(
            "{CAIRN_RESIDENCE}{branch}, and this run carries no agent identity, so {consequence} \
             An agent branch lands only through the run that owns it, under that branch's \
             reservation."
        )
    }
}

fn repository_is_under(worktree: &Path, stores_root: &Path) -> bool {
    let Ok(root) = std::fs::canonicalize(stores_root) else {
        return false;
    };
    let dot_jj = worktree.join(".jj");
    let pointer = dot_jj.join("repo");
    let repository = if pointer.is_file() {
        match std::fs::read_to_string(&pointer) {
            Ok(named) => dot_jj.join(named.trim()),
            Err(_) => return false,
        }
    } else {
        pointer
    };
    std::fs::canonicalize(repository).is_ok_and(|repository| repository.starts_with(&root))
}

impl WorktreeVcs for CairnResidenceVcs {
    fn snapshot(&self, _worktree: &Path) -> Result<VcsSnapshot, String> {
        Ok(VcsSnapshot(String::new()))
    }

    fn changed_since(&self, _worktree: &Path, _before: &VcsSnapshot) -> Result<bool, String> {
        Err(self.refusal(
            "Cairn neither inspected nor reverted this checkout: anything this run changed was \
             left in place.",
        ))
    }

    fn is_dirty(&self, _worktree: &Path) -> Result<bool, String> {
        // WHY: Report unknown dirt as dirty so a requested seal reaches the refusal.
        Ok(true)
    }

    fn seal_all(
        &self,
        _worktree: &Path,
        _msg: &str,
        _author: Option<&PublicationIdentity>,
    ) -> Result<CommitResult, String> {
        Err(self.refusal(
            "it cannot commit here: nothing was committed, and the working copy was left \
             exactly as it was.",
        ))
    }
}

pub fn resolve_worktree_vcs(
    config_dir: &Path,
    jj_binary_path: &str,
    worktree: &Path,
) -> Box<dyn WorktreeVcs> {
    if !crate::jj::is_jj_dir(worktree) {
        return Box::new(NonWorktreeVcs);
    }
    let store = crate::jj::project_store_dir(config_dir, worktree);
    let stores_root = store.parent().unwrap_or(config_dir);
    if let Some(residence) = CairnResidenceVcs::detect(worktree, stores_root) {
        return Box::new(residence);
    }
    let jj = crate::jj::environment(jj_binary_path, config_dir);
    Box::new(JjBackend::new(jj))
}

pub fn worktree_shell_vcs_env(
    config_dir: &Path,
    jj_binary_path: &str,
    cwd: &Path,
) -> Vec<(String, String)> {
    if !crate::jj::is_jj_dir(cwd) {
        return Vec::new();
    }
    let jj = crate::jj::environment(jj_binary_path, config_dir);
    let mut env = jj.shell_env();
    // WHY: Git ignores a discovery ceiling equal to cwd; the parent covers commands from the root.
    let ceiling = cwd.parent().unwrap_or(cwd);
    env.push((
        "GIT_CEILING_DIRECTORIES".into(),
        ceiling.to_string_lossy().into_owned(),
    ));
    env
}

#[cfg(any(test, feature = "test-utils"))]
pub struct FakeVcs {
    dirty: Result<bool, String>,
    changed: Result<bool, String>,
    seal: Result<CommitResult, String>,
    capture: Option<String>,
    seal_calls: std::sync::atomic::AtomicUsize,
}

#[cfg(any(test, feature = "test-utils"))]
impl Default for FakeVcs {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl FakeVcs {
    pub fn new() -> Self {
        Self {
            dirty: Ok(true),
            changed: Ok(true),
            seal: Ok(CommitResult {
                sha: "abc123".to_string(),
                pr_number: None,
                amend_note: None,
            }),
            capture: None,
            seal_calls: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    pub fn capture(mut self, v: Option<String>) -> Self {
        self.capture = v;
        self
    }

    pub fn dirty(mut self, v: Result<bool, String>) -> Self {
        self.dirty = v;
        self
    }

    pub fn changed(mut self, v: Result<bool, String>) -> Self {
        self.changed = v;
        self
    }

    pub fn seal(mut self, v: Result<CommitResult, String>) -> Self {
        self.seal = v;
        self
    }

    pub fn seals(&self) -> usize {
        self.seal_calls.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl WorktreeVcs for FakeVcs {
    fn snapshot(&self, _worktree: &Path) -> Result<VcsSnapshot, String> {
        Ok(VcsSnapshot("fake-change-id".to_string()))
    }

    fn changed_since(&self, _worktree: &Path, _before: &VcsSnapshot) -> Result<bool, String> {
        self.changed.clone()
    }

    fn is_dirty(&self, _worktree: &Path) -> Result<bool, String> {
        self.dirty.clone()
    }

    fn seal_all(
        &self,
        _worktree: &Path,
        _msg: &str,
        _author: Option<&PublicationIdentity>,
    ) -> Result<CommitResult, String> {
        self.seal_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.seal.clone()
    }

    fn capture_patch(&self, _worktree: &Path) -> Option<String> {
        self.capture.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use tempfile::TempDir;

    use crate::jj::tests::jj_bin;

    fn git(repo: &Path, args: &[&str]) {
        assert!(
            cairn_platform::env::git()
                .args(args)
                .current_dir(repo)
                .status()
                .unwrap()
                .success(),
            "git {args:?} failed"
        );
    }

    fn init_project(repo: &Path) {
        git(repo, &["init", "-q", "-b", "main"]);
        git(repo, &["config", "user.email", "p@e.com"]);
        git(repo, &["config", "user.name", "p"]);
        std::fs::write(repo.join("shared.rs"), "base\n").unwrap();
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-q", "-m", "base"]);
    }

    #[test]
    fn non_worktree_vcs_is_inert_on_a_non_git_path() {
        let vcs = NonWorktreeVcs;
        let wt = Path::new("/tmp/not-a-jj-workspace");

        assert_eq!(vcs.snapshot(wt).unwrap().raw(), "");
        assert_eq!(vcs.is_dirty(wt), Ok(false));
        assert_eq!(
            vcs.changed_since(wt, &VcsSnapshot(String::new())),
            Ok(false)
        );
        assert_eq!(
            vcs.seal_all(wt, "work", None).unwrap_err(),
            NON_WORKTREE_SEAL_ERROR
        );
    }

    const OWNED_BRANCH: &str = "agent/cairn-3280-builder-0";
    const PLANTED_BRANCH: &str = "agent/planted-mid-batch";

    struct Residence {
        home: TempDir,
        _proj: TempDir,
        _wts: TempDir,
        ws: std::path::PathBuf,
    }

    impl Residence {
        fn stores_root(&self) -> std::path::PathBuf {
            self.home.path().join("jj-stores")
        }
    }

    fn residence(bin: &str) -> Residence {
        let home = TempDir::new().unwrap();
        let proj = TempDir::new().unwrap();
        let wts = TempDir::new().unwrap();
        init_project(proj.path());
        let jj = crate::jj::environment(bin, home.path());
        let store = home.path().join("jj-stores").join("proj");
        crate::jj::ensure_project_store(&jj, &store, proj.path()).unwrap();
        let ws = wts.path().join("job");
        crate::jj::add_workspace(&jj, &store, &ws, OWNED_BRANCH, "main", None).unwrap();
        Residence {
            home,
            _proj: proj,
            _wts: wts,
            ws,
        }
    }

    fn users_own_jj_repository(bin: &str, home: &Path) -> TempDir {
        let repo = TempDir::new().unwrap();
        init_project(repo.path());
        crate::jj::environment(bin, home);
        let cfg = home.join("jj").join("config.toml");
        jj_raw(bin, &cfg, repo.path(), &["git", "init", "--colocate"]);
        repo
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_workspace_of_a_cairn_store_is_a_residence_with_or_without_its_marker() {
        let Some(bin) = jj_bin() else {
            eprintln!("skipping a_workspace_of_a_cairn_store_is_a_residence: jj not resolvable");
            return;
        };
        let fx = residence(&bin);
        let marked = CairnResidenceVcs::detect(&fx.ws, &fx.stores_root())
            .expect("a marked workspace of a Cairn store is a residence");
        assert_eq!(marked.branch.as_deref(), Some(OWNED_BRANCH));

        std::fs::remove_file(fx.ws.join(".jj").join(crate::jj::BRANCH_MARKER)).unwrap();
        let unmarked = CairnResidenceVcs::detect(&fx.ws, &fx.stores_root()).expect(
            "deleting the marker must not turn a checkout of Cairn's shared store into one an \
             ambient run may seal or revert",
        );
        assert_eq!(unmarked.branch, None);

        #[cfg(unix)]
        {
            let links = TempDir::new().unwrap();
            let home = links.path().join("home");
            std::os::unix::fs::symlink(fx.home.path(), &home).unwrap();
            assert!(
                CairnResidenceVcs::detect(&fx.ws, &home.join("jj-stores")).is_some(),
                "a stores root reached through a symlink is the same root"
            );
        }
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_users_own_jj_repository_is_a_residence_only_when_it_carries_cairns_marker() {
        let Some(bin) = jj_bin() else {
            eprintln!("skipping a_users_own_jj_repository_is_a_residence: jj not resolvable");
            return;
        };
        let home = TempDir::new().unwrap();
        let stores_root = home.path().join("jj-stores");
        std::fs::create_dir_all(&stores_root).unwrap();
        let repo = users_own_jj_repository(&bin, home.path());
        assert!(CairnResidenceVcs::detect(repo.path(), &stores_root).is_none());

        crate::jj::write_branch_marker(repo.path(), PLANTED_BRANCH).unwrap();
        assert!(CairnResidenceVcs::detect(repo.path(), &stores_root).is_some());
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_users_own_jj_repository_commits_locally() {
        let Some(bin) = jj_bin() else {
            eprintln!("skipping a_users_own_jj_repository_commits_locally: jj not resolvable");
            return;
        };
        let home = TempDir::new().unwrap();
        let repo = users_own_jj_repository(&bin, home.path());
        let backend = JjBackend::new(crate::jj::environment(&bin, home.path()));

        std::fs::write(repo.path().join("work.rs"), "user work\n").unwrap();
        let sealed = backend.seal_all(repo.path(), "local commit", None).unwrap();
        assert!(!sealed.sha.is_empty());
        assert!(!backend.is_dirty(repo.path()).unwrap());
    }

    #[test]
    fn a_residence_refuses_every_mutation_and_names_its_branch() {
        let vcs = CairnResidenceVcs {
            branch: Some(OWNED_BRANCH.to_string()),
        };
        let wt = Path::new("/tmp/not-a-jj-workspace");
        let before = vcs.snapshot(wt).unwrap();
        assert_eq!(vcs.is_dirty(wt), Ok(true));
        let refusal = vcs.seal_all(wt, "work", None).unwrap_err();
        assert!(is_cairn_residence_refusal(&refusal), "{refusal}");
        let unobserved = vcs.changed_since(wt, &before).unwrap_err();
        assert!(is_cairn_residence_refusal(&unobserved), "{unobserved}");
        assert!(!is_cairn_residence_refusal(NON_WORKTREE_SEAL_ERROR));
    }

    #[test]
    fn non_worktree_vcs_detects_new_dirt_read_only() {
        let dir = TempDir::new().unwrap();
        let repo = dir.path();
        init_project(repo);
        let vcs = NonWorktreeVcs;

        let before = vcs.snapshot(repo).unwrap();
        assert!(!vcs.changed_since(repo, &before).unwrap());

        std::fs::write(repo.join("stray.txt"), "oops\n").unwrap();
        assert!(
            vcs.changed_since(repo, &before).unwrap(),
            "a new untracked file is new dirt"
        );
        assert!(repo.join("stray.txt").exists());
    }

    #[test]
    fn non_worktree_vcs_ignores_preexisting_user_dirt() {
        let dir = TempDir::new().unwrap();
        let repo = dir.path();
        init_project(repo);
        std::fs::write(repo.join("mine.txt"), "user work\n").unwrap();

        let vcs = NonWorktreeVcs;
        let before = vcs.snapshot(repo).unwrap();
        assert!(
            !vcs.changed_since(repo, &before).unwrap(),
            "pre-existing user dirt must not be attributed to the batch"
        );
    }

    #[test]
    fn worktree_shell_vcs_env_shape() {
        let temp = TempDir::new().unwrap();
        let config_dir = temp.path().join("config");

        let plain = temp.path().join("plain");
        std::fs::create_dir_all(&plain).unwrap();
        assert!(
            worktree_shell_vcs_env(&config_dir, "", &plain).is_empty(),
            "a non-worktree cwd injects no VCS env"
        );

        let ws = temp.path().join("ws");
        std::fs::create_dir_all(ws.join(".jj")).unwrap();
        let env: std::collections::HashMap<String, String> =
            worktree_shell_vcs_env(&config_dir, "", &ws)
                .into_iter()
                .collect();
        assert_eq!(
            env.get("GIT_CEILING_DIRECTORIES").map(String::as_str),
            Some(temp.path().to_string_lossy().as_ref()),
            "the ceiling is pinned to the worktree root's parent (a strict ancestor git honors)"
        );
        let jj_config = env.get("JJ_CONFIG").expect("managed JJ_CONFIG injected");
        assert!(
            jj_config.starts_with(config_dir.to_string_lossy().as_ref()),
            "JJ_CONFIG points at the managed config under the orchestrator config dir: {jj_config}"
        );
        assert_eq!(env.get("JJ_EDITOR").map(String::as_str), Some("true"));
    }

    fn jj_raw(bin: &str, cfg: &Path, cwd: &Path, args: &[&str]) {
        let out = cairn_platform::env::command(bin)
            .args(args)
            .current_dir(cwd)
            .env("JJ_CONFIG", cfg)
            .output()
            .unwrap();
        assert!(out.status.success(), "jj {args:?} failed");
    }
}
