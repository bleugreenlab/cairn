//! Append-only project configuration, independent of the project's code repository.
//!
//! Objects and views are retained. Publication is a compare-and-swap ref update:
//! a stale caller must re-read and re-plan, never overwrite a concurrent change.
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;

use cairn_common::identity::{PrincipalPosition, PrincipalRef};
use cairn_config::project_source::WorkspaceSnapshotAccess;

const HEAD_REF: &str = "refs/heads/config";

/// Where every project's committed library views are published under `home`.
pub fn views_root(home: &Path) -> PathBuf {
    home.join("project-config-views")
}

#[derive(Debug, Clone)]
pub enum StoreEffect {
    Write { path: String, bytes: Vec<u8> },
    Delete { path: String },
}

#[derive(Debug, Clone)]
pub struct ProjectConfigStore {
    home: PathBuf,
    project_id: String,
    repo: PathBuf,
}

/// Owns committed bytes and a fully materialized, commit-specific library view.
/// No mutable checkout files participate in reads.
#[derive(Debug, Clone)]
pub struct WorkspaceSnapshot {
    project_id: String,
    sha: String,
    repo: PathBuf,
    root: PathBuf,
    files: Arc<BTreeMap<String, Vec<u8>>>,
}

impl WorkspaceSnapshot {
    pub fn project_id(&self) -> &str {
        &self.project_id
    }
    pub fn sha(&self) -> &str {
        &self.sha
    }
    pub fn repo_path(&self) -> &Path {
        &self.repo
    }
    pub fn definitions_root(&self) -> &Path {
        &self.root
    }
    pub fn files(&self) -> &BTreeMap<String, Vec<u8>> {
        &self.files
    }
    pub fn file(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
        validate_path(path)?;
        Ok(self.files.get(path).cloned())
    }
}

impl WorkspaceSnapshotAccess for WorkspaceSnapshot {
    fn project_id(&self) -> &str {
        self.project_id()
    }
    fn sha(&self) -> &str {
        self.sha()
    }
    fn definitions_root(&self) -> &Path {
        self.definitions_root()
    }
    fn file(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
        self.file(path)
    }
}

fn safe_component(value: &str) -> Result<(), String> {
    if value.is_empty()
        || value == "."
        || value == ".."
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
    {
        return Err(format!("unsafe project config ID: {value:?}"));
    }
    Ok(())
}

fn validate_path(value: &str) -> Result<(), String> {
    if value.is_empty()
        || value.chars().any(|c| c.is_control())
        || value.contains('\\')
        || value.split('/').any(|p| {
            p.is_empty()
                || p == "."
                || p == ".."
                || p.eq_ignore_ascii_case(".git")
                || p.ends_with(['.', ' '])
                || p.contains(':')
                || matches!(
                    p.split('.')
                        .next()
                        .unwrap_or_default()
                        .to_ascii_uppercase()
                        .as_str(),
                    "CON"
                        | "PRN"
                        | "AUX"
                        | "NUL"
                        | "COM1"
                        | "COM2"
                        | "COM3"
                        | "COM4"
                        | "COM5"
                        | "COM6"
                        | "COM7"
                        | "COM8"
                        | "COM9"
                        | "LPT1"
                        | "LPT2"
                        | "LPT3"
                        | "LPT4"
                        | "LPT5"
                        | "LPT6"
                        | "LPT7"
                        | "LPT8"
                        | "LPT9"
                )
        })
        || Path::new(value)
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
    {
        return Err(format!("unsafe project config path: {value:?}"));
    }
    Ok(())
}

/// Refuse symlinked storage components, including dangling links.
fn check_components(path: &Path) -> Result<(), String> {
    let mut cursor = PathBuf::new();
    for component in path.components() {
        cursor.push(component);
        match std::fs::symlink_metadata(&cursor) {
            Ok(meta) if meta.file_type().is_symlink() => {
                return Err(format!(
                    "symlink in project config storage: {}",
                    cursor.display()
                ))
            }
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.to_string()),
        }
    }
    Ok(())
}

fn command(repo: &Path) -> Command {
    let mut cmd = Command::new("git");
    // Store operations never run hooks, sign commits, or prune historical objects.
    cmd.args([
        "-c",
        "core.hooksPath=disabled-hooks",
        "-c",
        "commit.gpgSign=false",
        "-c",
        "gc.auto=0",
        "-c",
        "maintenance.auto=false",
        "-C",
    ])
    .arg(repo);
    for (key, _) in std::env::vars_os().filter(|(key, _)| key.to_string_lossy().starts_with("GIT_"))
    {
        cmd.env_remove(key);
    }
    cmd.env("GIT_CONFIG_NOSYSTEM", "1")
        .env(
            "GIT_CONFIG_GLOBAL",
            if cfg!(windows) { "NUL" } else { "/dev/null" },
        )
        .env("GIT_NO_REPLACE_OBJECTS", "1");
    cmd
}

fn output(mut cmd: Command, input: Option<&[u8]>) -> Result<Vec<u8>, String> {
    cmd.stdin(if input.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    })
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("project config Git: {e}"))?;
    if let Some(input) = input {
        child
            .stdin
            .take()
            .ok_or("missing Git stdin")?
            .write_all(input)
            .map_err(|e| e.to_string())?;
    }
    let out = child.wait_with_output().map_err(|e| e.to_string())?;
    if !out.status.success() {
        return Err(format!(
            "project config Git failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(out.stdout)
}

fn git(repo: &Path, args: &[&str], input: Option<&[u8]>) -> Result<Vec<u8>, String> {
    let mut cmd = command(repo);
    cmd.args(args);
    output(cmd, input)
}

fn text(bytes: Vec<u8>) -> Result<String, String> {
    String::from_utf8(bytes)
        .map(|v| v.trim().to_owned())
        .map_err(|e| e.to_string())
}

/// Identity is supplied by authenticated mutation context, never by an effect.
/// The full validated principal is also recorded losslessly in the commit message.
fn author(principal: &PrincipalRef) -> Result<(String, String, String), String> {
    principal
        .validate_at(PrincipalPosition::DecisionActor)
        .map_err(|e| e.to_string())?;
    let json = serde_json::to_string(principal).map_err(|e| e.to_string())?;
    let encoded: String = json.as_bytes().iter().map(|b| format!("{b:02x}")).collect();
    let kind = match principal {
        PrincipalRef::Human { .. } => "human",
        PrincipalRef::Agent { .. } => "agent",
        PrincipalRef::Machine { .. } => "machine",
        PrincipalRef::External { .. } => "external",
    };
    Ok((
        format!("Cairn {kind}"),
        format!("{encoded}@principal.cairn"),
        json,
    ))
}

impl ProjectConfigStore {
    /// Open an existing store. Missing/corrupt stores are errors, not absent config.
    pub fn open(home: &Path, project_id: &str) -> Result<Self, String> {
        safe_component(project_id)?;
        let home = std::fs::canonicalize(home).map_err(|e| format!("project config home: {e}"))?;
        let repo = home.join("project-config").join(project_id);
        check_components(&repo)?;
        if !repo.join(".git").is_dir() {
            return Err(format!(
                "project config store is not initialized: {}",
                repo.display()
            ));
        }
        check_components(&repo.join(".git"))?;
        let store = Self {
            home: home.to_owned(),
            project_id: project_id.to_owned(),
            repo,
        };
        store.head()?;
        Ok(store)
    }

    /// Explicit empty committed initialization, attributed to the creating actor.
    pub fn initialize(
        home: &Path,
        project_id: &str,
        principal: &PrincipalRef,
    ) -> Result<Self, String> {
        safe_component(project_id)?;
        let _ = author(principal)?;
        let home = std::fs::canonicalize(home).map_err(|e| format!("project config home: {e}"))?;
        let repo = home.join("project-config").join(project_id);
        check_components(&repo)?;
        std::fs::create_dir_all(repo.parent().ok_or("missing store parent")?)
            .map_err(|e| e.to_string())?;
        // Never repair or overwrite a partially initialized/unborn store implicitly.
        std::fs::create_dir(&repo).map_err(|e| format!("create project config store: {e}"))?;
        git(
            &repo,
            &["init", "--quiet", "--initial-branch=config", "."],
            None,
        )?;
        let store = Self {
            home: home.to_owned(),
            project_id: project_id.to_owned(),
            repo,
        };
        let tree = text(git(&store.repo, &["mktree"], Some(b""))?)?;
        let sha = store.commit(&tree, None, principal, "Initialize project configuration")?;
        git(
            &store.repo,
            &["update-ref", HEAD_REF, &sha, &"0".repeat(40)],
            None,
        )?;
        Ok(store)
    }

    fn head(&self) -> Result<String, String> {
        text(git(
            &self.repo,
            &["rev-parse", "--verify", "refs/heads/config^{commit}"],
            None,
        )?)
    }

    pub fn snapshot(&self) -> Result<WorkspaceSnapshot, String> {
        self.snapshot_at(&self.head()?)
    }

    /// Historical snapshots stay readable after subsequent writes or project rename.
    pub fn snapshot_at(&self, sha: &str) -> Result<WorkspaceSnapshot, String> {
        if !matches!(sha.len(), 40 | 64) || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("expected a full project config commit ID".into());
        }
        let commit = text(git(
            &self.repo,
            &["rev-parse", "--verify", &format!("{sha}^{{commit}}")],
            None,
        )?)?;
        let listing = git(&self.repo, &["ls-tree", "-r", "-z", &commit], None)?;
        let mut files = BTreeMap::new();
        for entry in listing.split(|b| *b == 0).filter(|v| !v.is_empty()) {
            let tab = entry
                .iter()
                .position(|b| *b == b'\t')
                .ok_or("invalid store tree entry")?;
            let metadata = std::str::from_utf8(&entry[..tab]).map_err(|e| e.to_string())?;
            let fields: Vec<_> = metadata.split_whitespace().collect();
            if fields.len() != 3 || fields[0] != "100644" || fields[1] != "blob" {
                return Err(
                    "project config store contains a symlink, executable, or non-file object"
                        .into(),
                );
            }
            let path = std::str::from_utf8(&entry[tab + 1..]).map_err(|e| e.to_string())?;
            validate_path(path)?;
            let bytes = git(&self.repo, &["cat-file", "blob", fields[2]], None)?;
            files.insert(path.to_owned(), bytes);
        }
        let views = views_root(&self.home).join(&self.project_id);
        check_components(&views)?;
        std::fs::create_dir_all(&views).map_err(|e| e.to_string())?;
        let root = views.join(&commit);
        check_components(&root)?;
        if root.exists() {
            // A published view is never refreshed in place under active readers.
            for (path, bytes) in &files {
                let target = root.join(path);
                check_components(&target)?;
                if std::fs::read(&target).map_err(|e| e.to_string())? != *bytes {
                    return Err(format!(
                        "committed project config view was modified: {}",
                        target.display()
                    ));
                }
            }
            let mut actual = BTreeMap::new();
            collect_view(&root, &root, &mut actual)?;
            if actual != files {
                return Err("committed project config view contains unexpected files".into());
            }
        } else {
            let temp = tempfile::Builder::new()
                .prefix("preparing-")
                .tempdir_in(&views)
                .map_err(|e| e.to_string())?;
            for (path, bytes) in &files {
                let target = temp.path().join(path);
                std::fs::create_dir_all(target.parent().ok_or("missing view parent")?)
                    .map_err(|e| e.to_string())?;
                std::fs::write(&target, bytes).map_err(|e| e.to_string())?;
            }
            match std::fs::rename(temp.path(), &root) {
                Ok(()) => {}
                // Another reader may have published this identical immutable view.
                Err(_) if root.is_dir() => {
                    let mut actual = BTreeMap::new();
                    collect_view(&root, &root, &mut actual)?;
                    if actual != files {
                        return Err("conflicting committed project config view".into());
                    }
                }
                Err(e) => return Err(e.to_string()),
            }
        }
        Ok(WorkspaceSnapshot {
            project_id: self.project_id.clone(),
            sha: commit,
            repo: self.repo.clone(),
            root,
            files: Arc::new(files),
        })
    }

    fn commit(
        &self,
        tree: &str,
        parent: Option<&str>,
        principal: &PrincipalRef,
        message: &str,
    ) -> Result<String, String> {
        let (name, email, identity) = author(principal)?;
        let mut cmd = command(&self.repo);
        cmd.args(["commit-tree", tree]);
        if let Some(parent) = parent {
            cmd.args(["-p", parent]);
        }
        cmd.env("GIT_AUTHOR_NAME", &name)
            .env("GIT_AUTHOR_EMAIL", &email)
            .env("GIT_COMMITTER_NAME", &name)
            .env("GIT_COMMITTER_EMAIL", &email);
        text(output(
            cmd,
            Some(format!("{message}\n\nCairn-Principal: {identity}\n").as_bytes()),
        )?)
    }

    /// Apply the complete, prevalidated effect set. An unchanged tree returns the
    /// pinned snapshot without a commit. Stale snapshots are rejected even for no-ops.
    pub fn transaction(
        &self,
        expected_sha: &str,
        principal: &PrincipalRef,
        message: &str,
        effects: &[StoreEffect],
    ) -> Result<WorkspaceSnapshot, String> {
        let _ = author(principal)?;
        if self.head()? != expected_sha {
            return Err("stale project config snapshot; re-read and re-plan".into());
        }
        let before = self.snapshot_at(expected_sha)?;
        let mut files = before.files().clone();
        for effect in effects {
            match effect {
                StoreEffect::Write { path, bytes } => {
                    validate_path(path)?;
                    files.insert(path.clone(), bytes.clone());
                }
                StoreEffect::Delete { path } => {
                    validate_path(path)?;
                    files.remove(path);
                }
            }
        }
        // Refuse platform-dependent aliases and file/directory conflicts before objects.
        let folded: std::collections::BTreeSet<_> =
            files.keys().map(|p| p.to_lowercase()).collect();
        if folded.len() != files.len() {
            return Err("case-aliasing project config paths".into());
        }
        for path in files.keys() {
            let mut parent = Path::new(path).parent();
            while let Some(p) = parent {
                if folded.contains(&p.to_string_lossy().to_lowercase()) {
                    return Err(format!("project config file/directory conflict: {path}"));
                }
                parent = p.parent();
            }
        }
        let temp = tempfile::tempdir().map_err(|e| e.to_string())?;
        let index = temp.path().join("index");
        let mut cmd = command(&self.repo);
        cmd.env("GIT_INDEX_FILE", &index)
            .args(["read-tree", "--empty"]);
        output(cmd, None)?;
        for (path, bytes) in &files {
            let oid = text(git(
                &self.repo,
                &["hash-object", "-w", "--stdin"],
                Some(bytes),
            )?)?;
            let mut cmd = command(&self.repo);
            cmd.env("GIT_INDEX_FILE", &index).args([
                "update-index",
                "--add",
                "--cacheinfo",
                "100644",
                &oid,
                path,
            ]);
            output(cmd, None)?;
        }
        let mut cmd = command(&self.repo);
        cmd.env("GIT_INDEX_FILE", &index).arg("write-tree");
        let tree = text(output(cmd, None)?)?;
        let old_tree = text(git(
            &self.repo,
            &["rev-parse", &format!("{expected_sha}^{{tree}}")],
            None,
        )?)?;
        if tree == old_tree {
            if self.head()? != expected_sha {
                return Err("stale project config snapshot; re-read and re-plan".into());
            }
            return Ok(before);
        }
        let sha = self.commit(&tree, Some(expected_sha), principal, message)?;
        // Materialization/validation failures cannot change the effective ref.
        let snapshot = self.snapshot_at(&sha)?;
        git(
            &self.repo,
            &["update-ref", HEAD_REF, &sha, expected_sha],
            None,
        )
        .map_err(|e| format!("project config publication failed (possibly stale snapshot): {e}"))?;
        Ok(snapshot)
    }
}

fn collect_view(
    root: &Path,
    dir: &Path,
    files: &mut BTreeMap<String, Vec<u8>>,
) -> Result<(), String> {
    for entry in std::fs::read_dir(dir).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let kind = entry.file_type().map_err(|e| e.to_string())?;
        if kind.is_symlink() {
            return Err("symlink in committed project config view".into());
        }
        if kind.is_dir() {
            collect_view(root, &entry.path(), files)?;
        } else if kind.is_file() {
            let path = entry
                .path()
                .strip_prefix(root)
                .map_err(|e| e.to_string())?
                .to_string_lossy()
                .replace('\\', "/");
            files.insert(
                path,
                std::fs::read(entry.path()).map_err(|e| e.to_string())?,
            );
        } else {
            return Err("non-file in committed project config view".into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_config::project_source::{
        resolve, ConfigRevision, ProjectConfigSource, Revision, TreeReader,
    };

    fn principal() -> PrincipalRef {
        PrincipalRef::Machine {
            device_id: "store-test-device".into(),
        }
    }
    fn write(path: &str, bytes: &[u8]) -> StoreEffect {
        StoreEffect::Write {
            path: path.into(),
            bytes: bytes.to_vec(),
        }
    }
    fn fixture() -> (tempfile::TempDir, ProjectConfigStore) {
        let home = tempfile::tempdir().unwrap();
        let store = ProjectConfigStore::initialize(home.path(), "stable-id", &principal()).unwrap();
        (home, store)
    }

    #[test]
    fn pinned_resolution_never_reads_code_tree_or_dirty_files() {
        struct Forbidden;
        impl TreeReader for Forbidden {
            fn file_at(&self, _: &str, _: &str) -> Result<Option<Vec<u8>>, String> {
                panic!("Workspace must not consult code objects");
            }
        }
        let (_home, store) = fixture();
        let empty = store.snapshot().unwrap();
        assert_eq!(empty.file("config.yaml").unwrap(), None);
        let snapshot = store
            .transaction(
                empty.sha(),
                &principal(),
                "settings",
                &[
                    write("config.yaml", b"version: one"),
                    write("recipes/example.yaml", b"recipe-one"),
                ],
            )
            .unwrap();
        std::fs::write(snapshot.repo_path().join("config.yaml"), b"dirty").unwrap();
        let next = store
            .transaction(
                snapshot.sha(),
                &principal(),
                "next",
                &[
                    write("config.yaml", b"version: two"),
                    write("recipes/example.yaml", b"recipe-two"),
                ],
            )
            .unwrap();
        for rev in [
            Revision::Live,
            Revision::At {
                commit: "unrelated-code-commit",
                reader: &Forbidden,
            },
        ] {
            let result = resolve(
                &ProjectConfigSource::Workspace {
                    snapshot: &snapshot,
                },
                rev,
            )
            .unwrap();
            assert_eq!(result.bytes.as_deref(), Some(b"version: one".as_slice()));
            assert_eq!(
                result.governing,
                ConfigRevision::WorkspaceCommit {
                    project_id: "stable-id".into(),
                    sha: snapshot.sha().into()
                }
            );
        }
        assert_eq!(store.snapshot().unwrap().sha(), next.sha());
        assert_eq!(
            store
                .snapshot_at(snapshot.sha())
                .unwrap()
                .file("config.yaml")
                .unwrap(),
            Some(b"version: one".to_vec())
        );
        assert_eq!(
            std::fs::read(snapshot.definitions_root().join("recipes/example.yaml")).unwrap(),
            b"recipe-one"
        );
        assert_eq!(
            std::fs::read(next.definitions_root().join("recipes/example.yaml")).unwrap(),
            b"recipe-two"
        );
        let root = snapshot.definitions_root().to_owned();
        drop(snapshot);
        assert_eq!(
            std::fs::read(root.join("config.yaml")).unwrap(),
            b"version: one"
        );
        assert_ne!(empty.sha(), next.sha());
    }

    #[test]
    fn append_only_attribution_noop_and_invalid_effects() {
        let (_home, store) = fixture();
        let empty = store.snapshot().unwrap();
        let snapshot = store
            .transaction(
                empty.sha(),
                &principal(),
                "write",
                &[write("config.yaml", b"one")],
            )
            .unwrap();
        let log = text(
            git(
                snapshot.repo_path(),
                &["show", "-s", "--format=%P%n%an%n%ae%n%B", snapshot.sha()],
                None,
            )
            .unwrap(),
        )
        .unwrap();
        assert!(log.starts_with(empty.sha()));
        assert!(log.contains("Cairn machine"));
        assert!(log.contains("@principal.cairn"));
        assert!(log.contains(&serde_json::to_string(&principal()).unwrap()));
        assert_eq!(
            store
                .transaction(
                    snapshot.sha(),
                    &principal(),
                    "no change",
                    &[write("config.yaml", b"one")]
                )
                .unwrap()
                .sha(),
            snapshot.sha()
        );
        for path in [
            "../config.yaml",
            "/config.yaml",
            "agents/../../escape",
            ".git/config",
            "agents/.GIT/HEAD",
            "agents\\escape",
            "agents//x",
            "agents/./x",
            "NUL.txt",
            ".git./HEAD",
        ] {
            assert!(
                store
                    .transaction(
                        snapshot.sha(),
                        &principal(),
                        "invalid",
                        &[
                            write("config.yaml", b"must-not-publish"),
                            write(path, b"bad")
                        ]
                    )
                    .is_err(),
                "{path}"
            );
            assert_eq!(store.snapshot().unwrap().sha(), snapshot.sha());
        }
        assert!(store
            .transaction(
                snapshot.sha(),
                &principal(),
                "conflict",
                &[write("agents", b"file"), write("agents/test.md", b"child")]
            )
            .is_err());
        assert!(store
            .transaction(
                snapshot.sha(),
                &principal(),
                "case collision",
                &[write("Agents/test.md", b"a"), write("agents/test.md", b"b")]
            )
            .is_err());
        assert_eq!(store.snapshot().unwrap().sha(), snapshot.sha());
        let removed = store
            .transaction(
                snapshot.sha(),
                &principal(),
                "remove config",
                &[StoreEffect::Delete {
                    path: "config.yaml".into(),
                }],
            )
            .unwrap();
        assert_eq!(removed.file("config.yaml").unwrap(), None);
        assert_eq!(snapshot.file("config.yaml").unwrap(), Some(b"one".to_vec()));
        assert_eq!(store.snapshot().unwrap().sha(), removed.sha());
    }

    #[test]
    fn concurrent_transactions_detect_staleness_and_preserve_history() {
        let (_home, store) = fixture();
        let before = store.snapshot().unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let jobs: Vec<_> = ["one", "two"]
            .into_iter()
            .map(|value| {
                let store = store.clone();
                let sha = before.sha().to_owned();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    store.transaction(
                        &sha,
                        &principal(),
                        value,
                        &[write("config.yaml", value.as_bytes())],
                    )
                })
            })
            .collect();
        let results: Vec<_> = jobs.into_iter().map(|job| job.join().unwrap()).collect();
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        assert_eq!(
            store
                .snapshot_at(before.sha())
                .unwrap()
                .file("config.yaml")
                .unwrap(),
            None
        );
        assert!(store
            .transaction(before.sha(), &principal(), "stale empty effects", &[])
            .is_err());
        assert_eq!(
            text(git(&store.repo, &["rev-list", "--count", HEAD_REF], None).unwrap()).unwrap(),
            "2"
        );
    }

    #[test]
    fn absent_config_is_not_missing_or_corrupt_store_and_failed_commit_does_not_publish() {
        let (home, store) = fixture();
        assert!(ProjectConfigStore::open(home.path(), "missing").is_err());
        assert!(ProjectConfigStore::initialize(home.path(), "../escape", &principal()).is_err());
        let before = store.snapshot().unwrap();
        std::fs::write(store.repo.join(".git/refs/heads/config.lock"), b"held").unwrap();
        assert!(store
            .transaction(
                before.sha(),
                &principal(),
                "ref failure",
                &[write("config.yaml", b"new")]
            )
            .is_err());
        assert_eq!(store.snapshot().unwrap().sha(), before.sha());
        let view_root = before.definitions_root().to_owned();
        std::fs::write(view_root.join("planted.yaml"), b"not committed").unwrap();
        assert!(store.snapshot().is_err());
        std::fs::write(store.repo.join(".git/refs/heads/config"), b"corrupt").unwrap();
        assert!(ProjectConfigStore::open(home.path(), "stable-id").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn storage_and_committed_symlink_escapes_are_refused() {
        use std::os::unix::fs::symlink;
        let (home, store) = fixture();
        let outside = tempfile::tempdir().unwrap();
        symlink(outside.path(), home.path().join("project-config/linked")).unwrap();
        assert!(ProjectConfigStore::open(home.path(), "linked").is_err());
        assert!(ProjectConfigStore::initialize(home.path(), "linked", &principal()).is_err());
        let before = store.snapshot().unwrap();
        let blob = text(
            git(
                &store.repo,
                &["hash-object", "-w", "--stdin"],
                Some(b"/outside"),
            )
            .unwrap(),
        )
        .unwrap();
        let tree = text(
            git(
                &store.repo,
                &["mktree"],
                Some(format!("120000 blob {blob}\tconfig.yaml\n").as_bytes()),
            )
            .unwrap(),
        )
        .unwrap();
        let invalid = store
            .commit(&tree, Some(before.sha()), &principal(), "bad tree")
            .unwrap();
        assert!(store.snapshot_at(&invalid).is_err());
        assert_eq!(store.snapshot().unwrap().sha(), before.sha());
    }
}
