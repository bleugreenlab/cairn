use super::*;
use std::path::Path;
pub fn working_copy_diff(jj: &JjEnv, ws: &Path) -> Result<String, String> {
    jj.run(ws, &["diff", "--git"], "jj diff --git")
}
// WHY: `--ignore-working-copy` keeps a UI browse off the working-copy lock; a file not yet
// snapshotted appears after the agent's next jj operation.
pub fn list_files(jj: &JjEnv, ws: &Path) -> Result<Vec<String>, String> {
    let out = jj.run(
        ws,
        &["file", "list", "--ignore-working-copy"],
        "jj file list",
    )?;
    let mut files: Vec<String> = out
        .lines()
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty())
        .collect();
    files.sort();
    Ok(files)
}

pub fn head_commit(jj: &JjEnv, ws: &Path) -> Result<String, String> {
    jj.run(
        ws,
        &["log", "-r", "@-", "--no-graph", "-T", "commit_id"],
        "jj log -r @-",
    )
}
// WHY: the backend is read from disk because `jj git root` loads the repository at its head,
// snapshotting a working copy and merging a split operation log.
pub(crate) fn git_backend_root(jj: &JjEnv, ws: &Path) -> Result<String, String> {
    if is_jj_dir(ws) {
        return backend_git_dir(ws)
            .map(|dir| dir.to_string_lossy().into_owned())
            .ok_or_else(|| {
                format!(
                    "{} is a jj workspace, but its Git backend could not be read from \
                     .jj/repo/store",
                    ws.display()
                )
            });
    }
    let out = jj.command_output(
        cairn_platform::env::git()
            .args(["rev-parse", "--absolute-git-dir"])
            .current_dir(ws),
        JJ_DEFAULT_TIMEOUT,
        "git rev-parse --absolute-git-dir",
    )?;
    if out.status.success() {
        let git_dir = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if !git_dir.is_empty() {
            return Ok(git_dir);
        }
    }
    Err(format!(
        "git rev-parse --absolute-git-dir failed: {}",
        String::from_utf8_lossy(&out.stderr).trim()
    ))
}

pub(crate) fn jj_repo_dir(ws: &Path) -> Option<std::path::PathBuf> {
    let pointer = ws.join(".jj").join("repo");
    if pointer.is_dir() {
        return Some(pointer);
    }
    let target = std::path::PathBuf::from(std::fs::read_to_string(&pointer).ok()?.trim());
    Some(if target.is_absolute() {
        target
    } else {
        pointer.parent()?.join(target)
    })
}

pub(crate) fn backend_git_dir(ws: &Path) -> Option<std::path::PathBuf> {
    let store = jj_repo_dir(ws)?.join("store");
    let git_dir = match std::fs::read_to_string(store.join("git_target")) {
        Ok(raw) => {
            let target = std::path::PathBuf::from(raw.trim());
            if target.is_absolute() {
                target
            } else {
                store.join(target)
            }
        }
        Err(_) => store.join("git"),
    };
    git_dir.is_dir().then_some(git_dir)
}

// WHY: jj 0.42 has no tree-id template keyword, so the git tree object is the only stable content
// hash.
pub fn sealed_tree_hash(jj: &JjEnv, ws: &Path) -> Result<String, String> {
    let commit = head_commit(jj, ws)?;
    logical_tree_hash(jj, ws, &commit)
}

pub fn logical_tree_hash(jj: &JjEnv, repository: &Path, commit: &str) -> Result<String, String> {
    sealed_tree_hash_via_git(jj, repository, commit).map_err(|error| {
        format!(
            "cannot verify the content tree for requested revision {commit}; refusing to record check evidence: {error}"
        )
    })
}

pub fn sealed_tree_hash_via_git(jj: &JjEnv, ws: &Path, commit: &str) -> Result<String, String> {
    let git_dir = git_backend_root(jj, ws)?;
    let out = jj.command_output(
        cairn_platform::env::git().args([
            "--git-dir",
            &git_dir,
            "rev-parse",
            &format!("{commit}^{{tree}}"),
        ]),
        JJ_DEFAULT_TIMEOUT,
        "git rev-parse tree",
    )?;
    if !out.status.success() {
        return Err(format!(
            "git rev-parse tree failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    let tree = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if tree.is_empty() {
        return Err("git rev-parse tree returned empty output".into());
    }
    Ok(tree)
}
pub fn tree_entries(jj: &JjEnv, ws: &Path, treeish: &str) -> Result<Vec<(String, String)>, String> {
    let git_dir = git_backend_root(jj, ws)?;
    let out = jj.command_output(
        cairn_platform::env::git().args(["--git-dir", &git_dir, "ls-tree", "-r", "-z", treeish]),
        JJ_DEFAULT_TIMEOUT,
        "git ls-tree",
    )?;
    if !out.status.success() {
        return Err(format!(
            "git ls-tree failed for {treeish}: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(parse_ls_tree(&String::from_utf8_lossy(&out.stdout)))
}

#[derive(Debug, PartialEq, Eq)]
pub struct SubtreeFile {
    pub path: String,
    pub data: Vec<u8>,
    pub executable: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnsupportedKind {
    Link,
    Submodule,
    Name,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsupportedEntry {
    pub path: String,
    pub kind: UnsupportedKind,
}

impl UnsupportedEntry {
    fn refusal(&self) -> String {
        let what = match self.kind {
            UnsupportedKind::Link => "unsupported Link entry",
            UnsupportedKind::Submodule => "unsupported Commit entry",
            UnsupportedKind::Name => "invalid or duplicate name",
        };
        format!("{what} at {:?}", self.path)
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Subtree {
    pub files: Vec<SubtreeFile>,
    pub unsupported: Vec<UnsupportedEntry>,
}

pub struct ObjectReader {
    repo: gix::Repository,
}

impl ObjectReader {
    pub fn open(repository: &Path) -> Result<Self, String> {
        let mut repo = if is_jj_dir(repository) {
            let git_dir = backend_git_dir(repository).ok_or_else(|| {
                format!("{} has an unreadable jj Git backend", repository.display())
            })?;
            gix::open(git_dir).map_err(|error| format!("open jj object store: {error}"))?
        } else {
            gix::discover(repository).map_err(|error| format!("discover object store: {error}"))?
        };
        // WHY: user replacement refs must not redirect immutable identities.
        repo.objects.ignore_replacements = true;
        Ok(Self { repo })
    }

    pub fn named_path_blob_ids(
        &self,
        commit: &str,
        paths: &[&str],
    ) -> Result<Vec<Option<String>>, String> {
        let tree = self.commit_tree(commit)?;
        paths
            .iter()
            .map(|path| {
                named_blob_entry(&tree, path, false)
                    .map(|entry| entry.map(|entry| entry.id().to_string()))
            })
            .collect()
    }

    pub fn read_commit_file(&self, commit: &str, path: &str) -> Result<Option<Vec<u8>>, String> {
        self.read_commit_blob(commit, path, false)
    }

    pub fn read_regular_commit_file(
        &self,
        commit: &str,
        path: &str,
    ) -> Result<Option<Vec<u8>>, String> {
        self.read_commit_blob(commit, path, true)
    }

    fn read_commit_blob(
        &self,
        commit: &str,
        path: &str,
        regular_only: bool,
    ) -> Result<Option<Vec<u8>>, String> {
        let tree = self.commit_tree(commit)?;
        named_blob_entry(&tree, path, regular_only)?
            .map(|entry| {
                let object = entry
                    .object()
                    .map_err(|error| format!("read blob for {path}: {error}"))?;
                let blob = object
                    .try_into_blob()
                    .map_err(|error| format!("read blob for {path}: {error}"))?;
                Ok(blob.data.to_vec())
            })
            .transpose()
    }

    pub fn commit_subtree_id(&self, commit: &str, path: &str) -> Result<Option<String>, String> {
        if !cairn_common::executor_paths::is_portable_node_scratch_path(path) {
            return Err(format!("invalid repository-relative directory {path:?}"));
        }
        let mut tree = self.commit_tree(commit)?;
        let mut components = path.split('/').peekable();
        while let Some(component) = components.next() {
            let Some(entry) = named_tree_entry(&tree, component, path)? else {
                return Ok(None);
            };
            if !entry.mode().is_tree() {
                return Err(format!(
                    "tree path {path:?} includes non-directory {component:?}"
                ));
            }
            if components.peek().is_none() {
                return Ok(Some(entry.id().to_string()));
            }
            tree = self.subtree(entry.id().detach())?;
        }
        unreachable!("a validated path has at least one component")
    }

    pub fn read_subtree_files(&self, tree_id: &str) -> Result<Vec<SubtreeFile>, String> {
        self.walk_subtree(tree_id, |_| true, read_file, |entry| Err(entry.refusal()))
    }

    pub fn read_supported_subtree(
        &self,
        tree_id: &str,
        include: impl Fn(&str) -> bool,
    ) -> Result<Subtree, String> {
        let mut unsupported = Vec::new();
        let files = self.walk_subtree(tree_id, include, read_file, |entry| {
            unsupported.push(entry);
            Ok(())
        })?;
        Ok(Subtree { files, unsupported })
    }

    pub fn list_supported_subtree(
        &self,
        tree_id: &str,
        include: impl Fn(&str) -> bool,
    ) -> Result<(Vec<String>, Vec<UnsupportedEntry>), String> {
        let mut unsupported = Vec::new();
        let paths = self.walk_subtree(
            tree_id,
            include,
            |path, _| Ok(path),
            |entry| {
                unsupported.push(entry);
                Ok(())
            },
        )?;
        Ok((paths, unsupported))
    }

    fn walk_subtree<T>(
        &self,
        tree_id: &str,
        include: impl Fn(&str) -> bool,
        file: impl Fn(String, &gix::object::tree::EntryRef<'_, '_>) -> Result<T, String>,
        mut unsupported: impl FnMut(UnsupportedEntry) -> Result<(), String>,
    ) -> Result<Vec<T>, String> {
        use gix::objs::tree::EntryKind;

        let id = gix::ObjectId::from_hex(tree_id.as_bytes())
            .map_err(|error| format!("invalid full tree ID {tree_id:?}: {error}"))?;
        let mut pending = vec![(String::new(), id)];
        let mut files = Vec::new();
        while let Some((prefix, id)) = pending.pop() {
            let tree = self.subtree(id)?;
            let mut names = std::collections::HashSet::new();
            for entry in tree.iter() {
                let entry = entry.map_err(|error| format!("decode tree {id}: {error}"))?;
                let name = String::from_utf8_lossy(entry.filename().as_ref());
                if prefix.is_empty() && !include(&name) {
                    continue;
                }
                let path = if prefix.is_empty() {
                    name.to_string()
                } else {
                    format!("{prefix}/{name}")
                };
                if matches!(name, std::borrow::Cow::Owned(_))
                    || name.contains('/')
                    || !cairn_common::executor_paths::is_portable_node_scratch_path(&name)
                    || !names.insert(name.to_string())
                {
                    unsupported(UnsupportedEntry {
                        path,
                        kind: UnsupportedKind::Name,
                    })?;
                    continue;
                }
                match entry.mode().kind() {
                    EntryKind::Tree => pending.push((path, entry.id().detach())),
                    EntryKind::Blob | EntryKind::BlobExecutable => files.push(file(path, &entry)?),
                    EntryKind::Link => unsupported(UnsupportedEntry {
                        path,
                        kind: UnsupportedKind::Link,
                    })?,
                    EntryKind::Commit => unsupported(UnsupportedEntry {
                        path,
                        kind: UnsupportedKind::Submodule,
                    })?,
                }
            }
        }
        Ok(files)
    }

    fn subtree(&self, id: gix::ObjectId) -> Result<gix::Tree<'_>, String> {
        self.repo
            .find_object(id)
            .map_err(|error| format!("read tree {id}: {error}"))?
            .try_into_tree()
            .map_err(|error| format!("read tree {id}: {error}"))
    }

    pub fn root_entry_names(&self, commit: &str) -> Result<Vec<String>, String> {
        let tree = self.commit_tree(commit)?;
        tree.iter()
            .map(|entry| {
                entry
                    .map(|entry| entry.filename().to_string())
                    .map_err(|error| format!("decode root tree of {commit}: {error}"))
            })
            .collect()
    }

    fn commit_tree(&self, commit: &str) -> Result<gix::Tree<'_>, String> {
        let id = gix::ObjectId::from_hex(commit.as_bytes())
            .map_err(|error| format!("invalid full commit ID {commit:?}: {error}"))?;
        let object = self
            .repo
            .find_object(id)
            .map_err(|error| format!("read commit {commit}: {error}"))?;
        let commit_object = object
            .try_into_commit()
            .map_err(|error| format!("read commit {commit}: {error}"))?;
        commit_object
            .tree()
            .map_err(|error| format!("read tree of {commit}: {error}"))
    }
}

fn read_file(
    path: String,
    entry: &gix::object::tree::EntryRef<'_, '_>,
) -> Result<SubtreeFile, String> {
    let blob = entry
        .object()
        .map_err(|error| format!("read blob for {path:?}: {error}"))?
        .try_into_blob()
        .map_err(|error| format!("read blob for {path:?}: {error}"))?;
    Ok(SubtreeFile {
        path,
        data: blob.data.to_vec(),
        executable: entry.mode().kind() == gix::objs::tree::EntryKind::BlobExecutable,
    })
}

fn named_tree_entry<'repo>(
    tree: &gix::Tree<'repo>,
    component: &str,
    path: &str,
) -> Result<Option<gix::object::tree::Entry<'repo>>, String> {
    for entry in tree.iter() {
        let entry = entry.map_err(|error| format!("decode tree path {path}: {error}"))?;
        if entry.filename() == component.as_bytes() {
            return Ok(Some(entry.to_owned()));
        }
    }
    Ok(None)
}

fn named_blob_entry<'repo>(
    tree: &gix::Tree<'repo>,
    path: &str,
    regular_only: bool,
) -> Result<Option<gix::object::tree::Entry<'repo>>, String> {
    if path.is_empty()
        || path
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Err(format!("invalid repository-relative path {path:?}"));
    }
    let mut subtree = None;
    let mut components = path.split('/').peekable();
    let entry = loop {
        let component = components.next().expect("nonempty path");
        let current = subtree.as_ref().unwrap_or(tree);
        let Some(entry) = named_tree_entry(current, component, path)? else {
            return Ok(None);
        };
        if components.peek().is_none() {
            break Some(entry);
        }
        if !entry.mode().is_tree() {
            if regular_only {
                return Err(format!(
                    "tree path {path:?} includes non-directory {component:?}"
                ));
            }
            return Ok(None);
        }
        subtree = Some(
            entry
                .object()
                .map_err(|error| format!("read tree path {path}: {error}"))?
                .try_into_tree()
                .map_err(|error| format!("read tree path {path}: {error}"))?,
        );
    };
    if entry.as_ref().is_some_and(|entry| {
        let mode = entry.mode();
        if mode.is_link() {
            regular_only
        } else {
            !mode.is_blob()
        }
    }) {
        return Err(format!("tree path {path} is not a blob"));
    }
    Ok(entry)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnPatch {
    pub base: String,
    pub patch: String,
}

// WHY: read through git, not jj: jj hides a pre-replay tip once a base advance rewrites it. Every
// diff-shaping option is pinned so user git config cannot change the text.
pub fn own_patch_against(
    jj: &JjEnv,
    repository: &Path,
    head: &str,
    target: &str,
) -> Result<OwnPatch, String> {
    let git_dir = git_backend_root(jj, repository)?;
    let out = jj.command_output(
        cairn_platform::env::git().args(["--git-dir", &git_dir, "merge-base", head, target]),
        JJ_DEFAULT_TIMEOUT,
        "git merge-base",
    )?;
    let base = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if !out.status.success() || base.is_empty() {
        return Err(format!(
            "git merge-base {head} {target} found no fork point: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    let out = jj.command_output(
        cairn_platform::env::git().args([
            "--git-dir",
            &git_dir,
            "diff",
            "--no-color",
            "--no-ext-diff",
            "--no-textconv",
            "--no-renames",
            "--binary",
            "--diff-algorithm=myers",
            "--unified=3",
            "--inter-hunk-context=0",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            &base,
            head,
        ]),
        JJ_DEFAULT_TIMEOUT,
        "git diff (own patch)",
    )?;
    if !out.status.success() {
        return Err(format!(
            "git diff {base} {head} failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(OwnPatch {
        base,
        patch: normalize_own_patch(&String::from_utf8_lossy(&out.stdout)),
    })
}

pub fn normalize_own_patch(patch: &str) -> String {
    let mut out = String::with_capacity(patch.len());
    for line in patch.lines() {
        if line.starts_with("index ") {
            continue;
        }
        out.push_str(if line.starts_with("@@") { "@@" } else { line });
        out.push('\n');
    }
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrepHit {
    pub path: String,
    pub line: u32,
    pub text: String,
}

pub fn grep_fixed_at(
    jj: &JjEnv,
    ws: &Path,
    commit: &str,
    needles: &[String],
    pathspecs: &[String],
) -> Result<Vec<GrepHit>, String> {
    if needles.is_empty() {
        return Ok(Vec::new());
    }
    let git_dir = git_backend_root(jj, ws)?;
    let mut command = cairn_platform::env::git();
    command.args([
        "--git-dir",
        &git_dir,
        "grep",
        "-n",
        "-z",
        "-I",
        "-F",
        "--no-color",
    ]);
    for needle in needles {
        command.args(["-e", needle]);
    }
    command.arg(commit).arg("--").args(pathspecs);
    let out = jj.command_output(&mut command, JJ_DEFAULT_TIMEOUT, "git grep at revision")?;
    match out.status.code() {
        Some(0) => Ok(parse_grep_z(&String::from_utf8_lossy(&out.stdout), commit)),
        // WHY: git grep exits 1 when nothing matched.
        Some(1) => Ok(Vec::new()),
        _ => Err(format!(
            "git grep at {commit} failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )),
    }
}

pub(crate) fn parse_grep_z(output: &str, commit: &str) -> Vec<GrepHit> {
    let prefix = format!("{commit}:");
    output
        .split('\n')
        .filter_map(|record| {
            let mut fields = record.splitn(3, '\0');
            let (path, line, text) = (fields.next()?, fields.next()?, fields.next()?);
            Some(GrepHit {
                path: path.strip_prefix(&prefix).unwrap_or(path).to_string(),
                line: line.parse().ok()?,
                text: text.to_string(),
            })
        })
        .collect()
}

// WHY: the request goes through a temporary file so no blocked stdin writer survives cancellation
// of the bounded subprocess.
pub fn read_blobs(
    jj: &JjEnv,
    ws: &Path,
    ids: &[&str],
) -> Result<std::collections::HashMap<String, Vec<u8>>, String> {
    use std::io::{Seek, Write};
    use std::process::Stdio;

    if ids.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let git_dir = git_backend_root(jj, ws)?;
    let mut request =
        tempfile::tempfile().map_err(|error| format!("git cat-file --batch request: {error}"))?;
    for id in ids {
        writeln!(request, "{id}")
            .map_err(|error| format!("git cat-file --batch request: {error}"))?;
    }
    request
        .rewind()
        .map_err(|error| format!("git cat-file --batch request: {error}"))?;
    let out = jj.command_output(
        cairn_platform::env::git()
            .args([
                "--no-replace-objects",
                "--git-dir",
                &git_dir,
                "cat-file",
                "--batch",
            ])
            .stdin(Stdio::from(request)),
        JJ_DEFAULT_TIMEOUT,
        "git cat-file --batch",
    )?;
    if !out.status.success() {
        return Err(format!(
            "git cat-file --batch failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(parse_cat_file_batch(&out.stdout))
}

pub(crate) fn parse_cat_file_batch(output: &[u8]) -> std::collections::HashMap<String, Vec<u8>> {
    let mut blobs = std::collections::HashMap::new();
    let mut cursor = 0usize;
    while cursor < output.len() {
        let Some(newline) = output[cursor..].iter().position(|byte| *byte == b'\n') else {
            break;
        };
        let header = String::from_utf8_lossy(&output[cursor..cursor + newline]).to_string();
        cursor += newline + 1;
        let mut fields = header.split_whitespace();
        let (Some(oid), Some(kind), Some(size)) = (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        let Ok(size) = size.parse::<usize>() else {
            break;
        };
        if cursor + size > output.len() {
            break;
        }
        if kind == "blob" {
            blobs.insert(oid.to_string(), output[cursor..cursor + size].to_vec());
        }
        cursor += size + 1;
    }
    blobs
}

pub(crate) fn parse_ls_tree(output: &str) -> Vec<(String, String)> {
    let mut entries: Vec<(String, String)> = output
        .split('\0')
        .filter(|record| !record.is_empty())
        .filter_map(|record| {
            let (meta, path) = record.split_once('\t')?;
            let object = meta.split_whitespace().nth(2)?;
            Some((path.to_string(), object.to_string()))
        })
        .collect();
    entries.sort();
    entries
}

#[cfg(test)]
mod named_path_tests {
    use super::*;

    fn git(repo: &Path, args: &[&str]) -> String {
        let output = cairn_platform::env::git()
            .current_dir(repo)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    #[test]
    fn immutable_subtree_reads_only_its_committed_regular_files() {
        let repo = tempfile::tempdir().unwrap();
        let repo = repo.path();
        git(repo, &["init", "-b", "main"]);
        std::fs::create_dir_all(repo.join("library/nested")).unwrap();
        std::fs::write(repo.join("library/nested/run"), b"script").unwrap();
        std::fs::write(repo.join("library/settings"), b"settings").unwrap();
        std::fs::write(repo.join("outside"), b"not part of the library").unwrap();
        git(repo, &["add", "."]);
        git(repo, &["update-index", "--chmod=+x", "library/nested/run"]);
        let commit = |message| {
            git(
                repo,
                &[
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.com",
                    "-c",
                    "commit.gpgsign=false",
                    "commit",
                    "-m",
                    message,
                ],
            );
            git(repo, &["rev-parse", "HEAD"])
        };
        let first = commit("library");
        let tree = git(repo, &["rev-parse", "HEAD:library"]);
        std::fs::write(repo.join("outside"), b"unrelated edit").unwrap();
        git(repo, &["add", "outside"]);
        let second = commit("unrelated");
        std::fs::write(repo.join("library/settings"), b"uncommitted").unwrap();

        let reader = ObjectReader::open(repo).unwrap();
        for commit in [&first, &second] {
            assert_eq!(
                reader.commit_subtree_id(commit, "library").unwrap(),
                Some(tree.clone())
            );
        }
        let mut files = reader.read_subtree_files(&tree).unwrap();
        files.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(
            files,
            vec![
                SubtreeFile {
                    path: "nested/run".to_owned(),
                    data: b"script".to_vec(),
                    executable: true,
                },
                SubtreeFile {
                    path: "settings".to_owned(),
                    data: b"settings".to_vec(),
                    executable: false,
                },
            ]
        );
        assert_eq!(reader.commit_subtree_id(&second, "absent").unwrap(), None);
        for path in [
            "",
            "/library",
            "library/..",
            "library//nested",
            r"library\nested",
            "C:library",
        ] {
            assert!(reader.commit_subtree_id(&second, path).is_err(), "{path:?}");
        }
        assert!(reader.commit_subtree_id(&second, "outside").is_err());
        assert!(reader.commit_subtree_id("HEAD", "library").is_err());
        assert!(reader.read_subtree_files(&second).is_err());

        let blob = git(repo, &["rev-parse", "HEAD:library/settings"]);
        std::fs::remove_file(repo.join(".git/objects").join(&blob[..2]).join(&blob[2..])).unwrap();
        let reader = ObjectReader::open(repo).unwrap();
        assert!(reader.read_supported_subtree(&tree, |_| true).is_err());
        let (mut paths, unsupported) = reader.list_supported_subtree(&tree, |_| true).unwrap();
        paths.sort();
        assert_eq!(paths, ["nested/run", "settings"]);
        assert!(unsupported.is_empty());
    }

    #[test]
    fn immutable_subtree_rejects_special_entries() {
        let repo = tempfile::tempdir().unwrap();
        let repo = repo.path();
        git(repo, &["init", "-b", "main"]);
        std::fs::write(repo.join("target"), b"outside").unwrap();
        let blob = git(repo, &["hash-object", "-w", "target"]);
        for (mode, id, kind, reported) in [
            ("120000", blob.as_str(), "Link", UnsupportedKind::Link),
            (
                "160000",
                "1111111111111111111111111111111111111111",
                "Commit",
                UnsupportedKind::Submodule,
            ),
        ] {
            git(
                repo,
                &[
                    "update-index",
                    "--add",
                    "--cacheinfo",
                    &format!("{mode},{id},special"),
                ],
            );
            let tree = git(repo, &["write-tree"]);
            let reader = ObjectReader::open(repo).unwrap();
            assert_eq!(
                reader.read_subtree_files(&tree).unwrap_err(),
                format!("unsupported {kind} entry at \"special\"")
            );
            assert_eq!(
                reader.read_supported_subtree(&tree, |_| true).unwrap(),
                Subtree {
                    files: Vec::new(),
                    unsupported: vec![UnsupportedEntry {
                        path: "special".into(),
                        kind: reported,
                    }],
                }
            );
            assert_eq!(
                reader
                    .read_supported_subtree(&tree, |name| name != "special")
                    .unwrap(),
                Subtree::default()
            );
        }
    }

    #[test]
    fn named_paths_distinguish_absence_and_invalid_commit_and_honor_jj_backend() {
        let ancestor = tempfile::tempdir().unwrap();
        git(ancestor.path(), &["init", "-b", "main"]);
        let backend = tempfile::tempdir().unwrap();
        git(backend.path(), &["init", "-b", "main"]);
        std::fs::create_dir(backend.path().join("nested")).unwrap();
        std::fs::write(backend.path().join("nested/policy"), b"committed").unwrap();
        git(backend.path(), &["add", "."]);
        git(
            backend.path(),
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.com",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-m",
                "fixture",
            ],
        );
        let commit = git(backend.path(), &["rev-parse", "HEAD"]);
        let blob = git(backend.path(), &["rev-parse", "HEAD:nested/policy"]);
        let workspace = ancestor.path().join("store");
        let store = workspace.join(".jj/repo/store");
        std::fs::create_dir_all(&store).unwrap();
        std::fs::write(
            store.join("git_target"),
            backend.path().join(".git").to_str().unwrap(),
        )
        .unwrap();

        std::fs::write(backend.path().join("replacement"), b"replacement").unwrap();
        let replacement = git(backend.path(), &["hash-object", "-w", "replacement"]);
        git(backend.path(), &["replace", &blob, &replacement]);
        assert_eq!(
            git(backend.path(), &["cat-file", "blob", &blob]),
            "replacement"
        );
        let jj = JjEnv::resolve("", ancestor.path());
        for repo in [backend.path(), workspace.as_path()] {
            assert_eq!(
                read_blobs(&jj, repo, &[&blob]).unwrap()[&blob],
                b"committed"
            );
            let objects = ObjectReader::open(repo).unwrap();
            let corrupt = gix::Tree::from_data(
                gix::ObjectId::from_hex(blob.as_bytes()).unwrap(),
                b"invalid tree".to_vec(),
                &objects.repo,
            );
            assert!(named_blob_entry(&corrupt, "absent", false).is_err());
            assert_eq!(
                objects
                    .named_path_blob_ids(&commit, &["nested/policy", "absent"])
                    .unwrap(),
                vec![Some(blob.clone()), None]
            );
            assert_eq!(
                objects.read_commit_file(&commit, "nested/policy").unwrap(),
                Some(b"committed".to_vec())
            );
            assert_eq!(objects.read_commit_file(&commit, "absent").unwrap(), None);
            assert!(objects
                .named_path_blob_ids(&"f".repeat(40), &["absent"])
                .is_err());
            assert!(objects.read_commit_file("HEAD", "absent").is_err());
            assert!(objects.named_path_blob_ids(&blob, &["absent"]).is_err());
            assert!(objects.read_commit_file(&commit, "nested").is_err());
        }
        std::fs::write(store.join("git_target"), "missing-backend").unwrap();
        assert!(ObjectReader::open(&workspace).is_err());
    }
}
