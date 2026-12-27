use std::fs;
use std::path::Path;

use gix::bstr::BString;
use gix::objs::tree::{Entry, EntryKind};
use gix::ObjectId;

pub const INITIAL_COMMIT_NAME: &str = "Cairn";
pub const INITIAL_COMMIT_EMAIL: &str = "cairn@local.invalid";
const INITIAL_COMMIT_MESSAGE: &str = "Initial commit";

pub fn ensure_repository(path: &Path) -> Result<(), String> {
    if path.join(".git").exists() {
        return Ok(());
    }
    // WHY: gix's template points HEAD at `refs/heads/main` whatever `init.defaultBranch` says.
    gix::ThreadSafeRepository::init(
        path,
        gix::create::Kind::WithWorktree,
        gix::create::Options::default(),
    )
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub fn ignored_untracked_paths<'a>(
    checkout: &Path,
    candidates: impl IntoIterator<Item = (&'a Path, bool)>,
) -> Result<Vec<&'a Path>, String> {
    let mut candidates = candidates.into_iter().peekable();
    if candidates.peek().is_none() {
        return Ok(Vec::new());
    }
    let repo = gix::open(checkout).map_err(|error| format!("open checkout: {error}"))?;
    let root = repo
        .workdir()
        .ok_or_else(|| format!("{} has no working tree", checkout.display()))?;
    let index = repo
        .index_or_empty()
        .map_err(|error| format!("read the index: {error}"))?;
    let mut excludes = repo
        .excludes(
            &index,
            None,
            gix::worktree::stack::state::ignore::Source::WorktreeThenIdMappingIfNotSkipped,
        )
        .map_err(|error| format!("read ignore rules: {error}"))?;
    let mut head = None;
    let mut ignored = Vec::new();

    for (path, is_dir) in candidates {
        if !is_candidate_path(root, path, is_dir)? {
            continue;
        }
        let relative: std::path::PathBuf = path.components().collect();
        let mut key =
            gix::path::to_unix_separators_on_windows(gix::path::into_bstr(relative.as_path()));
        if index.entry_index_by_path(key.as_ref()).is_ok()
            || key
                .iter()
                .enumerate()
                .filter(|(_, byte)| **byte == b'/')
                .any(|(slash, _)| {
                    let prefix = gix::bstr::BStr::new(&key[..slash]);
                    index.entry_index_by_path(prefix).is_ok()
                        || (index.is_sparse()
                            && index
                                .entry_index_by_path(gix::bstr::BStr::new(&key[..=slash]))
                                .is_ok())
                })
        {
            continue;
        }
        if is_dir {
            key.to_mut().push(b'/');
            if index.prefixed_entries(key.as_ref()).is_some() {
                continue;
            }
        }
        let mode = if is_dir {
            gix::index::entry::Mode::DIR
        } else {
            gix::index::entry::Mode::FILE
        };
        if !excludes
            .at_path(&relative, Some(mode))
            .map_err(|error| format!("match ignore rules for {}: {error}", path.display()))?
            .is_excluded()
        {
            continue;
        }

        let tree = match &head {
            Some(tree) => tree,
            None => head.insert(
                repo.head_tree_id_or_empty()
                    .map_err(|error| format!("read HEAD tree ID: {error}"))?
                    .object()
                    .map_err(|error| format!("read HEAD tree object: {error}"))?
                    .try_into_tree()
                    .map_err(|error| format!("read HEAD tree: {error}"))?,
            ),
        };
        if tree
            .lookup_entry_by_path(&relative)
            .map_err(|error| format!("read HEAD path {}: {error}", path.display()))?
            .is_none()
        {
            ignored.push(path);
        }
    }
    Ok(ignored)
}

fn is_candidate_path(root: &Path, path: &Path, is_dir: bool) -> Result<bool, String> {
    let mut components = path.components().peekable();
    if components.peek().is_none()
        || path.components().any(|component| {
            !matches!(component, std::path::Component::Normal(name) if !name.eq_ignore_ascii_case(".git"))
        })
    {
        return Err(format!("invalid repository-relative path: {}", path.display()));
    }
    ensure_plain_ignore_file(root)?;
    let mut absolute = root.to_path_buf();
    while let Some(component) = components.next() {
        absolute.push(component);
        let directory = components.peek().is_some() || is_dir;
        let Some(kind) = path_type(&absolute)? else {
            return Ok(false);
        };
        if directory {
            if !kind.is_dir() {
                return Ok(false);
            }
            ensure_plain_ignore_file(&absolute)?;
        } else if !kind.is_file() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn ensure_plain_ignore_file(directory: &Path) -> Result<(), String> {
    let ignore = directory.join(".gitignore");
    // WHY: gix follows a worktree .gitignore symlink when it has no index mapping.
    if path_type(&ignore)?.is_some_and(|kind| !kind.is_file() && !kind.is_dir()) {
        return Err(format!(
            "refuse non-regular ignore file {}",
            ignore.display()
        ));
    }
    Ok(())
}

fn path_type(path: &Path) -> Result<Option<fs::FileType>, String> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata.file_type())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("inspect {}: {error}", path.display())),
    }
}

pub fn ensure_initial_commit(path: &Path) -> Result<(), String> {
    let repo = gix::open(path).map_err(|error| error.to_string())?;
    let head = repo.head().map_err(|error| error.to_string())?;
    if !head.is_unborn() {
        return Ok(());
    }
    let workdir = repo
        .workdir()
        .ok_or_else(|| format!("{} has no working tree", path.display()))?
        .to_path_buf();

    let staged = if repo.index_path().exists() {
        repo.open_index()
            .map_err(|error| format!("read the index: {error}"))?
            .into()
    } else {
        gix::index::State::new(repo.object_hash())
    };
    let tracked = Tracked::from_index(&staged);
    let mut excludes = repo
        .excludes(
            &staged,
            None,
            gix::worktree::stack::state::ignore::Source::WorktreeThenIdMappingIfNotSkipped,
        )
        .map_err(|error| format!("read ignore rules: {error}"))?;
    let (mut filters, _) = repo
        .filter_pipeline(None)
        .map_err(|error| format!("read attributes: {error}"))?;
    let mut walk = Walk {
        repo: &repo,
        excludes: &mut excludes,
        filters: &mut filters,
        staged: &staged,
        tracked: &tracked,
        root: &workdir,
    };
    let tree = match walk.directory(Path::new(""))? {
        Some(tree) => tree,
        None => repo
            .write_object(gix::objs::Tree::empty())
            .map_err(|error| format!("write the empty tree: {error}"))?
            .detach(),
    };

    let mut index = repo
        .index_from_tree(&tree)
        .map_err(|error| format!("build the index: {error}"))?;
    index
        .write(gix::index::write::Options::default())
        .map_err(|error| format!("write the index: {error}"))?;

    write_initial_commit(&repo, tree)
}

pub(crate) fn ensure_empty_initial_commit(path: &Path, branch: &str) -> Result<(), String> {
    let repo = gix::open(path).map_err(|error| error.to_string())?;
    let head = repo.head().map_err(|error| error.to_string())?;
    if !head.is_unborn() {
        return Ok(());
    }
    let expected = format!("refs/heads/{branch}");
    if !head
        .referent_name()
        .is_some_and(|name| name.as_bstr() == expected.as_str())
    {
        return Err(format!("unborn HEAD does not point to {expected}"));
    }
    let tree = repo
        .write_object(gix::objs::Tree::empty())
        .map_err(|error| format!("write the empty tree: {error}"))?
        .detach();
    write_initial_commit(&repo, tree)
}

fn write_initial_commit(repo: &gix::Repository, tree: ObjectId) -> Result<(), String> {
    let signature = gix::actor::Signature {
        name: INITIAL_COMMIT_NAME.into(),
        email: INITIAL_COMMIT_EMAIL.into(),
        time: gix::date::Time::now_local_or_utc(),
    };
    let mut committer_time = gix::date::parse::TimeBuf::default();
    let mut author_time = gix::date::parse::TimeBuf::default();
    repo.commit_as(
        signature.to_ref(&mut committer_time),
        signature.to_ref(&mut author_time),
        "HEAD",
        INITIAL_COMMIT_MESSAGE,
        tree,
        None::<ObjectId>,
    )
    .map_err(|error| format!("write the initial commit: {error}"))?;
    Ok(())
}

struct Tracked {
    paths: std::collections::HashSet<BString>,
    directories: std::collections::HashSet<BString>,
    submodules: std::collections::HashMap<BString, ObjectId>,
}

impl Tracked {
    fn from_index(index: &gix::index::State) -> Self {
        let mut tracked = Tracked {
            paths: Default::default(),
            directories: Default::default(),
            submodules: Default::default(),
        };
        for entry in index.entries() {
            let path = entry.path(index).to_owned();
            let mut parent = path.as_slice();
            while let Some(slash) = parent.iter().rposition(|byte| *byte == b'/') {
                parent = &parent[..slash];
                tracked.directories.insert(parent.into());
            }
            if entry.mode == gix::index::entry::Mode::COMMIT {
                tracked.submodules.insert(path.clone(), entry.id);
            }
            tracked.paths.insert(path);
        }
        tracked
    }
}

struct Walk<'a, 'repo> {
    repo: &'repo gix::Repository,
    excludes: &'a mut gix::AttributeStack<'repo>,
    filters: &'a mut gix::filter::Pipeline<'repo>,
    staged: &'a gix::index::State,
    tracked: &'a Tracked,
    root: &'a Path,
}

impl Walk<'_, '_> {
    fn excluded(
        &mut self,
        child: &Path,
        key: &BString,
        mode: gix::index::entry::Mode,
    ) -> Result<bool, String> {
        let staged = if mode == gix::index::entry::Mode::DIR {
            self.tracked.directories.contains(key)
        } else {
            self.tracked.paths.contains(key)
        };
        if staged {
            return Ok(false);
        }
        self.excludes
            .at_path(child, Some(mode))
            .map(|platform| platform.is_excluded())
            .map_err(|error| format!("match ignore rules for {}: {error}", child.display()))
    }

    fn directory(&mut self, relative: &Path) -> Result<Option<ObjectId>, String> {
        let (repo, root) = (self.repo, self.root);
        write_directory(self, repo, root, relative)
    }
}

fn write_directory(
    walk: &mut Walk<'_, '_>,
    repo: &gix::Repository,
    root: &Path,
    relative: &Path,
) -> Result<Option<ObjectId>, String> {
    let directory = root.join(relative);
    let listing = fs::read_dir(&directory)
        .map_err(|error| format!("read {}: {error}", directory.display()))?;
    let mut entries = Vec::new();
    for item in listing {
        let item = item.map_err(|error| format!("read {}: {error}", directory.display()))?;
        let name = item.file_name();
        if name == ".git" {
            continue;
        }
        let child = relative.join(&name);
        let absolute = root.join(&child);
        let filename: BString = gix::path::os_str_into_bstr(&name)
            .map_err(|_| format!("{} has a name that is not valid UTF-8", absolute.display()))?
            .to_owned();
        let file_type = item
            .file_type()
            .map_err(|error| format!("read {}: {error}", absolute.display()))?;
        let key: BString =
            gix::path::to_unix_separators_on_windows(gix::path::into_bstr(child.as_path()))
                .into_owned();

        if file_type.is_dir() {
            if absolute.join(".git").exists() {
                if let Some(commit) = walk.tracked.submodules.get(&key) {
                    entries.push(Entry {
                        mode: EntryKind::Commit.into(),
                        filename,
                        oid: *commit,
                    });
                }
                continue;
            }
            if walk.excluded(&child, &key, gix::index::entry::Mode::DIR)? {
                continue;
            }
            if let Some(tree) = write_directory(walk, repo, root, &child)? {
                entries.push(Entry {
                    mode: EntryKind::Tree.into(),
                    filename,
                    oid: tree,
                });
            }
        } else if file_type.is_symlink() {
            if walk.excluded(&child, &key, gix::index::entry::Mode::SYMLINK)? {
                continue;
            }
            let target = fs::read_link(&absolute)
                .map_err(|error| format!("read link {}: {error}", absolute.display()))?;
            let target = gix::path::into_bstr(target).into_owned();
            entries.push(Entry {
                mode: EntryKind::Link.into(),
                filename,
                oid: write_blob(repo, target.as_slice(), &absolute)?,
            });
        } else if file_type.is_file() {
            if walk.excluded(&child, &key, gix::index::entry::Mode::FILE)? {
                continue;
            }
            let file = fs::File::open(&absolute)
                .map_err(|error| format!("read {}: {error}", absolute.display()))?;
            let mut content = Vec::new();
            std::io::Read::read_to_end(
                &mut walk
                    .filters
                    .convert_to_git(file, &child, walk.staged)
                    .map_err(|error| format!("convert {}: {error}", absolute.display()))?,
                &mut content,
            )
            .map_err(|error| format!("read {}: {error}", absolute.display()))?;
            let kind = if is_executable(&item)? {
                EntryKind::BlobExecutable
            } else {
                EntryKind::Blob
            };
            entries.push(Entry {
                mode: kind.into(),
                filename,
                oid: write_blob(repo, &content, &absolute)?,
            });
        }
    }
    if entries.is_empty() {
        return Ok(None);
    }
    entries.sort();
    repo.write_object(&gix::objs::Tree { entries })
        .map(|id| Some(id.detach()))
        .map_err(|error| format!("write the tree for {}: {error}", directory.display()))
}

fn write_blob(repo: &gix::Repository, content: &[u8], path: &Path) -> Result<ObjectId, String> {
    repo.write_blob(content)
        .map(gix::Id::detach)
        .map_err(|error| format!("store {}: {error}", path.display()))
}

#[cfg(unix)]
fn is_executable(item: &fs::DirEntry) -> Result<bool, String> {
    use std::os::unix::fs::PermissionsExt as _;
    item.metadata()
        .map(|metadata| metadata.permissions().mode() & 0o111 != 0)
        .map_err(|error| format!("read {}: {error}", item.path().display()))
}

#[cfg(not(unix))]
fn is_executable(_: &fs::DirEntry) -> Result<bool, String> {
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ignored_candidates_respect_both_tracking_sources_and_negation() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        ensure_repository(root).unwrap();
        fs::create_dir(root.join("local")).unwrap();
        fs::write(root.join("local/deleted.md"), "committed").unwrap();
        ensure_initial_commit(root).unwrap();

        let repo = gix::open(root).unwrap();
        let mut index = repo.open_index().unwrap();
        index.remove_entries(|_, path, _| path == "local/deleted.md");
        let blob = repo.write_blob(b"staged").unwrap().detach();
        index.dangerously_push_entry(
            Default::default(),
            blob,
            gix::index::entry::Flags::empty(),
            gix::index::entry::Mode::FILE,
            "staged.md".into(),
        );
        index.sort_entries();
        index.write(Default::default()).unwrap();

        fs::write(root.join(".gitignore"), "local/\n*.md\n!visible.md\n").unwrap();
        fs::write(root.join("local/.gitignore"), "!new.md\n").unwrap();
        fs::write(root.join("local/new.md"), "ignored").unwrap();
        fs::write(root.join("staged.md"), "staged").unwrap();
        fs::write(root.join("visible.md"), "visible").unwrap();
        fs::create_dir_all(root.join(".git/info")).unwrap();
        fs::write(root.join(".git/info/exclude"), "/private\n").unwrap();
        fs::write(root.join("private"), "ignore from info").unwrap();

        let ignored = ignored_untracked_paths(
            root,
            [
                ("local", true),
                ("local/deleted.md", false),
                ("local/new.md", false),
                ("staged.md", false),
                ("visible.md", false),
                ("private", false),
                ("missing.md", false),
            ]
            .map(|(path, is_dir)| (Path::new(path), is_dir)),
        )
        .unwrap();
        assert_eq!(ignored, [Path::new("local/new.md"), Path::new("private")]);
    }

    #[test]
    fn ignored_candidates_work_before_the_first_commit() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        ensure_repository(root).unwrap();
        fs::write(root.join(".gitignore"), "local/\n").unwrap();
        fs::create_dir(root.join("local")).unwrap();
        assert_eq!(
            ignored_untracked_paths(root, [(Path::new("local"), true)]).unwrap(),
            [Path::new("local")]
        );
        assert!(ignored_untracked_paths(root, [(Path::new("../local"), true)]).is_err());
        assert!(!crate::jj::checkout_has_origin(root).unwrap());
        let config = root.join(".git/config");
        let body = fs::read_to_string(&config).unwrap();
        fs::write(
            config,
            format!("{body}\n[remote \"origin\"]\nurl = local-path\n"),
        )
        .unwrap();
        assert!(crate::jj::checkout_has_origin(root).unwrap());
    }

    #[cfg(unix)]
    #[test]
    fn ignored_candidates_never_follow_worktree_symlinks() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let outside = tempfile::tempdir().unwrap();
        ensure_repository(root).unwrap();
        fs::write(root.join(".gitignore"), "local/\n*.md\n").unwrap();
        fs::write(outside.path().join("notes.md"), "elsewhere").unwrap();
        symlink(outside.path(), root.join("local")).unwrap();
        symlink(outside.path().join("notes.md"), root.join("linked.md")).unwrap();
        assert!(ignored_untracked_paths(
            root,
            [
                (Path::new("local"), true),
                (Path::new("local/notes.md"), false),
                (Path::new("linked.md"), false),
            ],
        )
        .unwrap()
        .is_empty());

        fs::create_dir(root.join("nested")).unwrap();
        fs::write(root.join("nested/notes.md"), "local").unwrap();
        symlink(
            outside.path().join("notes.md"),
            root.join("nested/.gitignore"),
        )
        .unwrap();
        assert!(
            ignored_untracked_paths(root, [(Path::new("nested/notes.md"), false)])
                .unwrap_err()
                .contains("refuse non-regular ignore file")
        );
    }

    fn head_tree_paths(path: &Path) -> (String, Vec<String>) {
        let repo = gix::open(path).unwrap();
        let head_name = repo.head_name().unwrap().unwrap().as_bstr().to_string();
        let commit = repo.head_commit().unwrap();
        let tree = commit.tree().unwrap();
        let mut recorder = gix::traverse::tree::Recorder::default();
        tree.traverse().breadthfirst(&mut recorder).unwrap();
        let mut paths: Vec<String> = recorder
            .records
            .into_iter()
            .filter(|entry| !entry.mode.is_tree())
            .map(|entry| entry.filepath.to_string())
            .collect();
        paths.sort();
        (head_name, paths)
    }

    #[test]
    fn a_plain_folder_becomes_main_with_its_files_committed() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("notes.txt"), "hello").unwrap();
        fs::create_dir_all(dir.path().join("src/deep")).unwrap();
        fs::write(dir.path().join("src/deep/lib.rs"), "fn main() {}").unwrap();
        fs::create_dir(dir.path().join("empty")).unwrap();

        ensure_repository(dir.path()).unwrap();
        ensure_initial_commit(dir.path()).unwrap();

        let (head, paths) = head_tree_paths(dir.path());
        assert_eq!(head, "refs/heads/main");
        assert_eq!(paths, vec!["notes.txt", "src/deep/lib.rs"]);
        let repo = gix::open(dir.path()).unwrap();
        let commit = repo.head_commit().unwrap();
        assert_eq!(commit.message_raw_sloppy(), "Initial commit");
        assert_eq!(commit.author().unwrap().email, INITIAL_COMMIT_EMAIL);
        let index = repo.open_index().unwrap();
        assert_eq!(index.entries().len(), 2);
    }

    #[test]
    fn ignored_files_and_nested_repositories_stay_out() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join(".gitignore"), "*.log\nbuild/\n").unwrap();
        fs::write(dir.path().join("keep.txt"), "kept").unwrap();
        fs::write(dir.path().join("debug.log"), "noise").unwrap();
        fs::create_dir(dir.path().join("build")).unwrap();
        fs::write(dir.path().join("build/out.bin"), "artifact").unwrap();
        fs::create_dir_all(dir.path().join("vendor/.git")).unwrap();
        fs::write(dir.path().join("vendor/inner.txt"), "theirs").unwrap();

        ensure_repository(dir.path()).unwrap();
        fs::write(dir.path().join(".git/info/exclude"), "secret.env\n").unwrap();
        fs::write(dir.path().join("secret.env"), "TOKEN=1").unwrap();
        ensure_initial_commit(dir.path()).unwrap();

        let (_, paths) = head_tree_paths(dir.path());
        assert_eq!(paths, vec![".gitignore", "keep.txt"]);
    }

    #[cfg(unix)]
    #[test]
    fn executable_bits_and_symlinks_keep_their_modes() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("run.sh");
        fs::write(&script, "#!/bin/sh\n").unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        std::os::unix::fs::symlink("run.sh", dir.path().join("link")).unwrap();

        ensure_repository(dir.path()).unwrap();
        ensure_initial_commit(dir.path()).unwrap();

        let repo = gix::open(dir.path()).unwrap();
        let tree = repo.head_commit().unwrap().tree().unwrap();
        let mode = |name: &str| tree.find_entry(name).unwrap().mode().kind();
        assert_eq!(mode("run.sh"), EntryKind::BlobExecutable);
        assert_eq!(mode("link"), EntryKind::Link);
    }

    #[test]
    fn an_empty_folder_gets_an_empty_commit_and_a_second_call_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        ensure_repository(dir.path()).unwrap();
        ensure_initial_commit(dir.path()).unwrap();
        let repo = gix::open(dir.path()).unwrap();
        let first = repo.head_id().unwrap().detach();
        assert_eq!(
            repo.head_commit().unwrap().tree_id().unwrap().detach(),
            ObjectId::empty_tree(repo.object_hash())
        );

        fs::write(dir.path().join("later.txt"), "after").unwrap();
        ensure_repository(dir.path()).unwrap();
        ensure_initial_commit(dir.path()).unwrap();
        let repo = gix::open(dir.path()).unwrap();
        assert_eq!(repo.head_id().unwrap().detach(), first);
    }

    #[test]
    fn a_force_staged_ignored_file_stays_in_the_first_commit() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join(".gitignore"), "*.env\nlogs/\n").unwrap();
        fs::write(dir.path().join("keep.env"), "STAGED=1").unwrap();
        fs::write(dir.path().join("other.env"), "NOT=staged").unwrap();
        fs::create_dir(dir.path().join("logs")).unwrap();
        fs::write(dir.path().join("logs/pinned.log"), "pinned").unwrap();
        fs::write(dir.path().join("logs/noise.log"), "noise").unwrap();
        ensure_repository(dir.path()).unwrap();
        let repo = gix::open(dir.path()).unwrap();
        let blob = repo.write_blob(b"old").unwrap().detach();
        let logs = repo
            .write_object(gix::objs::Tree {
                entries: vec![Entry {
                    mode: EntryKind::Blob.into(),
                    filename: "pinned.log".into(),
                    oid: blob,
                }],
            })
            .unwrap()
            .detach();
        let mut entries = vec![
            Entry {
                mode: EntryKind::Blob.into(),
                filename: "keep.env".into(),
                oid: blob,
            },
            Entry {
                mode: EntryKind::Tree.into(),
                filename: "logs".into(),
                oid: logs,
            },
        ];
        entries.sort();
        let staged = repo
            .write_object(gix::objs::Tree { entries })
            .unwrap()
            .detach();
        repo.index_from_tree(&staged)
            .unwrap()
            .write(Default::default())
            .unwrap();

        ensure_initial_commit(dir.path()).unwrap();

        let (_, paths) = head_tree_paths(dir.path());
        assert_eq!(paths, vec![".gitignore", "keep.env", "logs/pinned.log"]);
        let repo = gix::open(dir.path()).unwrap();
        let tree = repo.head_commit().unwrap().tree().unwrap();
        let kept = tree.find_entry("keep.env").unwrap().object().unwrap();
        assert_eq!(
            kept.data, b"STAGED=1",
            "the file's current content is committed"
        );
    }

    #[test]
    fn a_failed_index_write_leaves_head_unborn_and_a_retry_completes() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("notes.txt"), "hello").unwrap();
        ensure_repository(dir.path()).unwrap();
        let lock = dir.path().join(".git/index.lock");
        fs::write(&lock, "").unwrap();

        let error = ensure_initial_commit(dir.path()).unwrap_err();
        assert!(error.contains("write the index"), "{error}");
        let repo = gix::open(dir.path()).unwrap();
        assert!(repo.head().unwrap().is_unborn());

        fs::remove_file(&lock).unwrap();
        ensure_initial_commit(dir.path()).unwrap();
        let (head, paths) = head_tree_paths(dir.path());
        assert_eq!(head, "refs/heads/main");
        assert_eq!(paths, vec!["notes.txt"]);
        let repo = gix::open(dir.path()).unwrap();
        let index = repo.open_index().unwrap();
        let indexed: Vec<_> = index
            .entries()
            .iter()
            .map(|entry| entry.path(&index).to_string())
            .collect();
        assert_eq!(indexed, vec!["notes.txt"]);
    }

    #[test]
    fn attributes_normalize_line_endings_as_git_would_stage_them() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join(".gitattributes"), "*.txt text eol=lf\n").unwrap();
        fs::write(dir.path().join("notes.txt"), "one\r\ntwo\r\n").unwrap();
        fs::write(dir.path().join("raw.bin"), "one\r\n").unwrap();
        ensure_repository(dir.path()).unwrap();
        ensure_initial_commit(dir.path()).unwrap();

        let repo = gix::open(dir.path()).unwrap();
        let tree = repo.head_commit().unwrap().tree().unwrap();
        let blob = |name: &str| {
            tree.find_entry(name)
                .unwrap()
                .object()
                .unwrap()
                .data
                .clone()
        };
        assert_eq!(blob("notes.txt"), b"one\ntwo\n");
        assert_eq!(blob("raw.bin"), b"one\r\n", "no attribute, no conversion");
    }

    #[test]
    fn git_reads_the_repository_as_clean() {
        let Ok(git) = cairn_platform::env::find_binary("git") else {
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join(".gitignore"), "*.log\n").unwrap();
        fs::write(dir.path().join("a.txt"), "a").unwrap();
        fs::write(dir.path().join("b.log"), "b").unwrap();
        fs::create_dir(dir.path().join("dir")).unwrap();
        fs::write(dir.path().join("dir/c.txt"), "c").unwrap();
        fs::write(dir.path().join(".gitattributes"), "*.md text eol=lf\n").unwrap();
        fs::write(dir.path().join("crlf.md"), "one\r\ntwo\r\n").unwrap();
        ensure_repository(dir.path()).unwrap();
        ensure_initial_commit(dir.path()).unwrap();

        let git = |args: &[&str]| {
            let output = std::process::Command::new(&git)
                .args(args)
                .current_dir(dir.path())
                .output()
                .unwrap();
            assert!(output.status.success(), "git {args:?}: {output:?}");
            String::from_utf8(output.stdout).unwrap()
        };
        assert_eq!(git(&["status", "--porcelain"]), "");
        git(&["add", "-A"]);
        assert_eq!(git(&["diff", "--cached", "--name-only"]), "");
        assert_eq!(git(&["rev-list", "--count", "HEAD"]).trim(), "1");
        assert_eq!(git(&["symbolic-ref", "HEAD"]).trim(), "refs/heads/main");
        git(&["fsck", "--strict"]);
    }
}
