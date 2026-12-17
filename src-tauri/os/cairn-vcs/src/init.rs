//! Making a plain folder a Git repository with a first commit, in process.
//!
//! Project creation must not need the Git CLI: a fresh machine may have none,
//! and on macOS `/usr/bin/git` is a shim that only offers to install the
//! developer tools. Everything here runs through gix and spawns nothing.

use std::fs;
use std::path::Path;

use gix::bstr::BString;
use gix::objs::tree::{Entry, EntryKind};
use gix::ObjectId;

/// The identity on a project's first commit, as author and committer.
pub const INITIAL_COMMIT_NAME: &str = "Cairn";
pub const INITIAL_COMMIT_EMAIL: &str = "cairn@local.invalid";
const INITIAL_COMMIT_MESSAGE: &str = "Initial commit";

/// Make `path` a Git repository with `HEAD` on an unborn `main`, unless
/// `path/.git` already exists. Only `path` itself is inspected, never its
/// parents: a folder inside another repository is still its own repository.
pub fn ensure_repository(path: &Path) -> Result<(), String> {
    if path.join(".git").exists() {
        return Ok(());
    }
    // gix's template points HEAD at `refs/heads/main` regardless of any
    // `init.defaultBranch` setting, which is the branch a project starts on.
    gix::ThreadSafeRepository::init(
        path,
        gix::create::Kind::WithWorktree,
        gix::create::Options::default(),
    )
    .map(|_| ())
    .map_err(|error| error.to_string())
}

/// Give the repository at `path` its first commit when `HEAD` is unborn, as
/// `git add -A && git commit --allow-empty` would: every file not excluded by
/// `.gitignore`, `.git/info/exclude` or the global excludes file, with nested
/// repositories left out. What an existing index already tracks stays in, even
/// when ignored (a force-staged file), and a nested repository staged as a
/// submodule keeps its recorded commit. An empty folder still gets a commit.
///
/// The index is written before `HEAD` moves, so a failure at either step
/// leaves `HEAD` unborn and a retry redoes the whole of it; `HEAD` never
/// resolves to a commit the index disagrees with. A `HEAD` that already
/// resolves is left alone.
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
    // `.gitattributes` and `core.autocrlf` decide how a file is stored, so a
    // CRLF file Git would normalize is committed as Git would stage it.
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

/// What an existing index already stages, which `git add -A` keeps whatever
/// the ignore rules say.
struct Tracked {
    paths: std::collections::HashSet<BString>,
    /// Every directory above a staged path, so an ignored directory holding
    /// one is still walked.
    directories: std::collections::HashSet<BString>,
    /// Nested repositories staged as submodules, with their recorded commits.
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
    /// Whether `child` stays out: ignored and not already staged.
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

    /// Write the tree for `relative`, returning `None` when nothing in it is
    /// tracked, since Git records no empty directories.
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
            // A nested repository is its own project's history, not this one's,
            // unless the index already records it as a submodule.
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
        // Sockets, FIFOs and devices are not content Git tracks.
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
        // Stage the ignored files the way `git add -f` would, then edit one.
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

    /// What a person does next with the repository must agree with it: Git
    /// sees a clean tree on `main` with one commit. Runs only where Git is.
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
        // Re-staging everything, as Git would, changes nothing.
        git(&["add", "-A"]);
        assert_eq!(git(&["diff", "--cached", "--name-only"]), "");
        assert_eq!(git(&["rev-list", "--count", "HEAD"]).trim(), "1");
        assert_eq!(git(&["symbolic-ref", "HEAD"]).trim(), "refs/heads/main");
        git(&["fsck", "--strict"]);
    }
}
