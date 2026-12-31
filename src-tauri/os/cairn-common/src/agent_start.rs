use std::path::{Path, PathBuf};
use std::sync::Mutex;

// WHY: Claude and Codex run unconfined and run git where they start, and git runs programs that a
// repository's settings name, so they start where no agent can write.
pub const AGENT_START_DIR: &str = "agent-start";

const START_FOLDER: &str = "empty";

pub const SHOWN_AS: &str = "agent-start/empty";

enum Entry {
    Folder,
    File(&'static str),
}

// WHY: the .git ends git's walk here. Without one, git and both programs look in the Cairn home and
// the account's home above it, and a Cairn home is often a repository itself.
const LAYOUT: [(&str, Entry); 7] = [
    ("", Entry::Folder),
    (".git", Entry::Folder),
    (".git/HEAD", Entry::File("ref: refs/heads/main\n")),
    (
        ".git/config",
        Entry::File("[core]\n\trepositoryformatversion = 0\n\tbare = false\n"),
    ),
    (".git/objects", Entry::Folder),
    (".git/refs", Entry::Folder),
    (".git/refs/heads", Entry::Folder),
];

static REBUILT: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

#[cfg(not(any(test, feature = "test-utils")))]
pub(crate) fn home() -> PathBuf {
    crate::paths::cairn_home()
}

// WHY: test processes running at once share one sealed home, and each rebuilds the folder at its
// first use.
#[cfg(any(test, feature = "test-utils"))]
pub(crate) fn home() -> PathBuf {
    static HOME: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    #[cfg(unix)]
    extern "C" fn remove_home() {
        if let Some(home) = HOME.get() {
            let _ = remove(home);
        }
    }
    HOME.get_or_init(|| {
        #[cfg(unix)]
        // SAFETY: `remove_home` is a plain `extern "C" fn()` that touches only a `OnceLock`.
        unsafe {
            libc::atexit(remove_home);
        }
        std::env::temp_dir().join(format!("cairn-test-agent-start-{}", uuid::Uuid::new_v4()))
    })
    .clone()
}

// WHY: the folder is read-only, which stops an ordinary recursive delete of the home around it.
pub fn allow_removal(home: &Path) {
    if let Err(error) = remove(&home.join(AGENT_START_DIR)) {
        log::warn!("could not remove the agents' start folder: {error}");
    }
}

pub fn folder() -> PathBuf {
    folder_in(&home())
}

fn folder_in(home: &Path) -> PathBuf {
    home.join(AGENT_START_DIR).join(START_FOLDER)
}

pub fn is_folder(path: &Path) -> bool {
    let folder = folder();
    path == folder
        || path
            .canonicalize()
            .is_ok_and(|path| folder.canonicalize().is_ok_and(|folder| path == folder))
}

pub fn ready() -> Result<String, String> {
    ready_in(&home())?
        .into_os_string()
        .into_string()
        .map_err(|_| "Claude and Codex need a start folder with a UTF-8 path".to_string())
}

// WHY: whatever a process finds at its first use may have been put there by an agent before the
// folder was protected, so it is replaced unread. Later, sessions are running in it.
fn ready_in(home: &Path) -> Result<PathBuf, String> {
    let root = home.join(AGENT_START_DIR);
    let mut rebuilt = REBUILT
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if rebuilt.contains(&root) {
        verify(&root).map_err(|difference| {
            format!(
                "Claude and Codex were not started: {difference}. Cairn made this folder and \
                 nothing should change it. Restarting Cairn rebuilds it."
            )
        })?;
    } else {
        rebuild(home, &root)
            .map_err(|error| error.to_string())
            .and_then(|()| verify(&root))
            .map_err(|error| {
                format!(
                    "Claude and Codex were not started: Cairn could not make their start folder \
                     {}: {error}",
                    root.display()
                )
            })?;
        rebuilt.push(root);
    }
    Ok(folder_in(home))
}

fn rebuild(home: &Path, root: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(home)?;
    remove(root)?;
    create_private(root)?;
    let folder = root.join(START_FOLDER);
    for (name, entry) in &LAYOUT {
        let path = entry_path(&folder, name);
        match entry {
            Entry::Folder => create_private(&path)?,
            Entry::File(contents) => std::fs::write(&path, contents)?,
        }
    }
    for (name, entry) in LAYOUT.iter().rev() {
        set_mode(&entry_path(&folder, name), mode_of(entry))?;
    }
    Ok(())
}

fn entry_path(folder: &Path, name: &str) -> PathBuf {
    if name.is_empty() {
        folder.to_path_buf()
    } else {
        folder.join(name)
    }
}

fn remove(path: &Path) -> std::io::Result<()> {
    let metadata = match std::fs::symlink_metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        found => found?,
    };
    if !metadata.is_dir() {
        return std::fs::remove_file(path).or_else(|_| std::fs::remove_dir(path));
    }
    set_mode(path, 0o700)?;
    for entry in std::fs::read_dir(path)? {
        remove(&entry?.path())?;
    }
    std::fs::remove_dir(path)
}

fn mode_of(entry: &Entry) -> u32 {
    match entry {
        Entry::Folder => 0o500,
        Entry::File(_) => 0o400,
    }
}

fn verify(root: &Path) -> Result<(), String> {
    let folder = root.join(START_FOLDER);
    check_owned(root, true, 0o700)?;
    check_names(root, &[START_FOLDER])?;
    for (name, entry) in &LAYOUT {
        let path = entry_path(&folder, name);
        check_owned(&path, matches!(entry, Entry::Folder), mode_of(entry))?;
        match entry {
            Entry::Folder => {
                let names: Vec<&str> = LAYOUT
                    .iter()
                    .filter(|(child, _)| !child.is_empty())
                    .filter_map(|(child, _)| {
                        let (parent, leaf) = child.rsplit_once('/').unwrap_or(("", child));
                        (parent == *name).then_some(leaf)
                    })
                    .collect();
                check_names(&path, &names)?;
            }
            Entry::File(contents) => {
                let found = std::fs::read(&path)
                    .map_err(|error| format!("{} could not be read: {error}", path.display()))?;
                if found != contents.as_bytes() {
                    return Err(format!("{} has different contents", path.display()));
                }
            }
        }
    }
    Ok(())
}

fn check_names(folder: &Path, expected: &[&str]) -> Result<(), String> {
    let unreadable =
        |error: std::io::Error| format!("{} could not be listed: {error}", folder.display());
    for entry in std::fs::read_dir(folder).map_err(unreadable)? {
        let entry = entry.map_err(unreadable)?;
        if !expected.iter().any(|name| entry.file_name() == *name) {
            return Err(format!("{} should not be there", entry.path().display()));
        }
    }
    Ok(())
}

fn check_owned(path: &Path, folder: bool, mode: u32) -> Result<(), String> {
    let metadata = std::fs::symlink_metadata(path)
        .map_err(|error| format!("{} could not be read: {error}", path.display()))?;
    if (folder && !metadata.is_dir()) || (!folder && !metadata.is_file()) {
        let kind = if folder { "folder" } else { "file" };
        return Err(format!("{} is not a plain {kind}", path.display()));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        if metadata.uid() != unsafe { libc::geteuid() } {
            return Err(format!("{} belongs to another account", path.display()));
        }
        let found = metadata.mode() & 0o7777;
        if found != mode {
            return Err(format!(
                "{} has permissions {found:o}, not {mode:o}",
                path.display()
            ));
        }
    }
    #[cfg(not(unix))]
    let _ = mode;
    Ok(())
}

fn create_private(path: &Path) -> std::io::Result<()> {
    #[allow(unused_mut)]
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(path)?;
    set_mode(path, 0o700)
}

fn set_mode(path: &Path, mode: u32) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
    }
    #[cfg(not(unix))]
    {
        let _ = (path, mode);
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt as _;

    struct Home(tempfile::TempDir);

    impl Home {
        fn path(&self) -> &Path {
            self.0.path()
        }
    }

    impl Drop for Home {
        fn drop(&mut self) {
            allow_removal(self.0.path());
        }
    }

    fn home() -> Home {
        Home(tempfile::tempdir().unwrap())
    }

    #[test]
    fn a_home_can_be_deleted_once_removal_is_allowed() {
        let home = home();
        ready_in(home.path()).unwrap();
        allow_removal(home.path());
        std::fs::remove_dir_all(home.path()).unwrap();
    }

    fn restart(home: &Path) {
        REBUILT
            .lock()
            .unwrap()
            .retain(|root| *root != home.join(AGENT_START_DIR));
    }

    fn change(path: &Path, act: impl FnOnce()) {
        let parent = path.parent().unwrap();
        set_mode(parent, 0o700).unwrap();
        act();
        set_mode(parent, 0o500).unwrap();
    }

    fn refused(home: &Path, entry: &str) {
        let error = ready_in(home).unwrap_err();
        assert!(error.contains(entry), "{entry}: {error}");
        assert!(error.contains("Restarting Cairn rebuilds it"), "{error}");
    }

    #[test]
    fn whatever_was_there_before_the_first_use_is_replaced() {
        let home = home();
        let root = home.path().join(AGENT_START_DIR);
        let planted = root.join(START_FOLDER).join(".git");
        std::fs::create_dir_all(planted.join("hooks")).unwrap();
        std::fs::write(planted.join("hooks/post-checkout"), "planted").unwrap();
        std::fs::write(planted.join("config"), "[core]\n\tfsmonitor = planted\n").unwrap();

        let folder = ready_in(home.path()).unwrap();
        assert!(!folder.join(".git/hooks").exists());
        let config = std::fs::read_to_string(folder.join(".git/config")).unwrap();
        assert!(!config.contains("fsmonitor"), "{config}");
    }

    #[test]
    fn a_folder_that_already_looks_right_is_replaced_at_the_first_use() {
        let home = home();
        let folder = ready_in(home.path()).unwrap();
        let held = std::fs::File::open(folder.join(".git/config")).unwrap();
        restart(home.path());
        ready_in(home.path()).unwrap();
        assert_ne!(
            held.metadata().unwrap().ino(),
            std::fs::metadata(folder.join(".git/config")).unwrap().ino(),
            "a file opened before the restart is not the one in use"
        );
    }

    #[test]
    fn a_link_is_replaced_and_its_target_left_alone() {
        let home = home();
        let elsewhere = tempfile::tempdir().unwrap();
        std::fs::write(elsewhere.path().join("kept"), "kept").unwrap();
        std::os::unix::fs::symlink(elsewhere.path(), home.path().join(AGENT_START_DIR)).unwrap();
        let folder = ready_in(home.path()).unwrap();
        assert!(!folder
            .canonicalize()
            .unwrap()
            .starts_with(elsewhere.path().canonicalize().unwrap()));
        assert!(elsewhere.path().join("kept").exists());
    }

    #[test]
    fn a_later_change_refuses_the_launch_names_the_entry_and_disturbs_nothing() {
        let home = home();
        let folder = ready_in(home.path()).unwrap();
        let inode = std::fs::metadata(&folder).unwrap().ino();
        ready_in(home.path()).unwrap();
        assert_eq!(std::fs::metadata(&folder).unwrap().ino(), inode);

        let extra = folder.join(".git/hooks");
        change(&extra, || std::fs::create_dir(&extra).unwrap());
        refused(home.path(), ".git/hooks");
        change(&extra, || std::fs::remove_dir(&extra).unwrap());
        ready_in(home.path()).unwrap();

        let config = folder.join(".git/config");
        let original = std::fs::read(&config).unwrap();
        set_mode(&config, 0o600).unwrap();
        refused(home.path(), ".git/config");
        std::fs::write(&config, "[core]\n\tfsmonitor = planted\n").unwrap();
        set_mode(&config, 0o400).unwrap();
        refused(home.path(), ".git/config");
        set_mode(&config, 0o600).unwrap();
        std::fs::write(&config, original).unwrap();
        set_mode(&config, 0o400).unwrap();
        ready_in(home.path()).unwrap();

        let head = folder.join(".git/HEAD");
        change(&head, || {
            std::fs::remove_file(&head).unwrap();
            std::os::unix::fs::symlink("/etc/hosts", &head).unwrap();
        });
        refused(home.path(), ".git/HEAD");
        assert_eq!(std::fs::metadata(&folder).unwrap().ino(), inode);

        restart(home.path());
        ready_in(home.path()).unwrap();
    }

    #[test]
    fn git_running_in_the_folder_finds_its_own_repository_and_changes_nothing() {
        let home = home();
        let git = |dir: &Path, args: &[&str]| {
            crate::spawn::command("git")
                .args(args)
                .current_dir(dir)
                .env_remove("GIT_DIR")
                .output()
                .unwrap()
        };
        assert!(git(home.path(), &["init", "-q", "-b", "main"])
            .status
            .success());
        let folder = ready_in(home.path()).unwrap();
        let found = git(&folder, &["rev-parse", "--absolute-git-dir"]);
        assert_eq!(
            Path::new(String::from_utf8_lossy(&found.stdout).trim())
                .canonicalize()
                .unwrap(),
            folder.join(".git").canonicalize().unwrap()
        );
        for args in [
            &["status", "--porcelain=v2", "--branch"][..],
            &["--no-optional-locks", "log", "--oneline", "-n", "5"],
            &["config", "--local", "--includes", "-z", "--list"],
            &["config", "--worktree", "--includes", "-z", "--list"],
            &["remote", "get-url", "origin"],
            &["worktree", "list", "--porcelain"],
            &["ls-files", "-z"],
            &["gc", "--auto"],
        ] {
            git(&folder, args);
            ready_in(home.path()).unwrap_or_else(|error| panic!("{args:?}: {error}"));
        }
    }

    #[test]
    fn a_home_that_cannot_hold_the_folder_refuses_the_launch() {
        let home = home();
        let blocked = home.path().join("file");
        std::fs::write(&blocked, "").unwrap();
        let error = ready_in(&blocked).unwrap_err();
        assert!(
            error.contains("could not make their start folder"),
            "{error}"
        );
    }
}
