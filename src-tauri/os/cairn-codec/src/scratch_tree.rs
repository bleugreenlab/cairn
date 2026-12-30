use cairn_common::git_command::GitCommand;
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

pub const EMPTY_TREE: &str = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";

pub const SCRATCH_GIT_CONFIG: [&str; 10] = [
    "-c",
    "core.autocrlf=false",
    "-c",
    "core.safecrlf=false",
    "-c",
    "commit.gpgSign=false",
    "-c",
    "i18n.commitEncoding=UTF-8",
    "-c",
    "gc.auto=0",
];

pub const SCRATCH_COMMIT_ENV: [(&str, &str); 6] = [
    ("GIT_AUTHOR_NAME", "Cairn node scratch"),
    ("GIT_AUTHOR_EMAIL", "scratch@cairn.invalid"),
    ("GIT_AUTHOR_DATE", "@1000000000 +0000"),
    ("GIT_COMMITTER_NAME", "Cairn node scratch"),
    ("GIT_COMMITTER_EMAIL", "scratch@cairn.invalid"),
    ("GIT_COMMITTER_DATE", "@1000000000 +0000"),
];

const SCRATCH_COMMIT_MESSAGE: &str = "node scratch";

const PRIVATE_LINE: &str = "private ";

pub const SYMLINK_MODE: u32 = 0o120000;

pub fn is_private(permissions: u32) -> bool {
    permissions & 0o004 == 0
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TreeFile {
    pub path: Vec<u8>,
    pub mode: u32,
    pub oid: String,
    pub size: u64,
    pub private: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TreeChange {
    pub path: Vec<u8>,
    pub old: Option<(u32, String)>,
    pub new: Option<(u32, String)>,
}

struct Registration {
    token: u64,
    index: PathBuf,
    pid: Option<u32>,
}

static LIVE_CHILDREN: Mutex<Vec<Registration>> = Mutex::new(Vec::new());
static NEXT_REGISTRATION: AtomicU64 = AtomicU64::new(0);

fn live_registry() -> MutexGuard<'static, Vec<Registration>> {
    LIVE_CHILDREN.lock().unwrap_or_else(PoisonError::into_inner)
}

pub fn live_children(index: &Path) -> Vec<Option<u32>> {
    live_registry()
        .iter()
        .filter(|registration| registration.index == index)
        .map(|registration| registration.pid)
        .collect()
}

pub struct LiveChild {
    token: u64,
}

impl LiveChild {
    pub fn register(index: &Path) -> Self {
        let token = NEXT_REGISTRATION.fetch_add(1, Ordering::Relaxed);
        live_registry().push(Registration {
            token,
            index: index.to_path_buf(),
            pid: None,
        });
        Self { token }
    }

    fn spawned(&self, pid: u32) {
        if let Some(registration) = live_registry()
            .iter_mut()
            .find(|registration| registration.token == self.token)
        {
            registration.pid = Some(pid);
        }
    }
}

impl Drop for LiveChild {
    fn drop(&mut self) {
        live_registry().retain(|registration| registration.token != self.token);
    }
}

// WHY: The child must be reaped before field drop unregisters its index, so recovery cannot mistake its lock for residue.
struct Running {
    child: Child,
    reaped: bool,
    _live: Option<LiveChild>,
}

impl Drop for Running {
    fn drop(&mut self) {
        if !self.reaped {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

#[derive(Clone, Debug)]
pub struct ScratchRepo {
    git_dir: PathBuf,
    work_tree: Option<PathBuf>,
    index: Option<PathBuf>,
}

impl ScratchRepo {
    pub fn bare(git_dir: impl Into<PathBuf>) -> Self {
        Self {
            git_dir: git_dir.into(),
            work_tree: None,
            index: None,
        }
    }

    pub fn with_work_tree(
        git_dir: impl Into<PathBuf>,
        work_tree: impl Into<PathBuf>,
        index: impl Into<PathBuf>,
    ) -> Self {
        Self {
            git_dir: git_dir.into(),
            work_tree: Some(work_tree.into()),
            index: Some(index.into()),
        }
    }

    pub fn git_dir(&self) -> &Path {
        &self.git_dir
    }

    pub fn index(&self) -> Option<&Path> {
        self.index.as_deref()
    }

    pub fn objects_dir(&self) -> PathBuf {
        self.git_dir.join("objects")
    }

    pub fn ensure(&self) -> Result<(), String> {
        if self.is_initialized() {
            return Ok(());
        }
        let parent = self
            .git_dir
            .parent()
            .ok_or_else(|| format!("{} has no parent directory", self.git_dir.display()))?;
        std::fs::create_dir_all(parent)
            .map_err(|error| format!("create {}: {error}", parent.display()))?;
        let staging = tempfile::Builder::new()
            .prefix(".init-")
            .tempdir_in(parent)
            .map_err(|error| format!("stage a store in {}: {error}", parent.display()))?;
        let staged = staging.path().join("store.git");
        // host-default-branch: HEAD only marks a finished create and is never resolved to a branch.
        let output = cairn_common::git_command::git()
            .args(["init", "--bare", "--quiet"])
            .arg(&staged)
            .stdin(Stdio::null())
            .output()
            .map_err(|error| format!("spawn git init: {error}"))?;
        if !output.status.success() {
            return Err(format!(
                "git init {}: {}",
                staged.display(),
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        let staged_repo = ScratchRepo::bare(&staged);
        staged_repo.run(["config", "gc.auto", "0"], None)?;
        staged_repo.run(["config", "core.logAllRefUpdates", "false"], None)?;
        // WHY: Stores are initialized off-path, so a target without HEAD cannot be an in-flight initialization.
        if self.git_dir.exists() && !self.is_initialized() {
            let _ = std::fs::remove_dir_all(&self.git_dir);
        }
        match std::fs::rename(&staged, &self.git_dir) {
            Ok(()) => Ok(()),
            Err(_) if self.is_initialized() => Ok(()),
            Err(error) => Err(format!(
                "move a new store into {}: {error}",
                self.git_dir.display()
            )),
        }
    }

    fn is_initialized(&self) -> bool {
        self.git_dir.join("HEAD").is_file()
    }

    fn command(&self) -> GitCommand {
        let mut command = cairn_common::git_command::git();
        command
            .args(SCRATCH_GIT_CONFIG)
            .env("GIT_DIR", &self.git_dir)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env_remove("GIT_INDEX_FILE")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_OBJECT_DIRECTORY")
            .env_remove("GIT_ALTERNATE_OBJECT_DIRECTORIES")
            .stdin(Stdio::null());
        if let Some(work_tree) = &self.work_tree {
            command
                .env("GIT_WORK_TREE", work_tree)
                .current_dir(work_tree);
        } else {
            command.current_dir(&self.git_dir);
        }
        if let Some(index) = &self.index {
            command.env("GIT_INDEX_FILE", index);
        }
        command
    }

    pub fn cat_file_batch_command(&self) -> GitCommand {
        let mut command = self.command();
        command
            .args(["cat-file", "--batch"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        command
    }

    pub fn run<I, S>(&self, args: I, stdin: Option<&[u8]>) -> Result<Vec<u8>, String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.run_with(self.command(), args, stdin)
    }

    fn run_with<I, S>(
        &self,
        mut command: GitCommand,
        args: I,
        stdin: Option<&[u8]>,
    ) -> Result<Vec<u8>, String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let args: Vec<_> = args
            .into_iter()
            .map(|arg| arg.as_ref().to_owned())
            .collect();
        command
            .args(&args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if stdin.is_some() {
            command.stdin(Stdio::piped());
        }
        // WHY: Register before spawn so lock recovery cannot miss a running writer.
        let live = self.index.as_deref().map(LiveChild::register);
        let child = command
            .spawn()
            .map_err(|error| format!("spawn git: {error}"))?;
        let pid = child.id();
        if let Some(live) = &live {
            live.spawned(pid);
        }
        let mut running = Running {
            child,
            reaped: false,
            _live: live,
        };
        let writer = stdin.map(|input| {
            let mut pipe = running.child.stdin.take().expect("stdin is piped");
            let input = input.to_vec();
            std::thread::spawn(move || pipe.write_all(&input))
        });
        let mut stderr_pipe = running.child.stderr.take().expect("stderr is piped");
        let stderr = std::thread::spawn(move || {
            let mut stderr = Vec::new();
            stderr_pipe.read_to_end(&mut stderr).map(|_| stderr)
        });
        let mut stdout = Vec::new();
        running
            .child
            .stdout
            .take()
            .expect("stdout is piped")
            .read_to_end(&mut stdout)
            .map_err(|error| format!("read git stdout: {error}"))?;
        let status = running
            .child
            .wait()
            .map_err(|error| format!("wait for git: {error}"))?;
        running.reaped = true;
        drop(running);
        let stderr = stderr
            .join()
            .map_err(|_| "git stderr reader panicked".to_string())?
            .map_err(|error| format!("read git stderr: {error}"))?;
        // WHY: An early Git failure can break stdin; Git's own error explains the cause.
        let stdout = finish(&args, pid, status, stdout, &stderr)?;
        if let Some(writer) = writer {
            writer
                .join()
                .map_err(|_| "git stdin writer panicked".to_string())?
                .map_err(|error| format!("write git stdin: {error}"))?;
        }
        Ok(stdout)
    }

    pub fn has_commit(&self, commit: &str) -> bool {
        valid_oid(commit)
            && self
                .run(["cat-file", "-e", &format!("{commit}^{{commit}}")], None)
                .is_ok()
    }

    pub fn files(&self, commit: Option<&str>) -> Result<Vec<TreeFile>, String> {
        self.list(commit, true)
    }

    pub fn file_ids(&self, commit: Option<&str>) -> Result<Vec<TreeFile>, String> {
        self.list(commit, false)
    }

    pub fn tree_files(&self, tree: &str) -> Result<Vec<TreeFile>, String> {
        self.list_tree(tree, true)
    }

    fn list(&self, commit: Option<&str>, sized: bool) -> Result<Vec<TreeFile>, String> {
        let Some(commit) = commit else {
            return Ok(Vec::new());
        };
        let mut files = self.list_tree(commit, sized)?;
        let private = self.private_paths(commit)?;
        if !private.is_empty() {
            for file in &mut files {
                file.private = file.mode != SYMLINK_MODE && private.contains(&file.path);
            }
        }
        Ok(files)
    }

    pub fn private_paths(
        &self,
        commit: &str,
    ) -> Result<std::collections::BTreeSet<Vec<u8>>, String> {
        if !valid_oid(commit) {
            return Err(format!("not a commit id: {commit:?}"));
        }
        private_paths_of(&self.run(["cat-file", "commit", commit], None)?)
    }

    fn list_tree(&self, treeish: &str, sized: bool) -> Result<Vec<TreeFile>, String> {
        let listed = if sized {
            self.run(["ls-tree", "-r", "-l", "-z", "--full-tree", treeish], None)?
        } else {
            self.run(["ls-tree", "-r", "-z", "--full-tree", treeish], None)?
        };
        let fields_per_record = if sized { 4 } else { 3 };
        let mut files = Vec::new();
        for record in listed.split(|byte| *byte == 0).filter(|r| !r.is_empty()) {
            let tab = record
                .iter()
                .position(|byte| *byte == b'\t')
                .ok_or_else(|| "ls-tree record without a path".to_string())?;
            let meta = std::str::from_utf8(&record[..tab])
                .map_err(|_| "ls-tree metadata is not text".to_string())?;
            let fields: Vec<&str> = meta.split_whitespace().collect();
            if fields.len() != fields_per_record || fields[1] != "blob" {
                continue;
            }
            files.push(TreeFile {
                path: record[tab + 1..].to_vec(),
                mode: u32::from_str_radix(fields[0], 8)
                    .map_err(|error| format!("ls-tree mode {}: {error}", fields[0]))?,
                oid: fields[2].to_owned(),
                size: if sized {
                    fields[3]
                        .parse()
                        .map_err(|error| format!("ls-tree size {}: {error}", fields[3]))?
                } else {
                    0
                },
                private: false,
            });
        }
        Ok(files)
    }

    pub fn sizes(&self, oids: &[String]) -> Result<Vec<Option<u64>>, String> {
        if oids.is_empty() {
            return Ok(Vec::new());
        }
        let mut input = String::new();
        for oid in oids {
            if !valid_oid(oid) {
                return Err(format!("not an object id: {oid:?}"));
            }
            input.push_str(oid);
            input.push('\n');
        }
        let output = self.run(
            ["cat-file", "--batch-check=%(objectname) %(objectsize)"],
            Some(input.as_bytes()),
        )?;
        let text = String::from_utf8_lossy(&output);
        let lines: Vec<&str> = text.lines().collect();
        if lines.len() != oids.len() {
            return Err("cat-file --batch-check answered a different number of objects".into());
        }
        Ok(lines
            .iter()
            .map(|line| {
                let mut fields = line.split_whitespace();
                let _oid = fields.next();
                fields.next().and_then(|size| size.parse().ok())
            })
            .collect())
    }

    pub fn missing(&self, oids: &[String]) -> Result<Vec<String>, String> {
        Ok(oids
            .iter()
            .zip(self.sizes(oids)?)
            .filter(|(_, size)| size.is_none())
            .map(|(oid, _)| oid.clone())
            .collect())
    }

    pub fn install_pack(&self, pack: &[u8]) -> Result<u64, String> {
        let validated = crate::transfer::validate_pack(
            pack,
            crate::transfer::PackLimits::default(),
            &self.git_dir,
        )?;
        crate::transfer::install_pack(&self.objects_dir(), &validated)?;
        Ok(validated.manifest.object_count)
    }

    pub fn pack_of(&self, oids: &[String]) -> Result<Vec<u8>, String> {
        crate::transfer::build_pack_of_objects(&self.git_dir, oids).map(|(pack, _)| pack)
    }

    pub fn skeleton_objects(&self, want: &str, have: Option<&str>) -> Result<Vec<String>, String> {
        if !valid_oid(want) {
            return Err(format!("not a commit id: {want:?}"));
        }
        let mut args = vec![
            "rev-list".to_owned(),
            "--objects".into(),
            "--no-object-names".into(),
            "--filter=blob:none".into(),
            want.to_owned(),
        ];
        if let Some(have) = have.filter(|have| *have != want && self.has_commit(have)) {
            args.push("--not".into());
            args.push(have.to_owned());
        }
        let listed = self.run(&args, None)?;
        Ok(String::from_utf8_lossy(&listed)
            .lines()
            .filter_map(|line| line.split_whitespace().next())
            .map(str::to_owned)
            .collect())
    }

    pub fn write_tree(&self, files: &[TreeFile]) -> Result<String, String> {
        if files.is_empty() {
            return self.ensure_empty_tree();
        }
        let scratch = tempfile::Builder::new()
            .prefix(".scratch-index-")
            .tempdir_in(&self.git_dir)
            .map_err(|error| format!("create a throwaway index: {error}"))?;
        let index = scratch.path().join("index");
        let mut input = Vec::new();
        for file in files {
            input.extend_from_slice(format!("{:o} {}\t", file.mode, file.oid).as_bytes());
            input.extend_from_slice(&file.path);
            input.push(0);
        }
        let mut command = self.command();
        command.env("GIT_INDEX_FILE", &index);
        self.run_with(
            command,
            ["update-index", "-z", "--index-info"],
            Some(&input),
        )?;
        let mut command = self.command();
        command.env("GIT_INDEX_FILE", &index);
        let tree = self.run_with(command, ["write-tree"], None)?;
        parse_oid(&tree)
    }

    pub fn ensure_empty_tree(&self) -> Result<String, String> {
        let tree = self.run(["mktree", "-z"], Some(b""))?;
        parse_oid(&tree)
    }

    pub fn tree_of(&self, commit: &str) -> Result<String, String> {
        parse_oid(&self.run(["rev-parse", &format!("{commit}^{{tree}}")], None)?)
    }

    pub fn commit(&self, tree: &str, files: &[TreeFile]) -> Result<String, String> {
        let mut command = self.command();
        for (name, value) in SCRATCH_COMMIT_ENV {
            command.env(name, value);
        }
        let commit = self.run_with(
            command,
            ["commit-tree", tree, "-F", "-"],
            Some(&commit_message(files)),
        )?;
        parse_oid(&commit)
    }

    pub fn changes(&self, from_tree: &str, to_tree: &str) -> Result<Vec<TreeChange>, String> {
        let raw = self.run(
            [
                "diff-tree",
                "-r",
                "-z",
                "--raw",
                "--no-abbrev",
                "--no-renames",
                from_tree,
                to_tree,
            ],
            None,
        )?;
        let mut changes = Vec::new();
        let mut records = raw.split(|byte| *byte == 0);
        while let Some(meta) = records.next() {
            if meta.is_empty() {
                continue;
            }
            let path = records
                .next()
                .ok_or_else(|| "diff-tree record without a path".to_string())?;
            let meta = std::str::from_utf8(meta)
                .map_err(|_| "diff-tree metadata is not text".to_string())?;
            let fields: Vec<&str> = meta.trim_start_matches(':').split_whitespace().collect();
            if fields.len() < 5 {
                return Err(format!("unreadable diff-tree record {meta:?}"));
            }
            let side = |mode: &str, oid: &str| -> Result<Option<(u32, String)>, String> {
                let mode = u32::from_str_radix(mode, 8)
                    .map_err(|error| format!("diff-tree mode {mode}: {error}"))?;
                Ok((mode != 0 && mode != 0o160000).then(|| (mode, oid.to_owned())))
            };
            changes.push(TreeChange {
                path: path.to_vec(),
                old: side(fields[0], fields[2])?,
                new: side(fields[1], fields[3])?,
            });
        }
        Ok(changes)
    }

    pub fn set_head_ref(&self, commit: Option<&str>) -> Result<(), String> {
        match commit {
            Some(commit) => self.run(["update-ref", "refs/heads/head", commit], None),
            None => self.run(["update-ref", "-d", "refs/heads/head"], None),
        }
        .map(|_| ())
    }

    pub fn footprint(&self) -> Result<(u64, u64), String> {
        let output = self.run(["count-objects", "-v"], None)?;
        let text = String::from_utf8_lossy(&output);
        let field = |name: &str| -> u64 {
            text.lines()
                .find_map(|line| line.strip_prefix(name))
                .and_then(|value| value.trim().parse().ok())
                .unwrap_or(0)
        };
        Ok((
            (field("size:") + field("size-pack:")) * 1024,
            field("packs:"),
        ))
    }
}

fn commit_message(files: &[TreeFile]) -> Vec<u8> {
    let mut private: Vec<&[u8]> = files
        .iter()
        .filter(|file| file.private && file.mode != SYMLINK_MODE)
        .map(|file| file.path.as_slice())
        .collect();
    private.sort_unstable();
    private.dedup();
    let mut message = format!("{SCRATCH_COMMIT_MESSAGE}\n").into_bytes();
    if !private.is_empty() {
        message.push(b'\n');
    }
    for path in private {
        message.extend_from_slice(PRIVATE_LINE.as_bytes());
        for byte in path {
            message.extend_from_slice(format!("{byte:02x}").as_bytes());
        }
        message.push(b'\n');
    }
    message
}

fn private_paths_of(raw: &[u8]) -> Result<std::collections::BTreeSet<Vec<u8>>, String> {
    let body = raw
        .windows(2)
        .position(|pair| pair == b"\n\n")
        .map_or(&[][..], |at| &raw[at + 2..]);
    let mut private = std::collections::BTreeSet::new();
    for line in body.split(|byte| *byte == b'\n') {
        let Some(hex) = line.strip_prefix(PRIVATE_LINE.as_bytes()) else {
            continue;
        };
        let unreadable = || {
            format!(
                "unreadable private path {:?} in a scratch commit",
                String::from_utf8_lossy(hex)
            )
        };
        if hex.len() % 2 != 0 {
            return Err(unreadable());
        }
        let path = hex
            .chunks(2)
            .map(|pair| {
                std::str::from_utf8(pair)
                    .ok()
                    .and_then(|pair| u8::from_str_radix(pair, 16).ok())
            })
            .collect::<Option<Vec<u8>>>()
            .ok_or_else(unreadable)?;
        private.insert(path);
    }
    Ok(private)
}

fn git_verb(args: &[std::ffi::OsString]) -> String {
    let mut args = args.iter().map(|arg| arg.to_string_lossy());
    while let Some(arg) = args.next() {
        if arg == "-c" {
            args.next();
        } else if !arg.starts_with('-') {
            return arg.into_owned();
        }
    }
    String::new()
}

const ENDED_WITH: &str = ") ended with ";

fn finish(
    args: &[std::ffi::OsString],
    pid: u32,
    status: ExitStatus,
    stdout: Vec<u8>,
    stderr: &[u8],
) -> Result<Vec<u8>, String> {
    if status.success() {
        return Ok(stdout);
    }
    let verb = git_verb(args);
    // WHY: Callers classify Git diagnostics by their line endings, so append the exit status on its own line.
    let ended = format!("git {verb} (pid {pid}{ENDED_WITH}{status}");
    let stderr = String::from_utf8_lossy(stderr);
    match stderr.trim() {
        "" => Err(ended),
        stderr => Err(format!("git {verb}: {stderr}\n{ended}")),
    }
}

pub fn is_exit_line(line: &str) -> bool {
    line.starts_with("git ") && line.contains(" (pid ") && line.contains(ENDED_WITH)
}

pub fn died_of_bus_error(error: &str) -> bool {
    error
        .lines()
        .any(|line| is_exit_line(line) && line.contains("(SIGBUS)"))
}

fn parse_oid(output: &[u8]) -> Result<String, String> {
    let oid = String::from_utf8_lossy(output).trim().to_owned();
    if valid_oid(&oid) {
        Ok(oid)
    } else {
        Err(format!("git answered {oid:?} where an object id belongs"))
    }
}

pub fn valid_oid(oid: &str) -> bool {
    oid.len() == 40 && oid.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub fn by_path(files: Vec<TreeFile>) -> BTreeMap<Vec<u8>, TreeFile> {
    files
        .into_iter()
        .map(|file| (file.path.clone(), file))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(repo: &ScratchRepo, bytes: &[u8]) -> String {
        parse_oid(
            &repo
                .run(["hash-object", "-w", "--stdin"], Some(bytes))
                .unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn a_tree_round_trips_through_files_and_commits_deterministically() {
        let temp = tempfile::tempdir().unwrap();
        let one = ScratchRepo::bare(temp.path().join("one.git"));
        let two = ScratchRepo::bare(temp.path().join("two.git"));
        one.ensure().unwrap();
        two.ensure().unwrap();
        let mut files = Vec::new();
        for repo in [&one, &two] {
            let data = hash(repo, b"rows\n");
            let script = hash(repo, b"#!/bin/sh\n");
            let link = hash(repo, b"data.csv");
            files = vec![
                TreeFile {
                    path: b"data.csv".to_vec(),
                    mode: 0o100644,
                    oid: data,
                    size: 5,
                    private: false,
                },
                TreeFile {
                    path: b"bin/run".to_vec(),
                    mode: 0o100755,
                    oid: script,
                    size: 10,
                    private: false,
                },
                TreeFile {
                    path: b"latest".to_vec(),
                    mode: 0o120000,
                    oid: link,
                    size: 8,
                    private: false,
                },
                TreeFile {
                    path: b"caf\xe9.bin".to_vec(),
                    mode: 0o100644,
                    oid: hash(repo, b"latin-1 name"),
                    size: 12,
                    private: false,
                },
            ];
        }
        let commits: Vec<String> = [&one, &two]
            .iter()
            .map(|repo| {
                repo.commit(&repo.write_tree(&files).unwrap(), &files)
                    .unwrap()
            })
            .collect();
        assert_eq!(
            commits[0], commits[1],
            "same files must make the same commit"
        );
        let mut listed = one.files(Some(&commits[0])).unwrap();
        listed.sort_by(|a, b| a.path.cmp(&b.path));
        let mut expected = files.clone();
        expected.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(listed, expected);
        assert!(one.has_commit(&commits[0]));
        assert_eq!(
            one.missing(&[files[0].oid.clone(), "f".repeat(40)])
                .unwrap(),
            vec!["f".repeat(40)]
        );
    }

    #[test]
    fn concurrent_creates_of_one_store_all_succeed_and_leave_one_store() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("project").join("store.git");
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
        let creators: Vec<_> = (0..8)
            .map(|_| {
                let path = path.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    ScratchRepo::bare(path).ensure()
                })
            })
            .collect();
        for creator in creators {
            creator.join().unwrap().unwrap();
        }
        let repo = ScratchRepo::bare(&path);
        assert_eq!(
            repo.run(["config", "gc.auto"], None).unwrap(),
            b"0\n".to_vec()
        );
        let left: Vec<_> = std::fs::read_dir(temp.path().join("project"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(left, vec![std::ffi::OsString::from("store.git")]);
    }

    #[test]
    fn write_tree_refuses_a_missing_blob() {
        let temp = tempfile::tempdir().unwrap();
        let repo = ScratchRepo::bare(temp.path().join("store.git"));
        repo.ensure().unwrap();
        let error = repo
            .write_tree(&[TreeFile {
                path: b"absent".to_vec(),
                mode: 0o100644,
                oid: "e".repeat(40),
                size: 1,
                private: false,
            }])
            .unwrap_err();
        assert!(
            error.contains("write-tree") || error.contains("update-index"),
            "{error}"
        );
    }

    #[test]
    fn changes_and_skeletons_move_only_what_differs() {
        let temp = tempfile::tempdir().unwrap();
        let repo = ScratchRepo::bare(temp.path().join("store.git"));
        repo.ensure().unwrap();
        let kept = hash(&repo, b"kept");
        let old = hash(&repo, b"old");
        let new = hash(&repo, b"new");
        let first = repo
            .write_tree(&[
                TreeFile {
                    path: b"kept".to_vec(),
                    mode: 0o100644,
                    oid: kept.clone(),
                    size: 4,
                    private: false,
                },
                TreeFile {
                    path: b"dir/edit".to_vec(),
                    mode: 0o100644,
                    oid: old.clone(),
                    size: 3,
                    private: false,
                },
            ])
            .unwrap();
        let second = repo
            .write_tree(&[
                TreeFile {
                    path: b"kept".to_vec(),
                    mode: 0o100644,
                    oid: kept,
                    size: 4,
                    private: false,
                },
                TreeFile {
                    path: b"dir/edit".to_vec(),
                    mode: 0o100644,
                    oid: new.clone(),
                    size: 3,
                    private: false,
                },
                TreeFile {
                    path: b"added".to_vec(),
                    mode: 0o100755,
                    oid: old.clone(),
                    size: 3,
                    private: false,
                },
            ])
            .unwrap();
        let mut changes = repo.changes(&first, &second).unwrap();
        changes.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(
            changes,
            vec![
                TreeChange {
                    path: b"added".to_vec(),
                    old: None,
                    new: Some((0o100755, old.clone()))
                },
                TreeChange {
                    path: b"dir/edit".to_vec(),
                    old: Some((0o100644, old)),
                    new: Some((0o100644, new)),
                },
            ]
        );
        let empty = repo.ensure_empty_tree().unwrap();
        assert_eq!(empty, EMPTY_TREE);
        let c1 = repo.commit(&first, &[]).unwrap();
        let c2 = repo.commit(&second, &[]).unwrap();
        let skeleton = repo.skeleton_objects(&c2, Some(&c1)).unwrap();
        assert!(skeleton.contains(&c2));
        assert!(skeleton.contains(&second));
        assert!(
            !skeleton.contains(&first),
            "a tree the have carries must not move"
        );
        assert_eq!(
            skeleton.len(),
            3,
            "commit, root tree, changed subtree: {skeleton:?}"
        );
    }

    #[test]
    fn private_bits_ride_in_the_commit_and_a_tree_without_any_keeps_its_old_commit() {
        let temp = tempfile::tempdir().unwrap();
        let repo = ScratchRepo::bare(temp.path().join("store.git"));
        repo.ensure().unwrap();
        let file = |path: &[u8], mode: u32, private: bool| TreeFile {
            path: path.to_vec(),
            mode,
            oid: hash(&repo, path),
            size: path.len() as u64,
            private,
        };
        let public = vec![file(b"notes.md", 0o100644, false)];
        let tree = repo.write_tree(&public).unwrap();
        let mut legacy = repo.command();
        for (name, value) in SCRATCH_COMMIT_ENV {
            legacy.env(name, value);
        }
        let legacy = parse_oid(
            &repo
                .run_with(
                    legacy,
                    ["commit-tree", &tree, "-m", SCRATCH_COMMIT_MESSAGE],
                    None,
                )
                .unwrap(),
        )
        .unwrap();
        assert_eq!(repo.commit(&tree, &public).unwrap(), legacy);

        let files = vec![
            file(b"notes.md", 0o100644, false),
            file(b"keys/lab\n\xff.pem", 0o100644, true),
            file(b"bin/unlock", 0o100755, true),
            file(b"latest", SYMLINK_MODE, true),
        ];
        let tree = repo.write_tree(&files).unwrap();
        let commit = repo.commit(&tree, &files).unwrap();
        assert_ne!(commit, repo.commit(&tree, &public).unwrap());
        let mut listed = repo.files(Some(&commit)).unwrap();
        listed.sort_by(|a, b| a.path.cmp(&b.path));
        let private: Vec<(&[u8], bool)> = listed
            .iter()
            .map(|file| (file.path.as_slice(), file.private))
            .collect();
        assert_eq!(
            private,
            vec![
                (b"bin/unlock".as_slice(), true),
                (b"keys/lab\n\xff.pem".as_slice(), true),
                (b"latest".as_slice(), false),
                (b"notes.md".as_slice(), false),
            ]
        );
        assert!(repo
            .file_ids(Some(&commit))
            .unwrap()
            .iter()
            .any(|file| file.private));
        assert!(repo
            .tree_files(&tree)
            .unwrap()
            .iter()
            .all(|file| !file.private));
    }
}
