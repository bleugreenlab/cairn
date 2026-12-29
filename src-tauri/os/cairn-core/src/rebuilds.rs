use std::collections::{HashMap, HashSet};
use std::ffi::{CStr, CString};
use std::fs::File;
use std::io::Read;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use cairn_db::storage::rebuilds::{self as ledger, IngestionFault, RebuildRecord, RebuildStall};
use serde_json::Value;

use cairn_core_base::storage::LocalDb;

const DIRECTORY_MODE: u32 = 0o700;
const JOURNAL_MODE: u32 = 0o600;
const MAX_JOURNAL_BYTES: u64 = 16 * 1024 * 1024;
const MAX_LINE_BYTES: usize = 1024 * 1024;
// WHY: macOS records a standalone executable's permissions (such as removable-volume access) by
// path, so the actor's bun keeps one stable path; a fresh path per rebuild re-prompted the
// operator, and an unanswered prompt held the actor in its first open.
#[doc(hidden)]
pub const ACTOR_RUNTIME: &str = "bun";
const ACTOR_RUNTIME_DIR: &str = "runtime";
#[doc(hidden)]
pub const STALL_AFTER_SECONDS: i64 = 5 * 60;
const QUICK_PHASES: &[&str] = &["free-space", "tree-lock", "preflight", "dependencies"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActorState {
    Running,
    // WHY: launchd keeps a one-shot's definition loaded after its process ends until it is booted
    // out, so this state is death evidence, never a reason to wait.
    Exited,
    Absent,
    Unknown,
}

impl ActorState {
    pub fn actor_gone(self) -> bool {
        matches!(self, Self::Absent | Self::Exited)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorJob {
    pub state: ActorState,
    pub pid: Option<u32>,
    pub program: Option<String>,
    pub arguments: Vec<String>,
    pub last_exit: Option<String>,
}

impl From<ActorState> for ActorJob {
    fn from(state: ActorState) -> Self {
        Self {
            state,
            pid: None,
            program: None,
            arguments: vec![],
            last_exit: None,
        }
    }
}

fn fault(name: &str, detail: impl Into<String>) -> IngestionFault {
    IngestionFault {
        name: name.into(),
        detail: detail.into(),
    }
}

#[doc(hidden)]
pub fn check_metadata(
    file: &File,
    uid: u32,
    directory: bool,
    name: &str,
) -> Result<(), IngestionFault> {
    let metadata = file
        .metadata()
        .map_err(|e| fault("metadata_unreadable", format!("{name}: {e}")))?;
    if metadata.uid() != uid {
        return Err(fault(
            "foreign_owner",
            format!("{name}: owned by uid {}, expected {uid}", metadata.uid()),
        ));
    }
    let expected = if directory {
        DIRECTORY_MODE
    } else {
        JOURNAL_MODE
    };
    let mode = metadata.mode() & 0o7777;
    let allowed = if directory { 0o755 } else { 0o644 };
    if mode & 0o700 != expected || mode & !allowed != 0 {
        return Err(fault("unexpected_mode", format!("{name}: mode {mode:04o}, expected owner {expected:04o} with optional read/traverse permissions only")));
    }
    if directory {
        if !metadata.is_dir() {
            return Err(fault("not_directory", name));
        }
    } else {
        if !metadata.is_file() {
            return Err(fault("not_regular_file", name));
        }
        if metadata.nlink() != 1 {
            return Err(fault(
                "hardlink_refused",
                format!("{name}: link count {}", metadata.nlink()),
            ));
        }
    }
    Ok(())
}

#[doc(hidden)]
pub fn open_directory(root: &Path, uid: u32) -> Result<Option<File>, IngestionFault> {
    let name = root.display().to_string();
    let path =
        CString::new(root.as_os_str().as_bytes()).map_err(|_| fault("invalid_directory", &name))?;
    // SAFETY: path is NUL-terminated; open returns an owned descriptor.
    let fd = unsafe {
        libc::open(
            path.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::NotFound {
            return Ok(None);
        }
        let symlink = std::fs::symlink_metadata(root).is_ok_and(|m| m.file_type().is_symlink());
        return Err(fault(
            if symlink {
                "directory_symlink_refused"
            } else {
                "directory_unreadable"
            },
            format!("{name}: {error}"),
        ));
    }
    // SAFETY: successful open transferred this descriptor to us.
    let file = unsafe { File::from_raw_fd(fd) };
    check_metadata(&file, uid, true, &name)?;
    Ok(Some(file))
}

#[cfg(target_os = "macos")]
fn errno_pointer() -> *mut libc::c_int {
    // SAFETY: __error returns the calling thread\'s errno location.
    unsafe { libc::__error() }
}

#[cfg(target_os = "linux")]
fn errno_pointer() -> *mut libc::c_int {
    // SAFETY: __errno_location returns the calling thread\'s errno location.
    unsafe { libc::__errno_location() }
}

fn journal_names(directory: &File) -> Result<Vec<String>, IngestionFault> {
    // SAFETY: dup borrows a valid descriptor; fdopendir takes the duplicate.
    let fd = unsafe { libc::dup(directory.as_raw_fd()) };
    if fd < 0 {
        return Err(fault(
            "directory_unreadable",
            std::io::Error::last_os_error().to_string(),
        ));
    }
    // SAFETY: fd is an owned duplicate of an open directory.
    let pointer = unsafe { libc::fdopendir(fd) };
    if pointer.is_null() {
        let error = std::io::Error::last_os_error();
        // SAFETY: fdopendir failed, so ownership remains here.
        unsafe {
            libc::close(fd);
        }
        return Err(fault("directory_unreadable", error.to_string()));
    }
    struct Directory(*mut libc::DIR);
    impl Drop for Directory {
        fn drop(&mut self) {
            // SAFETY: this guard uniquely owns the directory stream.
            unsafe {
                libc::closedir(self.0);
            }
        }
    }
    let stream = Directory(pointer);
    let mut names = Vec::new();
    loop {
        // WHY: readdir returns null for both end-of-directory and failure, so errno is cleared
        // first and a failed enumeration is refused rather than read as empty.
        // SAFETY: stream and errno remain live on this thread.
        let entry = unsafe {
            *errno_pointer() = 0;
            libc::readdir(stream.0)
        };
        if entry.is_null() {
            // SAFETY: errno_pointer returns the calling thread\'s errno cell.
            let errno = unsafe { *errno_pointer() };
            if errno != 0 {
                return Err(fault(
                    "directory_unreadable",
                    std::io::Error::from_raw_os_error(errno).to_string(),
                ));
            }
            break;
        }
        // SAFETY: readdir supplies a NUL-terminated d_name until the next call.
        let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
        let name = name.to_string_lossy();
        if name.ends_with(".jsonl") {
            names.push(name.into_owned());
        }
    }
    names.sort();
    Ok(names)
}

#[doc(hidden)]
pub fn read_journal(directory: &File, name: &str, uid: u32) -> Result<Vec<u8>, IngestionFault> {
    check_metadata(directory, uid, true, "rebuilds directory")?;
    let path = CString::new(name).map_err(|_| fault("invalid_filename", name))?;
    // SAFETY: the directory descriptor is checked; name is one basename, never
    // an actor-supplied path. NONBLOCK ensures a substituted FIFO cannot hang boot.
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            path.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        let error = std::io::Error::last_os_error();
        return Err(fault(
            if error.raw_os_error() == Some(libc::ELOOP) {
                "symlink_refused"
            } else {
                "journal_unreadable"
            },
            format!("{name}: {error}"),
        ));
    }
    // SAFETY: successful openat returned an owned descriptor.
    let mut file = unsafe { File::from_raw_fd(fd) };
    check_metadata(&file, uid, false, name)?;
    let length = file
        .metadata()
        .map_err(|e| fault("metadata_unreadable", format!("{name}: {e}")))?
        .len();
    if length > MAX_JOURNAL_BYTES {
        return Err(fault(
            "journal_too_large",
            format!("{name}: {length} bytes exceeds {MAX_JOURNAL_BYTES}"),
        ));
    }
    let mut bytes = Vec::new();
    (&mut file)
        .take(length)
        .read_to_end(&mut bytes)
        .map_err(|e| fault("journal_unreadable", format!("{name}: {e}")))?;
    check_metadata(&file, uid, false, name)?;
    check_metadata(directory, uid, true, "rebuilds directory")?;
    if bytes.len() as u64 != length {
        return Err(fault(
            "journal_short_read",
            format!("{name}: read {} of {length} snapshot bytes", bytes.len()),
        ));
    }
    Ok(bytes)
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 200
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

#[doc(hidden)]
pub const REBUILD_PHASES: &[&str] = &[
    "free-space",
    "tree-lock",
    "fetch",
    "preflight",
    "dependencies",
    "build",
    "signature",
    "voice-engine",
    "executor-coverage",
    "backup",
    "relaunch-wait",
    "stop-runner",
    "snapshot-database",
    "quit-desktop",
    "resume-previous",
    "install",
    "start-runner",
    "verify-runner",
    "desktop-adoption",
    "unpack",
    "migrations",
    "voice-handoff",
    "prune-target",
    "rollback",
];

// WHY: retired phases still parse so journals from earlier rebuilds ingest and render; the actor
// never journals them.
#[doc(hidden)]
pub const RETIRED_REBUILD_PHASES: &[&str] = &["preview-seed"];

#[doc(hidden)]
pub fn validate_event(value: &Value, rebuild: &str) -> Result<(), &'static str> {
    if !value.is_object()
        || !value["event"].as_str().is_some_and(identifier)
        || value["rebuild"].as_str() != Some(rebuild)
        || !value["at"]
            .as_str()
            .is_some_and(|at| chrono::DateTime::parse_from_rfc3339(at).is_ok())
    {
        return Err("invalid_event_envelope");
    }
    let optional_text = |key: &str| value.get(key).is_none_or(Value::is_string);
    match value["type"].as_str() {
        Some("phase") => {
            if !value["name"].as_str().is_some_and(|name| {
                REBUILD_PHASES.contains(&name) || RETIRED_REBUILD_PHASES.contains(&name)
            }) {
                return Err("unexpected_phase");
            }
            if !value["name"].as_str().is_some_and(|s| !s.trim().is_empty())
                || !matches!(value["state"].as_str(), Some("started" | "ended"))
                || !optional_text("detail")
                || value
                    .get("outcome")
                    .is_some_and(|v| !matches!(v.as_str(), Some("ok" | "failed")))
            {
                return Err("malformed_phase");
            }
        }
        Some("fact") if value["facts"].is_object() => {}
        Some("fact") => return Err("malformed_fact"),
        Some("outcome") => {
            if !matches!(
                value["outcome"].as_str(),
                Some("done" | "failed" | "inconclusive" | "rolled_back" | "cancelled")
            ) || !value["summary"].is_string()
            {
                return Err("malformed_outcome");
            }
        }
        _ => return Err("unknown_event_type"),
    }
    Ok(())
}

#[doc(hidden)]
pub type Entry = (String, String, Value);

#[doc(hidden)]
pub fn parse_journal(bytes: &[u8], id: &str) -> (Vec<Entry>, Vec<IngestionFault>) {
    let mut entries = Vec::new();
    let mut faults = Vec::new();
    if bytes.is_empty() {
        return (entries, faults);
    }
    let records = bytes.strip_suffix(b"\n").unwrap_or(bytes);
    for (index, line) in records.split(|b| *b == b'\n').enumerate() {
        let location = format!("{id}.jsonl line {}", index + 1);
        if line.len() > MAX_LINE_BYTES {
            faults.push(fault("line_too_large", location));
            continue;
        }
        let parsed = std::str::from_utf8(line).ok().and_then(|raw| {
            serde_json::from_str::<Value>(raw)
                .ok()
                .map(|value| (raw, value))
        });
        match parsed {
            Some((raw, value)) => match validate_event(&value, id) {
                Ok(()) => entries.push((
                    value["event"].as_str().expect("validated event").into(),
                    raw.into(),
                    value,
                )),
                Err(name) => faults.push(fault(name, location)),
            },
            None => faults.push(fault("malformed_line", location)),
        }
    }
    (entries, faults)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Stamp {
    dev: u64,
    ino: u64,
    size: u64,
    modified: (i64, i64),
    // WHY: a change of mode, owner or link count moves only ctime, and each must be judged again.
    changed: (i64, i64),
}

impl Stamp {
    fn of(path: &Path) -> Option<Self> {
        let metadata = std::fs::symlink_metadata(path).ok()?;
        Some(Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
            size: metadata.size(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        })
    }
}

enum Content {
    Unchanged,
    Read {
        entries: Vec<Entry>,
        faults: Vec<IngestionFault>,
    },
}

struct JournalRead {
    id: String,
    stamp: Option<Stamp>,
    content: Content,
}

fn scan(
    root: &Path,
    uid: u32,
    ingested: &HashMap<String, Stamp>,
) -> Result<Vec<JournalRead>, IngestionFault> {
    let Some(directory) = open_directory(root, uid)? else {
        return Ok(vec![]);
    };
    let mut journals = Vec::new();
    for name in journal_names(&directory)? {
        let id = name.strip_suffix(".jsonl").expect("journal suffix");
        if !identifier(id) {
            tracing::warn!(journal = %name, "rebuild journal refused: invalid filename");
            continue;
        }
        // WHY: stamped before the read, so an append racing the read leaves a stale stamp and the
        // next pass reads the journal again.
        let stamp = Stamp::of(&root.join(&name));
        let (stamp, content) = if stamp.is_some() && ingested.get(id) == stamp.as_ref() {
            (stamp, Content::Unchanged)
        } else {
            match read_journal(&directory, &name, uid) {
                Ok(bytes) => {
                    let (entries, faults) = parse_journal(&bytes, id);
                    (stamp, Content::Read { entries, faults })
                }
                // WHY: a failed read may be transient, so it is never remembered as ingested.
                Err(error) => (
                    None,
                    Content::Read {
                        entries: vec![],
                        faults: vec![error],
                    },
                ),
            }
        };
        journals.push(JournalRead {
            id: id.into(),
            stamp,
            content,
        });
    }
    Ok(journals)
}

#[doc(hidden)]
pub fn actor_runtime_path(root: &Path) -> PathBuf {
    root.join(ACTOR_RUNTIME_DIR).join(ACTOR_RUNTIME)
}

fn describe(fault: IngestionFault) -> String {
    format!("{}: {}", fault.name, fault.detail)
}

fn child_directory(parent: &File, name: &str, uid: u32) -> Result<File, String> {
    let c_name = CString::new(name).map_err(|_| format!("{name:?} is not a file name"))?;
    let open = || {
        // SAFETY: the parent descriptor is live and the name NUL-terminated.
        unsafe {
            libc::openat(
                parent.as_raw_fd(),
                c_name.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        }
    };
    let mut fd = open();
    if fd < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::NotFound {
        // SAFETY: as above.
        if unsafe { libc::mkdirat(parent.as_raw_fd(), c_name.as_ptr(), 0o700) } != 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::AlreadyExists {
                return Err(format!("could not create {name}: {error}"));
            }
        }
        fd = open();
    }
    if fd < 0 {
        let error = std::io::Error::last_os_error();
        return Err(format!(
            "{name} is not a directory the runner can open without following a link: {error}"
        ));
    }
    // SAFETY: successful openat returned an owned descriptor.
    let directory = unsafe { File::from_raw_fd(fd) };
    check_metadata(&directory, uid, true, name).map_err(describe)?;
    Ok(directory)
}

fn same_bytes(staged: &mut File, bundled: &mut File) -> std::io::Result<bool> {
    if staged.metadata()?.len() != bundled.metadata()?.len() {
        return Ok(false);
    }
    let (mut left, mut right) = (vec![0u8; 1 << 20], vec![0u8; 1 << 20]);
    loop {
        let read = staged.read(&mut left)?;
        if read == 0 {
            return Ok(bundled.read(&mut right[..1])? == 0);
        }
        bundled.read_exact(&mut right[..read])?;
        if left[..read] != right[..read] {
            return Ok(false);
        }
    }
}

// WHY: identical bytes leave the file, its inode and mtime untouched so the operator's macOS grants
// carry over; differing bytes are renamed over it so a running actor keeps the inode it mapped.
#[doc(hidden)]
pub fn stage_actor_runtime(root: &Path, bundled: &Path) -> Result<PathBuf, String> {
    let path = actor_runtime_path(root);
    // SAFETY: geteuid has no preconditions.
    let uid = unsafe { libc::geteuid() };
    let root_directory = open_directory(root, uid)
        .map_err(describe)?
        .ok_or_else(|| format!("{} does not exist", root.display()))?;
    let directory = child_directory(&root_directory, ACTOR_RUNTIME_DIR, uid)?;
    let name = CString::new(ACTOR_RUNTIME).expect("a constant file name");
    let mut source = File::open(bundled)
        .map_err(|error| format!("could not read {}: {error}", bundled.display()))?;
    // SAFETY: an all-zero `stat` is a valid out-parameter for fstatat.
    let mut status: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: the descriptor and the NUL-terminated name are live.
    let found = unsafe {
        libc::fstatat(
            directory.as_raw_fd(),
            name.as_ptr(),
            &mut status,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } == 0;
    if found {
        if status.st_mode & libc::S_IFMT != libc::S_IFREG {
            return Err(format!(
                "{} is not a regular file; the actor runtime is never written through it",
                path.display()
            ));
        }
        // SAFETY: as above; NONBLOCK keeps a FIFO swapped in since the stat
        // from hanging the open, and NOFOLLOW refuses a swapped-in link.
        let fd = unsafe {
            libc::openat(
                directory.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
            )
        };
        if fd >= 0 {
            // SAFETY: successful openat returned an owned descriptor.
            let mut staged = unsafe { File::from_raw_fd(fd) };
            let metadata = staged.metadata().map_err(|error| error.to_string())?;
            if metadata.is_file()
                && metadata.mode() & 0o7777 == 0o700
                && same_bytes(&mut staged, &mut source).map_err(|error| error.to_string())?
            {
                return Ok(path);
            }
        }
        use std::io::Seek;
        source
            .rewind()
            .map_err(|error| format!("could not reread {}: {error}", bundled.display()))?;
    }
    let temporary = format!(
        ".{ACTOR_RUNTIME}.{}.{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    );
    let temporary = CString::new(temporary).expect("a generated file name");
    // SAFETY: as above; EXCL with NOFOLLOW creates a new file or fails.
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            temporary.as_ptr(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            0o700 as libc::c_uint,
        )
    };
    if fd < 0 {
        return Err(format!(
            "could not stage bun beside {}: {}",
            path.display(),
            std::io::Error::last_os_error()
        ));
    }
    // SAFETY: successful openat returned an owned descriptor.
    let mut staged = unsafe { File::from_raw_fd(fd) };
    let written = std::io::copy(&mut source, &mut staged)
        .and_then(|_| {
            use std::os::unix::fs::PermissionsExt;
            staged.set_permissions(std::fs::Permissions::from_mode(0o700))
        })
        .and_then(|()| staged.sync_all())
        // SAFETY: both names are NUL-terminated and the descriptor is live;
        // rename replaces a file (or link) at `name`, never writing through it.
        .and_then(|()| {
            match unsafe {
                libc::renameat(
                    directory.as_raw_fd(),
                    temporary.as_ptr(),
                    directory.as_raw_fd(),
                    name.as_ptr(),
                )
            } {
                0 => Ok(()),
                _ => Err(std::io::Error::last_os_error()),
            }
        });
    if let Err(error) = written {
        // SAFETY: as above; flag 0 unlinks a file only.
        unsafe {
            libc::unlinkat(directory.as_raw_fd(), temporary.as_ptr(), 0);
        }
        return Err(format!(
            "could not stage bun at {}: {error}",
            path.display()
        ));
    }
    Ok(path)
}

// WHY: a stalled actor cannot report itself: a blocked synchronous call (macOS holding an open
// behind a permission prompt) stops its timers too.
#[doc(hidden)]
pub fn observe_stall(
    row: &RebuildRecord,
    actor: ActorState,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<RebuildStall> {
    if row.outcome.is_some() || actor.actor_gone() {
        return None;
    }
    if actor == ActorState::Unknown {
        return row.stall.clone();
    }
    let phase = row
        .phases
        .last()
        .filter(|phase| phase.ended.is_none() && QUICK_PHASES.contains(&phase.name.as_str()))?;
    if phase.name == "tree-lock" && row.facts.get("releaseTreeHeldBy").is_some() {
        return None;
    }
    let since = row.events.last()?["at"].as_str()?;
    let last = chrono::DateTime::parse_from_rfc3339(since).ok()?;
    if (now - last.with_timezone(&chrono::Utc)).num_seconds() < STALL_AFTER_SECONDS {
        return None;
    }
    Some(RebuildStall {
        phase: phase.name.clone(),
        since: since.to_string(),
        reason: format!(
            "the rebuild has been in {} since {since} with no progress for over {} minutes, where this phase normally takes seconds; macOS may be showing a permission prompt on this Mac (such as \"bun would like to access files on a removable volume\"), and the rebuild continues once it is answered",
            phase.name,
            STALL_AFTER_SECONDS / 60
        ),
    })
}

struct Watermark {
    stamp: Stamp,
    faulted: bool,
    finished: bool,
    abandoned: bool,
}

impl Watermark {
    fn at_rest(&self, actor: ActorState) -> bool {
        self.finished || (self.abandoned && actor.actor_gone())
    }
}

#[derive(Default)]
struct Ingested {
    journals: HashMap<String, Watermark>,
    missing: HashMap<String, IngestionFault>,
}

// WHY: what was ingested is remembered only in memory, so every boot reads every journal again and
// recovery never trusts a stored watermark.
pub struct RebuildIngest {
    root: PathBuf,
    ingested: tokio::sync::Mutex<Ingested>,
}

impl RebuildIngest {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            ingested: tokio::sync::Mutex::default(),
        }
    }

    pub async fn pass(&self, db: &LocalDb, actor: ActorState) -> Result<usize, String> {
        self.pass_observing(db, || std::future::ready(actor)).await
    }

    #[doc(hidden)]
    pub async fn pass_observing<F, Observation>(
        &self,
        db: &LocalDb,
        observe: F,
    ) -> Result<usize, String>
    where
        F: FnOnce() -> Observation,
        Observation: std::future::Future<Output = ActorState>,
    {
        let mut ingested = self.ingested.lock().await;
        let ingested = &mut *ingested;
        let root = self.root.clone();
        let stamps = ingested
            .journals
            .iter()
            .map(|(id, mark)| (id.clone(), mark.stamp))
            .collect();
        // SAFETY: geteuid has no preconditions.
        let uid = unsafe { libc::geteuid() };
        let scanned = tokio::task::spawn_blocking(move || scan(&root, uid, &stamps))
            .await
            .map_err(|e| e.to_string())?;
        let (journals, directory_fault) = match scanned {
            Ok(journals) => (journals, None),
            Err(error) => {
                tracing::warn!(fault = %error.name, detail = %error.detail, "rebuild ingestion refused directory");
                (vec![], Some(error))
            }
        };
        // WHY: liveness is observed after the scan: an absence seen before it could predate the
        // operator bootstrapping the actor whose journal the scan then read.
        let actor = observe().await;
        let seen: HashSet<String> = journals.iter().map(|journal| journal.id.clone()).collect();
        ingested.journals.retain(|id, _| seen.contains(id));
        ingested.missing.retain(|id, _| !seen.contains(id));
        let mut applied = 0;
        for journal in journals {
            let (entries, faults, faulted) = match journal.content {
                Content::Read { entries, faults } => {
                    let faulted = !faults.is_empty();
                    (entries, faults, faulted)
                }
                Content::Unchanged => {
                    let mark = &ingested.journals[&journal.id];
                    if mark.at_rest(actor) {
                        continue;
                    }
                    (vec![], vec![], mark.faulted)
                }
            };
            let can_infer_death = !faulted && actor.actor_gone();
            let report = ledger::ingest(db, &journal.id, entries, faults, can_infer_death)
                .await
                .map_err(|e| e.to_string())?;
            applied += report.applied;
            log_faults(&journal.id, &report.new_faults);
            let stall = observe_stall(&report.row, actor, chrono::Utc::now());
            if stall != report.row.stall {
                if let Some(stall) = &stall {
                    tracing::warn!(rebuild = %journal.id, phase = %stall.phase, since = %stall.since, "rebuild actor stalled");
                }
                ledger::record_stall(db, &journal.id, stall)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            match journal.stamp {
                Some(stamp) => {
                    let mark = Watermark {
                        stamp,
                        faulted,
                        finished: report.row.outcome.is_some(),
                        abandoned: faulted && actor.actor_gone(),
                    };
                    ingested.journals.insert(journal.id, mark);
                }
                None => {
                    ingested.journals.remove(&journal.id);
                }
            }
        }
        for id in ledger::ids(db).await.map_err(|e| e.to_string())? {
            if seen.contains(&id) {
                continue;
            }
            let error = directory_fault
                .clone()
                .unwrap_or_else(|| fault("journal_missing", format!("{id}.jsonl is absent")));
            if ingested.missing.get(&id) == Some(&error) {
                continue;
            }
            let unstaged = ledger::get(db, &id)
                .await
                .map_err(|e| e.to_string())?
                .is_none_or(|row| row.events.is_empty() && row.unlaunched());
            if unstaged {
                continue;
            }
            let report = ledger::ingest(db, &id, vec![], vec![error.clone()], false)
                .await
                .map_err(|e| e.to_string())?;
            log_faults(&id, &report.new_faults);
            ingested.missing.insert(id, error);
        }
        Ok(applied)
    }
}

fn log_faults(id: &str, faults: &[IngestionFault]) {
    for error in faults {
        tracing::warn!(rebuild = id, fault = %error.name, detail = %error.detail, "rebuild journal ingestion refused");
    }
}

#[doc(hidden)]
pub fn job_state(code: Option<i32>, stdout: &str, stderr: &str) -> ActorJob {
    if code == Some(0) {
        return parse_print(stdout);
    }
    if code == Some(113)
        && stderr.contains("Could not find service \"computer.cairn.rebuild\"")
        && stderr.contains("in domain for user gui:")
    {
        ActorState::Absent.into()
    } else {
        ActorState::Unknown.into()
    }
}

// WHY: launchctl print nests blocks (coalitions, endpoints) with their own `state` and `active
// count`, so only the service's top-level keys are read.
fn parse_print(stdout: &str) -> ActorJob {
    let mut depth = 0usize;
    let mut fields = std::collections::HashMap::new();
    let mut arguments = Vec::new();
    let mut in_arguments = false;
    for line in stdout.lines() {
        let line = line.trim();
        if line == "}" {
            depth = depth.saturating_sub(1);
            in_arguments = false;
            continue;
        }
        if depth == 1 {
            if let Some((key, value)) = line.split_once(" = ") {
                fields.entry(key).or_insert(value);
            }
        } else if in_arguments && !line.is_empty() {
            arguments.push(line.to_string());
            continue;
        }
        if line.ends_with('{') {
            depth += 1;
            in_arguments = depth == 2 && line == "arguments = {";
        }
    }
    let number = |key: &str| fields.get(key).and_then(|value| value.parse::<u32>().ok());
    let pid = number("pid");
    // WHY: launchd prints a code only for a clean exit; a signal death prints its terminating
    // signal, and a jetsam kill only an exit reason.
    let exits: Vec<String> = [
        "last exit code",
        "last terminating signal",
        "last exit reason",
    ]
    .into_iter()
    .filter_map(|key| fields.get(key).map(|value| format!("{key} = {value}")))
    .collect();
    let exit_recorded = fields.contains_key("last terminating signal")
        || fields.contains_key("last exit reason")
        || fields
            .get("last exit code")
            .is_some_and(|code| *code != "(never exited)");
    let ran_and_exited = number("runs").is_some_and(|runs| runs > 0) && exit_recorded;
    let state = match fields.get("state").copied() {
        Some("running") => ActorState::Running,
        Some("not running")
            if pid.is_none() && number("active count") == Some(0) && ran_and_exited =>
        {
            ActorState::Exited
        }
        _ => ActorState::Unknown,
    };
    ActorJob {
        state,
        pid,
        program: fields.get("program").map(|program| program.to_string()),
        arguments,
        last_exit: (!exits.is_empty()).then(|| exits.join("; ")),
    }
}

#[cfg(target_os = "macos")]
pub(crate) async fn actor_state() -> ActorJob {
    // SAFETY: getuid has no preconditions.
    let target = format!("gui/{}/computer.cairn.rebuild", unsafe { libc::getuid() });
    let mut command = cairn_common::spawn::tokio_command("/bin/launchctl");
    command.args(["print", &target]).kill_on_drop(true);
    match tokio::time::timeout(std::time::Duration::from_secs(5), command.output()).await {
        Ok(Ok(output)) => job_state(
            output.status.code(),
            &String::from_utf8_lossy(&output.stdout),
            &String::from_utf8_lossy(&output.stderr),
        ),
        _ => ActorState::Unknown.into(),
    }
}

#[cfg(target_os = "macos")]
pub async fn ingest_at_boot(db: &LocalDb, root: PathBuf) {
    let observe = || async { actor_state().await.state };
    if let Err(error) = RebuildIngest::new(root).pass_observing(db, observe).await {
        tracing::warn!(%error, "rebuild boot ingestion failed");
    }
}

#[cfg(target_os = "macos")]
#[doc(hidden)]
pub mod consumer;
#[doc(hidden)]
pub mod database_snapshots;
