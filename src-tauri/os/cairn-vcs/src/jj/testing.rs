use super::*;
use std::path::Path;

pub struct ReplayBudget {
    store: std::path::PathBuf,
    state: std::sync::Arc<ReplayBudgetState>,
}

pub(super) struct ReplayBudgetState {
    step: &'static str,
    expired: std::sync::atomic::AtomicBool,
}

impl ReplayBudgetState {
    pub(super) fn reached_step(&self, step: &str) {
        if step == self.step {
            self.expired
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    pub(super) fn expired(&self) -> bool {
        self.expired.load(std::sync::atomic::Ordering::SeqCst)
    }
}

type ReplayBudgets = std::sync::Mutex<
    std::collections::HashMap<std::path::PathBuf, std::sync::Arc<ReplayBudgetState>>,
>;

fn replay_budgets() -> &'static ReplayBudgets {
    static BUDGETS: std::sync::OnceLock<ReplayBudgets> = std::sync::OnceLock::new();
    BUDGETS.get_or_init(Default::default)
}

pub(super) fn replay_budget(store: &Path) -> Option<std::sync::Arc<ReplayBudgetState>> {
    replay_budgets().lock().unwrap().get(store).cloned()
}

impl ReplayBudget {
    pub fn expire_at(store: &Path, step: &'static str) -> Self {
        let state = std::sync::Arc::new(ReplayBudgetState {
            step,
            expired: std::sync::atomic::AtomicBool::new(false),
        });
        assert!(
            replay_budgets()
                .lock()
                .unwrap()
                .insert(store.to_path_buf(), state.clone())
                .is_none(),
            "one injected replay budget per store"
        );
        Self {
            store: store.to_path_buf(),
            state,
        }
    }

    pub fn reached(&self) -> bool {
        self.state.expired()
    }
}

impl Drop for ReplayBudget {
    fn drop(&mut self) {
        replay_budgets().lock().unwrap().remove(&self.store);
    }
}

pub struct PublicationPause {
    gate: std::sync::Arc<PauseGate>,
}

#[derive(Default)]
struct PauseGate {
    state: std::sync::Mutex<PauseState>,
    changed: std::sync::Condvar,
}

#[derive(Default)]
struct PauseState {
    reached: bool,
    released: bool,
}

type PauseRegistry = std::sync::Mutex<Vec<(std::path::PathBuf, std::sync::Arc<PauseGate>)>>;

// WHY: process-wide because the paused publication runs on whichever runtime
// thread polled its caller, which a thread-local could not follow.
static PUBLICATION_PAUSES: PauseRegistry = std::sync::Mutex::new(Vec::new());

pub fn pause_publication_after_landing(store: &Path) -> PublicationPause {
    let gate = std::sync::Arc::new(PauseGate::default());
    PUBLICATION_PAUSES
        .lock()
        .unwrap()
        .push((store.to_path_buf(), gate.clone()));
    PublicationPause { gate }
}

impl PublicationPause {
    pub fn wait_until_paused(&self, timeout: std::time::Duration) -> bool {
        let state = self.gate.state.lock().unwrap();
        let (state, _) = self
            .gate
            .changed
            .wait_timeout_while(state, timeout, |state| !state.reached)
            .unwrap();
        state.reached
    }

    pub fn release(&self) {
        self.gate.state.lock().unwrap().released = true;
        self.gate.changed.notify_all();
    }
}

impl Drop for PublicationPause {
    fn drop(&mut self) {
        self.release();
        PUBLICATION_PAUSES
            .lock()
            .unwrap()
            .retain(|(_, gate)| !std::sync::Arc::ptr_eq(gate, &self.gate));
    }
}

pub(crate) fn publication_landed(store: &Path) {
    let gate = PUBLICATION_PAUSES
        .lock()
        .unwrap()
        .iter()
        .find(|(paused, _)| paused == store)
        .map(|(_, gate)| gate.clone());
    let Some(gate) = gate else { return };
    let mut state = gate.state.lock().unwrap();
    state.reached = true;
    gate.changed.notify_all();
    let _released = gate
        .changed
        .wait_while(state, |state| !state.released)
        .unwrap();
}

pub fn provisioned_jj() -> Option<std::path::PathBuf> {
    let triple = match (std::env::consts::OS, std::env::consts::ARCH) {
        ("macos", "aarch64") => "aarch64-apple-darwin",
        ("macos", "x86_64") => "x86_64-apple-darwin",
        ("linux", "aarch64") => "aarch64-unknown-linux-gnu",
        ("linux", "x86_64") => "x86_64-unknown-linux-gnu",
        ("windows", "aarch64") => "aarch64-pc-windows-msvc",
        ("windows", "x86_64") => "x86_64-pc-windows-msvc",
        _ => return None,
    };
    let suffix = if cfg!(windows) { ".exe" } else { "" };
    // WHY: found at run time, not baked in with `env!`: integration tests in other
    // crates link this helper, and a baked path would follow the artifact to
    // whichever build cell reuses it.
    let bundled = |src_tauri: &Path| {
        src_tauri
            .join("binaries")
            .join(format!("jj-{triple}{suffix}"))
    };
    cairn_common::paths::development_checkout_ancestor(|directory| bundled(directory).is_file())
        .map(|src_tauri| bundled(&src_tauri))
}

// WHY: never a `skip-manifest.toml` entry: lanes provision jj, so a missing jj
// is an undeclared skip that fails the run unless `JJ_TESTS_OPTIONAL_ENV` is set.
pub const JJ_UNAVAILABLE_SKIP_REASON: &str = "jj-unavailable";

pub const JJ_TESTS_OPTIONAL_ENV: &str = "CAIRN_JJ_TESTS_OPTIONAL";

// WHY: the guard's early return is a libtest pass, so the recorded skip is what
// keeps it from counting as coverage.
pub fn jj_bin() -> Option<String> {
    skip_unless_jj(resolve_jj(), cairn_common::skip_ledger::record_skip)
}

pub fn skip_unless_jj<T>(resolved: Option<T>, record: impl FnOnce(&str, &str)) -> Option<T> {
    if resolved.is_none() {
        let test = cairn_common::skip_ledger::current_test_name();
        eprintln!("skipping {test}: jj not resolvable");
        record(&test, JJ_UNAVAILABLE_SKIP_REASON);
    }
    resolved
}

// WHY: a bare `jj` on PATH is usually Cairn's own shim, which turns
// `jj workspace update-stale` into a no-op, so a resolved shim is unwrapped to
// the binary its `exec` line forwards to.
pub fn resolve_jj() -> Option<String> {
    resolve_jj_among(default_jj_candidates())
}

pub fn resolve_jj_among(candidates: impl IntoIterator<Item = String>) -> Option<String> {
    candidates.into_iter().find_map(|bin| {
        let bin = cairn_platform::env::real_jj_behind_shim(&bin).unwrap_or(bin);
        cairn_platform::env::command(&bin)
            .arg("--version")
            .output()
            .map(|o| o.status.success())
            .unwrap_or(false)
            .then_some(bin)
    })
}

// WHY: only the first candidate is probed, so a provisioned artifact that is
// present but broken never falls through to whatever PATH holds.
fn default_jj_candidates() -> Option<String> {
    Some(
        provisioned_jj()
            .map(|path| path.to_string_lossy().into_owned())
            .or_else(|| {
                std::env::var("CAIRN_JJ_BIN")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or_else(|| "jj".to_string()),
    )
}

pub fn jj_version(bin: &str) -> String {
    static VERSIONS: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<String, String>>,
    > = std::sync::OnceLock::new();
    let versions = VERSIONS.get_or_init(Default::default);
    if let Some(version) = versions.lock().unwrap().get(bin) {
        return version.clone();
    }
    let output = cairn_platform::env::command(bin)
        .arg("--version")
        .output()
        .unwrap_or_else(|error| panic!("run {bin} --version: {error}"));
    assert!(output.status.success(), "{bin} --version: {output:?}");
    let version = String::from_utf8_lossy(&output.stdout).trim().to_string();
    versions
        .lock()
        .unwrap()
        .insert(bin.to_string(), version.clone());
    version
}

#[derive(Debug, Clone)]
pub struct VcsLayout {
    pub repo: std::path::PathBuf,
    pub store: std::path::PathBuf,
    pub origin: Option<std::path::PathBuf>,
    pub workspaces: Vec<std::path::PathBuf>,
}

pub struct VcsTemplate {
    dir: std::path::PathBuf,
    origin: bool,
    workspaces: usize,
}

// WHY: bump when what a template directory holds, or how a copy is repointed,
// changes shape.
const VCS_TEMPLATE_FORMAT: &str = "cairn-vcs-template/1";

const VCS_TEMPLATE_BUILT_AT: &str = "built-at";

impl VcsTemplate {
    pub fn get(
        jj_bin: &str,
        shape: &str,
        origin: bool,
        workspaces: usize,
        build: impl FnOnce(&JjEnv, &VcsLayout),
    ) -> Self {
        use cairn_common::test_seal;
        let version = jj_version(jj_bin);
        let shape_line = format!("{shape}\norigin={origin}\nworkspaces={workspaces}");
        let binary = test_binary_identity();
        let key = test_seal::cache_key([
            VCS_TEMPLATE_FORMAT.as_bytes(),
            shape_line.as_bytes(),
            version.as_bytes(),
            binary.as_bytes(),
        ]);
        let root = test_seal::shared_cache_root().join("cairn-test-vcs-templates");
        let dir = test_seal::publish_shared(&root, &key, |staging| {
            std::fs::create_dir(staging)?;
            let layout = Self::layout_in(staging, origin, workspaces);
            std::fs::create_dir(&layout.repo)?;
            if let Some(origin) = &layout.origin {
                std::fs::create_dir(origin)?;
            }
            std::fs::create_dir(staging.join("ws"))?;
            let home = staging.join("home");
            build(&JjEnv::with_binary(jj_bin, &home), &layout);
            std::fs::remove_dir_all(&home)?;
            std::fs::write(
                staging.join(VCS_TEMPLATE_BUILT_AT),
                staging.to_string_lossy().as_bytes(),
            )
        })
        .unwrap_or_else(|error| panic!("publish the `{shape}` fixture template: {error}"));
        Self {
            dir,
            origin,
            workspaces,
        }
    }

    // WHY: read-only: other test processes copy from it concurrently.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn layout_in(root: &Path, origin: bool, workspaces: usize) -> VcsLayout {
        VcsLayout {
            repo: root.join("repo"),
            store: root.join("store"),
            origin: origin.then(|| root.join("origin")),
            workspaces: (0..workspaces)
                .map(|index| root.join("ws").join(index.to_string()))
                .collect(),
        }
    }

    pub fn materialize(&self, into: &VcsLayout) {
        assert_eq!(
            into.workspaces.len(),
            self.workspaces,
            "the template has {} workspaces",
            self.workspaces
        );
        assert_eq!(
            into.origin.is_some(),
            self.origin,
            "the template's origin and the destination's must agree"
        );
        let from = Self::layout_in(&self.dir, self.origin, self.workspaces);
        let built_at = std::fs::read_to_string(self.dir.join(VCS_TEMPLATE_BUILT_AT))
            .expect("read the template's build directory");
        let built = Self::layout_in(Path::new(&built_at), self.origin, self.workspaces);

        copy_tree(&from.repo, &into.repo);
        copy_tree(&from.store, &into.store);
        if let (Some(from), Some(into)) = (&from.origin, &into.origin) {
            copy_tree(from, into);
        }
        for (from, into) in from.workspaces.iter().zip(&into.workspaces) {
            copy_tree(from, into);
        }

        let repo = std::path::absolute(&into.repo).expect("absolute fixture repo path");
        // WHY: absolute and naming the checkout's own `.git`, as `jj git init
        // --git-repo` writes it.
        std::fs::write(
            into.store.join(".jj/repo/store/git_target"),
            repo.join(".git").to_string_lossy().as_bytes(),
        )
        .expect("repoint the store's git_target");

        let store_repo = canonical(&into.store.join(".jj").join("repo"));
        for workspace in &into.workspaces {
            // WHY: relative to the workspace's `.jj`, as `jj workspace add` writes it.
            let pointer = relative_path(&canonical(&workspace.join(".jj")), &store_repo);
            std::fs::write(
                workspace.join(".jj").join("repo"),
                pointer.to_string_lossy().as_bytes(),
            )
            .expect("repoint a workspace at its store");
            for marker in std::fs::read_dir(workspace.join(".jj")).unwrap().flatten() {
                if marker.file_name().to_string_lossy().starts_with("cairn-") {
                    replace_in_file(&marker.path(), &built.repo, &repo);
                }
            }
        }

        let index = into.store.join(".jj/repo/workspace_store/index");
        if let Ok(bytes) = std::fs::read(&index) {
            let built_store_repo = built.store.join(".jj").join("repo");
            let rewritten = rewrite_workspace_index(&bytes, |path| {
                let target = lexical_normalize(&built_store_repo.join(path));
                match built.workspaces.iter().position(|ws| *ws == target) {
                    Some(index) => relative_path(&store_repo, &canonical(&into.workspaces[index]))
                        .to_string_lossy()
                        .into_owned(),
                    None => path.to_string(),
                }
            });
            std::fs::write(&index, rewritten).expect("repoint the store's workspace index");
        }

        if let (Some(built_origin), Some(origin)) = (&built.origin, &into.origin) {
            let origin = std::path::absolute(origin).expect("absolute fixture origin path");
            replace_in_file(
                &into.repo.join(".git").join("config"),
                built_origin,
                &origin,
            );
        }
    }
}

fn test_binary_identity() -> String {
    let exe = std::env::current_exe().unwrap_or_default();
    let metadata = std::fs::metadata(&exe).ok();
    format!(
        "{}\n{:?}\n{:?}",
        exe.display(),
        metadata.as_ref().map(std::fs::Metadata::len),
        metadata.and_then(|metadata| metadata.modified().ok())
    )
}

fn canonical(path: &Path) -> std::path::PathBuf {
    std::fs::canonicalize(path)
        .unwrap_or_else(|error| panic!("canonicalize {}: {error}", path.display()))
}

fn relative_path(from: &Path, to: &Path) -> std::path::PathBuf {
    let from: Vec<_> = from.components().collect();
    let to_components: Vec<_> = to.components().collect();
    let common = from
        .iter()
        .zip(&to_components)
        .take_while(|(a, b)| a == b)
        .count();
    if common == 0 {
        return to.to_path_buf();
    }
    let mut relative = std::path::PathBuf::new();
    for _ in common..from.len() {
        relative.push("..");
    }
    for component in &to_components[common..] {
        relative.push(component.as_os_str());
    }
    relative
}

fn lexical_normalize(path: &Path) -> std::path::PathBuf {
    use std::path::Component;
    let mut normalized = std::path::PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

fn replace_in_file(file: &Path, from: &Path, to: &Path) {
    let text = std::fs::read_to_string(file)
        .unwrap_or_else(|error| panic!("read {}: {error}", file.display()));
    let replaced = text.replace(&*from.to_string_lossy(), &to.to_string_lossy());
    if replaced != text {
        std::fs::write(file, replaced)
            .unwrap_or_else(|error| panic!("write {}: {error}", file.display()));
    }
}

// WHY: modification times are kept so jj's working-copy state still matches the
// files it describes.
fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap_or_else(|error| panic!("create {}: {error}", to.display()));
    for entry in
        std::fs::read_dir(from).unwrap_or_else(|error| panic!("read {}: {error}", from.display()))
    {
        let entry = entry.unwrap();
        let source = entry.path();
        let target = to.join(entry.file_name());
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            copy_tree(&source, &target);
        } else if kind.is_symlink() {
            #[cfg(unix)]
            std::os::unix::fs::symlink(std::fs::read_link(&source).unwrap(), &target).unwrap();
            #[cfg(not(unix))]
            std::fs::copy(&source, &target).unwrap();
        } else {
            std::fs::copy(&source, &target).unwrap_or_else(|error| {
                panic!("copy {} to {}: {error}", source.display(), target.display())
            });
            if let Ok(modified) = entry.metadata().and_then(|metadata| metadata.modified()) {
                // WHY: git's objects are read-only and their times are irrelevant.
                let _ = std::fs::File::options()
                    .write(true)
                    .open(&target)
                    .and_then(|file| file.set_modified(modified));
            }
        }
    }
}

// WHY: jj's `workspace_store/index` is a protobuf whose entries (field 1) hold a
// name (field 1) and a repo-relative path (field 2), all length-delimited; any
// other shape panics so a jj format change fails loudly.
fn rewrite_workspace_index(bytes: &[u8], mut path: impl FnMut(&str) -> String) -> Vec<u8> {
    fn varint(bytes: &[u8], at: &mut usize) -> u64 {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = *bytes
                .get(*at)
                .expect("truncated varint in jj's workspace index");
            *at += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return value;
            }
        }
        panic!("overlong varint in jj's workspace index")
    }
    fn put_varint(out: &mut Vec<u8>, mut value: u64) {
        while value >= 0x80 {
            out.push(value as u8 | 0x80);
            value >>= 7;
        }
        out.push(value as u8);
    }
    fn fields(bytes: &[u8]) -> Vec<(u64, &[u8])> {
        let mut at = 0;
        let mut fields = Vec::new();
        while at < bytes.len() {
            let tag = varint(bytes, &mut at);
            assert_eq!(
                tag & 7,
                2,
                "jj's workspace index has a non-length field {tag}"
            );
            let len = varint(bytes, &mut at) as usize;
            fields.push((tag, &bytes[at..at + len]));
            at += len;
        }
        fields
    }
    fn put_field(out: &mut Vec<u8>, tag: u64, value: &[u8]) {
        put_varint(out, tag);
        put_varint(out, value.len() as u64);
        out.extend_from_slice(value);
    }

    let mut out = Vec::new();
    for (tag, entry) in fields(bytes) {
        assert_eq!(tag >> 3, 1, "unexpected field in jj's workspace index");
        let mut rewritten = Vec::new();
        for (field, value) in fields(entry) {
            if field >> 3 == 2 {
                let old = std::str::from_utf8(value).expect("a UTF-8 workspace path");
                put_field(&mut rewritten, field, path(old).as_bytes());
            } else {
                put_field(&mut rewritten, field, value);
            }
        }
        put_field(&mut out, tag, &rewritten);
    }
    out
}

pub fn git(repo: &Path, args: &[&str]) {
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

pub fn init_project(repo: &Path) {
    git(repo, &["init", "-q", "-b", "main"]);
    git(repo, &["config", "user.email", "p@e.com"]);
    git(repo, &["config", "user.name", "P"]);
    // WHY: any `git commit` may start a detached `git gc --auto` that repacks the
    // store behind a test's back, deleting packs the test is about to inspect.
    git(repo, &["config", "gc.auto", "0"]);
    git(repo, &["config", "maintenance.auto", "false"]);
    std::fs::write(repo.join("shared.rs"), "base\n").unwrap();
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", "base"]);
}

pub fn provisioned_project(bin: &str, repo: &Path, store: &Path, workspaces: &[(&Path, &str)]) {
    let branches: Vec<&str> = workspaces.iter().map(|(_, branch)| *branch).collect();
    let template = VcsTemplate::get(
        bin,
        &format!("cairn_vcs::jj::testing::provisioned_project {branches:?}"),
        false,
        branches.len(),
        |jj, layout| {
            init_project(&layout.repo);
            ensure_project_store(jj, &layout.store, &layout.repo).unwrap();
            for (workspace, branch) in layout.workspaces.iter().zip(&branches) {
                add_workspace(jj, &layout.store, workspace, branch, "main", None).unwrap();
            }
        },
    );
    template.materialize(&VcsLayout {
        repo: repo.to_path_buf(),
        store: store.to_path_buf(),
        origin: None,
        workspaces: workspaces
            .iter()
            .map(|(path, _)| path.to_path_buf())
            .collect(),
    });
}

pub fn git_stdout(repo: &Path, args: &[&str]) -> String {
    let out = cairn_platform::env::git()
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?} failed");
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

pub fn push_bookmark_to_origin(jj: &JjEnv, store: &Path, branch: &str) {
    jj.run(
        store,
        &[
            "git",
            "push",
            "--remote",
            "origin",
            "--bookmark",
            branch,
            "--ignore-working-copy",
        ],
        "test fixture: push bookmark to origin",
    )
    .unwrap();
}

// WHY: each call commits at a strictly later time: git commit times have
// one-second resolution, so a rolled-back and repeated rebase would mint the id
// of the one it undid, and jj refuses a new commit it already indexed.
pub fn rebase_recording_conflict(jj: &JjEnv, store: &Path, branch: &str, dest: &str) {
    let timestamp = format!("debug.commit-timestamp={}", unique_commit_timestamp());
    jj.run(
        store,
        &[
            "rebase",
            "-b",
            branch,
            "-o",
            dest,
            "--ignore-working-copy",
            "--config",
            &timestamp,
        ],
        "test fixture: unguarded rebase",
    )
    .unwrap();
}

fn unique_commit_timestamp() -> String {
    use std::sync::atomic::{AtomicI64, Ordering};
    static LAST: AtomicI64 = AtomicI64::new(0);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let next = |last: i64| last.max(now - 1) + 1;
    let secs = next(
        LAST.try_update(Ordering::SeqCst, Ordering::SeqCst, |last| Some(next(last)))
            .unwrap(),
    );
    // WHY: Howard Hinnant's days-from-civil algorithm.
    let (days, of_day) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        of_day / 3_600,
        of_day % 3_600 / 60,
        of_day % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixture_commit_timestamps_are_rfc3339_and_strictly_increasing() {
        let first = unique_commit_timestamp();
        let second = unique_commit_timestamp();
        assert!(second > first, "{first} then {second}");
    }

    #[test]
    fn an_unresolvable_jj_records_the_calling_test_as_a_jj_skip() {
        let mut recorded = Vec::new();
        let bin: Option<String> = skip_unless_jj(None, |test, reason| {
            recorded.push((test.to_string(), reason.to_string()))
        });
        assert_eq!(bin, None);
        assert_eq!(
            recorded,
            vec![(
                "an_unresolvable_jj_records_the_calling_test_as_a_jj_skip".to_string(),
                JJ_UNAVAILABLE_SKIP_REASON.to_string()
            )]
        );
    }

    #[test]
    fn an_unresolvable_jj_is_recorded_as_a_skip_never_a_silent_pass() {
        let dir = tempfile::tempdir().unwrap();
        let empty_path_dir = dir.path().join("empty-path");
        std::fs::create_dir(&empty_path_dir).unwrap();
        let candidates = [
            dir.path().join("no-such-dir").join("jj"),
            empty_path_dir.join("jj"),
        ]
        .map(|path| path.to_string_lossy().into_owned());
        let resolved = resolve_jj_among(candidates);
        assert_eq!(resolved, None);

        let log = dir.path().join("skips.log");
        let guarded = skip_unless_jj(resolved, |test, reason| {
            cairn_common::skip_ledger::record_skip_to(&log, test, reason)
        });
        assert_eq!(guarded, None);
        assert_eq!(
            std::fs::read_to_string(&log).unwrap(),
            "an_unresolvable_jj_is_recorded_as_a_skip_never_a_silent_pass\tjj-unavailable\n"
        );
    }

    #[test]
    fn a_workspace_index_rewrite_changes_only_paths() {
        // WHY: two entries as jj 0.42 writes them: `default` at the store and `w1`.
        let index = b"\n\x11\n\x07default\x12\x06../../\n\x18\n\x02w1\x12\x12../../../../ws/one";
        assert_eq!(
            rewrite_workspace_index(index, str::to_string),
            index.to_vec()
        );
        let moved = rewrite_workspace_index(index, |path| path.replace("ws/one", "elsewhere/w"));
        let mut seen = Vec::new();
        rewrite_workspace_index(&moved, |path| {
            seen.push(path.to_string());
            path.to_string()
        });
        assert_eq!(seen, ["../../", "../../../../elsewhere/w"]);
    }

    #[test]
    fn relative_paths_climb_to_the_common_ancestor() {
        assert_eq!(
            relative_path(
                Path::new("/t/ws/a/.jj"),
                Path::new("/t/home/store/.jj/repo")
            ),
            Path::new("../../../home/store/.jj/repo")
        );
        assert_eq!(
            lexical_normalize(Path::new("/t/store/.jj/repo/../../../ws/0")),
            Path::new("/t/ws/0")
        );
    }

    fn tree_digest(dir: &Path) -> String {
        fn walk(root: &Path, dir: &Path, files: &mut Vec<(String, Vec<u8>)>) {
            for entry in std::fs::read_dir(dir).unwrap().flatten() {
                let path = entry.path();
                if entry.file_type().unwrap().is_dir() {
                    walk(root, &path, files);
                } else {
                    let name = path
                        .strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .into_owned();
                    files.push((name, std::fs::read(&path).unwrap()));
                }
            }
        }
        let mut files = Vec::new();
        walk(dir, dir, &mut files);
        files.sort();
        cairn_common::test_seal::cache_key(
            files
                .iter()
                .flat_map(|(name, bytes)| [name.as_bytes(), bytes.as_slice()]),
        )
    }

    struct Sibling {
        _dirs: [tempfile::TempDir; 3],
        jj: JjEnv,
        repo: std::path::PathBuf,
        store: std::path::PathBuf,
        ws: std::path::PathBuf,
    }

    const ISOLATED: &str = "agent/isolated";

    fn sibling(bin: &str, template: &VcsTemplate) -> Sibling {
        let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
        let [home, repo, workspaces] = &dirs;
        let store = home.path().join("jj-stores").join("project");
        let ws = workspaces.path().join("isolated");
        template.materialize(&VcsLayout {
            repo: repo.path().to_path_buf(),
            store: store.clone(),
            origin: None,
            workspaces: vec![ws.clone()],
        });
        Sibling {
            jj: JjEnv::with_binary(bin, home.path()),
            repo: repo.path().to_path_buf(),
            _dirs: dirs,
            store,
            ws,
        }
    }

    #[test]
    fn sibling_copies_of_a_template_stay_independent_under_parallel_jj_writes() {
        let Some(bin) = jj_bin() else { return };
        let template = VcsTemplate::get(
            &bin,
            "cairn_vcs::jj::testing::tests isolation",
            false,
            1,
            |jj, layout| {
                init_project(&layout.repo);
                ensure_project_store(jj, &layout.store, &layout.repo).unwrap();
                add_workspace(
                    jj,
                    &layout.store,
                    &layout.workspaces[0],
                    ISOLATED,
                    "main",
                    None,
                )
                .unwrap();
            },
        );
        let published = tree_digest(template.dir());
        let siblings = [sibling(&bin, &template), sibling(&bin, &template)];

        // WHY: raw jj processes, not `JjEnv::run`, whose test-build lock would
        // serialize the two siblings.
        let start = std::sync::Barrier::new(siblings.len());
        let tips: Vec<String> = std::thread::scope(|scope| {
            let writers: Vec<_> = siblings
                .iter()
                .enumerate()
                .map(|(index, sibling)| {
                    let start = &start;
                    let bin = &bin;
                    scope.spawn(move || {
                        let jj = |cwd: &Path, args: &[&str]| {
                            let output = cairn_platform::env::command(bin)
                                .args(args)
                                .current_dir(cwd)
                                .envs(sibling.jj.shell_env())
                                .output()
                                .unwrap();
                            assert!(output.status.success(), "jj {args:?}: {output:?}");
                            String::from_utf8(output.stdout).unwrap().trim().to_string()
                        };
                        std::fs::write(sibling.ws.join(format!("sibling-{index}.rs")), "own\n")
                            .unwrap();
                        start.wait();
                        jj(&sibling.ws, &["commit", "-m", &format!("sibling {index}")]);
                        jj(&sibling.ws, &["bookmark", "set", ISOLATED, "-r", "@-"]);
                        jj(&sibling.store, &["git", "export", "--ignore-working-copy"]);
                        jj(
                            &sibling.store,
                            &[
                                "log",
                                "-r",
                                ISOLATED,
                                "--no-graph",
                                "-T",
                                "commit_id",
                                "--ignore-working-copy",
                            ],
                        )
                    })
                })
                .collect();
            writers
                .into_iter()
                .map(|writer| writer.join().unwrap())
                .collect()
        });

        assert_ne!(tips[0], tips[1]);
        for (index, sibling) in siblings.iter().enumerate() {
            let files = file_list(&sibling.jj, &sibling.store, ISOLATED, "").unwrap();
            assert_eq!(
                files,
                ["shared.rs".to_string(), format!("sibling-{index}.rs")]
            );
            let has_commit = |commit: &str| {
                cairn_platform::env::git()
                    .args(["cat-file", "-e", &format!("{commit}^{{commit}}")])
                    .current_dir(&sibling.repo)
                    .status()
                    .unwrap()
                    .success()
            };
            assert!(has_commit(&tips[index]), "sibling {index} lost its commit");
            assert!(
                !has_commit(&tips[1 - index]),
                "sibling {index}'s repository holds its sibling's commit"
            );
            let git_target =
                std::fs::read_to_string(sibling.store.join(".jj/repo/store/git_target")).unwrap();
            assert_eq!(
                canonical(Path::new(git_target.trim())),
                canonical(&sibling.repo.join(".git"))
            );
            let root = sibling
                .jj
                .run(
                    &sibling.store,
                    &[
                        "workspace",
                        "root",
                        "--name",
                        &workspace_name_for_branch(ISOLATED),
                        "--ignore-working-copy",
                    ],
                    "workspace root",
                )
                .unwrap();
            assert_eq!(canonical(Path::new(&root)), canonical(&sibling.ws));
        }
        assert_eq!(
            tree_digest(template.dir()),
            published,
            "the published template must never change"
        );
    }

    #[test]
    fn a_resolved_jj_records_nothing() {
        let bin = skip_unless_jj(Some("/opt/jj".to_string()), |test, reason| {
            panic!("recorded {test} as skipped ({reason}) although jj resolved")
        });
        assert_eq!(bin.as_deref(), Some("/opt/jj"));
    }
}
