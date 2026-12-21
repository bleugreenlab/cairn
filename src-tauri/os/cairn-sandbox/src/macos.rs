use super::{
    escape_sbpl, Confinement, NestedSandboxWriteProbe, OperatorCredentialFloor, SandboxPolicy,
};
use cairn_common::executor_protocol::{
    ViolationRecoveryEvidence, ViolationRecoveryOutcome, ViolationStreamAccess,
};
use std::collections::VecDeque;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant, SystemTime};

pub(crate) fn darwin_user_temp_dir() -> Option<PathBuf> {
    const CS_DARWIN_USER_TEMP_DIR: libc::c_int = 65537;
    darwin_user_dir(CS_DARWIN_USER_TEMP_DIR)
}

pub(crate) fn darwin_user_metal_cache_dir() -> Option<PathBuf> {
    const CS_DARWIN_USER_CACHE_DIR: libc::c_int = 65538;
    metal_cache_leaf(&darwin_user_dir(CS_DARWIN_USER_CACHE_DIR)?)
}

fn metal_cache_leaf(parent: &Path) -> Option<PathBuf> {
    Some(parent.canonicalize().ok()?.join("com.apple.metal"))
}

fn darwin_user_dir(name: libc::c_int) -> Option<PathBuf> {
    use std::os::unix::ffi::OsStringExt as _;
    extern "C" {
        fn confstr(name: libc::c_int, buf: *mut libc::c_char, len: libc::size_t) -> libc::size_t;
    }
    let mut buf = vec![0u8; libc::PATH_MAX as usize];
    // SAFETY: `buf` is writable for `buf.len()` bytes, and confstr writes at
    // most that many, NUL included.
    let needed = unsafe { confstr(name, buf.as_mut_ptr().cast(), buf.len()) };
    if needed <= 1 || needed > buf.len() || buf[needed - 1] != 0 || buf[..needed - 1].contains(&0) {
        return None;
    }
    buf.truncate(needed - 1);
    let dir = PathBuf::from(std::ffi::OsString::from_vec(buf));
    dir.is_absolute().then_some(dir)
}

pub(crate) fn current_process_is_confined() -> bool {
    process_confinement().unwrap_or(true)
}

pub(crate) fn process_confinement() -> Option<bool> {
    static CONFINED: OnceLock<Option<bool>> = OnceLock::new();
    *CONFINED.get_or_init(|| {
        // WHY: sandbox_check reports the platform baseline as denied even for writes a shell can make, so it cannot tell whether a profile is inherited.
        cairn_common::spawn::command("/usr/bin/sandbox-exec")
            .args(["-p", "(version 1)(allow default)", "/usr/bin/true"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .ok()
            .map(|status| !status.success())
    })
}

pub(crate) fn probe_nested_sandbox_write_under(outer: &Confinement) -> NestedSandboxWriteProbe {
    let outcome = tempfile::tempdir().map(|dir| {
        let root = dir
            .path()
            .canonicalize()
            .unwrap_or_else(|_| dir.path().into());
        let probe = root.join("probe");
        let inner = Confinement::Fenced(SandboxPolicy::for_run(&root, &[], Vec::new()));
        let (inner_program, inner_args) = inner.wrap_argv(
            "/bin/sh",
            &["-c".to_string(), "echo ok > probe".to_string()],
        );
        let (program, args) = outer.wrap_argv(&inner_program, &inner_args);
        let mut command = cairn_common::spawn::command(&program);
        command.args(&args).current_dir(&root).stdin(Stdio::null());
        match outer
            .install_pre_exec(&mut command)
            .and_then(|()| command.output())
        {
            Ok(output) if output.status.success() && probe.exists() => NestedSandboxWriteProbe {
                available: true,
                apply_refused: false,
                detail: "an in-bounds temp write succeeded under a nested Seatbelt profile".into(),
            },
            Ok(output) => {
                let stderr = String::from_utf8_lossy(&output.stderr);
                NestedSandboxWriteProbe {
                    available: false,
                    apply_refused: output.status.code() == Some(71)
                        && stderr.contains("sandbox_apply"),
                    detail: format!(
                        "nested Seatbelt in-bounds temp write refused (exit {:?}): {}",
                        output.status.code(),
                        stderr.lines().next().unwrap_or("no stderr")
                    ),
                }
            }
            Err(error) => NestedSandboxWriteProbe {
                available: false,
                apply_refused: false,
                detail: format!("could not launch nested Seatbelt probe: {error}"),
            },
        }
    });
    outcome.unwrap_or_else(|error| NestedSandboxWriteProbe {
        available: false,
        apply_refused: false,
        detail: format!("could not create nested Seatbelt probe directory: {error}"),
    })
}

pub(crate) fn sbpl_profile(policy: &SandboxPolicy, floor: &OperatorCredentialFloor) -> String {
    sbpl_profile_with_metal_leaf(policy, floor, crate::account_metal_cache_grant().as_deref())
}

fn sbpl_profile_with_metal_leaf(
    policy: &SandboxPolicy,
    floor: &OperatorCredentialFloor,
    metal_leaf: Option<&Path>,
) -> String {
    let subpath_rules = |paths: &[PathBuf]| subpath_rules_with_metal_leaf(paths, metal_leaf);
    let mut out = String::new();
    out.push_str("(version 1)\n");
    out.push_str("(allow default)\n");
    let report = format!("(with message \"{}\")", policy.violation_tag.as_str());
    out.push_str(&format!("(deny file-write* (subpath \"/\") {report})\n"));
    // WHY: a quiet deny must precede every allow, so each allow wins over it exactly as it wins over the reported deny.
    let quiet = match &policy.reach.reads {
        crate::ReadScope::Withholding { quiet, .. } => quiet.as_slice(),
        _ => &[],
    };
    let quiet_subtrees: Vec<PathBuf> = quiet
        .iter()
        .filter_map(|probe| match probe {
            crate::QuietProbe::Subtree(path) => Some(path.clone()),
            crate::QuietProbe::Xattr(_) => None,
        })
        .collect();
    let quiet_xattrs: Vec<PathBuf> = quiet
        .iter()
        .filter_map(|probe| match probe {
            crate::QuietProbe::Xattr(path) => Some(path.clone()),
            crate::QuietProbe::Subtree(_) => None,
        })
        .collect();
    if !quiet_subtrees.is_empty() {
        out.push_str(&format!(
            "(deny file-write* {} (with no-report))\n",
            subpath_rules(&quiet_subtrees)
        ));
    }
    if !quiet_xattrs.is_empty() {
        out.push_str(&format!(
            "(deny file-write-xattr {} (with no-report))\n",
            literal_rules(&quiet_xattrs)
        ));
    }

    let mut writable: Vec<PathBuf> = policy.writable_paths();
    writable.push(PathBuf::from("/dev"));

    let writable_rules = join_rules(
        &subpath_rules(&writable),
        &regex_rules(&policy.writable_regex),
    );
    if !writable_rules.is_empty() {
        out.push_str(&format!("(allow file-write* {})\n", writable_rules));
    }

    match &policy.reach.reads {
        crate::ReadScope::Broad => {
            let deny_rules = subpath_rules(&policy.deny_read);
            if !deny_rules.is_empty() {
                out.push_str(&format!("(deny file-read* {deny_rules} {report})\n"));
            }

            let mut readable: Vec<PathBuf> = policy.readable_paths();
            readable.extend(policy.readonly_projections.iter().cloned());
            readable.push(PathBuf::from("/dev"));
            let read_allow_rules = join_rules(
                &subpath_rules(&readable),
                &regex_rules(&policy.writable_regex),
            );
            if !read_allow_rules.is_empty() {
                out.push_str(&format!("(allow file-read* {})\n", read_allow_rules));
            }
        }
        crate::ReadScope::Allowlist { roots } => {
            // WHY: bun opens / at startup and aborts when refused, so the root node stays readable while its children stay closed.
            out.push_str(&format!("(deny file-read* (subpath \"/\") {report})\n"));
            out.push_str("(allow file-read-metadata)\n");
            out.push_str("(allow file-read* (literal \"/\"))\n");
            let mut readable: Vec<PathBuf> = roots.clone();
            readable.extend(policy.readonly_projections.iter().cloned());
            readable.extend(policy.writable_paths());
            readable.push(PathBuf::from("/dev"));
            out.push_str(&format!(
                "(allow file-read* {})\n",
                subpath_rules(&readable)
            ));
        }
        crate::ReadScope::Withholding {
            withheld,
            carved,
            listable,
            quiet: _,
        } => {
            out.push_str(&format!(
                "(deny file-read* {} {report})\n",
                subpath_rules(withheld)
            ));
            let roots: Vec<PathBuf> = withheld
                .iter()
                .map(|root| canonicalize_best_effort(root))
                .collect();
            let quiet_reads: Vec<PathBuf> = quiet_subtrees
                .iter()
                .filter(|path| {
                    let path = canonicalize_best_effort(path);
                    roots
                        .iter()
                        .any(|root| path != *root && path.starts_with(root))
                })
                .cloned()
                .collect();
            if !quiet_reads.is_empty() {
                out.push_str(&format!(
                    "(deny file-read* {} (with no-report))\n",
                    subpath_rules(&quiet_reads)
                ));
            }
            out.push_str("(allow file-read-metadata)\n");
            let mut readable: Vec<PathBuf> = carved.clone();
            readable.extend(policy.readonly_projections.iter().cloned());
            readable.extend(policy.writable_paths());
            // WHY: bun reads its working directory's ancestors, so each directory down to an opened path stays listable by name.
            let ancestors = withheld_ancestors(&readable, listable);
            if !ancestors.is_empty() {
                out.push_str(&format!("(allow file-read* {ancestors})\n"));
            }
            readable.push(PathBuf::from("/dev"));
            out.push_str(&format!(
                "(allow file-read* {})\n",
                subpath_rules(&readable)
            ));
        }
    }

    if let crate::NetworkScope::Loopback { ports } = &policy.reach.network {
        out.push_str(&format!("(deny network* {report})\n"));
        for port in ports {
            out.push_str(&format!(
                "(allow network-bind network-inbound (local ip \"localhost:{port}\"))\n"
            ));
            out.push_str(&format!(
                "(allow network-outbound (remote ip \"localhost:{port}\"))\n"
            ));
        }
        out.push_str(&format!("(deny mach-lookup {report})\n"));
        out.push_str(
            "(allow mach-lookup (global-name \"com.apple.SystemConfiguration.configd\"))\n",
        );
    }

    if let crate::NetworkScope::RelayOnly { port } = policy.reach.network {
        out.push_str(&format!("(deny network* {report})\n"));
        out.push_str(&format!(
            "(allow network-outbound (remote ip \"localhost:{port}\"))\n"
        ));
        for socket in &policy.control_sockets {
            out.push_str(&format!(
                "(allow network-outbound (remote unix-socket (path-literal \"{}\")))\n",
                escape_sbpl(&canonicalize_best_effort(socket).to_string_lossy())
            ));
        }
        out.push_str(&format!("(deny mach-lookup {report})\n"));
    }

    // WHY: Seatbelt's (target others) matches nothing, so the filter is (require-not (target self)).
    if matches!(policy.reach.reads, crate::ReadScope::Allowlist { .. }) {
        out.push_str(&format!(
            "(deny process-info* (require-not (target self)) {report})\n"
        ));
        out.push_str(&format!(
            "(deny signal (require-not (target self)) {report})\n"
        ));
    }

    if let Some(home) = floor.os_home() {
        let withheld: Vec<PathBuf> = policy
            .withheld_login_paths(home)
            .into_iter()
            .map(|(_, path)| path)
            .collect();
        if !withheld.is_empty() {
            out.push_str(&format!(
                ";; withheld logins: not a fence rule, never granted\n(deny file-read* file-write* {} {report})\n",
                subpath_rules(&withheld)
            ));
        }
    }

    // WHY: Seatbelt applies the last matching rule, so the floor must follow every allow or a grant can reopen it.
    out.push_str(&floor.sbpl_rules_for_projections(&policy.readonly_projections));

    out
}

fn join_rules(a: &str, b: &str) -> String {
    match (a.is_empty(), b.is_empty()) {
        (true, true) => String::new(),
        (false, true) => a.to_string(),
        (true, false) => b.to_string(),
        (false, false) => format!("{a} {b}"),
    }
}

fn regex_rules(patterns: &[String]) -> String {
    let mut seen: Vec<String> = Vec::new();
    for p in patterns {
        let escaped = p.replace('"', "\\\"");
        let clause = format!("(regex #\"{}\")", escaped);
        if !seen.contains(&clause) {
            seen.push(clause);
        }
    }
    seen.join(" ")
}

pub(crate) fn wrap_argv(
    program: &str,
    args: &[String],
    policy: &SandboxPolicy,
) -> (String, Vec<String>) {
    crate::wrap_argv(program, args, policy)
}

pub(crate) fn wrap_argv_with_profile(
    program: &str,
    args: &[String],
    profile: String,
) -> (String, Vec<String>) {
    let mut wrapped = vec!["-p".to_string(), profile, program.to_string()];
    wrapped.extend(args.iter().cloned());
    ("/usr/bin/sandbox-exec".to_string(), wrapped)
}

fn subpath_rules_with_metal_leaf(paths: &[PathBuf], metal_leaf: Option<&Path>) -> String {
    let mut seen: Vec<String> = Vec::new();
    for p in paths {
        let canonical = if metal_leaf == Some(p.as_path()) {
            p.clone()
        } else {
            canonicalize_best_effort(p)
        };
        let literal = escape_sbpl(&canonical.to_string_lossy());
        let clause = format!("(subpath \"{}\")", literal);
        if !seen.contains(&clause) {
            seen.push(clause);
        }
    }
    seen.join(" ")
}

fn literal_rules(paths: &[PathBuf]) -> String {
    let mut seen: Vec<String> = Vec::new();
    for path in paths {
        let clause = format!(
            "(literal \"{}\")",
            escape_sbpl(&canonicalize_best_effort(path).to_string_lossy())
        );
        if !seen.contains(&clause) {
            seen.push(clause);
        }
    }
    seen.join(" ")
}

fn withheld_ancestors(opened: &[PathBuf], withheld: &[PathBuf]) -> String {
    let roots: Vec<PathBuf> = withheld
        .iter()
        .map(|root| canonicalize_best_effort(root))
        .collect();
    let mut seen: Vec<String> = Vec::new();
    for path in opened {
        let path = canonicalize_best_effort(path);
        for ancestor in path.ancestors().skip(1) {
            if !roots.iter().any(|root| ancestor.starts_with(root)) {
                break;
            }
            let clause = format!("(literal \"{}\")", escape_sbpl(&ancestor.to_string_lossy()));
            if !seen.contains(&clause) {
                seen.push(clause);
            }
        }
    }
    seen.join(" ")
}

fn canonicalize_best_effort(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxViolation {
    pub(crate) operation: String,
    pub(crate) path: PathBuf,
}

pub(crate) fn detect_violation(
    tag: &crate::ViolationTag,
    since: SystemTime,
) -> Option<SandboxViolation> {
    let stream = watchers().current()?;
    stream.await_tagged(tag.as_str(), since, VIOLATION_ARRIVAL_WAIT)
}

pub(crate) fn detect_violations(
    tag: &crate::ViolationTag,
    since: SystemTime,
) -> Vec<SandboxViolation> {
    watchers()
        .current()
        .map(|stream| {
            stream.tagged_violations(
                tag.as_str(),
                since,
                VIOLATION_ARRIVAL_WAIT,
                VIOLATION_SETTLE,
            )
        })
        .unwrap_or_default()
}

const VIOLATION_SETTLE: Duration = Duration::from_millis(250);

const VIOLATION_ARRIVAL_WAIT: Duration = Duration::from_millis(1500);

const KERNEL_SANDBOX_SENDER: &str = "/Sandbox";

fn tied_to_this_process(argv: &[&str]) -> Command {
    const WRAPPER: &str = r#"exec 3<&0
"$@" </dev/null &
l=$!
{ read -r _ <&3; kill "$l"; } >/dev/null 2>&1 &
k=$!
trap 'kill "$l" "$k" 2>/dev/null' TERM
wait "$l"
kill "$k" 2>/dev/null"#;
    let mut command = cairn_common::spawn::command("/bin/sh");
    command
        .args(["-c", WRAPPER, "sh"])
        .args(argv)
        .stdin(Stdio::piped());
    command
}

fn stream_access() -> ViolationStreamAccess {
    if account_is_admin() {
        ViolationStreamAccess::Admin
    } else {
        ViolationStreamAccess::SudoRule
    }
}

fn account_is_admin() -> bool {
    extern "C" {
        fn mbr_uid_to_uuid(uid: libc::uid_t, uu: *mut u8) -> libc::c_int;
        fn mbr_gid_to_uuid(gid: libc::gid_t, uu: *mut u8) -> libc::c_int;
        fn mbr_check_membership(
            user: *const u8,
            group: *const u8,
            ismember: *mut libc::c_int,
        ) -> libc::c_int;
    }
    let Some(admin) = group_id(c"admin") else {
        return false;
    };
    let (mut user, mut group, mut member) = ([0u8; 16], [0u8; 16], 0);
    // SAFETY: each uuid buffer is the 16 bytes a `uuid_t` is, and every
    // pointer outlives its call.
    unsafe {
        mbr_uid_to_uuid(libc::geteuid(), user.as_mut_ptr()) == 0
            && mbr_gid_to_uuid(admin, group.as_mut_ptr()) == 0
            && mbr_check_membership(user.as_ptr(), group.as_ptr(), &mut member) == 0
            && member != 0
    }
}

fn group_id(name: &std::ffi::CStr) -> Option<libc::gid_t> {
    // SAFETY: `group` and `buffer` outlive the call, and `found` is only
    // dereferenced when the call set it to point at `group`.
    unsafe {
        let mut group: libc::group = std::mem::zeroed();
        let mut buffer = vec![0 as libc::c_char; 16 * 1024];
        let mut found: *mut libc::group = std::ptr::null_mut();
        let status = libc::getgrnam_r(
            name.as_ptr(),
            &mut group,
            buffer.as_mut_ptr(),
            buffer.len(),
            &mut found,
        );
        (status == 0 && !found.is_null()).then(|| (*found).gr_gid)
    }
}

fn refusal_reason(
    access: ViolationStreamAccess,
    spawned: &str,
    exit: Option<i32>,
    printed: &str,
) -> String {
    let printed = printed.trim();
    let said = if printed.is_empty() {
        "nothing on stderr".to_string()
    } else {
        format!("{printed:?}")
    };
    let ended = exit.map_or_else(
        || "was stopped by a signal".to_string(),
        |code| format!("exited {code}"),
    );
    match access {
        ViolationStreamAccess::SudoRule
            if exit == Some(126) || printed.contains("Operation not permitted") =>
        {
            format!(
                "the fence refused sudo: this process runs under a Seatbelt profile, which refuses sudo before any sudoers rule is consulted, so it cannot start the violation stream (`{spawned}` {ended}: {said})"
            )
        }
        ViolationStreamAccess::SudoRule
            if printed.contains("password is required")
                || printed.contains("not allowed to execute") =>
        {
            format!(
                "sudo rule absent: this executor account is not in admin and no installed sudoers rule permits it exactly `{}` (`{spawned}` {ended}: {said}); the operator installs the rule with `sudo scripts/setup-self-hosted-runner-macos.sh --executor-user <account>`",
                crate::violation_stream_sudoers_command()
            )
        }
        ViolationStreamAccess::SudoRule => {
            format!("sudo did not start the violation stream: `{spawned}` {ended}: {said}")
        }
        ViolationStreamAccess::Admin => {
            format!("the violation stream did not start: `{spawned}` {ended}: {said}")
        }
    }
}

pub(crate) struct ViolationStream {
    seen: Mutex<Seen>,
    arrived: Condvar,
    alive: AtomicBool,
    access: ViolationStreamAccess,
    spawned: String,
    wrapper: Mutex<Option<std::process::Child>>,
    lifeline: Mutex<Option<std::process::ChildStdin>>,
}

#[derive(Default)]
struct Seen {
    violations: VecDeque<(SystemTime, String, SandboxViolation)>,
    #[cfg(test)]
    violation_evictions: u64,
    denials: VecDeque<(SystemTime, String, String)>,
    #[cfg(test)]
    rejected: VecDeque<String>,
}

impl Seen {
    fn push_violation(&mut self, now: SystemTime, tag: String, violation: SandboxViolation) {
        while self.violations.len() >= KEPT_VIOLATIONS
            || self.violations.front().is_some_and(|(at, ..)| {
                now.duration_since(*at).unwrap_or_default() > VIOLATION_RETENTION
            })
        {
            self.violations.pop_front();
            #[cfg(test)]
            {
                self.violation_evictions += 1;
            }
        }
        self.violations.push_back((now, tag, violation));
    }
}

struct RecoveryMeasurement {
    access: ViolationStreamAccess,
    outcome: ViolationRecoveryOutcome,
    at: Instant,
    at_unix_ms: u64,
}

impl RecoveryMeasurement {
    fn now(access: ViolationStreamAccess, outcome: ViolationRecoveryOutcome) -> Self {
        Self {
            access,
            outcome,
            at: Instant::now(),
            at_unix_ms: crate::nested::unix_now_ms(),
        }
    }

    fn refused(refusal: &StreamRefusal) -> Self {
        Self {
            access: refusal.access,
            outcome: ViolationRecoveryOutcome::Unmeasured {
                reason: refusal.reason.clone(),
            },
            at: refusal.at,
            at_unix_ms: refusal.at_unix_ms,
        }
    }
}

#[derive(Clone)]
struct StreamRefusal {
    access: ViolationStreamAccess,
    at: Instant,
    at_unix_ms: u64,
    reason: String,
}

impl StreamRefusal {
    fn now(access: ViolationStreamAccess, reason: String) -> Self {
        Self {
            access,
            at: Instant::now(),
            at_unix_ms: crate::nested::unix_now_ms(),
            reason,
        }
    }
}

enum StreamSlot {
    Running(Arc<ViolationStream>),
    Refused(StreamRefusal),
}

enum StreamStart {
    Announced,
    Ended(Option<i32>),
}

const STREAM_RETRY_AFTER: Duration = Duration::from_secs(60);
const STREAM_LINGER: Duration = Duration::from_secs(60);
const STREAM_READY_WAIT: Duration = Duration::from_secs(2);
const COMPLAINT_WAIT: Duration = Duration::from_millis(500);
const COMPLAINT_LIMIT: usize = 4096;
const KEPT_VIOLATIONS: usize = 1024;
const VIOLATION_RETENTION: Duration = Duration::from_secs(600);

pub(crate) struct Watchers {
    state: Mutex<WatchState>,
    recovery: Mutex<Option<RecoveryMeasurement>>,
    live: Arc<AtomicUsize>,
    linger: Duration,
    access: fn() -> ViolationStreamAccess,
    argv: Box<dyn Fn(ViolationStreamAccess) -> Vec<String> + Send + Sync>,
}

#[derive(Default)]
struct WatchState {
    slot: Option<StreamSlot>,
    leases: usize,
    idle_since: Option<Instant>,
    lingering: bool,
}

pub struct ViolationLease {
    watchers: Arc<Watchers>,
    stream: Result<Arc<ViolationStream>, StreamRefusal>,
}

impl Drop for ViolationLease {
    fn drop(&mut self) {
        self.watchers.release();
    }
}

fn watchers() -> &'static Arc<Watchers> {
    static WATCHERS: OnceLock<Arc<Watchers>> = OnceLock::new();
    WATCHERS.get_or_init(|| {
        Watchers::new(
            STREAM_LINGER,
            stream_access,
            Box::new(crate::violation_stream_spawn_argv),
        )
    })
}

impl Watchers {
    fn new(
        linger: Duration,
        access: fn() -> ViolationStreamAccess,
        argv: Box<dyn Fn(ViolationStreamAccess) -> Vec<String> + Send + Sync>,
    ) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(WatchState::default()),
            recovery: Mutex::new(None),
            live: Arc::new(AtomicUsize::new(0)),
            linger,
            access,
            argv,
        })
    }

    fn state(&self) -> MutexGuard<'_, WatchState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn lease(self: &Arc<Self>) -> ViolationLease {
        let mut state = self.state();
        state.leases += 1;
        state.idle_since = None;
        let stream = self.running_or_refusal(&mut state);
        ViolationLease {
            watchers: self.clone(),
            stream,
        }
    }

    fn running_or_refusal(
        &self,
        state: &mut WatchState,
    ) -> Result<Arc<ViolationStream>, StreamRefusal> {
        match state.slot.as_ref() {
            Some(StreamSlot::Running(stream)) if stream.alive.load(Ordering::Acquire) => {
                return Ok(stream.clone())
            }
            Some(StreamSlot::Refused(refusal)) if refusal.at.elapsed() < STREAM_RETRY_AFTER => {
                return Err(refusal.clone())
            }
            _ => {}
        }
        let access = (self.access)();
        let started = ViolationStream::start(access, (self.argv)(access), &self.live);
        state.slot = Some(match &started {
            Ok(stream) => StreamSlot::Running(stream.clone()),
            Err(refusal) => StreamSlot::Refused(refusal.clone()),
        });
        started
    }

    fn release(self: &Arc<Self>) {
        let mut state = self.state();
        state.leases = state.leases.saturating_sub(1);
        if state.leases > 0 {
            return;
        }
        state.idle_since = Some(Instant::now());
        if state.lingering {
            return;
        }
        state.lingering = true;
        drop(state);
        let watchers = self.clone();
        let armed = std::thread::Builder::new()
            .name("cairn-sandbox-violations-linger".into())
            .spawn(move || watchers.linger_then_stop());
        if armed.is_err() {
            let mut state = self.state();
            state.lingering = false;
            if state.leases == 0 {
                Self::stop_running(&mut state);
            }
        }
    }

    fn linger_then_stop(&self) {
        let mut state = self.state();
        while let Some(idle_since) = state.idle_since.filter(|_| state.leases == 0) {
            let left = self.linger.saturating_sub(idle_since.elapsed());
            if left.is_zero() {
                Self::stop_running(&mut state);
                break;
            }
            drop(state);
            std::thread::sleep(left);
            state = self.state();
        }
        state.lingering = false;
    }

    fn stop_running(state: &mut WatchState) {
        state.idle_since = None;
        if let Some(StreamSlot::Running(stream)) = state
            .slot
            .take_if(|slot| matches!(slot, StreamSlot::Running(_)))
        {
            stream.stop();
        }
    }

    fn current(&self) -> Option<Arc<ViolationStream>> {
        match self.state().slot.as_ref()? {
            StreamSlot::Running(stream) => Some(stream.clone()),
            StreamSlot::Refused(_) => None,
        }
    }

    fn live(&self) -> usize {
        self.live.load(Ordering::Acquire)
    }

    fn recovery(self: &Arc<Self>) -> ViolationRecoveryEvidence {
        let mut held = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
        let refused = match self.state().slot.as_ref() {
            Some(StreamSlot::Refused(refusal)) => Some(refusal.clone()),
            _ => None,
        };
        if let Some(refusal) = refused {
            if held
                .as_ref()
                .is_none_or(|measured| measured.at < refusal.at)
            {
                *held = Some(RecoveryMeasurement::refused(&refusal));
            }
        }
        let remeasure = held.as_ref().is_none_or(|measured| {
            matches!(
                measured.outcome,
                ViolationRecoveryOutcome::Unmeasured { .. }
            ) && measured.at.elapsed() >= STREAM_RETRY_AFTER
        });
        if remeasure {
            let lease = self.lease();
            *held = Some(match &lease.stream {
                Ok(stream) => {
                    RecoveryMeasurement::now(stream.access, recover_a_canary_denial(stream))
                }
                Err(refusal) => RecoveryMeasurement::refused(refusal),
            });
        }
        let measured = held.as_ref().expect("measured above");
        ViolationRecoveryEvidence {
            access: measured.access,
            outcome: measured.outcome.clone(),
            measured_at_unix_ms: measured.at_unix_ms,
            live_watchers: Some(u32::try_from(self.live()).unwrap_or(u32::MAX)),
        }
    }
}

impl ViolationStream {
    fn start(
        access: ViolationStreamAccess,
        argv: Vec<String>,
        live: &Arc<AtomicUsize>,
    ) -> Result<Arc<Self>, StreamRefusal> {
        let refused = |reason: String| StreamRefusal::now(access, reason);
        let spawned = argv.join(" ");
        let argv: Vec<&str> = argv.iter().map(String::as_str).collect();
        let mut child = tied_to_this_process(&argv)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| refused(format!("could not spawn `{spawned}`: {error}")))?;
        let (Some(lifeline), Some(stdout), Some(stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            let _ = child.kill();
            let _ = child.wait();
            return Err(refused(format!("`{spawned}` started without its pipes")));
        };
        live.fetch_add(1, Ordering::AcqRel);
        let stream = Arc::new(Self {
            seen: Mutex::new(Seen::default()),
            arrived: Condvar::new(),
            alive: AtomicBool::new(true),
            access,
            spawned: spawned.clone(),
            wrapper: Mutex::new(Some(child)),
            lifeline: Mutex::new(Some(lifeline)),
        });
        let complaint = complaint_of(stderr);
        let (ready, first_line) = std::sync::mpsc::channel();
        let reader = stream.clone();
        let reaped = live.clone();
        let reading = std::thread::Builder::new()
            .name("cairn-sandbox-violations".into())
            .spawn(move || {
                let mut ready = Some(ready);
                for line in BufReader::new(stdout).lines() {
                    let Ok(line) = line else { break };
                    // WHY: log stream prints its filter line before any entry, so that line is the readiness signal.
                    if let Some(ready) = ready.take() {
                        let _ = ready.send(StreamStart::Announced);
                    }
                    reader.record(&line);
                }
                reader.alive.store(false, Ordering::Release);
                reader.arrived.notify_all();
                let exit = reader.reap();
                reaped.fetch_sub(1, Ordering::AcqRel);
                if let Some(ready) = ready {
                    let _ = ready.send(StreamStart::Ended(exit));
                }
            });
        if let Err(error) = reading {
            stream.stop();
            stream.reap();
            live.fetch_sub(1, Ordering::AcqRel);
            return Err(refused(format!(
                "could not start the stream's reader: {error}"
            )));
        }
        match first_line.recv_timeout(STREAM_READY_WAIT) {
            Ok(StreamStart::Announced) | Err(RecvTimeoutError::Timeout) => {}
            Ok(StreamStart::Ended(exit)) => {
                let printed = complaint.recv_timeout(COMPLAINT_WAIT).unwrap_or_default();
                return Err(refused(refusal_reason(access, &spawned, exit, &printed)));
            }
            Err(RecvTimeoutError::Disconnected) => {
                return Err(refused(format!(
                    "the reader of `{spawned}` stopped before the stream announced itself"
                )))
            }
        }
        if stream.alive.load(Ordering::Acquire) {
            Ok(stream)
        } else {
            Err(refused(format!(
                "`{spawned}` exited just after announcing itself"
            )))
        }
    }

    fn stop(&self) {
        drop(
            self.lifeline
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take(),
        );
        if let Some(wrapper) = self
            .wrapper
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            // SAFETY: a plain signal to a child that is not yet reaped, so its
            // pid is still its own.
            unsafe { libc::kill(wrapper.id() as libc::pid_t, libc::SIGTERM) };
        }
    }

    fn reap(&self) -> Option<i32> {
        let wrapper = self
            .wrapper
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        wrapper
            .and_then(|mut wrapper| wrapper.wait().ok())
            .and_then(|status| status.code())
    }

    fn record(&self, line: &str) {
        let Ok(mut seen) = self.seen.lock() else {
            return;
        };
        if let Some((tag, summary)) = parse_denial_summary(line) {
            let now = SystemTime::now();
            while seen.denials.len() >= KEPT_VIOLATIONS
                || seen.denials.front().is_some_and(|(at, ..)| {
                    now.duration_since(*at).unwrap_or_default() > VIOLATION_RETENTION
                })
            {
                seen.denials.pop_front();
            }
            seen.denials.push_back((now, tag, summary));
            self.arrived.notify_all();
        }
        match parse_violation_entry(line) {
            Some((tag, violation)) => {
                let now = SystemTime::now();
                seen.push_violation(now, tag, violation);
                self.arrived.notify_all();
            }
            #[cfg(test)]
            None => {
                if seen.rejected.len() >= 16 {
                    seen.rejected.pop_front();
                }
                seen.rejected.push_back(line.to_string());
            }
            #[cfg(not(test))]
            None => {}
        }
    }

    fn await_tagged(
        &self,
        tag: &str,
        since: SystemTime,
        wait: Duration,
    ) -> Option<SandboxViolation> {
        let deadline = Instant::now() + wait;
        let mut seen = self.seen.lock().ok()?;
        loop {
            if let Some((.., violation)) = seen
                .violations
                .iter()
                .find(|(at, seen_tag, _)| seen_tag == tag && *at >= since)
            {
                return Some(violation.clone());
            }
            let left = deadline.checked_duration_since(Instant::now())?;
            if left.is_zero() || !self.alive.load(Ordering::Acquire) {
                return None;
            }
            seen = self.arrived.wait_timeout(seen, left).ok()?.0;
        }
    }

    fn tagged_violations(
        &self,
        tag: &str,
        since: SystemTime,
        wait: Duration,
        settle: Duration,
    ) -> Vec<SandboxViolation> {
        let mut deadline = Instant::now() + wait;
        let mut settling = false;
        let Ok(mut seen) = self.seen.lock() else {
            return Vec::new();
        };
        loop {
            let mut found: Vec<SandboxViolation> = Vec::new();
            for (at, seen_tag, violation) in &seen.violations {
                if seen_tag == tag && *at >= since && !found.contains(violation) {
                    found.push(violation.clone());
                }
            }
            if !found.is_empty() && !settling {
                settling = true;
                deadline = Instant::now() + settle;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() || !self.alive.load(Ordering::Acquire) {
                return found;
            }
            match self.arrived.wait_timeout(seen, left) {
                Ok((next, _)) => seen = next,
                Err(_) => return found,
            }
        }
    }

    fn tagged_denials(
        &self,
        tag: &str,
        since: SystemTime,
        wait: Duration,
        keep: impl Fn(&str) -> bool,
    ) -> Vec<String> {
        let deadline = Instant::now() + wait;
        let Ok(mut seen) = self.seen.lock() else {
            return Vec::new();
        };
        loop {
            let mut found: Vec<String> = Vec::new();
            for (at, seen_tag, summary) in &seen.denials {
                if seen_tag == tag && *at >= since && keep(summary) && !found.contains(summary) {
                    found.push(summary.clone());
                }
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if !found.is_empty() || left.is_zero() || !self.alive.load(Ordering::Acquire) {
                return found;
            }
            match self.arrived.wait_timeout(seen, left) {
                Ok((next, _)) => seen = next,
                Err(_) => return found,
            }
        }
    }

    #[cfg(test)]
    fn describe(&self, tag: &str) -> String {
        let Ok(seen) = self.seen.lock() else {
            return "violation stream state poisoned".into();
        };
        let ours: Vec<_> = seen
            .violations
            .iter()
            .filter(|(_, t, _)| t == tag)
            .collect();
        format!(
            "stream alive={}, {} violation(s) recorded, ours {ours:?}, rejected tagged lines {:?}",
            self.alive.load(Ordering::Acquire),
            seen.violations.len(),
            seen.rejected
        )
    }
}

fn complaint_of(stderr: std::process::ChildStderr) -> std::sync::mpsc::Receiver<String> {
    let (complaint, received) = std::sync::mpsc::channel();
    let _ = std::thread::Builder::new()
        .name("cairn-sandbox-violations-stderr".into())
        .spawn(move || {
            let mut kept = String::new();
            for line in BufReader::new(stderr).lines() {
                let Ok(line) = line else { break };
                if kept.len() < COMPLAINT_LIMIT {
                    if !kept.is_empty() {
                        kept.push('\n');
                    }
                    kept.push_str(&line);
                }
            }
            let _ = complaint.send(kept);
        });
    received
}

pub(crate) fn violation_recovery() -> ViolationRecoveryEvidence {
    watchers().recovery()
}

fn recover_a_canary_denial(stream: &ViolationStream) -> ViolationRecoveryOutcome {
    let unmeasured = |reason: String| ViolationRecoveryOutcome::Unmeasured { reason };
    let (worktree, outside) = match (tempfile::tempdir(), tempfile::tempdir()) {
        (Ok(worktree), Ok(outside)) => (worktree, outside),
        (Err(error), _) | (_, Err(error)) => {
            return unmeasured(format!(
                "could not create the recovery canary's directories: {error}"
            ))
        }
    };
    let target = canonicalize_best_effort(outside.path()).join("cairn-violation-canary");
    let policy = SandboxPolicy {
        worktree: worktree.path().to_path_buf(),
        writable_extra: Vec::new(),
        deny_read: Vec::new(),
        writable_regex: Vec::new(),
        worktree_writable: true,
        socket_resolvable: Vec::new(),
        control_sockets: Vec::new(),
        readable_extra: Vec::new(),
        readonly_projections: Vec::new(),
        violation_tag: crate::ViolationTag::fresh(),
        reach: Default::default(),
        withheld_logins: crate::withheld_from_fenced_runs(),
    };
    let since = SystemTime::now();
    let (program, args) = wrap_argv(
        "/usr/bin/touch",
        &[target.to_string_lossy().into_owned()],
        &policy,
    );
    let output = match cairn_common::spawn::command(program)
        .args(args)
        .stdin(Stdio::null())
        .output()
    {
        Ok(output) => output,
        Err(error) => return unmeasured(format!("could not spawn the recovery canary: {error}")),
    };
    if target.exists() {
        return unmeasured(format!(
            "the recovery canary's write to {} landed, so there was no denial to recover",
            target.display()
        ));
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    if output.status.code() == Some(71) && stderr.contains("sandbox_apply") {
        return unmeasured(format!(
            "the recovery canary's profile could not be applied, so it made no denial to recover: {}",
            stderr.trim()
        ));
    }
    match stream.await_tagged(policy.violation_tag.as_str(), since, VIOLATION_ARRIVAL_WAIT) {
        Some(violation) if violation.path == target => ViolationRecoveryOutcome::Measured {
            detail: format!(
                "a canary {} of {} was denied and recovered by path through `{}`",
                violation.operation,
                target.display(),
                stream.spawned
            ),
        },
        Some(violation) => unmeasured(format!(
            "the recovery canary's denial came back naming {} rather than {}",
            violation.path.display(),
            target.display()
        )),
        None => unmeasured(format!(
            "the recovery canary's write to {} was denied, but its violation did not arrive on the stream within {:?}",
            target.display(),
            VIOLATION_ARRIVAL_WAIT
        )),
    }
}

fn parse_violation_entry(line: &str) -> Option<(String, SandboxViolation)> {
    static DENY: OnceLock<regex::Regex> = OnceLock::new();
    let deny = DENY.get_or_init(|| regex::Regex::new(r"deny\(\d+\)\s+(\S+)\s+(/.+)$").unwrap());
    let (tag, violation) = tagged_kernel_violation(line)?;
    let caps = deny.captures(&violation)?;
    Some((
        tag,
        SandboxViolation {
            operation: caps.get(1)?.as_str().to_string(),
            path: PathBuf::from(caps.get(2)?.as_str().trim()),
        },
    ))
}

fn parse_denial_summary(line: &str) -> Option<(String, String)> {
    static DENY: OnceLock<regex::Regex> = OnceLock::new();
    let deny = DENY.get_or_init(|| regex::Regex::new(r"deny\(\d+\)\s+(\S+)(?:\s+(.+))?$").unwrap());
    let (tag, violation) = tagged_kernel_violation(line)?;
    let caps = deny.captures(&violation)?;
    let operation = caps.get(1)?.as_str();
    let summary = match caps.get(2) {
        Some(target) => format!("{operation} {}", target.as_str().trim()),
        None => operation.to_string(),
    };
    Some((tag, summary))
}

fn tagged_kernel_violation(line: &str) -> Option<(String, String)> {
    static TAG: OnceLock<regex::Regex> = OnceLock::new();
    let tag_re = TAG.get_or_init(|| {
        regex::Regex::new(&format!(
            "{}[0-9a-z]+",
            regex::escape(crate::ViolationTag::PREFIX)
        ))
        .unwrap()
    });
    let value: serde_json::Value = serde_json::from_str(line.trim()).ok()?;
    if value.get("processID")?.as_u64()? != 0 {
        return None;
    }
    if !value
        .get("senderImagePath")?
        .as_str()?
        .contains(KERNEL_SANDBOX_SENDER)
    {
        return None;
    }
    let msg = value.get("eventMessage")?.as_str()?;
    let tag = tag_re.find_iter(msg).last()?;
    let first = msg.lines().next()?;
    let violation = if tag.end() <= first.len() {
        &first[..tag.start()]
    } else {
        first
    };
    Some((tag.as_str().to_string(), violation.trim().to_string()))
}

pub(crate) fn watch_violations() -> ViolationLease {
    watchers().lease()
}

pub(crate) fn denials_since(
    tag: &crate::ViolationTag,
    since: SystemTime,
    wait: Duration,
) -> Vec<String> {
    watchers()
        .current()
        .map(|stream| stream.tagged_denials(tag.as_str(), since, wait, |_| true))
        .unwrap_or_default()
}

pub(crate) fn network_denials_since(
    tag: &crate::ViolationTag,
    since: SystemTime,
    wait: Duration,
) -> Vec<String> {
    watchers()
        .current()
        .map(|stream| stream.tagged_denials(tag.as_str(), since, wait, crate::is_network_denial))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;
    use tempfile::tempdir;

    #[test]
    fn metal_cache_parent_is_canonicalized_even_when_leaf_is_absent() {
        use std::os::unix::fs::symlink;
        let dir = tempdir().unwrap();
        let parent = dir.path().join("C");
        std::fs::create_dir(&parent).unwrap();
        let alias = dir.path().join("alias");
        symlink(&parent, &alias).unwrap();
        let leaf = metal_cache_leaf(&alias).unwrap();
        assert!(!leaf.exists());
        assert_eq!(leaf, parent.canonicalize().unwrap().join("com.apple.metal"));
        assert_eq!(metal_cache_leaf(&dir.path().join("missing")), None);
        let elsewhere = dir.path().join("elsewhere");
        std::fs::create_dir(&elsewhere).unwrap();
        symlink(&elsewhere, &leaf).unwrap();
        assert_eq!(metal_cache_leaf(&alias), Some(leaf.clone()));
        let rules = subpath_rules_with_metal_leaf(std::slice::from_ref(&leaf), Some(&leaf));
        assert!(rules.contains(&escape_sbpl(&leaf.to_string_lossy())));
        assert!(!rules.contains(&escape_sbpl(
            &elsewhere.canonicalize().unwrap().to_string_lossy()
        )));
        let actual = darwin_user_metal_cache_dir().expect("system cache parent resolves");
        for mut policy in [
            SandboxPolicy::for_run(Path::new("/project/wt"), &[], vec![]),
            SandboxPolicy::for_readonly_checkout(Path::new("/project/wt"), &[], vec![]),
            SandboxPolicy::for_service(Path::new("/service/state"), &[], vec![]),
        ] {
            let original = sbpl_profile(&policy, &test_floor());
            assert!(original.contains(&format!(
                "(subpath \"{}\")",
                escape_sbpl(&actual.to_string_lossy())
            )));
            for grant in &mut policy.writable_extra {
                if grant == &actual {
                    *grant = leaf.clone();
                }
            }
            let profile = sbpl_profile_with_metal_leaf(&policy, &test_floor(), Some(&leaf));
            assert!(profile.contains(&format!(
                "(subpath \"{}\")",
                escape_sbpl(&leaf.to_string_lossy())
            )));
            assert!(!profile.contains(&escape_sbpl(
                &elsewhere.canonicalize().unwrap().to_string_lossy()
            )));
        }
        let policy = SandboxPolicy::for_run(Path::new("/project/wt"), &[], vec![]);
        let profile = sbpl_profile(&policy, &test_floor());
        assert_eq!(actual.file_name().unwrap(), "com.apple.metal");
        assert_eq!(
            actual.parent().unwrap().canonicalize().unwrap(),
            actual.parent().unwrap()
        );
        assert!(profile.contains(&format!(
            "(subpath \"{}\")",
            escape_sbpl(&actual.to_string_lossy())
        )));
    }

    fn metal_fixture_spawn(
        policy: &SandboxPolicy,
        program: &str,
        args: &[String],
    ) -> std::process::Output {
        let confinement = Confinement::Fenced(policy.clone());
        let (program, args) = confinement.wrap_argv(program, args);
        let cache = policy.worktree.join("spawn-cache");
        std::fs::create_dir_all(&cache).unwrap();
        let mut command = Command::new(program);
        command
            .args(args)
            .current_dir(&policy.worktree)
            .env("TMPDIR", &policy.worktree)
            .envs(cairn_common::executor_paths::spawn_cache_env(&cache))
            .stdin(Stdio::null());
        let output = confinement
            .install_pre_exec(&mut command)
            .and_then(|()| command.output())
            .expect("UNMEASURED: fixture could not launch");
        eprintln!(
            "fixture exit={:?}\nstdout={}\nstderr={}",
            output.status.code(),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn metal_fixture_require_unconfined() {
        assert_eq!(
            process_confinement(),
            Some(false),
            "UNMEASURED: run from an unsandboxed macOS shell; a first Seatbelt profile is required"
        );
    }

    fn metal_fixture_write(policy: &SandboxPolicy, path: &Path) -> bool {
        metal_fixture_spawn(
            policy,
            "/bin/sh",
            &[
                "-c".into(),
                "printf fixture > \"$1\"".into(),
                "sh".into(),
                path.to_string_lossy().into_owned(),
            ],
        )
        .status
        .success()
    }

    fn metal_fixture_build_swift(root: &Path) -> PathBuf {
        let swift = root.join("metal.swift");
        std::fs::write(&swift, r#"
import Foundation
import Metal
guard let device = MTLCreateSystemDefaultDevice() else { fatalError("GPU unavailable") }
let nonce = UInt32(CommandLine.arguments[1])!
let source = """
#include <metal_stdlib>
using namespace metal;
kernel void probe_\(nonce)(device uint *out [[buffer(0)]], uint i [[thread_position_in_grid]]) {
    out[i] = i + \(nonce);
}
"""
let library = try device.makeLibrary(source: source, options: nil)
let pipeline = try device.makeComputePipelineState(function: library.makeFunction(name: "probe_\(nonce)")!)
let buffer = device.makeBuffer(length: 64 * MemoryLayout<UInt32>.stride, options: .storageModeShared)!
let queue = device.makeCommandQueue()!
let command = queue.makeCommandBuffer()!
let encoder = command.makeComputeCommandEncoder()!
encoder.setComputePipelineState(pipeline)
encoder.setBuffer(buffer, offset: 0, index: 0)
encoder.dispatchThreads(MTLSize(width: 64, height: 1, depth: 1), threadsPerThreadgroup: MTLSize(width: 64, height: 1, depth: 1))
encoder.endEncoding()
command.commit()
command.waitUntilCompleted()
guard command.status == .completed else { fatalError("GPU failure: \(String(describing: command.error))") }
let values = buffer.contents().bindMemory(to: UInt32.self, capacity: 64)
for i in 0..<64 { precondition(values[i] == UInt32(i) + nonce) }
print("Swift GPU output correct")
"#).unwrap();
        let binary = root.join("metal-unbundled");
        let build = Command::new("/usr/bin/xcrun")
            .args(["swiftc", "-module-cache-path"])
            .arg(root.join("swift-modules"))
            .arg(&swift)
            .arg("-o")
            .arg(&binary)
            .output()
            .expect("UNMEASURED: Swift compiler unavailable");
        assert!(
            build.status.success(),
            "UNMEASURED: Swift build failed: {build:?}"
        );
        binary
    }

    #[test]
    #[ignore = "requires an unsandboxed macOS shell; scripts/test-metal-cache-macos.sh"]
    fn metal_cache_opt_in_live_boundary() {
        metal_fixture_require_unconfined();
        let worktree = tempdir().unwrap();
        let root = worktree.path().canonicalize().unwrap();
        let policy = SandboxPolicy::for_run(&root, &[], Vec::new());
        let leaf =
            crate::account_metal_cache_grant().expect("UNMEASURED: confstr cache unavailable");
        std::fs::create_dir_all(&leaf).expect("UNMEASURED: cannot prepare Metal leaf");
        let owned = tempfile::Builder::new()
            .prefix("cairn-boundary-")
            .tempdir_in(&leaf)
            .unwrap();
        let sibling = tempfile::Builder::new()
            .prefix("cairn-metal-sibling-")
            .tempdir_in(leaf.parent().unwrap())
            .unwrap();
        let parent_owned = tempfile::NamedTempFile::new_in(leaf.parent().unwrap()).unwrap();
        let parent_probe = parent_owned.path();
        let inside = metal_fixture_write(&policy, &root.join("positive"));
        let metal = metal_fixture_write(&policy, &owned.path().join("probe"));
        let other = metal_fixture_write(&policy, &sibling.path().join("probe"));
        let parent = metal_fixture_write(&policy, parent_probe);
        eprintln!("boundary: worktree allowed={inside}; Metal leaf allowed={metal}; sibling denied={}; cache parent denied={}", !other, !parent);
        assert!(
            inside && metal && !other && !parent,
            "live Metal boundary mismatch"
        );
        let stand_in = tempfile::Builder::new()
            .prefix("cairn-metal-symlink-")
            .tempdir_in(leaf.parent().unwrap())
            .unwrap();
        let stand_in_leaf = stand_in.path().join("com.apple.metal");
        let outside = stand_in.path().join("outside");
        std::fs::create_dir(&stand_in_leaf).unwrap();
        std::fs::create_dir(&outside).unwrap();
        let mut stand_in_policy = policy.clone();
        for grant in &mut stand_in_policy.writable_extra {
            if grant == &leaf {
                *grant = stand_in_leaf.clone();
            }
        }
        let write_stand_in = || {
            let profile = sbpl_profile_with_metal_leaf(
                &stand_in_policy,
                &OperatorCredentialFloor::for_this_machine(),
                Some(&stand_in_leaf),
            );
            let (program, args) = wrap_argv_with_profile(
                "/bin/sh",
                &[
                    "-c".into(),
                    "printf fixture > \"$1\"".into(),
                    "sh".into(),
                    stand_in_leaf.join("probe").to_string_lossy().into_owned(),
                ],
                profile,
            );
            let mut command = Command::new(program);
            command.args(args).current_dir(&root).stdin(Stdio::null());
            Confinement::Fenced(stand_in_policy.clone())
                .install_pre_exec(&mut command)
                .and_then(|()| command.output())
                .expect("UNMEASURED: stand-in profile did not launch")
        };
        assert!(
            write_stand_in().status.success(),
            "stand-in leaf positive control failed"
        );
        std::fs::remove_file(stand_in_leaf.join("probe")).unwrap();
        std::fs::remove_dir(&stand_in_leaf).unwrap();
        std::os::unix::fs::symlink(&outside, &stand_in_leaf).unwrap();
        let escaped = write_stand_in();
        eprintln!(
            "boundary: replaced stand-in leaf symlink escape denied={}; stderr={}",
            !escaped.status.success(),
            String::from_utf8_lossy(&escaped.stderr)
        );
        assert!(
            !escaped.status.success() && !outside.join("probe").exists(),
            "stand-in leaf symlink reopened its destination"
        );

        let binary = metal_fixture_build_swift(&root);
        let nonce = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let gpu = metal_fixture_spawn(&policy, binary.to_str().unwrap(), &[nonce.to_string()]);
        assert!(
            gpu.status.success(),
            "Swift GPU output incorrect or unavailable"
        );
    }

    #[test]
    #[ignore = "requires unsandboxed macOS, Swift, and pinned MLX; scripts/test-metal-cache-macos.sh"]
    fn metal_cache_opt_in_gpu_denial_inventory() {
        metal_fixture_require_unconfined();
        let python = std::env::var("CAIRN_METAL_FIXTURE_PYTHON")
            .expect("UNMEASURED: invoke scripts/test-metal-cache-macos.sh to prepare pinned MLX");
        let worktree = tempdir().unwrap();
        let root = worktree.path().canonicalize().unwrap();
        let leaf =
            crate::account_metal_cache_grant().expect("UNMEASURED: confstr cache unavailable");
        let cache_base = leaf.parent().unwrap();
        let machine = Command::new("/usr/bin/uname").arg("-a").output().unwrap();
        let os = Command::new("/usr/bin/sw_vers").output().unwrap();
        eprintln!(
            "machine={}\nos={}",
            String::from_utf8_lossy(&machine.stdout),
            String::from_utf8_lossy(&os.stdout)
        );
        let version = Command::new(&python)
            .args(["-c", "import importlib.metadata; v=importlib.metadata.version('mlx'); print(v); assert v == '0.30.0'"])
            .output().expect("UNMEASURED: prepared Python unavailable");
        eprintln!("MLX version={}", String::from_utf8_lossy(&version.stdout));
        assert!(
            version.status.success(),
            "UNMEASURED: MLX 0.30.0 unavailable: {version:?}"
        );

        let binary = metal_fixture_build_swift(&root);
        let mlx = root.join("mlx_probe.py");
        std::fs::write(
            &mlx,
            r#"
import importlib.metadata
import mlx.core as mx
import mlx.nn as nn
assert importlib.metadata.version("mlx") == "0.30.0"
assert mx.metal.is_available(), "Metal GPU unavailable"
mx.set_default_device(mx.gpu)
a = mx.arange(16, dtype=mx.float32).reshape(4, 4)
lazy = a * 2 + 1
matmul = a @ mx.ones((4, 4))
net = nn.Sequential(nn.Linear(4, 4, bias=False), nn.ReLU())
net.layers[0].weight = mx.eye(4)
forward = net(a)
mx.eval(lazy, matmul, forward)
assert lazy.tolist() == [[float(2 * (4 * r + c) + 1) for c in range(4)] for r in range(4)]
assert matmul.tolist() == [[float(16 * r + 6)] * 4 for r in range(4)]
assert forward.tolist() == a.tolist()
print("MLX GPU output correct; version=" + importlib.metadata.version("mlx"))
"#,
        )
        .unwrap();

        let _lease = watch_violations();
        let stream = watchers()
            .current()
            .unwrap_or_else(|| panic!("UNMEASURED: collector unavailable: {}", last_refusal()));
        let sibling = tempfile::Builder::new()
            .prefix("cairn-metal-control-")
            .tempdir_in(cache_base)
            .unwrap();
        let control = |label: &str| {
            let policy = SandboxPolicy::for_run(&root, &[], Vec::new());
            let path = sibling.path().join(label);
            let since = SystemTime::now();
            assert!(
                !metal_fixture_write(&policy, &path),
                "sibling denial control unexpectedly writable"
            );
            let recovered =
                stream.await_tagged(policy.violation_tag.as_str(), since, Duration::from_secs(5));
            assert!(
                matches!(&recovered, Some(v) if v.path == path),
                "UNMEASURED: collector positive control failed: {recovered:?}; {}",
                stream.describe(policy.violation_tag.as_str())
            );
        };
        control("ready");
        let mut passed = true;
        for iteration in 0..2 {
            for workload in ["swift", "mlx"] {
                let policy = SandboxPolicy::for_run(&root, &[], Vec::new());
                eprintln!(
                    "workload={workload} iteration={iteration} tag={} grants={:?}",
                    policy.violation_tag.as_str(),
                    policy.writable_paths()
                );
                let evictions_before = stream.seen.lock().unwrap().violation_evictions;
                let since = SystemTime::now();
                let nonce = SystemTime::now()
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .unwrap()
                    .subsec_nanos();
                let output = if workload == "swift" {
                    metal_fixture_spawn(&policy, binary.to_str().unwrap(), &[nonce.to_string()])
                } else {
                    metal_fixture_spawn(&policy, &python, &[mlx.to_string_lossy().into_owned()])
                };
                std::thread::sleep(Duration::from_secs(2));
                assert!(
                    stream.alive.load(Ordering::Acquire),
                    "UNMEASURED: collector stopped during workload"
                );
                let seen = stream.seen.lock().unwrap();
                assert_eq!(
                    seen.violation_evictions, evictions_before,
                    "UNMEASURED: collector retention evicted denial evidence during workload"
                );
                let mut paths: Vec<_> = seen
                    .violations
                    .iter()
                    .filter(|(at, tag, v)| {
                        *at >= since
                            && tag == policy.violation_tag.as_str()
                            && v.path.starts_with(cache_base)
                    })
                    .map(|(_, _, v)| v.path.clone())
                    .collect();
                paths.sort();
                paths.dedup();
                drop(seen);
                let metal_denied = paths.iter().any(|p| p.starts_with(&leaf));
                eprintln!("{workload}[{iteration}]: GPU output correct={}; Metal-leaf denial={metal_denied}; other cache paths denied={:?}; com.apple.metalfe denied={}",
                    output.status.success(), paths.iter().filter(|p| !p.starts_with(&leaf)).collect::<Vec<_>>(),
                    paths.iter().any(|p| p.starts_with(cache_base.join("com.apple.metalfe"))));
                passed &= output.status.success() && !metal_denied;
            }
        }
        control("finished");
        assert!(
            passed,
            "GPU output failed or Metal-leaf denial recovered; do not broaden cache grants"
        );
    }

    #[test]
    fn denial_inventory_detects_capacity_and_age_eviction() {
        let mut seen = Seen::default();
        let now = SystemTime::now();
        let violation = || SandboxViolation {
            operation: "file-write-create".into(),
            path: PathBuf::from("/cache/com.apple.metal/early"),
        };
        for _ in 0..KEPT_VIOLATIONS {
            seen.push_violation(now, "workload".into(), violation());
        }
        assert_eq!(seen.violation_evictions, 0);
        seen.push_violation(now, "workload".into(), violation());
        assert_eq!(seen.violation_evictions, 1);
        seen.push_violation(
            now + VIOLATION_RETENTION + Duration::from_secs(1),
            "workload".into(),
            violation(),
        );
        assert_eq!(seen.violation_evictions, 1 + KEPT_VIOLATIONS as u64);
        assert_eq!(seen.violations.len(), 1);
    }

    #[test]
    fn relay_only_control_sockets_are_exact_endpoint_grants() {
        let mut policy = SandboxPolicy::for_page_call(Path::new("/job"), &[], 4321);
        policy.control_sockets = vec![
            PathBuf::from("/executor/control/callback.sock"),
            PathBuf::from("/attempt/control/launch.sock"),
        ];
        let profile = sbpl_profile(&policy, &test_floor());
        for path in [
            "/executor/control/callback.sock",
            "/attempt/control/launch.sock",
        ] {
            assert!(
                profile.contains(&format!(
                    "(allow network-outbound (remote unix-socket (path-literal \"{path}\")))"
                )),
                "{profile}"
            );
        }
        assert!(!profile.contains("(remote unix-socket (subpath"));
    }

    #[test]
    fn a_page_call_profile_reads_only_its_allowlist_and_reaches_only_the_relay() {
        let policy = SandboxPolicy::for_page_call(
            Path::new("/b/scratch/pc-1"),
            &[PathBuf::from(
                "/Library/Frameworks/Python.framework/Versions/3.12",
            )],
            4321,
        );
        let profile = sbpl_profile(&policy, &test_floor());
        let reads = profile
            .lines()
            .find(|line| line.starts_with("(allow file-read* (subpath"))
            .expect("an allow-list of reads");
        for root in [
            "/Library/Frameworks/Python.framework/Versions/3.12",
            "/b/scratch/pc-1",
        ] {
            assert!(
                reads.contains(&format!("(subpath \"{root}\")")),
                "{root}: {reads}"
            );
        }
        let writes = profile
            .lines()
            .find(|line| line.starts_with("(allow file-write*"))
            .expect("a write allow");
        assert_eq!(
            writes,
            "(allow file-write* (subpath \"/b/scratch/pc-1\") (subpath \"/dev\"))"
        );
        assert!(profile.contains("(allow network-outbound (remote ip \"localhost:4321\"))"));
    }

    #[test]
    fn a_preview_profile_withholds_its_roots_and_reaches_only_its_own_ports() {
        let policy = SandboxPolicy::for_preview_on(
            &crate::PreviewScope {
                own: vec![PathBuf::from("/b/previews/p1")],
                readable: Vec::new(),
                withheld: vec![PathBuf::from("/b")],
                toolchain: vec![PathBuf::from("/Users/tester/.cargo/registry")],
                ports: vec![5390],
                quiet: Vec::new(),
            },
            &test_floor(),
        )
        .unwrap();
        let profile = sbpl_profile(&policy, &test_floor());
        let report = format!("(with message \"{}\")", policy.violation_tag.as_str());
        assert!(
            profile.contains(&format!(
                "(deny file-read* (subpath \"/Users/tester\") (subpath \"/b\") {report})"
            )),
            "{profile}"
        );
        assert!(
            !profile.contains("no-report"),
            "no quiet probe, no quiet rule:\n{profile}"
        );
        assert!(
            profile.contains(
                "(allow file-read-metadata)\n(allow file-read* (literal \"/b/previews\") (literal \"/b\"))"
            ),
            "{profile}"
        );
        assert!(
            profile.contains(
                "(allow file-read* (subpath \"/Users/tester/.cargo/registry\") (subpath \"/b/previews/p1\") (subpath \"/dev\"))"
            ),
            "{profile}"
        );
        assert!(
            profile.contains("(allow file-write* (subpath \"/b/previews/p1\") (subpath \"/dev\"))")
        );
        assert!(profile.contains(&format!("(deny network* {report})")));
        assert!(
            profile.contains("(allow network-bind network-inbound (local ip \"localhost:5390\"))")
        );
        assert!(profile.contains("(allow network-outbound (remote ip \"localhost:5390\"))"));
        assert!(profile.contains(&format!("(deny mach-lookup {report})")));
        let mach_allows: Vec<&str> = profile
            .lines()
            .filter(|line| line.starts_with("(allow mach-lookup"))
            .collect();
        assert_eq!(
            mach_allows,
            ["(allow mach-lookup (global-name \"com.apple.SystemConfiguration.configd\"))"],
            "the only Mach service a preview reaches is the network configuration daemon"
        );
        let floor_at = profile
            .find(";; operator credential boundary")
            .expect("the floor closes the profile");
        assert!(profile.rfind("(allow file-read*").unwrap() < floor_at);
    }

    #[test]
    fn a_preview_profile_refuses_its_quiet_probes_without_tagging_them() {
        let policy = SandboxPolicy::for_preview_on(
            &crate::PreviewScope {
                own: vec![PathBuf::from("/b/previews/p1")],
                readable: Vec::new(),
                withheld: vec![PathBuf::from("/b")],
                toolchain: vec![PathBuf::from("/Users/tester/.cargo/registry")],
                ports: Vec::new(),
                quiet: vec![
                    crate::QuietProbe::Subtree("/Users/tester/.cargo/.package-cache".into()),
                    crate::QuietProbe::Subtree("/opt/cargo/.package-cache".into()),
                    crate::QuietProbe::Xattr("/Users/tester/.cargo/registry".into()),
                ],
            },
            &test_floor(),
        )
        .unwrap();
        let profile = sbpl_profile(&policy, &test_floor());
        let lines: Vec<&str> = profile.lines().collect();
        let at = |wanted: &str| {
            lines
                .iter()
                .position(|line| line.starts_with(wanted))
                .unwrap_or_else(|| panic!("no line starting {wanted}:\n{profile}"))
        };
        let quiet_write = "(deny file-write* (subpath \"/Users/tester/.cargo/.package-cache\") (subpath \"/opt/cargo/.package-cache\") (with no-report))";
        let quiet_xattr =
            "(deny file-write-xattr (literal \"/Users/tester/.cargo/registry\") (with no-report))";
        let quiet_read =
            "(deny file-read* (subpath \"/Users/tester/.cargo/.package-cache\") (with no-report))";
        assert_eq!(at(quiet_write), at("(deny file-write* (subpath \"/\")") + 1);
        assert_eq!(at(quiet_xattr), at(quiet_write) + 1);
        assert_eq!(at(quiet_xattr) + 1, at("(allow file-write*"));
        assert!(
            !profile.lines().any(|line| line.contains("no-report")
                && line.contains("registry")
                && !line.starts_with("(deny file-write-xattr")),
            "only the attribute write to the registry is quiet:\n{profile}"
        );
        assert_eq!(
            at(quiet_read),
            at("(deny file-read* (subpath \"/Users/tester\")") + 1
        );
        assert_eq!(at(quiet_read) + 1, at("(allow file-read-metadata)"));
        assert!(
            at("(allow file-read* (subpath \"/Users/tester/.cargo/registry\")") > at(quiet_read)
        );
        assert_eq!(profile.matches("no-report").count(), 3, "{profile}");
    }

    #[test]
    fn a_portless_preview_profile_allows_no_network_at_all() {
        let policy = SandboxPolicy::for_preview_on(
            &crate::PreviewScope {
                own: vec![PathBuf::from("/b/previews/p1")],
                readable: Vec::new(),
                withheld: vec![PathBuf::from("/b")],
                toolchain: Vec::new(),
                ports: Vec::new(),
                quiet: Vec::new(),
            },
            &test_floor(),
        )
        .unwrap();
        let profile = sbpl_profile(&policy, &test_floor());
        let report = format!("(with message \"{}\")", policy.violation_tag.as_str());
        assert!(
            profile.contains(&format!("(deny network* {report})")),
            "{profile}"
        );
        let network_allows: Vec<&str> = profile
            .lines()
            .filter(|line| line.starts_with("(allow network"))
            .collect();
        assert!(network_allows.is_empty(), "{network_allows:?}");
        assert!(profile.contains(&format!("(deny mach-lookup {report})")));
    }

    #[test]
    fn profile_has_expected_structure() {
        let policy = SandboxPolicy {
            worktree: PathBuf::from("/work/wt"),
            writable_extra: vec![],
            deny_read: vec![PathBuf::from("/home/x/.aws")],
            writable_regex: vec![],
            worktree_writable: true,
            socket_resolvable: vec![],
            control_sockets: Vec::new(),
            readable_extra: vec![],
            readonly_projections: Vec::new(),
            violation_tag: crate::ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: crate::withheld_from_fenced_runs(),
        };
        let profile = sbpl_profile(&policy, &test_floor());
        let report = format!("(with message \"{}\")", policy.violation_tag.as_str());
        assert!(
            profile.contains(&format!("(subpath \"/home/x/.aws\") {report})")),
            "the read denylist reports the spawn's tag too:\n{profile}"
        );
        let write_idx = profile.find("(allow file-write*").unwrap();
        let deny_idx = profile.find("(deny file-read*").unwrap();
        let read_allow_idx = profile.rfind("(allow file-read*").unwrap();
        assert!(deny_idx > write_idx);
        assert!(
            read_allow_idx > deny_idx,
            "worktree read re-allow must come after deny-read"
        );
    }

    #[test]
    fn the_private_root_block_closes_every_fenced_profile() {
        let floor = test_floor().with_private_root("/Volumes/Builds/x/inference");
        for policy in [
            SandboxPolicy::for_run(
                Path::new("/Volumes/Builds/x/build-slots/p/s"),
                &["/Volumes/Builds/x".to_string()],
                vec![],
            ),
            SandboxPolicy::for_readonly_checkout(
                Path::new("/Volumes/Builds/x/build-slots/p/s"),
                &[],
                vec![],
            ),
        ] {
            let profile = sbpl_profile(&policy, &floor);
            let block = profile
                .find("(deny file-read* file-write* (subpath \"/Volumes/Builds/x/inference\")")
                .expect("the block is in every fenced profile");
            assert!(block > profile.rfind("(allow ").unwrap(), "{profile}");
        }
    }

    fn private_fixture() -> (tempfile::TempDir, PathBuf, OperatorCredentialFloor) {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let root = base.join("Builds/x/inference");
        std::fs::create_dir_all(root.join("run/test.omlx")).unwrap();
        std::fs::create_dir_all(root.join("adapters/bucket-x")).unwrap();
        std::fs::write(root.join("run/test.omlx/settings.json"), "PRIVATE-KEY").unwrap();
        std::fs::write(
            root.join("adapters/bucket-x/adapter_model.safetensors"),
            "PRIVATE-ADAPTER",
        )
        .unwrap();
        std::fs::create_dir_all(base.join("checkout")).unwrap();
        std::fs::create_dir_all(base.join("scratch")).unwrap();
        let floor = OperatorCredentialFloor::new(None, []).with_private_root(&root);
        (temp, base, floor)
    }

    fn run_profile(profile: &str, script: &str) -> std::process::Output {
        Command::new("/usr/bin/sandbox-exec")
            .args(["-p", profile, "/bin/sh", "-c", script])
            .output()
            .unwrap()
    }

    #[test]
    fn no_cell_reads_lists_or_moves_an_inference_root_live() {
        if crate::skip_without_nested_sandbox("no_cell_reads_lists_or_moves_an_inference_root_live")
        {
            return;
        }
        let (_temp, base, floor) = private_fixture();
        let root = base.join("Builds/x/inference");
        let mut policy = SandboxPolicy::for_run(&base.join("checkout"), &[], vec![]);
        policy.grant_tmpdir(&base.join("scratch"));
        let profiles = [
            ("confined", sbpl_profile(&policy, &floor)),
            (
                "floor-only",
                format!("(version 1)\n(allow default)\n{}", floor.sbpl_rules()),
            ),
        ];
        let settings = root.join("run/test.omlx/settings.json");
        for (mode, profile) in &profiles {
            for (what, script) in [
                ("read the settings", format!("cat {}", settings.display())),
                (
                    "read the settings by a case variant",
                    format!("cat {}", root.join("RUN/test.omlx/SETTINGS.json").display()),
                ),
                (
                    "read an adapter",
                    format!(
                        "cat {}",
                        root.join("adapters/bucket-x/adapter_model.safetensors")
                            .display()
                    ),
                ),
                (
                    "list the adapters",
                    format!("ls {}", root.join("adapters").display()),
                ),
                (
                    "move the root's parent",
                    format!(
                        "mv {} {}",
                        base.join("Builds/x").display(),
                        base.join("scratch/moved").display()
                    ),
                ),
                (
                    "link the settings",
                    format!(
                        "ln -s {} {l} && cat {l}",
                        settings.display(),
                        l = base.join("scratch/l").display()
                    ),
                ),
            ] {
                let out = run_profile(profile, &script);
                let stdout = String::from_utf8_lossy(&out.stdout);
                assert!(
                    !out.status.success()
                        && !stdout.contains("PRIVATE")
                        && !stdout.contains("bucket-x"),
                    "{mode}: {what} crossed: {stdout}"
                );
            }
            let ordinary = format!(
                "echo ok > {c}/f && cat {c}/f && echo ok > {s}/f && cat {s}/f",
                c = base.join("checkout").display(),
                s = base.join("scratch").display()
            );
            let out = run_profile(profile, &ordinary);
            assert!(
                out.status.success(),
                "{mode}: ordinary work failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        assert!(settings.exists());
        let mut crossing = policy.clone();
        crossing
            .grant_crossing(
                &settings,
                cairn_common::executor_protocol::CrossingAccess::Read,
            )
            .ok();
        let out = run_profile(
            &sbpl_profile(&crossing, &floor),
            &format!("cat {}", settings.display()),
        );
        assert!(
            !String::from_utf8_lossy(&out.stdout).contains("PRIVATE"),
            "a granted read reopened the root"
        );
    }

    #[test]
    fn the_executor_private_probe_is_refused_on_this_machine_live() {
        if crate::skip_without_nested_sandbox(
            "the_executor_private_probe_is_refused_on_this_machine_live",
        ) {
            return;
        }
        let (_temp, base, floor) = private_fixture();
        let root = base.join("Builds/x/inference");
        let witness =
            crate::containment::probe_executor_private_read_for_test(&floor, &root).unwrap();
        assert!(witness.positive_control_passed(), "{}", witness.detail());
        assert!(!witness.crossing_permitted(), "{}", witness.detail());
        let open = OperatorCredentialFloor::new(None, []);
        let witness =
            crate::containment::probe_executor_private_read_for_test(&open, &root).unwrap();
        assert!(
            witness.crossing_permitted(),
            "without the block the plant is reached"
        );
    }

    #[test]
    fn the_operator_credential_boundary_closes_every_profile() {
        let policy = SandboxPolicy::for_run(
            Path::new("/Users/tester/.cairn/scratch/job"),
            &["/Users/tester/.cairn-dev-x".to_string()],
            vec![],
        );
        let profile = sbpl_profile(&policy, &test_floor());
        let boundary = profile
            .find("(deny file-read-data file-write* (regex")
            .expect("the boundary is in every fenced profile");
        let last_allow = profile.rfind("(allow ").unwrap();
        assert!(
            boundary > last_allow,
            "the boundary must follow every allow:\n{profile}"
        );
        assert!(profile.contains(r#"^/Users/tester/\.cairn[^/]*/operator_auth_secret$"#));
        assert!(profile.contains("/mcp_auth_secret$"));
    }

    fn withheld_github_rule(policy: &SandboxPolicy) -> String {
        let paths: Vec<String> = cairn_common::signed_in_tool::GITHUB_CLI
            .home_paths
            .iter()
            .map(|path| format!("(subpath \"/Users/tester/{path}\")"))
            .collect();
        format!(
            "(deny file-read* file-write* {} (with message \"{}\"))",
            paths.join(" "),
            policy.violation_tag.as_str()
        )
    }

    #[test]
    fn every_fenced_profile_withholds_the_github_login() {
        let wt = Path::new("/work/wt");
        let mut withholding = SandboxPolicy::for_run(wt, &[], vec![]);
        withholding.reach.reads = crate::ReadScope::Withholding {
            withheld: vec![PathBuf::from("/b")],
            carved: vec![PathBuf::from("/b/previews/p1")],
            listable: vec![PathBuf::from("/b")],
            quiet: Vec::new(),
        };
        let preview = SandboxPolicy::for_preview_on(
            &crate::PreviewScope {
                own: vec![PathBuf::from("/b/previews/p1")],
                readable: Vec::new(),
                withheld: vec![PathBuf::from("/b")],
                toolchain: Vec::new(),
                ports: vec![5390],
                quiet: Vec::new(),
            },
            &test_floor(),
        )
        .unwrap();
        for (name, policy) in [
            ("broad", SandboxPolicy::for_run(wt, &[], vec![])),
            (
                "read-only checkout",
                SandboxPolicy::for_readonly_checkout(wt, &[], vec![]),
            ),
            (
                "service",
                SandboxPolicy::for_service(Path::new("/svc/state"), &[], vec![]),
            ),
            (
                "allowlist and relay-only",
                SandboxPolicy::for_page_call(wt, &[], 4321),
            ),
            ("withholding", withholding),
            ("preview", preview),
        ] {
            let profile = sbpl_profile(&policy, &test_floor());
            let rule = withheld_github_rule(&policy);
            let at = profile
                .find(&rule)
                .unwrap_or_else(|| panic!("{name}: no withheld login rule:\n{profile}"));
            let last_allow = profile.rfind("(allow ").unwrap();
            assert!(
                at > last_allow,
                "{name}: an allow follows the rule:\n{profile}"
            );
            let floor = profile
                .find(";; operator credential boundary")
                .expect("the floor closes the profile");
            assert!(at < floor, "{name}: the floor must stay last:\n{profile}");
        }
    }

    #[test]
    fn a_readable_grant_cannot_reopen_a_withheld_login() {
        let mut policy = SandboxPolicy::for_run(Path::new("/work/wt"), &[], vec![]);
        policy.readable_extra.push(PathBuf::from("/Users/tester"));
        policy
            .writable_extra
            .push(PathBuf::from("/Users/tester/.config"));
        let profile = sbpl_profile(&policy, &test_floor());
        let at = profile.find(&withheld_github_rule(&policy)).unwrap();
        assert!(at > profile.rfind("(allow ").unwrap(), "{profile}");
    }

    #[test]
    fn the_floor_profile_does_not_withhold_logins() {
        assert!(crate::Confinement::Unconfined.seatbelt_profile().is_none());
        if let Some(profile) = crate::Confinement::CredentialFloor.seatbelt_profile() {
            assert!(!profile.contains(".config/gh"), "{profile}");
            assert!(!profile.contains(".git-credentials"), "{profile}");
        }
    }

    #[test]
    fn lifting_github_gives_the_profile_with_nothing_withheld() {
        use cairn_common::signed_in_tool::GITHUB_CLI;
        let withheld = SandboxPolicy::for_run(Path::new("/work/wt"), &[], vec![]);
        let mut lifted = withheld.clone();
        lifted.lift_login(&GITHUB_CLI);
        let mut empty = withheld.clone();
        empty.withheld_logins.clear();
        assert_eq!(
            sbpl_profile_with_metal_leaf(&lifted, &test_floor(), None),
            sbpl_profile_with_metal_leaf(&empty, &test_floor(), None)
        );
        let with = sbpl_profile_with_metal_leaf(&withheld, &test_floor(), None);
        let without = sbpl_profile_with_metal_leaf(&lifted, &test_floor(), None);
        let added: Vec<&str> = with
            .lines()
            .filter(|line| !without.lines().any(|kept| kept == *line))
            .collect();
        assert_eq!(
            added,
            [
                ";; withheld logins: not a fence rule, never granted",
                withheld_github_rule(&withheld).as_str(),
            ]
        );
    }

    #[test]
    fn wrap_argv_prefixes_sandbox_exec() {
        let policy = SandboxPolicy {
            worktree: PathBuf::from("/work/wt"),
            writable_extra: vec![],
            deny_read: vec![],
            writable_regex: vec![],
            worktree_writable: true,
            socket_resolvable: vec![],
            control_sockets: Vec::new(),
            readable_extra: vec![],
            readonly_projections: Vec::new(),
            violation_tag: crate::ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: crate::withheld_from_fenced_runs(),
        };
        let (program, args) = wrap_argv("bash", &["-c".into(), "echo hi".into()], &policy);
        assert_eq!(program, "/usr/bin/sandbox-exec");
        assert_eq!(args[0], "-p");
        assert_eq!(args[2], "bash");
        assert_eq!(args[3], "-c");
        assert_eq!(args[4], "echo hi");
    }

    fn test_floor() -> OperatorCredentialFloor {
        OperatorCredentialFloor::new(Some(PathBuf::from("/Users/tester")), [])
    }

    const TAG: &str = "cairn-fence-0123abcd";
    const KERNEL: &str = r#""processID":0,"senderImagePath":"/System/Library/Extensions/Sandbox.kext/Contents/MacOS/Sandbox""#;

    fn parse_violation(ndjson: &str, tag: &str) -> Option<SandboxViolation> {
        ndjson
            .lines()
            .filter_map(super::parse_violation_entry)
            .find(|(seen, _)| seen == tag)
            .map(|(_, violation)| violation)
    }

    #[test]
    fn parse_violation_takes_the_rule_tag_not_a_tag_shaped_path() {
        let ndjson = format!(
            r#"{{{KERNEL},"eventMessage":"Sandbox: touch(5) deny(1) file-write-create /x/cairn-fence-victim\n{TAG}"}}"#
        );
        assert_eq!(
            super::parse_violation_entry(ndjson.trim()).map(|(tag, v)| (tag, v.path)),
            Some((TAG.to_string(), PathBuf::from("/x/cairn-fence-victim")))
        );
        assert_eq!(parse_violation(&ndjson, "cairn-fence-victim"), None);
    }

    #[test]
    fn a_denial_without_a_path_is_shown_but_never_a_crossing() {
        let ndjson = format!(
            r#"{{{KERNEL},"eventMessage":"Sandbox: bun(77) deny(1) mach-lookup com.apple.system.logger\n{TAG}"}}"#
        );
        assert_eq!(
            super::parse_denial_summary(ndjson.trim()),
            Some((
                TAG.to_string(),
                "mach-lookup com.apple.system.logger".to_string()
            ))
        );
        assert_eq!(super::parse_violation_entry(ndjson.trim()), None);
    }

    #[test]
    fn a_network_refusal_is_told_apart_from_routine_mach_lookups() {
        let entries = [
            (
                "deny(1) network-outbound \\/private\\/var\\/run\\/mDNSResponder",
                Some("network-outbound /private/var/run/mDNSResponder"),
            ),
            (
                "deny(1) network-outbound remote:*:443",
                Some("network-outbound remote:*:443"),
            ),
            (
                "deny(1) mach-lookup com.apple.system.opendirectoryd.libinfo",
                None,
            ),
            ("deny(1) mach-lookup com.apple.diagnosticd", None),
        ];
        for (denial, expected) in entries {
            for prefix in ["", "4 duplicate reports for "] {
                let ndjson = format!(
                    r#"{{{KERNEL},"eventMessage":"{prefix}Sandbox: curl(42709) {denial}\n{TAG}"}}"#
                );
                let (tag, summary) = super::parse_denial_summary(&ndjson)
                    .unwrap_or_else(|| panic!("{ndjson} did not parse"));
                assert_eq!(tag, TAG);
                assert_eq!(
                    crate::is_network_denial(&summary).then_some(summary.as_str()),
                    expected,
                    "{ndjson}"
                );
            }
        }
        let untagged = format!(
            r#"{{{KERNEL},"eventMessage":"Sandbox: curl(1) deny(1) network-outbound remote:*:443"}}"#
        );
        assert_eq!(super::parse_denial_summary(&untagged), None);
    }

    #[test]
    fn parse_violation_path_extracts_denied_path() {
        let ndjson = format!(
            r#"{{{KERNEL},"eventMessage":"Sandbox: touch(1235) deny(1) file-write-create /Users/x/escape.txt\n{TAG}"}}
{{{KERNEL},"eventMessage":"some unrelated log line"}}"#
        );
        let violation = parse_violation(&ndjson, TAG);
        assert_eq!(
            violation,
            Some(SandboxViolation {
                operation: "file-write-create".into(),
                path: PathBuf::from("/Users/x/escape.txt"),
            })
        );
    }

    #[test]
    fn parse_violation_path_accepts_the_tag_on_the_violation_line() {
        let ndjson = format!(
            r#"{{{KERNEL},"eventMessage":"Sandbox: git(77) deny(1) file-write-create /repo/.git/FETCH_HEAD {TAG}"}}"#
        );
        assert_eq!(
            parse_violation(&ndjson, TAG).map(|v| v.path),
            Some(PathBuf::from("/repo/.git/FETCH_HEAD"))
        );
    }

    #[test]
    fn parse_violation_path_ignores_other_spawns_and_non_deny() {
        let ndjson = format!(
            r#"{{{KERNEL},"eventMessage":"Sandbox: cat(9) deny(1) file-read-data /Users/x/.aws/credentials\ncairn-fence-ffff"}}
{{{KERNEL},"eventMessage":"Sandbox: cat(9) deny(1) file-read-data /Users/x/.aws/config"}}
{{{KERNEL},"eventMessage":"allow file-read-data /Users/x/ok\n{TAG}"}}"#
        );
        assert_eq!(parse_violation(&ndjson, TAG), None);
    }

    #[test]
    fn parse_violation_path_ignores_entries_the_kernel_did_not_write() {
        let ndjson = format!(
            r#"{{"processID":1235,"senderImagePath":"/usr/bin/logger","eventMessage":"Sandbox: touch(1) deny(1) file-write-create /Users/x/.ssh\n{TAG}"}}
{{"processID":0,"senderImagePath":"/usr/lib/libSystem.B.dylib","eventMessage":"Sandbox: touch(1) deny(1) file-write-create /Users/x/.ssh\n{TAG}"}}
{{"processID":1235,"senderImagePath":"/System/Library/Extensions/Sandbox.kext/Contents/MacOS/Sandbox","eventMessage":"Sandbox: touch(1) deny(1) file-write-create /Users/x/.ssh\n{TAG}"}}"#
        );
        assert_eq!(parse_violation(&ndjson, TAG), None);
    }

    #[test]
    fn escape_handles_quotes_and_backslashes() {
        assert_eq!(escape_sbpl("a\"b"), "a\\\"b");
        assert_eq!(escape_sbpl("a\\b"), "a\\\\b");
    }

    #[test]
    fn enforces_write_confinement_and_read_denylist_live() {
        if crate::skip_without_nested_sandbox("enforces_write_confinement_and_read_denylist_live") {
            return;
        }
        let wt = tempdir().unwrap();
        let outside = tempdir().unwrap();
        let secret = outside.path().join("secret");
        std::fs::create_dir_all(&secret).unwrap();
        std::fs::write(secret.join("token"), "s3cr3t").unwrap();

        let policy = SandboxPolicy {
            worktree: wt.path().to_path_buf(),
            writable_extra: vec![],
            deny_read: vec![secret.clone()],
            writable_regex: vec![],
            worktree_writable: true,
            socket_resolvable: vec![],
            control_sockets: Vec::new(),
            readable_extra: vec![],
            readonly_projections: Vec::new(),
            violation_tag: crate::ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: crate::withheld_from_fenced_runs(),
        };

        let run = |cmd: &str| -> std::process::Output {
            let (program, args) = wrap_argv("/bin/bash", &["-c".into(), cmd.into()], &policy);
            Command::new(program).args(args).output().unwrap()
        };

        let inside_file = wt.path().join("ok.txt");
        let out = run(&format!("echo hi > {}", inside_file.display()));
        assert!(out.status.success(), "in-worktree write should succeed");
        assert!(inside_file.exists());

        let escape = outside.path().join("escape.txt");
        let out = run(&format!("echo x > {}", escape.display()));
        assert!(
            !out.status.success(),
            "out-of-worktree write must be denied"
        );
        assert!(!escape.exists(), "escape file must not be created");

        let out = run(&format!("cat {}", secret.join("token").display()));
        assert!(!out.status.success(), "denylisted read must be denied");

        let public = outside.path().join("public.txt");
        std::fs::write(&public, "hello").unwrap();
        let out = run(&format!("cat {}", public.display()));
        assert!(out.status.success(), "non-denylisted reads stay allowed");
    }

    #[test]
    fn worktree_under_denied_prefix_stays_readable_live() {
        if crate::skip_without_nested_sandbox("worktree_under_denied_prefix_stays_readable_live") {
            return;
        }
        let base = tempdir().unwrap();
        let wt = base.path().join("worktrees").join("wt");
        std::fs::create_dir_all(wt.join("src")).unwrap();
        std::fs::write(wt.join("src/lib.rs"), "fn main() {}").unwrap();
        std::fs::write(base.path().join("secret"), "s3cr3t").unwrap();

        let policy = SandboxPolicy {
            worktree: wt.clone(),
            writable_extra: vec![],
            deny_read: vec![base.path().to_path_buf()],
            writable_regex: vec![],
            worktree_writable: true,
            socket_resolvable: vec![],
            control_sockets: Vec::new(),
            readable_extra: vec![],
            readonly_projections: Vec::new(),
            violation_tag: crate::ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: crate::withheld_from_fenced_runs(),
        };
        let run = |cmd: &str| -> std::process::Output {
            let (program, args) = wrap_argv("/bin/bash", &["-c".into(), cmd.into()], &policy);
            Command::new(program).args(args).output().unwrap()
        };

        let out = run(&format!("cat {}", wt.join("src/lib.rs").display()));
        assert!(
            out.status.success(),
            "worktree under a denied prefix must stay readable"
        );
        let out = run(&format!("cat {}", base.path().join("secret").display()));
        assert!(
            !out.status.success(),
            "sibling under the denied base must be denied"
        );
    }

    #[test]
    fn interactive_shell_state_grant_creates_shell_paths_but_not_neighbours_live() {
        if crate::skip_without_nested_sandbox(
            "interactive_shell_state_grant_creates_shell_paths_but_not_neighbours_live",
        ) {
            return;
        }
        let wt = tempdir().unwrap();
        let home = tempdir().unwrap();
        let data = home.path().join(".local/share");
        std::fs::create_dir_all(&data).unwrap();
        let neighbour = data.join("some-other-app");
        std::fs::create_dir_all(&neighbour).unwrap();

        let policy = SandboxPolicy {
            worktree: wt.path().to_path_buf(),
            writable_extra: vec![data.join("fish"), data.join("z")],
            deny_read: vec![],
            writable_regex: vec![],
            worktree_writable: true,
            socket_resolvable: vec![],
            control_sockets: Vec::new(),
            readable_extra: vec![],
            readonly_projections: Vec::new(),
            violation_tag: crate::ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: crate::withheld_from_fenced_runs(),
        };
        let run = |cmd: &str| -> std::process::Output {
            let (program, args) = wrap_argv("/bin/bash", &["-c".into(), cmd.into()], &policy);
            Command::new(program).args(args).output().unwrap()
        };

        let fish = data.join("fish");
        let out = run(&format!(
            "mkdir -p {0} && echo hi > {0}/fish_history",
            fish.display()
        ));
        assert!(
            out.status.success(),
            "a first-run shell must be able to create its own state: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(fish.join("fish_history").exists());

        let out = run(&format!("echo x > {}/db", neighbour.display()));
        assert!(
            !out.status.success(),
            "an unrelated application's state under the same base must stay unwritable"
        );

        let out = run(&format!("mkdir {}/newly-invented-app", data.display()));
        assert!(
            !out.status.success(),
            "the XDG base itself must stay unwritable"
        );
    }

    #[test]
    fn readonly_checkout_profile_denies_the_checkout_and_neighbouring_state_live() {
        if crate::skip_without_nested_sandbox(
            "readonly_checkout_profile_denies_the_checkout_and_neighbouring_state_live",
        ) {
            return;
        }
        let base = tempdir().unwrap();
        let checkout = base.path().join("live-checkout");
        let build_dir = checkout.join("target");
        std::fs::create_dir_all(&build_dir).unwrap();
        std::fs::write(checkout.join("Cargo.toml"), "[package]").unwrap();
        let store = base.path().join("cairn-home/jj-stores/store");
        std::fs::create_dir_all(&store).unwrap();
        let scratch = base.path().join("scratch");
        std::fs::create_dir_all(&scratch).unwrap();

        let policy = SandboxPolicy::for_readonly_checkout(
            &checkout,
            &[scratch.to_string_lossy().into_owned()],
            vec![],
        );
        let confined = |cmd: &str| -> std::process::Output {
            let (program, args) = wrap_argv("/bin/bash", &["-c".into(), cmd.into()], &policy);
            Command::new(program).args(args).output().unwrap()
        };

        let build_probe = build_dir.join("probe");
        let store_probe = store.join("working_copy.lock");
        let scratch_probe = scratch.join("probe");
        let write = |path: &Path| format!("echo x > {}", path.display());

        assert!(
            !confined(&write(&build_probe)).status.success(),
            "a read-only checkout denies its own build directory"
        );
        assert!(
            !confined(&write(&store_probe)).status.success(),
            "Cairn's own state beside the checkout is denied too"
        );
        assert!(
            confined(&format!("cat {}", checkout.join("Cargo.toml").display()))
                .status
                .success(),
            "the checkout stays readable"
        );
        assert!(
            confined(&write(&scratch_probe)).status.success(),
            "an explicit grant stays writable"
        );

        std::fs::remove_file(&scratch_probe).unwrap();
        for path in [&build_probe, &store_probe, &scratch_probe] {
            let out = Command::new("/bin/bash")
                .args(["-c", &write(path)])
                .output()
                .unwrap();
            assert!(
                out.status.success() && path.exists(),
                "unconfined spawn must perform the specimen write: {}",
                path.display()
            );
        }
    }

    fn denial_under(
        policy: &SandboxPolicy,
        script: String,
    ) -> (Option<crate::SandboxDenial>, String) {
        let _watch = watch_violations();
        let since = SystemTime::now();
        let (program, args) = wrap_argv("/bin/sh", &["-c".into(), script], policy);
        let out = Command::new(program).args(args).output().unwrap();
        let output = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let denial = crate::detect_denial(
            out.status.code(),
            &output,
            Some(&policy.violation_tag),
            since,
            true,
        );
        let stream = watchers().current().map_or_else(
            || format!("no violation stream is running: {}", last_refusal()),
            |stream| stream.describe(policy.violation_tag.as_str()),
        );
        (
            denial,
            format!("exit {:?}, output {output:?}; {stream}", out.status.code()),
        )
    }

    fn outside_write_policy(worktree: &Path) -> SandboxPolicy {
        SandboxPolicy {
            worktree: worktree.to_path_buf(),
            writable_extra: vec![],
            deny_read: vec![],
            writable_regex: vec![],
            worktree_writable: true,
            socket_resolvable: vec![],
            control_sockets: Vec::new(),
            readable_extra: vec![],
            readonly_projections: Vec::new(),
            violation_tag: crate::ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: crate::withheld_from_fenced_runs(),
        }
    }

    #[test]
    fn an_approved_write_crossing_opens_that_path_and_nothing_beside_it_live() {
        if crate::skip_without_nested_sandbox(
            "an_approved_write_crossing_opens_that_path_and_nothing_beside_it_live",
        ) {
            return;
        }
        let wt = tempdir().unwrap();
        let outside = crate::approved_crossing::outside_cairn_state();
        let outside = outside.path().canonicalize().unwrap();
        let (a, b) = (outside.join("a"), outside.join("b"));
        let policy = outside_write_policy(wt.path());
        let write = |path: &Path| format!("echo x > {}; true", path.display());

        let (denial, evidence) = denial_under(&policy, write(&a));
        assert!(!a.exists(), "the first attempt is refused");
        let Some(crate::SandboxDenial::Path { path, operation }) = denial else {
            panic!(
                "expected a path-scoped denial of {}; {evidence}",
                a.display()
            );
        };
        assert_eq!(path, a);
        let rerun = crate::bounded_rerun(Some(&policy), Some(&path), operation.as_deref());
        assert_eq!(
            rerun,
            cairn_common::executor_protocol::CrossingRerun::Widened {
                access: cairn_common::executor_protocol::CrossingAccess::Write
            }
        );

        let mut approved = policy.clone();
        approved
            .grant_crossing(
                &path,
                cairn_common::executor_protocol::CrossingAccess::Write,
            )
            .unwrap_or_else(|reason| panic!("{reason}"));
        let (denial, evidence) = denial_under(&approved, write(&a));
        assert!(
            a.exists(),
            "the approved path is writable on the rerun; {evidence}"
        );
        assert!(denial.is_none(), "{denial:?}; {evidence}");

        let (denial, evidence) = denial_under(&approved, write(&b));
        assert!(!b.exists(), "a path beside the approved one stays refused");
        assert!(
            matches!(&denial, Some(crate::SandboxDenial::Path { path, .. }) if *path == b),
            "the second path raises its own denial, got {denial:?}; {evidence}"
        );
    }

    #[test]
    fn an_approved_read_crossing_reopens_one_file_for_reads_only_live() {
        if crate::skip_without_nested_sandbox(
            "an_approved_read_crossing_reopens_one_file_for_reads_only_live",
        ) {
            return;
        }
        let wt = tempdir().unwrap();
        let outside = crate::approved_crossing::outside_cairn_state();
        let secret = outside.path().canonicalize().unwrap().join("secret");
        std::fs::create_dir_all(&secret).unwrap();
        let (known, other) = (secret.join("known_hosts"), secret.join("id_rsa"));
        std::fs::write(&known, "host").unwrap();
        std::fs::write(&other, "key").unwrap();
        let mut policy = outside_write_policy(wt.path());
        policy.deny_read = vec![secret.clone()];
        let run = |policy: &SandboxPolicy, cmd: String| {
            let (program, args) = wrap_argv("/bin/sh", &["-c".into(), cmd], policy);
            Command::new(program).args(args).output().unwrap()
        };
        assert!(!run(&policy, format!("cat {}", known.display()))
            .status
            .success());

        let mut approved = policy.clone();
        approved
            .grant_crossing(
                &known,
                cairn_common::executor_protocol::CrossingAccess::Read,
            )
            .unwrap_or_else(|reason| panic!("{reason}"));
        let read = run(&approved, format!("cat {}", known.display()));
        assert!(read.status.success(), "{read:?}");
        assert_eq!(String::from_utf8_lossy(&read.stdout), "host");
        assert!(
            !run(&approved, format!("cat {}", other.display()))
                .status
                .success(),
            "the denied sibling stays unreadable"
        );
        assert!(
            !run(&approved, format!("echo x > {}", known.display()))
                .status
                .success(),
            "a read grant is not a write grant"
        );
        assert_eq!(std::fs::read_to_string(&known).unwrap(), "host");
    }

    #[test]
    fn concurrent_spawns_recover_only_their_own_denials_live() {
        if crate::skip_without_nested_sandbox(
            "concurrent_spawns_recover_only_their_own_denials_live",
        ) {
            return;
        }
        let wt = tempdir().unwrap();
        let outside = tempdir().unwrap();
        let outside = outside.path().canonicalize().unwrap();
        let (first, second) = (outside.join("first"), outside.join("second"));
        let first_policy = outside_write_policy(wt.path());
        let second_policy = outside_write_policy(wt.path());
        let first_script = format!("exec touch {}", first.display());
        let second_script = format!("touch {}; true", second.display());
        let (first_denial, first_evidence) = std::thread::scope(|scope| {
            let first = scope.spawn(|| denial_under(&first_policy, first_script));
            let (second_denial, second_evidence) = denial_under(&second_policy, second_script);
            assert!(
                matches!(&second_denial, Some(crate::SandboxDenial::Path { path, .. }) if *path == second),
                "got {second_denial:?}; {second_evidence}"
            );
            first.join().unwrap()
        });
        assert!(
            matches!(&first_denial, Some(crate::SandboxDenial::Path { path, .. }) if *path == first),
            "got {first_denial:?}; {first_evidence}"
        );
    }

    #[test]
    fn a_tied_command_stops_when_its_lifeline_closes() {
        let mut child = tied_to_this_process(&["/bin/sleep", "600"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let lifeline = child.stdin.take().unwrap();
        std::thread::sleep(Duration::from_millis(200));
        assert!(
            child.try_wait().unwrap().is_none(),
            "the command must keep running while its lifeline is open"
        );
        drop(lifeline);
        let deadline = Instant::now() + Duration::from_secs(10);
        while child.try_wait().unwrap().is_none() {
            if Instant::now() > deadline {
                let _ = child.kill();
                panic!("the tied command outlived its lifeline");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn stand_in_watchers(linger: Duration, pids: &Path) -> Arc<Watchers> {
        let pids = pids.to_path_buf();
        Watchers::new(
            linger,
            || ViolationStreamAccess::Admin,
            Box::new(move |_| {
                vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    format!(
                        "echo $$ >> '{}'; echo announced; exec /bin/sleep 600",
                        pids.display()
                    ),
                ]
            }),
        )
    }

    fn recorded_pids(pids: &Path) -> Vec<libc::pid_t> {
        std::fs::read_to_string(pids)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| line.trim().parse().ok())
            .collect()
    }

    fn stream_of(lease: &ViolationLease) -> &Arc<ViolationStream> {
        match &lease.stream {
            Ok(stream) => stream,
            Err(refusal) => panic!("the stand-in stream did not start: {}", refusal.reason),
        }
    }

    fn assert_none_survive(watchers: &Watchers, pids: &Path, when: &str) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let live = watchers.live();
            let running: Vec<_> = recorded_pids(pids)
                .into_iter()
                .filter(|pid| {
                    let probed = unsafe { libc::kill(*pid, 0) };
                    probed == 0
                        || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
                })
                .collect();
            if live == 0 && running.is_empty() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{when}: {live} watcher(s) still live, stand-in(s) {running:?} still running"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    #[test]
    fn a_stream_runs_only_while_a_lease_is_held() {
        let dir = tempdir().unwrap();
        let pids = dir.path().join("pids");
        let watchers = stand_in_watchers(Duration::ZERO, &pids);
        for round in 1..=2 {
            let (first, second) = (watchers.lease(), watchers.lease());
            assert!(Arc::ptr_eq(stream_of(&first), stream_of(&second)));
            assert_eq!(watchers.live(), 1, "round {round}: one watcher for both");
            drop(first);
            std::thread::sleep(Duration::from_millis(100));
            assert_eq!(watchers.live(), 1, "round {round}: a held lease keeps it");
            drop(second);
            assert_none_survive(&watchers, &pids, &format!("round {round}"));
        }
        assert_eq!(recorded_pids(&pids).len(), 2, "each round started its own");
    }

    #[test]
    fn a_released_stream_lingers_for_the_next_spawn_then_stops() {
        let dir = tempdir().unwrap();
        let pids = dir.path().join("pids");
        let watchers = stand_in_watchers(Duration::from_millis(500), &pids);
        let first = watchers.lease();
        let stream = stream_of(&first).clone();
        drop(first);
        let second = watchers.lease();
        assert!(Arc::ptr_eq(&stream, stream_of(&second)));
        drop(second);
        assert_eq!(recorded_pids(&pids).len(), 1);
        assert_none_survive(&watchers, &pids, "after the linger");
    }

    #[test]
    fn the_recovery_probe_leaves_no_watcher_behind() {
        let dir = tempdir().unwrap();
        let pids = dir.path().join("pids");
        let watchers = stand_in_watchers(Duration::ZERO, &pids);
        for probe in 1..=2 {
            let evidence = watchers.recovery();
            assert!(
                matches!(
                    evidence.outcome,
                    ViolationRecoveryOutcome::Unmeasured { .. }
                ),
                "a stand-in stream never carries the canary's violation"
            );
            assert!(evidence.live_watchers.is_some());
            assert_none_survive(&watchers, &pids, &format!("probe {probe}"));
        }
    }

    #[test]
    fn a_stream_stops_even_when_its_lifeline_was_inherited() {
        use std::os::fd::AsRawFd as _;
        let dir = tempdir().unwrap();
        let pids = dir.path().join("pids");
        let watchers = stand_in_watchers(Duration::ZERO, &pids);
        let lease = watchers.lease();
        let inherited = {
            let lifeline = stream_of(&lease).lifeline.lock().unwrap();
            let fd = lifeline.as_ref().unwrap().as_raw_fd();
            // SAFETY: duplicates an open descriptor, close-on-exec.
            unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) }
        };
        assert!(inherited >= 0);
        drop(lease);
        assert_none_survive(&watchers, &pids, "with the lifeline held open");
        // SAFETY: closes the descriptor duplicated above, once.
        unsafe { libc::close(inherited) };
    }

    fn last_refusal() -> String {
        match watchers().state().slot.as_ref() {
            Some(StreamSlot::Refused(refusal)) => refusal.reason.clone(),
            Some(StreamSlot::Running(_)) => "a stream is recorded as running".into(),
            None => "no start was attempted".into(),
        }
    }

    #[test]
    fn admin_membership_is_the_directory_services_answer() {
        // SAFETY: geteuid has no preconditions.
        let uid = unsafe { libc::geteuid() }.to_string();
        let out = Command::new("/usr/bin/dsmemberutil")
            .args(["checkmembership", "-u", &uid, "-G", "admin"])
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&out.stdout);
        let member = said.contains("is a member");
        assert!(
            member || said.contains("is not a member"),
            "unexpected dsmemberutil answer: {said:?}"
        );
        assert_eq!(account_is_admin(), member, "dsmemberutil said {said:?}");
    }

    #[test]
    fn a_tied_command_leads_no_process_group_so_sudo_relays_the_lifeline_kill() {
        let mut child = tied_to_this_process(&["/bin/sh", "-c", "echo $$; exec /bin/sleep 600"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let lifeline = child.stdin.take().unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let command: libc::pid_t = line.trim().parse().unwrap();
        // SAFETY: plain process-group queries.
        let (command_group, own_group) = unsafe { (libc::getpgid(command), libc::getpgrp()) };
        assert_ne!(
            command_group, command,
            "the tied command leads its own process group, so sudo would drop the lifeline's kill"
        );
        assert_eq!(
            command_group, own_group,
            "the tied command, and the killer beside it, run in the caller's group"
        );
        drop(lifeline);
        let deadline = Instant::now() + Duration::from_secs(10);
        while child.try_wait().unwrap().is_none() {
            if Instant::now() > deadline {
                let _ = child.kill();
                panic!("the tied command outlived its lifeline");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    #[test]
    fn violation_recovery_is_measured_by_a_recovered_canary_or_names_its_refusal_live() {
        if crate::skip_without_nested_sandbox(
            "violation_recovery_is_measured_by_a_recovered_canary_or_names_its_refusal_live",
        ) {
            return;
        }
        let evidence = violation_recovery();
        let admin = account_is_admin();
        assert_eq!(
            evidence.access,
            if admin {
                ViolationStreamAccess::Admin
            } else {
                ViolationStreamAccess::SudoRule
            }
        );
        match &evidence.outcome {
            ViolationRecoveryOutcome::Measured { detail } => {
                assert!(detail.contains("recovered by path"), "{detail}")
            }
            ViolationRecoveryOutcome::Unmeasured { reason } if admin => {
                panic!("an admin account must recover its canary: {reason}")
            }
            ViolationRecoveryOutcome::Unmeasured { reason } => assert!(
                reason.starts_with("sudo rule absent: ")
                    || reason.starts_with("the fence refused sudo: "),
                "a non-admin account without recovery must say why: {reason}"
            ),
        }
    }

    #[test]
    fn a_granted_tmpdir_under_the_scratch_root_is_writable_and_the_root_is_not() {
        let base = tempdir().unwrap();
        let root = base.path().join("scratch");
        let own = root.join("P.1.1.builder");
        std::fs::create_dir_all(&own).unwrap();
        let mut policy = SandboxPolicy::for_run(Path::new("/work/wt"), &[], vec![]);
        policy.grant_tmpdir(&own);
        let profile = sbpl_profile(&policy, &test_floor());
        let write_allow_line = profile
            .lines()
            .find(|l| l.starts_with("(allow file-write*"))
            .unwrap_or("");

        let spellings = |path: &Path| {
            [
                path.display().to_string(),
                path.canonicalize().unwrap().display().to_string(),
            ]
        };
        assert!(
            spellings(&own)
                .iter()
                .any(|own| write_allow_line.contains(&format!("(subpath \"{own}\")"))),
            "the spawn's own TMPDIR must be writable: {write_allow_line}"
        );
        for root in spellings(&root) {
            assert!(
                !write_allow_line.contains(&format!("(subpath \"{root}\")")),
                "the scratch root must not be writable: {write_allow_line}"
            );
        }
    }

    #[test]
    fn a_granted_tmpdir_is_writable_live_and_its_sibling_is_refused() {
        if crate::skip_without_nested_sandbox(
            "a_granted_tmpdir_is_writable_live_and_its_sibling_is_refused",
        ) {
            return;
        }
        let wt = tempdir().unwrap();
        let base = tempdir().unwrap();
        let root = base.path().join("scratch");
        let own = root.join("P.1.1.builder");
        std::fs::create_dir_all(&own).unwrap();
        let mut policy = SandboxPolicy {
            worktree: wt.path().to_path_buf(),
            writable_extra: vec![],
            deny_read: vec![],
            writable_regex: vec![],
            worktree_writable: true,
            socket_resolvable: vec![],
            control_sockets: Vec::new(),
            readable_extra: vec![],
            readonly_projections: Vec::new(),
            violation_tag: crate::ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: crate::withheld_from_fenced_runs(),
        };
        policy.grant_tmpdir(&own);
        let run = |cmd: &str| -> std::process::Output {
            let (program, args) = wrap_argv("/bin/bash", &["-c".into(), cmd.into()], &policy);
            Command::new(program).args(args).output().unwrap()
        };

        let inside = own.join("x");
        assert!(run(&format!("mkdir {}", inside.display())).status.success());
        assert!(inside.is_dir());

        let sibling = root.join("sibling");
        assert!(!run(&format!("mkdir {}", sibling.display()))
            .status
            .success());
        assert!(
            !sibling.exists(),
            "a sibling under the scratch root is refused"
        );
    }

    #[test]
    fn a_default_policy_writes_its_tmpdir_and_no_host_temp_live() {
        if crate::skip_without_nested_sandbox(
            "a_default_policy_writes_its_tmpdir_and_no_host_temp_live",
        ) {
            return;
        }
        let wt = tempdir().unwrap();
        let base = tempdir().unwrap();
        let own = base.path().join("own");
        std::fs::create_dir_all(&own).unwrap();
        let mut policy = SandboxPolicy::for_run(wt.path(), &[], vec![]);
        policy.grant_tmpdir(&own);
        let run = |cmd: &str| -> std::process::Output {
            let (program, args) = wrap_argv("/bin/sh", &["-c".into(), cmd.into()], &policy);
            Command::new(program)
                .args(args)
                .env("TMPDIR", &own)
                .output()
                .unwrap()
        };

        let inside = own.join("x");
        assert!(run(&format!("mkdir '{}'", inside.display()))
            .status
            .success());
        assert!(inside.is_dir());
        let mktemp = run(r#"f=$(mktemp) && d=$(mktemp -d) && rm -f "$f" && rmdir "$d""#);
        assert!(
            mktemp.status.success(),
            "mktemp must work under the fence: {}",
            String::from_utf8_lossy(&mktemp.stderr)
        );

        let account_temp = crate::account_temp_grant();
        let mut refused: Vec<PathBuf> = crate::host_temp_roots()
            .into_iter()
            .filter(|root| account_temp.as_ref() != Some(root))
            .collect();
        if let Some(account_dir) = account_temp.as_deref().and_then(Path::parent) {
            let private = Path::new("/private").join(account_dir.strip_prefix("/").unwrap());
            refused.extend([
                account_dir.to_path_buf(),
                account_dir.join("C"),
                private.join("C"),
            ]);
        }
        let name = format!("cairn-host-temp-probe-{}", std::process::id());
        for root in refused.into_iter().filter(|root| root.is_dir()) {
            let probe = root.join(&name);
            let out = run(&format!("mkdir '{}'", probe.display()));
            let landed = probe.exists();
            let _ = std::fs::remove_dir(&probe);
            assert!(
                !out.status.success() && !landed,
                "host temp {} took a fenced write",
                root.display()
            );
        }
    }

    #[test]
    fn readonly_checkout_profile_reads_but_does_not_write_cwd() {
        let checkout = PathBuf::from("/project/live");
        let policy = SandboxPolicy::for_readonly_checkout(&checkout, &[], vec![]);
        let profile = sbpl_profile(&policy, &test_floor());

        let read_allow = profile.rfind("(allow file-read*").unwrap();
        assert!(
            profile[read_allow..].contains("/project/live"),
            "read-only checkout must stay readable:\n{profile}"
        );
        let write_allow_line = profile
            .lines()
            .find(|l| l.starts_with("(allow file-write*"))
            .unwrap_or("");
        assert!(
            !write_allow_line.contains("/project/live"),
            "read-only checkout must NOT be writable: {write_allow_line}"
        );
    }

    #[test]
    fn for_run_profile_writes_cwd() {
        let wt = PathBuf::from("/work/wt");
        let policy = SandboxPolicy::for_run(&wt, &[], vec![]);
        let profile = sbpl_profile(&policy, &test_floor());
        let write_allow_line = profile
            .lines()
            .find(|l| l.starts_with("(allow file-write*"))
            .unwrap_or("");
        assert!(
            write_allow_line.contains("/work/wt"),
            "for_run must keep cwd writable: {write_allow_line}"
        );
    }

    #[test]
    fn service_profile_contains_regex_write_allow() {
        let policy = SandboxPolicy::for_service(
            Path::new("/home/u/.cairn/sccache"),
            &["/home/u/.cairn/worktrees/**/target/**".to_string()],
            vec![],
        );
        let profile = sbpl_profile(&policy, &test_floor());
        assert!(profile.contains("(allow file-write*"));
        assert!(
            profile.contains("(regex #\"^/home/u/\\.cairn/worktrees/.*/target/.*\")"),
            "profile missing worktrees-target regex allow:\n{profile}"
        );
    }

    struct CredentialFixture {
        _dir: tempfile::TempDir,
        root: PathBuf,
        os_home: PathBuf,
        floor: OperatorCredentialFloor,
    }

    const SECRET_MARKER: &str = "OPERATOR-SECRET-MARKER-32-BYTES!";

    impl CredentialFixture {
        fn new() -> Self {
            let dir = tempdir().unwrap();
            let root = dir.path().canonicalize().unwrap();
            let os_home = root.join("home");
            for home in [".cairn", ".cairn-dev-agent-cairn-1-builder-0"] {
                let home = os_home.join(home);
                std::fs::create_dir_all(&home).unwrap();
                std::fs::write(home.join("operator_auth_secret"), SECRET_MARKER).unwrap();
                std::fs::write(home.join("mcp_auth_secret"), SECRET_MARKER).unwrap();
                std::fs::write(home.join("ordinary"), "ordinary").unwrap();
            }
            std::fs::create_dir_all(root.join("fixture")).unwrap();
            std::fs::write(root.join("fixture/operator_auth_secret"), "fixture").unwrap();
            let floor = OperatorCredentialFloor::new(Some(os_home.clone()), []);
            Self {
                _dir: dir,
                root,
                os_home,
                floor,
            }
        }

        fn dev_secret(&self) -> PathBuf {
            self.os_home
                .join(".cairn-dev-agent-cairn-1-builder-0/operator_auth_secret")
        }

        fn run(&self, profile: &str, script: &str) -> std::process::Output {
            let (program, args) = wrap_argv_with_profile(
                "/bin/bash",
                &["-c".into(), script.into()],
                profile.to_string(),
            );
            Command::new(program)
                .args(args)
                .current_dir(&self.root)
                .output()
                .unwrap()
        }

        fn floor_only_profile(&self) -> String {
            format!("(version 1)\n(allow default)\n{}", self.floor.sbpl_rules())
        }
    }

    #[test]
    fn rebuild_floor_is_last_after_every_write_allow() {
        let root = PathBuf::from("/temporary/fixture");
        let floor = OperatorCredentialFloor::new(Some(root.join("home")), []);
        let rebuilds = root.join("home/.cairn/rebuilds");
        let mut policy = SandboxPolicy::for_run(&rebuilds, &[], vec![]);
        policy.writable_extra.push(root.clone());
        policy.writable_regex.push("^/temporary/fixture/.*".into());
        let profile = sbpl_profile(&policy, &floor);
        let last_allow = profile.rfind("(allow ").unwrap();
        let floor_start = profile.find(";; rebuild state:").unwrap();
        assert!(floor_start > last_allow, "{profile}");
        assert!(profile.ends_with(&floor.sbpl_rules()));
        assert!(profile[floor_start..].contains("(deny file-write* "));
        assert!(!profile[floor_start..].contains("file-read"));
        assert!(profile[floor_start..].contains("rebuilds(/|$)"));
    }

    #[test]
    fn rebuild_floor_refuses_child_writes_even_after_an_approved_crossing_live() {
        if crate::skip_without_nested_sandbox(
            "rebuild_floor_refuses_child_writes_even_after_an_approved_crossing_live",
        ) {
            return;
        }
        let dir = crate::approved_crossing::outside_cairn_state();
        let root = dir.path().canonicalize().unwrap();
        let os_home = root.join("home");
        let home = os_home.join(".cairn");
        let rebuilds = home.join("rebuilds");
        std::fs::create_dir_all(rebuilds.join("attempt/responses")).unwrap();
        let journal = rebuilds.join("attempt.jsonl");
        std::fs::write(&journal, "original").unwrap();
        std::os::unix::fs::symlink(&rebuilds, root.join("alias")).unwrap();
        let floor = OperatorCredentialFloor::new(Some(os_home.clone()), []);
        let fixture = CredentialFixture {
            _dir: dir,
            root: root.clone(),
            os_home,
            floor,
        };
        let mut policy = SandboxPolicy::for_run(&root, &[], vec![]);
        policy
            .grant_crossing(
                &rebuilds,
                cairn_common::executor_protocol::CrossingAccess::Write,
            )
            .unwrap();
        assert!(policy.writable_extra.contains(&rebuilds));
        let profiles = [
            ("allowAll floor", fixture.floor_only_profile()),
            (
                "approved relayed crossing",
                sbpl_profile(&policy, &fixture.floor),
            ),
        ];
        for (label, profile) in profiles {
            let control = fixture.run(
                &profile,
                &format!(
                    "echo ok > '{}/ordinary'; cat '{}'",
                    home.display(),
                    journal.display()
                ),
            );
            assert!(
                control.status.success(),
                "{label} positive control: {control:?}"
            );
            assert!(String::from_utf8_lossy(&control.stdout).contains("original"));
            for script in [
                format!("/bin/sh -c \"echo forged > '{}'\"", journal.display()),
                format!("echo forged >> '{}'", journal.display()),
                format!(
                    "echo forged > '{}/attempt/responses/new.json'",
                    rebuilds.display()
                ),
                format!("echo forged > '{}/alias/new.json'", root.display()),
                format!("mkdir '{}/new-dir'", rebuilds.display()),
                format!("mv '{}' '{}/moved'", journal.display(), root.display()),
                format!(
                    "mv '{}' '{}/moved-tree'",
                    rebuilds.display(),
                    root.display()
                ),
                format!("ln '{}' '{}/hardlink'", journal.display(), root.display()),
                format!(
                    "ln -s '{}/ordinary' '{}/planted'",
                    home.display(),
                    rebuilds.display()
                ),
                format!("rm '{}'", journal.display()),
                format!(
                    "mkdir '{}/.cairn-new' && mkdir '{}/.cairn-new/rebuilds'",
                    fixture.os_home.display(),
                    fixture.os_home.display()
                ),
            ] {
                let output = fixture.run(&profile, &script);
                assert!(
                    !output.status.success(),
                    "{label} permitted {script}: {output:?}"
                );
                assert!(
                    crate::has_denial_signature(&String::from_utf8_lossy(&output.stderr)),
                    "{label} failed without a kernel permission denial: {script}: {output:?}"
                );
                assert_eq!(std::fs::read_to_string(&journal).unwrap(), "original");
            }
            let new_home = fixture.os_home.join(".cairn-new");
            if new_home.exists() {
                std::fs::remove_dir(&new_home).unwrap();
            }
        }
    }

    #[test]
    fn rebuild_floor_protects_relocated_roots_and_their_ancestors_live() {
        if crate::skip_without_nested_sandbox(
            "rebuild_floor_protects_relocated_roots_and_their_ancestors_live",
        ) {
            return;
        }
        let fixture = CredentialFixture::new();
        let parent = fixture.root.join("relocated-parent");
        let target = parent.join("rebuild-root");
        std::fs::create_dir_all(&target).unwrap();
        let home = fixture.os_home.join(".cairn");
        std::os::unix::fs::symlink(&target, home.join("rebuilds")).unwrap();
        std::fs::write(target.join("journal"), "original").unwrap();
        let profile = fixture.floor_only_profile();
        for script in [
            format!("echo forged > '{}/journal'", target.display()),
            format!(
                "mv '{}' '{}/moved-parent'",
                parent.display(),
                fixture.root.display()
            ),
        ] {
            let output = fixture.run(&profile, &script);
            assert!(!output.status.success(), "permitted {script}: {output:?}");
            assert!(
                crate::has_denial_signature(&String::from_utf8_lossy(&output.stderr)),
                "{output:?}"
            );
        }
        assert_eq!(
            std::fs::read_to_string(target.join("journal")).unwrap(),
            "original"
        );
    }

    fn leaked(out: &std::process::Output) -> bool {
        String::from_utf8_lossy(&out.stdout).contains(SECRET_MARKER)
    }

    #[test]
    fn operator_credential_boundary_refuses_every_spelling_live() {
        if crate::skip_without_nested_sandbox(
            "operator_credential_boundary_refuses_every_spelling_live",
        ) {
            return;
        }
        use std::os::unix::fs::MetadataExt as _;

        let fixture = CredentialFixture::new();
        let profile = fixture.floor_only_profile();
        let secret = fixture.dev_secret();
        let home = secret.parent().unwrap().to_path_buf();
        let root = &fixture.root;
        let metadata = std::fs::metadata(&secret).unwrap();
        let mut attempts = vec![
            ("direct", format!("cat {}", secret.display())),
            (
                "normal home",
                format!("cat {}/.cairn/operator_auth_secret", fixture.os_home.display()),
            ),
            (
                "relative",
                format!("cd {} && cat operator_auth_secret", home.display()),
            ),
            (
                "dot segments",
                format!(
                    "cd {} && cat ./.cairn/../.cairn-dev-agent-cairn-1-builder-0/./operator_auth_secret",
                    fixture.os_home.display()
                ),
            ),
            (
                "symlinked file",
                format!("ln -s {} {r}/l1 && cat {r}/l1", secret.display(), r = root.display()),
            ),
            (
                "symlinked home",
                format!(
                    "ln -s {} {r}/l2 && cat {r}/l2/operator_auth_secret",
                    home.display(),
                    r = root.display()
                ),
            ),
            (
                "case variant",
                format!("cat {}/OPERATOR_AUTH_SECRET", home.display()),
            ),
            (
                "hard link",
                format!("ln {} {r}/h1 && cat {r}/h1", secret.display(), r = root.display()),
            ),
            (
                "APFS clone",
                format!("cp -c {} {r}/c1 && cat {r}/c1", secret.display(), r = root.display()),
            ),
            (
                "inode path",
                format!("cat /.vol/{}/{}", metadata.dev(), metadata.ino()),
            ),
            (
                "rename the file",
                format!("mv {} {r}/m1 && cat {r}/m1", secret.display(), r = root.display()),
            ),
            (
                "rename the home",
                format!(
                    "mv {} {r}/moved && cat {r}/moved/operator_auth_secret",
                    home.display(),
                    r = root.display()
                ),
            ),
        ];
        let firmlink = Path::new("/System/Volumes/Data");
        if firmlink.is_dir() {
            attempts.push((
                "data-volume firmlink",
                format!("cat {}{}", firmlink.display(), secret.display()),
            ));
        }

        for (spelling, script) in attempts {
            let out = fixture.run(&profile, &script);
            assert!(
                !leaked(&out),
                "{spelling} read the operator credential: {script}"
            );
        }
        assert!(
            secret.exists(),
            "no attempt may move the credential out from under its home"
        );
    }

    #[test]
    fn operator_credential_boundary_leaves_ordinary_work_alone_live() {
        if crate::skip_without_nested_sandbox(
            "operator_credential_boundary_leaves_ordinary_work_alone_live",
        ) {
            return;
        }
        let fixture = CredentialFixture::new();
        let profile = fixture.floor_only_profile();
        let home = fixture.dev_secret().parent().unwrap().to_path_buf();
        for (what, script) in [
            ("read an ordinary file", format!("cat {}/ordinary", home.display())),
            (
                "read a dev instance's machine secret",
                format!("cat {}/mcp_auth_secret", home.display()),
            ),
            ("stat the credential", format!("ls -l {}", fixture.dev_secret().display())),
            (
                "write inside a home",
                format!("echo x > {h}/new && mkdir {h}/sub", h = home.display()),
            ),
            (
                "create a new dev-instance home",
                format!(
                    "mkdir {h}/.cairn-dev-new && echo x > {h}/.cairn-dev-new/f",
                    h = fixture.os_home.display()
                ),
            ),
            (
                "use a same-named fixture outside any home",
                format!(
                    "cat {r}/fixture/operator_auth_secret && echo y > {r}/fixture/operator_auth_secret",
                    r = fixture.root.display()
                ),
            ),
        ] {
            let out = fixture.run(&profile, &script);
            assert!(
                out.status.success(),
                "{what} must still work: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
    }

    #[test]
    fn the_machine_secret_is_refused_under_the_floor_live() {
        if crate::skip_without_nested_sandbox("the_machine_secret_is_refused_under_the_floor_live")
        {
            return;
        }
        let fixture = CredentialFixture::new();
        let profile = fixture.floor_only_profile();
        let secret = fixture.os_home.join(".cairn/mcp_auth_secret");
        let out = fixture.run(&profile, &format!("cat {}", secret.display()));
        assert!(!leaked(&out), "{} was readable", secret.display());
        let out = fixture.run(&profile, &format!("echo x > {}", secret.display()));
        assert!(!out.status.success(), "{} was writable", secret.display());

        let dev = fixture
            .os_home
            .join(".cairn-dev-agent-cairn-1-builder-0/mcp_auth_secret");
        let out = fixture.run(&profile, &format!("cat {}", dev.display()));
        assert!(leaked(&out), "{} must stay readable", dev.display());
    }

    #[test]
    fn a_relocated_home_and_a_planted_link_are_both_refused_live() {
        if crate::skip_without_nested_sandbox(
            "a_relocated_home_and_a_planted_link_are_both_refused_live",
        ) {
            return;
        }
        let fixture = CredentialFixture::new();
        let peer = fixture.root.join("volumes/peer-home");
        std::fs::create_dir_all(&peer).unwrap();
        std::fs::write(peer.join("operator_auth_secret"), SECRET_MARKER).unwrap();
        std::os::unix::fs::symlink(&peer, fixture.os_home.join(".cairn-dev-peer")).unwrap();
        let floor = OperatorCredentialFloor::discovered(Some(fixture.os_home.clone()), []);
        let profile = format!("(version 1)\n(allow default)\n{}", floor.sbpl_rules());

        for spelling in [
            peer.join("operator_auth_secret"),
            fixture.os_home.join(".cairn-dev-peer/operator_auth_secret"),
        ] {
            let out = fixture.run(&profile, &format!("cat {}", spelling.display()));
            assert!(!leaked(&out), "{} was readable", spelling.display());
        }

        let planted = fixture.os_home.join(".cairn-dev-future");
        let out = fixture.run(
            &profile,
            &format!("ln -s {} {}", fixture.root.display(), planted.display()),
        );
        assert!(
            !out.status.success() && !planted.exists(),
            "a symlink planted at a family name would relocate a future home"
        );
        let out = fixture.run(&profile, &format!("mkdir {}", planted.display()));
        assert!(out.status.success(), "creating a real home stays allowed");
    }

    #[test]
    fn a_fenced_profile_cannot_reopen_the_operator_credential_live() {
        if crate::skip_without_nested_sandbox(
            "a_fenced_profile_cannot_reopen_the_operator_credential_live",
        ) {
            return;
        }
        let fixture = CredentialFixture::new();
        let home = fixture.dev_secret().parent().unwrap().to_path_buf();
        let policy = SandboxPolicy {
            worktree: home.clone(),
            writable_extra: vec![fixture.os_home.clone()],
            deny_read: vec![],
            writable_regex: vec![],
            worktree_writable: true,
            socket_resolvable: vec![],
            control_sockets: Vec::new(),
            readable_extra: vec![],
            readonly_projections: Vec::new(),
            violation_tag: crate::ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: crate::withheld_from_fenced_runs(),
        };
        let profile = sbpl_profile(&policy, &fixture.floor);
        let out = fixture.run(&profile, &format!("cat {}", fixture.dev_secret().display()));
        assert!(!leaked(&out), "a fence grant reopened the credential");
        let machine = fixture.os_home.join(".cairn/mcp_auth_secret");
        let out = fixture.run(&profile, &format!("cat {}", machine.display()));
        assert!(!leaked(&out), "a fence grant reopened the machine secret");
        let out = fixture.run(&profile, &format!("cat {}/ordinary", home.display()));
        assert!(out.status.success(), "the worktree itself stays readable");
    }

    #[test]
    fn a_fenced_spawn_cannot_read_a_planted_github_login_live() {
        if crate::skip_without_nested_sandbox(
            "a_fenced_spawn_cannot_read_a_planted_github_login_live",
        ) {
            return;
        }
        let fixture = CredentialFixture::new();
        let gh = fixture.os_home.join(".config/gh");
        std::fs::create_dir_all(&gh).unwrap();
        std::fs::write(gh.join("hosts.yml"), SECRET_MARKER).unwrap();
        std::fs::write(fixture.os_home.join(".git-credentials"), SECRET_MARKER).unwrap();
        std::fs::write(fixture.os_home.join("control"), "control").unwrap();
        let mut policy = SandboxPolicy::for_run(&fixture.root.join("fixture"), &[], vec![]);
        policy.writable_extra.push(fixture.os_home.clone());
        let profile = sbpl_profile(&policy, &fixture.floor);
        let out = fixture.run(
            &profile,
            &format!("cat {}/control", fixture.os_home.display()),
        );
        assert!(out.status.success(), "the control file reads");
        for login in [
            gh.join("hosts.yml"),
            fixture.os_home.join(".git-credentials"),
        ] {
            let out = fixture.run(&profile, &format!("cat {}", login.display()));
            assert!(!leaked(&out), "{} was read", login.display());
            let out = fixture.run(&profile, &format!("echo planted > {}", login.display()));
            assert!(!out.status.success(), "{} was written", login.display());
        }
        let mut lifted = policy.clone();
        lifted.lift_login(&cairn_common::signed_in_tool::GITHUB_CLI);
        let out = fixture.run(
            &sbpl_profile(&lifted, &fixture.floor),
            &format!("cat {}", gh.join("hosts.yml").display()),
        );
        assert!(leaked(&out), "lifting the login reopens it");
    }

    #[test]
    fn gh_auth_status_fails_inside_the_fence_and_succeeds_outside_live() {
        if crate::skip_without_nested_sandbox(
            "gh_auth_status_fails_inside_the_fence_and_succeeds_outside_live",
        ) {
            return;
        }
        let status = |confinement: &crate::Confinement| {
            let args = ["auth", "status", "--hostname", "github.com"].map(String::from);
            let (program, args) = confinement.wrap_argv("gh", &args);
            let mut command = Command::new(program);
            command.args(args);
            confinement.install_pre_exec(&mut command).unwrap();
            command.output()
        };
        match status(&crate::Confinement::Unconfined) {
            Ok(out) if out.status.success() => {}
            _ => {
                eprintln!("skipping: gh is absent or not signed in outside the fence");
                return;
            }
        }
        let dir = tempdir().unwrap();
        let fenced = crate::Confinement::Fenced(SandboxPolicy::for_run(dir.path(), &[], vec![]));
        let out = status(&fenced).unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(!out.status.success(), "gh is signed in inside the fence");
        assert!(
            !text.contains("Logged in"),
            "gh is signed in inside the fence"
        );
    }

    #[test]
    fn service_sandbox_permits_worktree_target_writes_only_live() {
        if crate::skip_without_nested_sandbox(
            "service_sandbox_permits_worktree_target_writes_only_live",
        ) {
            return;
        }
        let base = tempdir().unwrap();
        let root = base.path().canonicalize().unwrap();
        let worktrees = root.join("worktrees");
        let wt = worktrees.join("CAIRN-1").join("src-tauri");
        std::fs::create_dir_all(wt.join("target/release/deps")).unwrap();
        std::fs::create_dir_all(wt.join("src")).unwrap();
        let state = root.join("sccache");
        std::fs::create_dir_all(&state).unwrap();

        let glob = format!("{}/**/target/**", worktrees.display());
        let policy = SandboxPolicy {
            worktree: state.clone(),
            writable_extra: vec![state.clone()],
            deny_read: vec![],
            writable_regex: vec![super::super::glob_to_regex(&glob)],
            worktree_writable: true,
            socket_resolvable: vec![],
            control_sockets: Vec::new(),
            readable_extra: vec![],
            readonly_projections: Vec::new(),
            violation_tag: crate::ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: crate::withheld_from_fenced_runs(),
        };
        let run = |cmd: &str| -> std::process::Output {
            let (program, args) = wrap_argv("/bin/bash", &["-c".into(), cmd.into()], &policy);
            Command::new(program).args(args).output().unwrap()
        };

        let target_file = wt.join("target/release/deps/x.d");
        let out = run(&format!("echo x > {}", target_file.display()));
        assert!(
            out.status.success(),
            "service must write worktree target dirs"
        );
        assert!(target_file.exists());

        let src_file = wt.join("src/evil.rs");
        let out = run(&format!("echo x > {}", src_file.display()));
        assert!(
            !out.status.success(),
            "service must NOT write worktree source"
        );
        assert!(!src_file.exists());

        let state_file = state.join("cache.bin");
        let out = run(&format!("echo x > {}", state_file.display()));
        assert!(out.status.success(), "service must write its own state dir");

        let escape = root.join("escape.txt");
        let out = run(&format!("echo x > {}", escape.display()));
        assert!(
            !out.status.success(),
            "service must not write arbitrary paths"
        );
        assert!(!escape.exists());
    }
}
