mod approved_crossing;
pub mod containment;
#[cfg(all(test, target_os = "macos"))]
mod credential_spelling_tests;
mod disk_names;
mod executor_private;
mod here;
#[cfg(all(test, target_os = "linux"))]
mod host_socket_tests;
pub mod host_temp_refusal;
mod isolated;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
pub use linux::{
    apply_linux_launcher_fence, hidden_credential_paths, mask_support,
    measure_launcher_mask_support, register_launcher_probe, resolve_linux_fence,
    resolve_linux_projection_fence, settle_launcher_mask_support, skip_launcher_hidden_token,
    LauncherProbe,
};
#[cfg(target_os = "macos")]
pub mod macos;
mod nested;
pub mod operator_credential;
pub mod page_call;
mod profile_refusal;
pub mod read_guard;
#[cfg(all(test, unix))]
mod relay_only_tests;
pub mod scratch_refusal;
pub mod screen_capture;
mod sensitive_reads;
#[cfg(all(test, target_os = "macos"))]
mod sensitive_reads_live_tests;
pub mod standing_grant;
#[cfg(windows)]
pub mod windows;
pub mod withheld_login;
mod write_refusal;

pub use approved_crossing::{
    bounded_rerun, cairn_state_reached_by, crossing_access, NO_PATH_RECOVERED, NO_POLICY_TO_WIDEN,
};
#[cfg(target_os = "macos")]
pub use executor_private::private_storage_activated;
pub use executor_private::{
    activate_private_storage, held_executor_private_roots, hold_executor_credential,
    hold_executor_private_roots, native_dev_host_eligible, BUCKET_PROJECTIONS_DIR,
    EXECUTOR_PRIVATE_REFUSAL, SANDBOX_HOST_REFUSED,
};
pub use here::{
    nested_sandbox_here, skip_without_nested_sandbox, CrossCheck, LaneNestedSandboxRecord,
    NestedSandboxHere, LANE_NESTED_SANDBOX_ENV, NESTED_SANDBOX_DISAGREEMENT,
};
pub use host_temp_refusal::{host_temp_denial, host_temp_refusal, HostTempDenial, HOST_TEMP_MARK};
pub use isolated::{IsolatedChild, IsolatedLimits};
pub use nested::lane_nested_sandbox_handoff;
pub use operator_credential::{
    credential_denial, detect_credential_floor_denial, private_root_denial, Confinement,
    MacosProfile, OperatorCredentialFloor, OPERATOR_CREDENTIAL_REFUSAL,
};
pub use profile_refusal::{
    explained_profile_refusal, profile_refusal, profile_refusal_note, recognize_refusal,
};
pub use sensitive_reads::{default_deny_read, default_deny_read_in, deny_read_for_this_machine};
pub use withheld_login::{withheld_login_denial, withheld_login_refusal};
pub use write_refusal::{out_of_bounds_write_note, sandbox_denial_clause, sandbox_denial_note};

use cairn_common::signed_in_tool::SignedInTool;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

#[cfg(target_os = "macos")]
pub fn current_process_is_confined() -> bool {
    macos::current_process_is_confined()
}

#[cfg(not(target_os = "macos"))]
pub fn current_process_is_confined() -> bool {
    false
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NestedSandboxWriteProbe {
    pub available: bool,
    pub apply_refused: bool,
    pub detail: String,
}

#[cfg(not(target_os = "macos"))]
fn nested_probe_not_applicable() -> NestedSandboxWriteProbe {
    NestedSandboxWriteProbe {
        available: false,
        apply_refused: false,
        detail: format!("not applicable on {}", std::env::consts::OS),
    }
}

#[derive(Debug, Clone)]
pub struct SandboxPolicy {
    pub worktree: PathBuf,
    pub writable_extra: Vec<PathBuf>,
    pub deny_read: Vec<PathBuf>,
    pub readable_extra: Vec<PathBuf>,
    readonly_projections: Vec<PathBuf>,
    pub writable_regex: Vec<String>,
    pub worktree_writable: bool,
    pub socket_resolvable: Vec<PathBuf>,
    pub control_sockets: Vec<PathBuf>,
    pub violation_tag: ViolationTag,
    pub reach: PolicyReach,
    pub withheld_logins: Vec<&'static SignedInTool>,
}

pub fn withheld_from_fenced_runs() -> Vec<&'static SignedInTool> {
    cairn_common::signed_in_tool::WITHHELD_FROM_FENCED_RUNS.to_vec()
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PolicyReach {
    pub reads: ReadScope,
    pub network: NetworkScope,
    pub own_thread_names: bool,
}

impl PolicyReach {
    fn for_agent_work() -> Self {
        Self {
            own_thread_names: true,
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ReadScope {
    #[default]
    Broad,
    Allowlist {
        roots: Vec<PathBuf>,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum NetworkScope {
    #[default]
    Ambient,
    // WHY: a port of None leaves the callback socket as the only way out, which is how Linux agent
    // work runs: Landlock's port rule admits that port on every host.
    RelayOnly {
        port: Option<u16>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViolationTag(String);

impl ViolationTag {
    pub(crate) const PREFIX: &'static str = "cairn-fence-";

    pub fn fresh() -> Self {
        Self(format!("{}{}", Self::PREFIX, uuid::Uuid::new_v4().simple()))
    }

    fn canonical() -> Self {
        Self(format!("{}canonical", Self::PREFIX))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

pub fn violation_stream_argv() -> Vec<String> {
    vec![
        "/usr/bin/log".into(),
        "stream".into(),
        "--style".into(),
        "ndjson".into(),
        "--predicate".into(),
        format!("eventMessage CONTAINS \"{}\"", ViolationTag::PREFIX),
    ]
}

pub const VIOLATION_STREAM_SUDO: [&str; 2] = ["/usr/bin/sudo", "-n"];

pub fn violation_stream_spawn_argv(
    access: cairn_common::executor_protocol::ViolationStreamAccess,
) -> Vec<String> {
    use cairn_common::executor_protocol::ViolationStreamAccess;
    let argv = violation_stream_argv();
    match access {
        ViolationStreamAccess::Admin => argv,
        ViolationStreamAccess::SudoRule => VIOLATION_STREAM_SUDO
            .iter()
            .map(|arg| arg.to_string())
            .chain(argv)
            .collect(),
    }
}

pub fn sandbox_capability_evidence() -> cairn_common::executor_protocol::SandboxCapabilityEvidence {
    let mut evidence = nested::check_lane_nested_sandbox_evidence();
    evidence.violation_recovery = violation_recovery();
    evidence
}

#[must_use = "the violation stream stops once the last watch is dropped"]
pub struct ViolationWatch {
    #[cfg(target_os = "macos")]
    lease: macos::ViolationLease,
}

impl ViolationWatch {
    pub fn still_starting(&self) -> bool {
        #[cfg(target_os = "macos")]
        return self.lease.still_starting();
        #[cfg(not(target_os = "macos"))]
        false
    }

    pub fn describe(&self) -> String {
        #[cfg(target_os = "macos")]
        return self.lease.describe();
        #[cfg(not(target_os = "macos"))]
        "no violation stream on this platform".to_string()
    }
}

pub fn watch_violations() -> ViolationWatch {
    ViolationWatch {
        #[cfg(target_os = "macos")]
        lease: macos::watch_violations(),
    }
}

#[cfg(target_os = "macos")]
fn violation_recovery() -> Option<cairn_common::executor_protocol::ViolationRecoveryEvidence> {
    Some(macos::violation_recovery())
}

#[cfg(not(target_os = "macos"))]
fn violation_recovery() -> Option<cairn_common::executor_protocol::ViolationRecoveryEvidence> {
    None
}

pub fn violation_stream_sudoers_command() -> String {
    sudoers_command(&violation_stream_argv())
}

fn sudoers_command(argv: &[String]) -> String {
    assert!(
        argv.first().is_some_and(|program| program.starts_with('/')),
        "a sudoers command must name its program by absolute path: {argv:?}"
    );
    argv.iter()
        .map(|arg| {
            assert!(
                !arg.is_empty()
                    && !arg.starts_with(' ')
                    && !arg.ends_with(' ')
                    && !arg.contains("  "),
                "sudo joins arguments with single spaces, so {arg:?} cannot be matched exactly"
            );
            assert!(
                !arg.chars().any(|c| matches!(c, '*' | '?' | '[' | ']' | '#')
                    || c.is_control()
                    || (c.is_whitespace() && c != ' ')),
                "{arg:?} would be a pattern, a comment or a line break in sudoers, not literal text"
            );
            let mut rendered = String::with_capacity(arg.len());
            for c in arg.chars() {
                if matches!(c, '\\' | ',' | ':' | '=') {
                    rendered.push('\\');
                }
                rendered.push(c);
            }
            rendered
        })
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn paths_overlap(a: &Path, b: &Path) -> bool {
    // WHY: macOS /var and /tmp alias /private/..., so compare canonical forms, or an alias
    // could reopen a read-only checkout.
    let a = a.canonicalize().unwrap_or_else(|_| a.to_path_buf());
    let b = b.canonicalize().unwrap_or_else(|_| b.to_path_buf());
    a.starts_with(&b) || b.starts_with(&a)
}

fn resolve_grant_path(path: &Path) -> std::io::Result<PathBuf> {
    if !path.is_absolute()
        || path.components().any(|c| {
            matches!(
                c,
                std::path::Component::ParentDir | std::path::Component::CurDir
            )
        })
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "writable grant must be an absolute normalized path",
        ));
    }
    let mut existing = path;
    while !existing.exists() {
        existing = existing.parent().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "cannot resolve writable grant",
            )
        })?;
    }
    Ok(existing
        .canonicalize()?
        .join(path.strip_prefix(existing).map_err(std::io::Error::other)?))
}

fn validate_readonly_projections(
    projections: &[PathBuf],
    writable: &[PathBuf],
) -> std::io::Result<()> {
    for projection in projections {
        if !projection.is_dir() || projection.canonicalize()? != *projection {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "projection path changed",
            ));
        }
        for root in writable {
            let resolved = resolve_grant_path(root)?;
            if projection.starts_with(&resolved) || resolved.starts_with(projection) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "writable grant overlaps read-only projection",
                ));
            }
        }
    }
    Ok(())
}

impl SandboxPolicy {
    pub fn grant_readonly_projection(&mut self, path: &Path) -> std::io::Result<()> {
        if !cfg!(any(target_os = "macos", target_os = "linux")) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "read-only projections are unsupported on this platform",
            ));
        }
        if !path.is_absolute() || !path.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "projection must be an existing absolute directory",
            ));
        }
        let path = path.canonicalize()?;
        if !self.readonly_projections.contains(&path) {
            self.readonly_projections.push(path);
        }
        Ok(())
    }

    fn validate_readonly_projections(&self) -> std::io::Result<()> {
        if self.readonly_projections.is_empty() {
            return Ok(());
        }
        if !cfg!(any(target_os = "macos", target_os = "linux")) || !self.writable_regex.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "read-only projections cannot coexist with this platform or patterned write grants",
            ));
        }
        let mut writable = self.writable_paths();
        writable.push(PathBuf::from("/dev"));
        validate_readonly_projections(&self.readonly_projections, &writable)
    }
    pub fn for_run(worktree: &Path, granted: &[String], deny_read: Vec<PathBuf>) -> Self {
        let granted_paths: Vec<PathBuf> = granted
            .iter()
            .filter(|g| g.starts_with('/'))
            .map(PathBuf::from)
            .collect();

        let mut writable_extra = default_writable_extra();
        writable_extra.extend(granted_paths);

        Self {
            worktree: worktree.to_path_buf(),
            writable_extra,
            deny_read,
            writable_regex: Vec::new(),
            worktree_writable: true,
            socket_resolvable: Vec::new(),
            control_sockets: Vec::new(),
            readable_extra: Vec::new(),
            readonly_projections: Vec::new(),
            violation_tag: ViolationTag::fresh(),
            reach: PolicyReach::for_agent_work(),
            withheld_logins: crate::withheld_from_fenced_runs(),
        }
    }

    pub fn for_readonly_checkout(
        checkout: &Path,
        granted: &[String],
        deny_read: Vec<PathBuf>,
    ) -> Self {
        let granted_paths: Vec<PathBuf> = granted
            .iter()
            .filter(|g| g.starts_with('/'))
            .map(PathBuf::from)
            .filter(|p| !paths_overlap(p, checkout))
            .collect();

        let mut writable_extra = default_writable_extra();
        writable_extra.retain(|path| !paths_overlap(path, checkout));
        writable_extra.extend(granted_paths);

        Self {
            worktree: checkout.to_path_buf(),
            writable_extra,
            deny_read,
            writable_regex: Vec::new(),
            worktree_writable: false,
            socket_resolvable: Vec::new(),
            control_sockets: Vec::new(),
            readable_extra: Vec::new(),
            readonly_projections: Vec::new(),
            violation_tag: ViolationTag::fresh(),
            reach: PolicyReach::for_agent_work(),
            withheld_logins: crate::withheld_from_fenced_runs(),
        }
    }

    fn for_project_cache_population(
        checkout: &Path,
        output: &Path,
        scratch: &Path,
    ) -> Result<Self, String> {
        if let Some(reason) = fence_unavailable() {
            return Err(reason);
        }
        let canonical = |path: &Path| {
            path.canonicalize()
                .map_err(|error| format!("resolve cache population directory: {error}"))
        };
        let checkout = canonical(checkout)?;
        let output = canonical(output)?;
        let scratch = canonical(scratch)?;
        if checkout.starts_with(&output)
            || paths_overlap(&checkout, &scratch)
            || paths_overlap(&output, &scratch)
        {
            return Err("cache population requires isolated output and scratch roots".into());
        }

        let mut roots = system_read_roots();
        roots.extend(shell_read_roots());
        roots.extend(
            [
                "/etc/resolv.conf",
                "/etc/hosts",
                "/etc/nsswitch.conf",
                "/etc/ssl/certs",
            ]
            .into_iter()
            .map(PathBuf::from),
        );
        roots.push(checkout.clone());
        Ok(Self {
            worktree: checkout,
            writable_extra: vec![output, scratch],
            deny_read: Vec::new(),
            readable_extra: Vec::new(),
            readonly_projections: Vec::new(),
            writable_regex: Vec::new(),
            worktree_writable: false,
            socket_resolvable: Vec::new(),
            control_sockets: Vec::new(),
            violation_tag: ViolationTag::fresh(),
            reach: PolicyReach {
                reads: ReadScope::Allowlist { roots },
                network: NetworkScope::Ambient,
                own_thread_names: false,
            },
            withheld_logins: withheld_from_fenced_runs(),
        })
    }

    pub fn for_service(
        state_dir: &Path,
        writable_globs: &[String],
        deny_read: Vec<PathBuf>,
    ) -> Self {
        let mut writable_extra = default_writable_extra();
        writable_extra.push(state_dir.to_path_buf());

        Self {
            worktree: state_dir.to_path_buf(),
            writable_extra,
            deny_read,
            writable_regex: writable_globs.iter().map(|g| glob_to_regex(g)).collect(),
            worktree_writable: true,
            socket_resolvable: Vec::new(),
            control_sockets: Vec::new(),
            readable_extra: Vec::new(),
            readonly_projections: Vec::new(),
            violation_tag: ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: crate::withheld_from_fenced_runs(),
        }
    }

    pub fn for_page_call(dir: &Path, interpreter_roots: &[PathBuf], relay_port: u16) -> Self {
        let mut roots = system_read_roots();
        roots.extend(shell_read_roots());
        for root in interpreter_roots {
            if !roots.contains(root) {
                roots.push(root.clone());
            }
        }
        Self {
            worktree: dir.to_path_buf(),
            writable_extra: Vec::new(),
            deny_read: Vec::new(),
            writable_regex: Vec::new(),
            worktree_writable: true,
            socket_resolvable: Vec::new(),
            control_sockets: Vec::new(),
            readable_extra: Vec::new(),
            readonly_projections: Vec::new(),
            violation_tag: ViolationTag::fresh(),
            reach: PolicyReach {
                reads: ReadScope::Allowlist { roots },
                network: NetworkScope::RelayOnly {
                    port: Some(relay_port),
                },
                own_thread_names: false,
            },
            withheld_logins: withheld_from_fenced_runs(),
        }
    }

    pub fn confine_to_relay(&mut self, port: Option<u16>) {
        self.reach.network = NetworkScope::RelayOnly {
            port: port.filter(|_| !cfg!(target_os = "linux")),
        };
    }

    // WHY: ordinary work and cell setup run what these folders hold with open network, so confined
    // work that could write them could leave something behind to act for it.
    pub fn withhold_shared_caches(&mut self) {
        let shared = shared_write_dirs();
        self.writable_extra.retain(|path| !shared.contains(path));
    }

    pub fn lift_login(&mut self, tool: &SignedInTool) {
        self.withheld_logins
            .retain(|withheld| withheld.provider != tool.provider);
    }

    pub fn withheld_login_paths(&self, home: &Path) -> Vec<(&'static SignedInTool, PathBuf)> {
        self.withheld_logins
            .iter()
            .flat_map(|tool| {
                tool.paths_in(home)
                    .into_iter()
                    .map(move |path| (*tool, path))
            })
            .collect()
    }

    pub fn grant_interactive_shell_state(&mut self, shell_path: &str) {
        ensure_shell_state_bases();
        self.grant_state_dirs(interactive_shell_state_dirs(shell_path));
    }

    fn grant_state_dirs(&mut self, dirs: Vec<PathBuf>) {
        for dir in dirs {
            if self
                .deny_read
                .iter()
                .any(|denied| paths_overlap(&dir, denied))
            {
                continue;
            }
            if !self.writable_extra.contains(&dir) {
                self.writable_extra.push(dir);
            }
        }
    }

    pub fn writable_paths(&self) -> Vec<PathBuf> {
        let mut paths = Vec::new();
        if self.worktree_writable {
            paths.push(self.worktree.clone());
        }
        paths.extend(self.writable_extra.iter().cloned());
        paths
    }

    pub fn grant_tmpdir(&mut self, dir: &Path) {
        let reopens_readonly_checkout =
            !self.worktree_writable && paths_overlap(dir, &self.worktree);
        if !reopens_readonly_checkout && !self.writable_extra.iter().any(|path| path == dir) {
            self.writable_extra.push(dir.to_path_buf());
        }
        self.allow_job_sockets_in(dir);
    }

    pub fn allow_job_sockets_in(&mut self, dir: &Path) {
        if is_shared_socket_root(dir) || self.socket_resolvable.iter().any(|path| path == dir) {
            return;
        }
        self.socket_resolvable.push(dir.to_path_buf());
    }

    pub fn socket_resolvable_paths(&self) -> Vec<PathBuf> {
        let mut paths = Vec::new();
        if self.worktree_writable {
            paths.push(self.worktree.clone());
        }
        paths.extend(self.socket_resolvable.iter().cloned());
        paths.retain(|path| !is_shared_socket_root(path));
        for dir in self
            .control_sockets
            .iter()
            .filter_map(|socket| socket.parent())
        {
            if !is_shared_socket_root(dir) && !paths.iter().any(|path| path == dir) {
                paths.push(dir.to_path_buf());
            }
        }
        paths
    }

    fn readable_paths(&self) -> Vec<PathBuf> {
        let mut paths = vec![self.worktree.clone()];
        paths.extend(self.writable_extra.iter().cloned());
        paths.extend(self.readable_extra.iter().cloned());
        paths
    }
}

pub(crate) fn system_read_roots() -> Vec<PathBuf> {
    #[cfg(target_os = "macos")]
    let paths: &[&str] = &[
        "/usr/lib",
        "/System/Library",
        "/System/Cryptexes",
        "/System/Volumes/Preboot/Cryptexes",
        "/Library/Apple/usr/lib",
        "/private/var/db/dyld",
        "/private/var/db/timezone",
        "/usr/share/zoneinfo",
        // WHY: Without ICU locale data, Intl cannot format a number on macOS.
        "/usr/share/icu",
        "/private/etc/localtime",
        "/dev/null",
        "/dev/random",
        "/dev/urandom",
    ];
    #[cfg(not(target_os = "macos"))]
    let paths: &[&str] = &[
        "/lib",
        "/lib64",
        "/usr/lib",
        "/usr/lib64",
        "/etc/ld.so.cache",
        "/etc/localtime",
        "/usr/share/zoneinfo",
        "/dev/null",
        "/dev/random",
        "/dev/urandom",
        "/proc/meminfo",
        "/proc/cpuinfo",
        "/sys/devices/system/cpu",
        "/sys/fs/cgroup",
    ];
    paths.iter().map(PathBuf::from).collect()
}

pub(crate) fn shell_read_roots() -> Vec<PathBuf> {
    #[cfg(target_os = "macos")]
    let paths: &[&str] = &["/bin", "/usr/bin", "/usr/libexec"];
    #[cfg(not(target_os = "macos"))]
    let paths: &[&str] = &["/bin", "/usr/bin", "/usr/libexec", "/proc/self"];
    paths.iter().map(PathBuf::from).collect()
}

pub fn is_available() -> bool {
    #[cfg(target_os = "macos")]
    {
        true
    }
    #[cfg(target_os = "linux")]
    {
        linux::is_available()
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        false
    }
}

pub fn fence_unavailable() -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        linux::fence_unavailable()
    }
    #[cfg(windows)]
    {
        Some("Windows native batch containment has not been verified; run Windows sandbox setup and verification on the executor".into())
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        None
    }
}

pub fn glob_write_grants_unenforceable() -> Option<&'static str> {
    #[cfg(target_os = "linux")]
    {
        Some(linux::GLOB_WRITE_GRANTS_REFUSED)
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn landlock_floor_shortfall(
    abi: Option<i32>,
    floor_ruleset_created: bool,
) -> Option<String> {
    const FLOOR: i32 = 2;
    match abi {
        None => Some(
            "its kernel has no Landlock (ABI none): Landlock is not built into this kernel or not enabled in its lsm= list"
                .to_string(),
        ),
        Some(abi) if abi < FLOOR => Some(format!(
            "its kernel's Landlock is ABI {abi}, below the ABI {FLOOR} write floor every fenced spawn requires"
        )),
        Some(abi) if !floor_ruleset_created => Some(format!(
            "its kernel reports Landlock ABI {abi} but refused to create the ABI {FLOOR} write-floor ruleset"
        )),
        Some(_) => None,
    }
}

pub fn fence_unavailable_error(reason: &str) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        format!("this machine can't run fenced processes: {reason}"),
    )
}

pub fn wrap_project_cache_population(
    program: &str,
    args: &[String],
    storage: &Path,
    checkout: &Path,
    output: &Path,
    scratch: &Path,
) -> Result<(String, Vec<String>, SandboxPolicy), String> {
    if !cfg!(target_os = "macos")
        || current_process_is_confined()
        || storage.file_name() != Some(std::ffi::OsStr::new("project-cache-population"))
        || !held_executor_private_roots()
            .iter()
            .any(|root| root == storage)
    {
        return Err("project cache population requires a protected executor staging root".into());
    }
    let staging = storage.canonicalize().map_err(|error| error.to_string())?;
    let policy = SandboxPolicy::for_project_cache_population(checkout, output, scratch)?;
    let cell = policy
        .worktree
        .parent()
        .ok_or("invalid project cache population checkout")?;
    if cell.parent() != Some(staging.as_path())
        || !policy
            .writable_extra
            .iter()
            .all(|dir| dir.starts_with(cell) && dir != cell)
    {
        return Err(
            "project cache population directories do not belong to one staging cell".into(),
        );
    }
    let floor = OperatorCredentialFloor::for_project_cache_population(storage);
    let (program, args) = wrap_argv_on(&floor, program, args, &policy);
    Ok((program, args, policy))
}

pub fn wrap_argv(program: &str, args: &[String], policy: &SandboxPolicy) -> (String, Vec<String>) {
    wrap_argv_on(
        &OperatorCredentialFloor::for_this_machine(),
        program,
        args,
        policy,
    )
}

pub(crate) fn wrap_argv_on(
    floor: &OperatorCredentialFloor,
    program: &str,
    args: &[String],
    policy: &SandboxPolicy,
) -> (String, Vec<String>) {
    #[cfg(target_os = "macos")]
    {
        macos::wrap_argv_with_profile(program, args, macos::sbpl_profile(policy, floor))
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (floor, policy);
        (program.to_string(), args.to_vec())
    }
}

#[cfg(target_os = "linux")]
pub use linux::user_runtime::LinuxBucketRoot;

#[cfg(target_os = "linux")]
pub fn install_pre_exec_with_bucket_view(
    cmd: &mut std::process::Command,
    policy: Option<&SandboxPolicy>,
    roots: &[LinuxBucketRoot],
    payload: Option<&Path>,
    uid: libc::uid_t,
    gid: libc::gid_t,
) -> std::io::Result<()> {
    if let Some(policy) = policy {
        policy.validate_readonly_projections()?;
        for name in policy.withheld_logins.iter().flat_map(|tool| tool.env) {
            cmd.env_remove(name);
        }
        sensitive_reads::skip_hidden_hugging_face_token(cmd, policy);
    }
    linux::install_pre_exec_with_bucket_view(cmd, policy, roots, payload, uid, gid)
}

pub fn install_pre_exec(
    cmd: &mut std::process::Command,
    policy: &SandboxPolicy,
) -> std::io::Result<()> {
    policy.validate_readonly_projections()?;
    for name in policy.withheld_logins.iter().flat_map(|tool| tool.env) {
        cmd.env_remove(name);
    }
    sensitive_reads::skip_hidden_hugging_face_token(cmd, policy);
    #[cfg(target_os = "linux")]
    {
        linux::install_pre_exec(cmd, policy)
    }
    #[cfg(windows)]
    {
        Err(fence_unavailable_error(
            "this Windows launch path cannot apply a native sandbox",
        ))
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        let _ = (cmd, policy);
        Ok(())
    }
}

// WHY: Call before install_pre_exec: hooks run in registration order, and the confinement
// must cover the program and nothing the session setup needs.
// WHY: Descriptors are marked close-on-exec, not closed: std's exec-error pipe is among them,
// and closing it makes a failed exec or confinement look like a successful spawn.
#[cfg(unix)]
pub fn attach_pty_session(
    command: &mut std::process::Command,
    slave: std::fs::File,
) -> std::io::Result<()> {
    use std::os::unix::process::CommandExt;

    command
        .stdin(std::process::Stdio::from(slave.try_clone()?))
        .stdout(std::process::Stdio::from(slave.try_clone()?))
        .stderr(std::process::Stdio::from(slave));
    // SAFETY: runs in the forked child before exec and makes only
    // async-signal-safe calls, apart from the descriptor listing, which reads a
    // directory exactly as portable-pty's own hook did.
    unsafe {
        command.pre_exec(|| {
            for signal in [
                libc::SIGCHLD,
                libc::SIGHUP,
                libc::SIGINT,
                libc::SIGQUIT,
                libc::SIGTERM,
                libc::SIGALRM,
            ] {
                libc::signal(signal, libc::SIG_DFL);
            }
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            #[allow(clippy::cast_lossless)]
            if libc::ioctl(0, libc::TIOCSCTTY as _, 0) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            mark_inherited_descriptors_cloexec();
            Ok(())
        });
    }
    Ok(())
}

#[cfg(unix)]
fn mark_inherited_descriptors_cloexec() {
    let Ok(entries) = std::fs::read_dir("/dev/fd") else {
        return;
    };
    for fd in entries
        .flatten()
        .filter_map(|entry| entry.file_name().to_str()?.parse::<libc::c_int>().ok())
        .filter(|fd| *fd > 2)
    {
        // SAFETY: fcntl on a descriptor that has since closed only returns
        // EBADF.
        unsafe {
            let flags = libc::fcntl(fd, libc::F_GETFD);
            if flags != -1 {
                libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC);
            }
        }
    }
}

pub fn enforcement_description() -> Option<String> {
    let mut policy = SandboxPolicy::for_run(Path::new("/cairn/containment/probe"), &[], Vec::new());
    policy.allow_job_sockets_in(Path::new("/cairn/containment/scratch"));
    policy.violation_tag = ViolationTag::canonical();
    #[cfg(target_os = "macos")]
    {
        let floor = OperatorCredentialFloor::new(
            Some(std::path::PathBuf::from("/cairn/containment/home")),
            [],
        );
        Some(macos::sbpl_profile(&policy, &floor))
    }
    #[cfg(target_os = "linux")]
    {
        Some(linux::enforcement_description(&policy))
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = policy;
        None
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SandboxDenial {
    Path {
        path: PathBuf,
        operation: Option<String>,
    },
    Command,
}

pub fn detect_denial(
    exit_code: Option<i32>,
    combined_output: &str,
    violations: Option<&ViolationTag>,
    since: SystemTime,
    command_scoped_fallback: bool,
) -> Option<SandboxDenial> {
    if exit_code == Some(0) && !command_scoped_fallback {
        return None;
    }
    if !has_denial_signature(combined_output) {
        return None;
    }

    #[cfg(target_os = "macos")]
    {
        match violations {
            Some(tag) => match macos::detect_violation(tag, since) {
                Some(violation) => Some(SandboxDenial::Path {
                    path: violation.path,
                    operation: Some(violation.operation),
                }),
                None if command_scoped_fallback => Some(SandboxDenial::Command),
                None => None,
            },
            None if command_scoped_fallback => Some(SandboxDenial::Command),
            None => None,
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (violations, since, command_scoped_fallback);
        Some(SandboxDenial::Command)
    }
}

pub(crate) fn recovered_denials(tag: &ViolationTag, since: SystemTime) -> Vec<SandboxDenial> {
    #[cfg(target_os = "macos")]
    {
        macos::detect_violations(tag, since)
            .into_iter()
            .map(|violation| SandboxDenial::Path {
                path: violation.path,
                operation: Some(violation.operation),
            })
            .collect()
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (tag, since);
        Vec::new()
    }
}

pub fn reported_denial_line(output: &str) -> Option<String> {
    const MAX_CHARS: usize = 240;
    let line = output
        .lines()
        .map(str::trim)
        .find(|line| line_has_denial_signature(line))?;
    let mut bounded: String = line.chars().take(MAX_CHARS).collect();
    if bounded.len() < line.len() {
        bounded.push('…');
    }
    Some(bounded)
}

pub fn has_denial_signature(output: &str) -> bool {
    output.lines().any(line_has_denial_signature)
}

pub(crate) fn line_has_denial_signature(line: &str) -> bool {
    const SIGS: [&str; 6] = [
        "Operation not permitted",
        "Permission denied",
        "EACCES",
        "EPERM",
        ": operation not permitted",
        ": permission denied",
    ];
    !is_selinux_creation_context_warning(line) && SIGS.iter().any(|s| line.contains(s))
}

fn is_selinux_creation_context_warning(line: &str) -> bool {
    line.contains("failed to set default file creation context")
}

pub fn in_sandbox_write_roots(residence: &Path) -> Vec<PathBuf> {
    let mut roots = default_direct_write_extra();
    if residence
        .parent()
        .is_some_and(scratch_refusal::is_scratch_root_write)
    {
        roots.push(residence.to_path_buf());
    }
    roots
}

pub fn default_writable_extra() -> Vec<PathBuf> {
    let mut dirs = default_direct_write_extra();
    dirs.extend(account_metal_cache_grant());
    dirs
}

pub fn default_direct_write_extra() -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = account_temp_grant().into_iter().collect();
    dirs.extend(shared_write_dirs());
    dirs
}

fn shared_write_dirs() -> Vec<PathBuf> {
    let mut dirs = toolchain_writable_dirs();
    if let Some(uv_cache) = std::env::var_os("UV_CACHE_DIR").map(PathBuf::from) {
        if uv_cache.exists() {
            dirs.push(uv_cache);
        }
    }
    dirs.extend(executor_cache_grants());
    dirs
}

pub(crate) fn tool_cache_grant() -> Option<PathBuf> {
    tool_cache_grant_from(std::env::var_os(
        cairn_common::executor_paths::TOOL_CACHE_ENV,
    ))
}

pub fn executor_cache_grants() -> Vec<PathBuf> {
    tool_cache_grant()
        .into_iter()
        .chain(shared_cache_grants())
        .collect()
}

pub(crate) fn shared_cache_grants() -> Vec<PathBuf> {
    shared_cache_dirs()
        .into_iter()
        .filter(|dir| dir.is_dir())
        .collect()
}

pub fn shared_cache_dirs() -> Vec<PathBuf> {
    shared_cache_dirs_from(
        std::env::var_os(cairn_common::executor_paths::CACHE_HOME_ENV),
        home_dir(),
    )
}

fn shared_cache_dirs_from(
    cache_home: Option<std::ffi::OsString>,
    home: Option<PathBuf>,
) -> Vec<PathBuf> {
    let base = match cache_home.filter(|value| !value.is_empty()) {
        Some(value) => {
            let moved = PathBuf::from(value);
            let named = moved.file_name()
                == Some(std::ffi::OsStr::new(
                    cairn_common::executor_paths::CACHE_HOME_DIR,
                ));
            if !(named && moved.is_absolute() && moved.is_dir()) {
                return Vec::new();
            }
            moved
        }
        None => match home {
            Some(home) => home,
            None => return Vec::new(),
        },
    };
    cairn_common::executor_paths::shared_cache_dirs(&base)
}

fn tool_cache_grant_from(value: Option<std::ffi::OsString>) -> Option<PathBuf> {
    let cache = PathBuf::from(value?);
    let named = cache.file_name()
        == Some(std::ffi::OsStr::new(
            cairn_common::executor_paths::TOOL_CACHE_DIR,
        ));
    (named && cache.is_absolute() && cache.is_dir()).then_some(cache)
}

fn toolchain_writable_dirs() -> Vec<PathBuf> {
    match home_dir() {
        Some(h) => toolchain_writable_dirs_in(&h),
        None => Vec::new(),
    }
}

pub fn toolchain_writable_dirs_in(home: &Path) -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = [
        ".cargo",
        ".rustup",
        ".npm",
        ".bun",
        ".yarn",
        ".pnpm-store",
        ".local/share/pnpm",
        ".gradle",
        ".m2",
        ".deno",
        "go",
    ]
    .iter()
    .map(|rel| home.join(rel))
    .collect();
    dirs.retain(|p| p.exists());
    dirs
}

const SHELL_PLUGIN_STATE_DIRS: [&str; 5] = ["z", "zoxide", "autojump", "fasd", "atuin"];

pub fn interactive_shell_state_dirs(shell_path: &str) -> Vec<PathBuf> {
    let Some(home) = home_dir() else {
        return Vec::new();
    };
    interactive_shell_state_dirs_in(
        &home,
        &xdg_base(&home, "XDG_CONFIG_HOME", ".config"),
        &xdg_base(&home, "XDG_DATA_HOME", ".local/share"),
        &xdg_base(&home, "XDG_STATE_HOME", ".local/state"),
        shell_path,
    )
}

fn ensure_shell_state_bases() {
    let Some(home) = home_dir() else {
        return;
    };
    for base in [
        xdg_base(&home, "XDG_CONFIG_HOME", ".config"),
        xdg_base(&home, "XDG_DATA_HOME", ".local/share"),
        xdg_base(&home, "XDG_STATE_HOME", ".local/state"),
    ] {
        let _ = std::fs::create_dir_all(base);
    }
}

fn xdg_base(home: &Path, var: &str, fallback: &str) -> PathBuf {
    std::env::var_os(var)
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .unwrap_or_else(|| home.join(fallback))
}

fn interactive_shell_state_dirs_in(
    home: &Path,
    config_home: &Path,
    data_home: &Path,
    state_home: &Path,
    shell_path: &str,
) -> Vec<PathBuf> {
    let shell = shell_basename(shell_path);
    let mut dirs = Vec::new();
    if !shell.is_empty() {
        let name = if shell == "nu" { "nushell" } else { &shell };
        dirs.push(config_home.join(name));
        dirs.push(data_home.join(name));
        dirs.push(state_home.join(name));
    }
    for plugin in SHELL_PLUGIN_STATE_DIRS {
        dirs.push(data_home.join(plugin));
        dirs.push(state_home.join(plugin));
    }
    let home_state: &[&str] = match shell.as_str() {
        "zsh" => &[".zsh_history", ".zsh_sessions"],
        "bash" => &[".bash_history"],
        _ => &[],
    };
    dirs.extend(home_state.iter().map(|relative| home.join(relative)));
    dirs
}

fn shell_basename(shell_path: &str) -> String {
    Path::new(shell_path)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default()
        .to_lowercase()
        .trim_end_matches(".exe")
        .to_string()
}

fn is_shared_socket_root(dir: &Path) -> bool {
    let mut roots = host_temp_roots();
    roots.extend(home_dir());
    roots.push(cairn_common::scratch::scratch_root());
    roots.extend(["/run", "/var/run", "/dev"].map(PathBuf::from));
    is_shared_socket_root_in(dir, &roots)
}

fn is_shared_socket_root_in(dir: &Path, roots: &[PathBuf]) -> bool {
    let canonical = |path: &Path| path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    // WHY: Test both spellings: macOS canonicalizes /home to /System/Volumes/Data/home, and a
    // missing root keeps its raw spelling.
    let spellings = [dir.to_path_buf(), canonical(dir)];
    !dir.is_absolute()
        || roots.iter().any(|root| {
            let root_canonical = canonical(root);
            spellings
                .iter()
                .any(|dir| root_canonical.starts_with(dir) || root.starts_with(dir))
        })
}

pub fn host_temp_roots() -> Vec<PathBuf> {
    let mut dirs = vec![std::env::temp_dir()];
    dirs.extend(account_temp_grant());
    for p in [
        "/tmp",
        "/private/tmp",
        "/var/folders",
        "/private/var/folders",
    ] {
        let path = PathBuf::from(p);
        if path.exists() && !dirs.contains(&path) {
            dirs.push(path);
        }
    }
    dirs
}

pub fn account_temp_grant() -> Option<PathBuf> {
    #[cfg(target_os = "macos")]
    {
        macos::darwin_user_temp_dir()
    }
    #[cfg(not(target_os = "macos"))]
    {
        None
    }
}

pub fn account_metal_cache_grant() -> Option<PathBuf> {
    #[cfg(target_os = "macos")]
    {
        macos::darwin_user_metal_cache_dir()
    }
    #[cfg(not(target_os = "macos"))]
    {
        None
    }
}

#[cfg(any(test, target_os = "macos"))]
pub(crate) fn escape_sbpl(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

fn home_dir() -> Option<PathBuf> {
    std::env::var("HOME")
        .ok()
        .map(PathBuf::from)
        .or_else(dirs::home_dir)
}

pub fn glob_to_regex(glob: &str) -> String {
    let chars: Vec<char> = glob.chars().collect();
    let mut re = String::from("^");
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '*' => {
                if i + 1 < chars.len() && chars[i + 1] == '*' {
                    re.push_str(".*");
                    i += 2;
                } else {
                    re.push_str("[^/]*");
                    i += 1;
                }
            }
            c @ ('.' | '+' | '(' | ')' | '[' | ']' | '{' | '}' | '^' | '$' | '?' | '|' | '\\') => {
                re.push('\\');
                re.push(c);
                i += 1;
            }
            c => {
                re.push(c);
                i += 1;
            }
        }
    }
    re
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn unverified_windows_fence_refuses_placement_and_generic_launch() {
        assert!(!is_available());
        assert!(fence_unavailable().is_some());
        let directory = tempfile::tempdir().unwrap();
        let policy = SandboxPolicy::for_run(directory.path(), &[], Vec::new());
        let mut command = std::process::Command::new("cmd.exe");
        assert_eq!(
            install_pre_exec(&mut command, &policy).unwrap_err().kind(),
            std::io::ErrorKind::Unsupported
        );
    }

    #[test]
    fn a_kernel_that_cannot_fence_is_refused_with_a_reason_naming_landlock() {
        assert_eq!(landlock_floor_shortfall(Some(2), true), None);
        assert_eq!(landlock_floor_shortfall(Some(9), true), None);
        for (abi, created, says) in [
            (None, false, "has no Landlock (ABI none)"),
            (
                Some(1),
                true,
                "Landlock is ABI 1, below the ABI 2 write floor",
            ),
            (Some(6), false, "reports Landlock ABI 6 but refused"),
        ] {
            let reason = landlock_floor_shortfall(abi, created).expect("cannot fence");
            assert!(reason.contains(says), "{reason}");
            let refused = fence_unavailable_error(&reason).to_string();
            assert!(
                refused.starts_with("this machine can't run fenced processes: its kernel"),
                "{refused}"
            );
            assert!(refused.contains(says), "{refused}");
        }
    }

    const COMMITTED_SUDOERS_COMMAND: &str =
        include_str!("../../../../scripts/lib/fence-violation-stream.sudoers-command");

    #[test]
    fn committed_violation_stream_sudoers_command_is_the_render() {
        let rendered = format!("{}\n", violation_stream_sudoers_command());
        if std::env::var_os("CAIRN_WRITE_SUDOERS_COMMAND").is_some() {
            let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../../scripts/lib/fence-violation-stream.sudoers-command");
            std::fs::write(&path, &rendered).unwrap();
            return;
        }
        assert_eq!(
            COMMITTED_SUDOERS_COMMAND, rendered,
            "scripts/lib/fence-violation-stream.sudoers-command is not the render of \
             cairn_sandbox::violation_stream_argv. Regenerate it with \
             `CAIRN_WRITE_SUDOERS_COMMAND=1 cargo test -p cairn-sandbox --lib \
             committed_violation_stream_sudoers_command_is_the_render` (from src-tauri), \
             commit it, and reinstall the rule on every Mac executor host \
             (docs/releases.md)"
        );
    }

    #[test]
    fn the_sudo_spawn_runs_exactly_the_command_the_installed_rule_names() {
        use cairn_common::executor_protocol::ViolationStreamAccess;
        let spawned = violation_stream_spawn_argv(ViolationStreamAccess::SudoRule);
        let command = &spawned[2..];
        assert_eq!(command, violation_stream_argv());
        assert_eq!(
            COMMITTED_SUDOERS_COMMAND.trim_end().replace('\\', ""),
            command.join(" "),
            "the sudo spawn and scripts/lib/fence-violation-stream.sudoers-command disagree, so sudo -n would refuse it"
        );
    }

    #[test]
    fn sudoers_command_escapes_what_sudoers_requires_and_nothing_else() {
        let argv: Vec<String> = ["/bin/x", "a,b:c=d\\e", "\"quoted\" text"]
            .map(String::from)
            .to_vec();
        assert_eq!(
            sudoers_command(&argv),
            "/bin/x a\\,b\\:c\\=d\\\\e \"quoted\" text"
        );
    }

    #[test]
    fn sudoers_command_refuses_what_it_cannot_render_literally() {
        for arg in [
            "glob*",
            "one?",
            "[set]",
            "#comment",
            "two  spaces",
            " lead",
            "",
            "tab\there",
        ] {
            let argv = vec!["/bin/x".to_string(), arg.to_string()];
            assert!(
                std::panic::catch_unwind(|| sudoers_command(&argv)).is_err(),
                "{arg:?} was rendered"
            );
        }
        assert!(std::panic::catch_unwind(|| sudoers_command(&["log".to_string()])).is_err());
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn managed_projection_refuses_late_writable_grants() {
        let root = tempfile::tempdir().unwrap();
        let checkout = root.path().join("checkout");
        let projection = root.path().join("projection");
        std::fs::create_dir_all(&checkout).unwrap();
        std::fs::create_dir_all(&projection).unwrap();
        let mut policy = SandboxPolicy::for_run(&checkout, &[], vec![]);
        policy.writable_extra.clear();
        policy.grant_readonly_projection(&projection).unwrap();
        assert!(policy.validate_readonly_projections().is_ok());
        policy.writable_extra.push(root.path().to_path_buf());
        let mut command = std::process::Command::new("/bin/true");
        assert!(install_pre_exec(&mut command, &policy).is_err());
        policy.writable_extra.clear();
        policy.writable_extra.push(projection.join("future"));
        assert!(policy.validate_readonly_projections().is_err());
        policy.writable_extra.clear();
        policy.writable_regex.push(".*".into());
        assert!(policy.validate_readonly_projections().is_err());
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn managed_projection_is_readable_but_not_writable_live() {
        #[cfg(target_os = "macos")]
        if skip_without_nested_sandbox("managed_projection_is_readable_but_not_writable_live") {
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let checkout = root.path().join("checkout");
        let projection = root.path().join("projection");
        std::fs::create_dir_all(&checkout).unwrap();
        std::fs::create_dir_all(&projection).unwrap();
        std::fs::write(projection.join("data"), "original").unwrap();
        let mut policy = SandboxPolicy::for_run(&checkout, &[], vec![]);
        policy.writable_extra.clear();
        #[cfg(target_os = "macos")]
        {
            let mut roots = system_read_roots();
            roots.extend(shell_read_roots());
            policy.reach.reads = ReadScope::Allowlist { roots };
        }
        policy.grant_readonly_projection(&projection).unwrap();
        let script = "test \"$(/bin/cat \"$PROJECTION/data\")\" = original && test \"$XDG_CACHE_HOME\" = isolated && ! (echo changed > \"$PROJECTION/data\")";
        let (program, args) = wrap_argv("/bin/sh", &["-c".into(), script.into()], &policy);
        let mut command = std::process::Command::new(program);
        command
            .args(args)
            .env("PROJECTION", &projection)
            .env("XDG_CACHE_HOME", "isolated");
        install_pre_exec(&mut command, &policy).unwrap();
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            std::fs::read_to_string(projection.join("data")).unwrap(),
            "original"
        );
    }

    #[test]
    fn interactive_shell_state_dirs_are_scoped_to_the_shell_not_the_xdg_bases() {
        let home = Path::new("/home/tester");
        let (config, data, state) = (
            home.join(".config"),
            home.join(".local/share"),
            home.join(".local/state"),
        );

        let dirs =
            interactive_shell_state_dirs_in(home, &config, &data, &state, "/opt/homebrew/bin/fish");

        assert!(dirs.contains(&config.join("fish")));
        assert!(dirs.contains(&data.join("fish")));
        assert!(dirs.contains(&state.join("fish")));
        assert!(!dirs.contains(&config));
        assert!(!dirs.contains(&data));
        assert!(!dirs.contains(&state));
        assert!(!dirs.contains(&home.to_path_buf()));
    }

    #[test]
    fn interactive_shell_grant_never_reopens_a_denied_root() {
        let denied = PathBuf::from("/home/x/.local/share");
        let mut policy = SandboxPolicy::for_run(Path::new("/work/wt"), &[], vec![denied.clone()]);

        policy.grant_state_dirs(vec![
            denied.clone(),
            denied.join("z"),
            PathBuf::from("/home/x/.config/fish"),
        ]);

        assert!(!policy.writable_extra.contains(&denied));
        assert!(!policy.writable_extra.contains(&denied.join("z")));
        assert!(policy
            .writable_extra
            .contains(&PathBuf::from("/home/x/.config/fish")));
    }

    #[test]
    fn the_socket_resolvable_set_is_the_job_scratch_and_a_writable_worktree() {
        let wt = PathBuf::from("/work/wt");
        let scratch = PathBuf::from("/cairn/cells/a/scratch");
        let mut policy = SandboxPolicy::for_run(&wt, &[], vec![]);
        assert_eq!(policy.socket_resolvable_paths(), vec![wt.clone()]);

        policy.allow_job_sockets_in(&scratch);
        policy.allow_job_sockets_in(&scratch);
        assert_eq!(policy.socket_resolvable_paths(), vec![wt, scratch.clone()]);

        let resolvable = policy.socket_resolvable_paths();
        for extra in &policy.writable_extra {
            assert!(!resolvable.contains(extra), "{}", extra.display());
        }

        let mut readonly = SandboxPolicy::for_readonly_checkout(Path::new("/live"), &[], vec![]);
        readonly.allow_job_sockets_in(&scratch);
        assert_eq!(readonly.socket_resolvable_paths(), vec![scratch]);
    }

    #[test]
    fn control_socket_resolution_grants_only_deduplicated_endpoint_parents() {
        let mut policy = SandboxPolicy::for_page_call(Path::new("/job"), &[], 4321);
        policy.control_sockets = vec![
            PathBuf::from("/executor/control/callback.sock"),
            PathBuf::from("/executor/control/launch.sock"),
            PathBuf::from("/attempt/control/launch.sock"),
        ];
        assert_eq!(
            policy.socket_resolvable_paths(),
            vec![
                PathBuf::from("/job"),
                PathBuf::from("/executor/control"),
                PathBuf::from("/attempt/control"),
            ]
        );
        assert!(!policy
            .writable_paths()
            .contains(&PathBuf::from("/executor/control")));
        assert!(!policy
            .writable_paths()
            .contains(&PathBuf::from("/attempt/control")));
        policy
            .control_sockets
            .push(std::env::temp_dir().join("untrusted.sock"));
        assert!(!policy
            .socket_resolvable_paths()
            .contains(&std::env::temp_dir()));
    }

    #[test]
    fn a_fenced_spawn_drops_the_withheld_logins_environment() {
        let removed = |policy: &SandboxPolicy| {
            let mut command = std::process::Command::new("/bin/true");
            command.env("GH_TOKEN", "t").env("UNRELATED", "u");
            let _ = install_pre_exec(&mut command, policy);
            command
                .get_envs()
                .filter(|(_, value)| value.is_none())
                .map(|(name, _)| name.to_string_lossy().into_owned())
                .collect::<Vec<_>>()
        };
        let policy = SandboxPolicy::for_run(Path::new("/work/wt"), &[], vec![]);
        let gone = removed(&policy);
        for name in cairn_common::signed_in_tool::GITHUB_CLI.env {
            assert!(gone.iter().any(|seen| seen == name), "{name}: {gone:?}");
        }
        assert!(!gone.iter().any(|seen| seen == "UNRELATED"));
        // WHY: Linux confinement also drops names of its own (the session bus), so this asserts
        // membership of the login's names, not equality.
        let mut lifted = policy.clone();
        lifted.lift_login(&cairn_common::signed_in_tool::GITHUB_CLI);
        let kept = removed(&lifted);
        for name in cairn_common::signed_in_tool::GITHUB_CLI.env {
            assert!(!kept.iter().any(|seen| seen == name), "{name}: {kept:?}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_fenced_command_holds_the_started_programs_lock_but_cannot_write_it_live() {
        use cairn_common::started_programs::{mark, wait_until_ended};
        use std::io::{BufRead, Read};
        use std::process::Stdio;

        if crate::skip_without_nested_sandbox(
            "a_fenced_command_holds_the_started_programs_lock_but_cannot_write_it_live",
        ) {
            return;
        }
        let short = std::time::Duration::from_millis(200);
        let (home, worktree) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let lock = home.path().join("state/started-programs.lock");
        let held = mark(home.path()).unwrap();
        let script = format!(
            "for n in $(seq 3 255); do echo x >&$n; echo x >/dev/fd/$n; done 2>/dev/null; \
             echo x 2>/dev/null >>'{}'; echo tried; read -r wait",
            lock.display()
        );
        let policy = SandboxPolicy::for_run(worktree.path(), &[], vec![]);
        let (program, args) = wrap_argv("/bin/bash", &["-c".into(), script], &policy);
        let mut command = std::process::Command::new(program);
        command
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped());
        install_pre_exec(&mut command, &policy).unwrap();
        let mut child = command.spawn().unwrap();
        drop(held);
        let mut said = String::new();
        let mut output = std::io::BufReader::new(child.stdout.take().unwrap());
        while said.trim() != "tried" {
            said.clear();
            assert_ne!(output.read_line(&mut said).unwrap(), 0, "it ended early");
        }
        assert!(wait_until_ended(home.path(), short).is_err());
        drop(child.stdin.take());
        output.read_to_string(&mut said).unwrap();
        child.wait().unwrap();
        wait_until_ended(home.path(), std::time::Duration::from_secs(5)).unwrap();
        assert_eq!(std::fs::metadata(&lock).unwrap().len(), 0);
    }

    #[test]
    fn for_run_grant_is_writable_and_read_reallowed() {
        let wt = PathBuf::from("/work/wt");
        let deny = vec![PathBuf::from("/home/x/.aws"), PathBuf::from("/secret/data")];
        let granted = vec!["/secret/data".to_string()];
        let policy = SandboxPolicy::for_run(&wt, &granted, deny);

        assert!(policy
            .writable_paths()
            .contains(&PathBuf::from("/secret/data")));
    }

    #[test]
    fn for_readonly_checkout_drops_cwd_from_writable_but_keeps_it_readable() {
        let checkout = PathBuf::from("/project/live");
        let granted = vec!["/scratch/ok".to_string()];
        let policy = SandboxPolicy::for_readonly_checkout(&checkout, &granted, vec![]);

        for p in default_writable_extra() {
            assert!(
                policy.writable_paths().contains(&p),
                "carve-out must stay writable: {}",
                p.display()
            );
        }
    }

    #[test]
    fn metal_cache_is_an_exact_process_only_grant() {
        let direct = default_direct_write_extra();
        let spawn = default_writable_extra();
        let Some(leaf) = account_metal_cache_grant() else {
            assert_eq!(spawn, direct);
            if cfg!(target_os = "macos") {
                panic!("macOS system cache must resolve");
            }
            return;
        };
        assert!(!direct.contains(&leaf));
        assert_eq!(spawn.iter().filter(|p| **p == leaf).count(), 1);
        let parent = leaf.parent().unwrap();
        let covered = |target: &Path| spawn.iter().any(|p| target.starts_with(p));
        assert!(covered(&leaf.join("archive/file.data")));
        for outside in [
            parent.to_path_buf(),
            parent.join("Other"),
            parent.join("com.apple.metalfe"),
            parent.join("org.example.app/com.apple.metal"),
            PathBuf::from("/var/folders"),
            PathBuf::from("/private/var/folders/other-account/C/com.apple.metal"),
        ] {
            assert!(!covered(&outside), "outside leaf: {}", outside.display());
        }
        let wt = Path::new("/project/wt");
        for policy in [
            SandboxPolicy::for_run(wt, &[], vec![]),
            SandboxPolicy::for_readonly_checkout(wt, &[], vec![]),
            SandboxPolicy::for_service(Path::new("/svc/state"), &[], vec![]),
        ] {
            assert!(policy.writable_paths().contains(&leaf));
        }
        let readonly = SandboxPolicy::for_readonly_checkout(&leaf, &[], vec![]);
        assert!(!readonly.writable_paths().contains(&leaf));
        let page = SandboxPolicy::for_page_call(wt, &[], 4321);
        assert!(!page.writable_paths().contains(&leaf));
    }

    #[test]
    fn the_scratch_root_is_never_in_a_default_writable_set() {
        // WHY: Match the root by name, not as an ancestor: a test's temp dir may sit under a
        // directory the fence grants for other reasons.
        let scratch = cairn_common::scratch::scratch_root();
        let covers_root = |paths: &[PathBuf]| paths.contains(&scratch);
        assert!(
            !covers_root(&default_writable_extra()),
            "the scratch root must not be writable by default: {}",
            scratch.display()
        );
        let wt = Path::new("/project/wt");
        for (name, policy) in [
            ("for_run", SandboxPolicy::for_run(wt, &[], vec![])),
            (
                "for_readonly_checkout",
                SandboxPolicy::for_readonly_checkout(wt, &[], vec![]),
            ),
            (
                "for_service",
                SandboxPolicy::for_service(Path::new("/svc/state"), &[], vec![]),
            ),
        ] {
            assert!(
                !covers_root(&policy.writable_paths()),
                "{name} must not carry the scratch root into its writable set"
            );
        }
    }

    #[test]
    fn no_default_policy_grants_a_host_temp_root() {
        let wt = Path::new("/project/wt");
        let exception = account_temp_grant();
        for (name, writable) in [
            ("default_writable_extra", default_writable_extra()),
            (
                "for_run",
                SandboxPolicy::for_run(wt, &[], vec![]).writable_paths(),
            ),
            (
                "for_readonly_checkout",
                SandboxPolicy::for_readonly_checkout(wt, &[], vec![]).writable_paths(),
            ),
            (
                "for_service",
                SandboxPolicy::for_service(Path::new("/svc/state"), &[], vec![]).writable_paths(),
            ),
        ] {
            for temp in host_temp_roots() {
                let granted = writable
                    .iter()
                    .filter(|granted| exception.as_ref() != Some(*granted))
                    .find(|granted| temp.starts_with(granted));
                assert!(
                    granted.is_none(),
                    "{name} grants host temp {} through {granted:?}",
                    temp.display()
                );
            }
        }
        if let Some(own) = exception {
            assert!(
                own.starts_with("/var/folders") || own.starts_with("/private/var/folders"),
                "the account temp grant is one directory under /var/folders: {}",
                own.display()
            );
        }
    }

    #[test]
    fn grant_tmpdir_opens_exactly_that_directory() {
        let scratch = cairn_common::scratch::scratch_root();
        let own = scratch.join("P.1.1.builder");
        let mut policy = SandboxPolicy::for_run(Path::new("/project/wt"), &[], vec![]);
        policy.grant_tmpdir(&own);
        policy.grant_tmpdir(&own);

        assert_eq!(
            policy
                .writable_paths()
                .iter()
                .filter(|p| **p == own)
                .count(),
            1,
            "granted once, however many seams name it"
        );
        assert!(policy.socket_resolvable_paths().contains(&own));
        assert!(!policy.writable_paths().contains(&scratch));
        assert!(!policy.socket_resolvable_paths().contains(&scratch));
    }

    #[test]
    fn grant_tmpdir_never_reopens_a_readonly_checkout() {
        let checkout = PathBuf::from("/project/live");
        let mut policy = SandboxPolicy::for_readonly_checkout(&checkout, &[], vec![]);
        policy.grant_tmpdir(&checkout.join("tmp"));
        assert!(!policy.writable_paths().contains(&checkout.join("tmp")));
    }

    #[test]
    fn the_cairn_log_dir_is_never_writable() {
        // WHY: Derived from the home, not cairn_log_dir, whose CAIRN_LOG_DIR override can name a
        // granted directory.
        let logs = cairn_common::paths::cairn_home().join("logs");
        assert!(
            !default_writable_extra().contains(&logs),
            "the Cairn log directory must not be writable: {}",
            logs.display()
        );
    }

    #[test]
    fn for_readonly_checkout_drops_checkout_covering_grants() {
        let checkout = PathBuf::from("/project/live");
        let granted = vec![
            "/project/live".to_string(),
            "/project/live/src".to_string(),
            "/project".to_string(),
            "/scratch/ok".to_string(),
        ];
        let policy = SandboxPolicy::for_readonly_checkout(&checkout, &granted, vec![]);
        let writable = policy.writable_paths();
        assert!(!writable.contains(&checkout));
        assert!(!writable.contains(&PathBuf::from("/project/live/src")));
        assert!(!writable.contains(&PathBuf::from("/project")));
        assert!(writable.contains(&PathBuf::from("/scratch/ok")));
        assert!(policy.readable_paths().contains(&checkout));
    }

    #[test]
    fn an_agent_run_never_gains_write_access_to_the_cairn_home_state_directory() {
        let state = cairn_common::paths::cairn_home().join("state");
        let worktree = tempfile::tempdir().unwrap();
        let mut policy = SandboxPolicy::for_run(worktree.path(), &[], Vec::new());
        policy.grant_tmpdir(&cairn_common::scratch::scratch_root().join("job-fixture"));
        for path in policy.writable_paths() {
            assert!(
                !paths_overlap(&path, &state),
                "{} overlaps {}",
                path.display(),
                state.display()
            );
        }
    }

    #[test]
    fn for_readonly_checkout_drops_overlapping_default_writable_roots() {
        let temp = tempfile::tempdir().unwrap();
        let checkout = temp.path().join("cairn-readonly-checkout");
        std::fs::create_dir(&checkout).unwrap();
        let policy = SandboxPolicy::for_readonly_checkout(&checkout, &[], vec![]);
        assert!(policy
            .writable_paths()
            .iter()
            .all(|path| !(path.starts_with(&checkout) || checkout.starts_with(path))));
    }

    #[test]
    fn only_an_existing_absolute_tool_cache_is_granted() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp
            .path()
            .join(cairn_common::executor_paths::TOOL_CACHE_DIR);
        assert_eq!(
            tool_cache_grant_from(Some(cache.clone().into())),
            None,
            "a cache that does not exist yet grants nothing"
        );
        std::fs::create_dir(&cache).unwrap();
        assert_eq!(
            tool_cache_grant_from(Some(cache.clone().into())),
            Some(cache)
        );
        assert_eq!(
            tool_cache_grant_from(Some("tool-cache".into())),
            None,
            "a relative value would resolve against each spawn's cwd"
        );
    }

    #[test]
    fn shared_caches_are_granted_leaf_by_leaf_never_their_dot_cache() {
        let temp = tempfile::tempdir().unwrap();
        let user_home = temp.path().join("user");
        let cache_home = temp
            .path()
            .join(cairn_common::executor_paths::CACHE_HOME_DIR);
        let leaves = |base: &Path| {
            vec![
                base.join(".cache/sccache"),
                base.join(".cache/cairn-assets"),
            ]
        };
        assert_eq!(
            shared_cache_dirs_from(None, Some(user_home.clone())),
            leaves(&user_home)
        );
        assert_eq!(
            shared_cache_dirs_from(Some(cache_home.clone().into()), Some(user_home.clone())),
            Vec::<PathBuf>::new(),
            "a cache home that is not there is an unmounted volume, never the user's home"
        );
        std::fs::create_dir(&cache_home).unwrap();
        assert_eq!(
            shared_cache_dirs_from(Some(cache_home.clone().into()), Some(user_home.clone())),
            leaves(&cache_home)
        );
        assert!(shared_cache_dirs_from(Some("cache-home".into()), None).is_empty());
        assert!(shared_cache_dirs_from(Some(temp.path().as_os_str().to_owned()), None).is_empty());
    }

    #[test]
    fn the_general_cache_bases_are_never_a_toolchain_grant() {
        let home = tempfile::tempdir().unwrap();
        for relative in [".cache", "Library/Caches", ".cargo", ".npm"] {
            std::fs::create_dir_all(home.path().join(relative)).unwrap();
        }
        let grants = toolchain_writable_dirs_in(home.path());
        assert!(grants.contains(&home.path().join(".cargo")));
        assert!(grants.contains(&home.path().join(".npm")));
        for base in [".cache", "Library/Caches"] {
            assert!(
                grants
                    .iter()
                    .all(|grant| !home.path().join(base).starts_with(grant)),
                "{base} must not be writable: {grants:?}"
            );
        }
    }

    #[test]
    fn a_tool_cache_variable_naming_another_directory_grants_nothing() {
        let home = tempfile::tempdir().unwrap();
        assert_eq!(
            tool_cache_grant_from(Some(home.path().as_os_str().to_owned())),
            None
        );
    }

    #[test]
    fn for_run_keeps_cwd_writable_and_readable() {
        let wt = PathBuf::from("/work/wt");
        let policy = SandboxPolicy::for_run(&wt, &[], vec![]);
        assert!(policy.writable_paths().contains(&wt));
    }

    #[test]
    fn no_denial_on_success_or_unrelated_failure_without_signature() {
        let t = SystemTime::now();
        assert_eq!(detect_denial(Some(0), "all good", None, t, true), None);
    }

    #[test]
    fn streaming_signature_helper_detects_known_denials() {
        assert!(has_denial_signature(PODMAN_FENCED_RUNTIME_LOCK));
        assert!(!has_denial_signature("rg 'permission denied' src"));
    }

    const SELINUX_SED_IN_PLACE_WARNING: &str = "sed: warning: failed to set default file creation context to unconfined_u:object_r:user_home_t:s0: Permission denied";

    #[test]
    fn an_selinux_creation_context_warning_is_not_a_denial() {
        let t = SystemTime::now();
        assert_eq!(
            detect_denial(Some(0), SELINUX_SED_IN_PLACE_WARNING, None, t, true),
            None,
            "a successful in-place edit must not raise a crossing"
        );
        let alongside =
            format!("{SELINUX_SED_IN_PLACE_WARNING}\nbash: /etc/hosts: Permission denied\n");
        assert!(has_denial_signature(&alongside));
    }

    const PODMAN_FENCED_RUNTIME_LOCK: &str = "Error: acquiring runtime init lock: open /run/user/1000/libpod/tmp/alive.lck: open /run/user/1000/libpod/tmp/alive.lck: permission denied";

    #[test]
    fn ask_fallback_detects_denial_even_when_shell_exit_is_masked() {
        let t = SystemTime::now();
        let output = "bash: /Users/u/probe: Operation not permitted\nexit=1";
        assert_eq!(
            detect_denial(Some(0), output, None, t, true),
            Some(SandboxDenial::Command)
        );
        assert_eq!(detect_denial(Some(0), output, None, t, false), None);
    }

    #[cfg(not(target_os = "macos"))]
    #[test]
    fn denial_signature_without_path_is_command_scoped() {
        let t = SystemTime::now();
        assert_eq!(
            detect_denial(
                Some(1),
                "bash: /etc/x: Operation not permitted",
                None,
                t,
                false,
            ),
            Some(SandboxDenial::Command)
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_signature_without_logged_violation_is_ask_fallback_only() {
        let t = SystemTime::now();
        assert_eq!(
            detect_denial(
                Some(1),
                "bash: /etc/x: Operation not permitted",
                None,
                t,
                false,
            ),
            None
        );
    }

    #[test]
    fn the_reported_denial_line_is_the_first_signature_line_bounded() {
        let output = "fetching\nerror: cannot open .git/FETCH_HEAD: Permission denied\nfatal: later: Operation not permitted";
        assert_eq!(
            reported_denial_line(output).as_deref(),
            Some("error: cannot open .git/FETCH_HEAD: Permission denied")
        );
        assert_eq!(reported_denial_line("all good\n"), None);
    }

    #[test]
    fn every_policy_gets_its_own_violation_tag() {
        let wt = Path::new("/work/wt");
        let a = SandboxPolicy::for_run(wt, &[], vec![]);
        let b = SandboxPolicy::for_run(wt, &[], vec![]);
        assert_ne!(a.violation_tag, b.violation_tag);
    }

    #[test]
    fn the_enforcement_fingerprint_is_stable_across_reads() {
        assert_eq!(enforcement_description(), enforcement_description());
    }

    #[test]
    fn glob_to_regex_converts_glob_semantics() {
        assert_eq!(glob_to_regex("/a/*/b"), "^/a/[^/]*/b");
    }

    #[test]
    fn for_service_grants_state_dir_and_globs_only() {
        let state = PathBuf::from("/home/u/.cairn/sccache");
        let policy = SandboxPolicy::for_service(
            &state,
            &["/home/u/.cairn/worktrees/**/target/**".to_string()],
            vec![PathBuf::from("/home/u/.aws")],
        );
        assert!(policy.writable_paths().contains(&state));
        assert_eq!(
            policy.writable_regex,
            vec!["^/home/u/\\.cairn/worktrees/.*/target/.*".to_string()]
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_enforces_glob_write_grants() {
        assert_eq!(glob_write_grants_unenforceable(), None);
    }

    #[test]
    fn for_run_ignores_non_path_grants() {
        let policy = SandboxPolicy::for_run(
            Path::new("/work/wt"),
            &["sudo rm -rf /".to_string()],
            vec![PathBuf::from("/home/x/.aws")],
        );
        assert!(!policy
            .writable_extra
            .contains(&PathBuf::from("sudo rm -rf /")));
    }

    #[test]
    fn a_shared_root_never_becomes_socket_resolvable() {
        let roots = [
            PathBuf::from("/tmp"),
            PathBuf::from("/home/tester"),
            PathBuf::from("/home/tester/.cairn/scratch"),
            PathBuf::from("/run"),
        ];
        for shared in [
            "/tmp",
            "/",
            "/home",
            "/home/tester",
            "/home/tester/.cairn",
            "/home/tester/.cairn/scratch",
            "/run",
            "relative/dir",
        ] {
            assert!(
                is_shared_socket_root_in(Path::new(shared), &roots),
                "{shared} must be refused"
            );
        }
        for own in [
            "/home/tester/.cairn/scratch/job-1",
            "/tmp/cell-abc",
            "/home/tester/.cairn-exec/build-slots/x/.authority/slot-1/scratch",
        ] {
            assert!(
                !is_shared_socket_root_in(Path::new(own), &roots),
                "{own} is a job directory"
            );
        }

        let mut policy = SandboxPolicy::for_run(Path::new("/work/wt"), &[], vec![]);
        policy.allow_job_sockets_in(&std::env::temp_dir());
        policy.allow_job_sockets_in(&cairn_common::scratch::scratch_root());
        assert_eq!(
            policy.socket_resolvable_paths(),
            vec![PathBuf::from("/work/wt")]
        );
    }
}

#[cfg(test)]
mod in_sandbox_write_tests {
    use super::in_sandbox_write_roots;
    use cairn_common::paths::path_within_any;

    #[test]
    #[cfg(target_os = "macos")]
    fn metal_cache_absolute_targets_and_aliases_are_not_in_sandbox() {
        let leaf = super::account_metal_cache_grant().unwrap();
        let roots = in_sandbox_write_roots(std::path::Path::new("/project/wt"));
        let target = leaf.join("cairn-absent-classifier-test/deeper/data");
        assert!(!path_within_any(&target, &roots));
        if let Ok(suffix) = target.strip_prefix("/private/var") {
            assert!(!path_within_any(
                &std::path::Path::new("/var").join(suffix),
                &roots
            ));
        }
        let alias = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(leaf.parent().unwrap(), alias.path().join("cache")).unwrap();
        assert!(!path_within_any(
            &alias
                .path()
                .join("cache/com.apple.metal/cairn-absent-classifier-test/data"),
            &roots,
        ));
    }

    #[test]
    fn an_unconfined_agents_start_folder_is_not_in_sandbox_even_as_the_reported_cwd() {
        let home = cairn_common::paths::cairn_home();
        for launch in [
            home.join(cairn_common::paths::AGY_SESSIONS_DIR).join("job"),
            home.join(cairn_common::agent_start::AGENT_START_DIR)
                .join("empty"),
        ] {
            for cwd in [launch.clone(), home.join("scratch").join("job")] {
                let roots = in_sandbox_write_roots(&cwd);
                assert!(!path_within_any(&launch.join("x"), &roots), "{roots:?}");
            }
        }
    }

    #[test]
    fn a_jobs_own_scratch_dir_is_in_sandbox_and_its_siblings_are_not() {
        let root = cairn_common::scratch::scratch_root();
        let own = root.join(format!("P.1.1.builder-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&own).unwrap();
        let roots = in_sandbox_write_roots(&own);
        assert!(path_within_any(&own.join("notes.md"), &roots));
        assert!(!roots.contains(&root));
        assert!(!roots.contains(&root.join("triome-45-measure")));

        assert_eq!(
            in_sandbox_write_roots(&root),
            super::default_direct_write_extra()
        );
        assert_eq!(
            in_sandbox_write_roots(std::path::Path::new("/project/live")),
            super::default_direct_write_extra()
        );
    }
}
