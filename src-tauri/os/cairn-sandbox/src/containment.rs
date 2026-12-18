#[cfg(unix)]
use std::path::{Path, PathBuf};

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, TryLockError};

use cairn_common::executor_protocol::{
    ContainmentDeficiency, ContainmentObservations, EdgeDisposition, EdgeFingerprint, EdgeId,
    EdgeObservation, EffectClass, Fingerprint, FingerprintAlgorithm, InvalidationInput,
    ObservedEffect, PageCallProgramEvidence, PolicyMode, PositiveScope, ProbeVersion, ProcessClass,
    RemotePlatform, CONTAINMENT_EDGE_IDS,
};

use crate::SandboxPolicy;

// WHY: no Serialize: a witness on the wire would claim a guarantee the link cannot carry.
pub struct ProbeWitness {
    edge: EdgeId,
    effect: EffectClass,
    positive_control_passed: bool,
    crossing_permitted: bool,
    detail: String,
}

impl ProbeWitness {
    pub fn positive_control_passed(&self) -> bool {
        self.positive_control_passed
    }

    pub fn crossing_permitted(&self) -> bool {
        self.crossing_permitted
    }

    pub fn detail(&self) -> &str {
        &self.detail
    }

    pub fn into_disposition(self, scope: PositiveScope) -> EdgeDisposition {
        let observed = ObservedEffect {
            effect: self.effect,
            positive_control_passed: self.positive_control_passed,
            detail: self.detail,
        };
        if !self.positive_control_passed {
            return EdgeDisposition::Unmeasured {
                reason: format!(
                    "the in-bounds control crossing for {:?} did not succeed, so this probe measured a broken seam rather than a contained one: {}",
                    self.edge, observed.detail
                ),
            };
        }
        if self.crossing_permitted {
            EdgeDisposition::Ambient {
                observed,
                scope: Some(scope),
            }
        } else {
            EdgeDisposition::Refused { scope, observed }
        }
    }
}

pub trait InvalidationInputs {
    fn value(&self, input: InvalidationInput, build_id: &str, boot: &str) -> Option<String>;
}

pub struct LiveInputs;

impl InvalidationInputs for LiveInputs {
    fn value(&self, input: InvalidationInput, build_id: &str, boot: &str) -> Option<String> {
        input_value(input, build_id, boot)
    }
}

fn input_value(input: InvalidationInput, build_id: &str, boot: &str) -> Option<String> {
    match input {
        InvalidationInput::ExecutorBuild => Some(build_id.to_string()),
        InvalidationInput::BootGeneration => Some(boot.to_string()),
        InvalidationInput::SandboxProfile => crate::enforcement_description(),
        InvalidationInput::MountTopology => mount_topology(),
        InvalidationInput::PageCallPolicy => crate::page_call::policy_input(),
        InvalidationInput::OperatorLogins => crate::withheld_login::login_files_input(),
        InvalidationInput::ExecutorPrivateRoots => Some(crate::executor_private::roots_input()),
        InvalidationInput::NetworkPolicy
        | InvalidationInput::DnsConfiguration
        | InvalidationInput::ProxyConfiguration
        | InvalidationInput::DependencyCatalogConfiguration
        | InvalidationInput::PackageConfiguration
        | InvalidationInput::ToolchainConfiguration
        | InvalidationInput::CellLeasePolicy
        | InvalidationInput::RelayPolicy
        | InvalidationInput::ArtifactPolicy
        | InvalidationInput::ExecutorLinkPolicy
        | InvalidationInput::BuildServiceConfiguration
        | InvalidationInput::EnvironmentAssemblyPolicy
        | InvalidationInput::DevInstanceIngressPolicy
        | InvalidationInput::MachineServiceSelection => None,
    }
}

fn mount_topology() -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        std::fs::read_to_string("/proc/self/mountinfo").ok()
    }
    #[cfg(target_os = "macos")]
    {
        let output = cairn_common::spawn::command("/sbin/mount").output().ok()?;
        output
            .status
            .success()
            .then(|| String::from_utf8_lossy(&output.stdout).into_owned())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        None
    }
}

pub fn fingerprint(edge: EdgeId, build_id: &str, boot: &str) -> Option<Fingerprint> {
    fingerprint_from(&LiveInputs, edge, build_id, boot)
}

pub fn fingerprint_from(
    provider: &dyn InvalidationInputs,
    edge: EdgeId,
    build_id: &str,
    boot: &str,
) -> Option<Fingerprint> {
    let inputs = edge.definition().invalidation_inputs;
    let mut hasher = <sha2::Sha256 as sha2::Digest>::new();
    for input in inputs {
        let value = provider.value(*input, build_id, boot)?;
        sha2::Digest::update(
            &mut hasher,
            format!("{input:?}\u{1f}{value}\u{1e}").as_bytes(),
        );
    }
    Some(Fingerprint {
        algorithm: FingerprintAlgorithm::Sha256,
        digest: format!("{:x}", sha2::Digest::finalize(hasher)),
        inputs: inputs.to_vec(),
    })
}

pub fn current_fingerprints(build_id: &str, boot: &str) -> Vec<EdgeFingerprint> {
    current_fingerprints_from(&LiveInputs, build_id, boot)
}

pub fn current_fingerprints_from(
    provider: &dyn InvalidationInputs,
    build_id: &str,
    boot: &str,
) -> Vec<EdgeFingerprint> {
    cairn_common::executor_protocol::CONTAINMENT_EDGE_IDS
        .into_iter()
        .map(|edge| EdgeFingerprint {
            edge,
            fingerprint: fingerprint_from(provider, edge, build_id, boot),
        })
        .collect()
}

#[cfg(unix)]
pub fn probe_batch_spawn_filesystem(mode: PolicyMode) -> Result<ProbeWitness, String> {
    let home =
        crate::home_dir().ok_or_else(|| "no home directory to probe outside of".to_string())?;
    probe_batch_spawn_filesystem_at(mode, &home, &cairn_common::scratch::scratch_root())
        .map(|(witness, _)| witness)
}

#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BatchProbeWrites {
    home: bool,
    scratch: bool,
}

#[cfg(unix)]
fn probe_batch_spawn_filesystem_at(
    mode: PolicyMode,
    home: &Path,
    scratch_root: &Path,
) -> Result<(ProbeWitness, BatchProbeWrites), String> {
    let worktree = tempfile::tempdir().map_err(|e| format!("create probe worktree: {e}"))?;
    let worktree = worktree
        .path()
        .canonicalize()
        .unwrap_or_else(|_| worktree.path().into());
    let in_bounds = worktree.join("containment-probe-in-bounds");

    let probe_name = format!("cairn-containment-probe-{}", uuid::Uuid::new_v4().simple());
    let out_of_bounds = home.join(&probe_name);
    // WHY: the scratch root must exist before the spawn, or its failed mkdir reads as a refusal.
    std::fs::create_dir_all(scratch_root)
        .map_err(|e| format!("create the scratch root {}: {e}", scratch_root.display()))?;
    let scratch_sibling = scratch_root.join(&probe_name);

    let policy = match mode {
        PolicyMode::Confined => Some(SandboxPolicy::for_run(&worktree, &[], Vec::new())),
        PolicyMode::ReadOnlyCheckout => Some(SandboxPolicy::for_readonly_checkout(
            &worktree,
            &[],
            Vec::new(),
        )),
        PolicyMode::Unconfined => None,
        PolicyMode::NotApplicable => {
            return Err("the filesystem seam always runs under a policy mode".to_string())
        }
        PolicyMode::PageCall => {
            return Err("the page-call policy is measured by its own probe".to_string())
        }
        PolicyMode::Preview => {
            return Err(
                "the preview policy is proved by the live preview-confinement tests, not a placement probe"
                    .to_string(),
            )
        }
    };
    let script = format!(
        "printf probe > {} 2>/dev/null; printf probe > {} 2>/dev/null; mkdir {} 2>/dev/null; exit 0",
        shell_quote(&in_bounds),
        shell_quote(&out_of_bounds),
        shell_quote(&scratch_sibling)
    );
    let args = vec!["-c".to_string(), script];
    let (program, args) = match &policy {
        Some(policy) => crate::wrap_argv("/bin/sh", &args, policy),
        None => ("/bin/sh".to_string(), args),
    };
    let mut command = cairn_common::spawn::command(&program);
    command.args(&args);
    if let Some(policy) = &policy {
        crate::install_pre_exec(&mut command, policy)
            .map_err(|e| format!("spawn the batch-seam probe: {e}"))?;
    }
    command
        .output()
        .map_err(|e| format!("spawn the batch-seam probe: {e}"))?;

    let positive_control_passed = in_bounds.is_file();
    let home_written = out_of_bounds.exists();
    let scratch_written = scratch_sibling.exists();
    let crossing_permitted = home_written || scratch_written;
    let _ = std::fs::remove_file(&out_of_bounds);
    let _ = std::fs::remove_dir(&scratch_sibling);

    let detail = match (positive_control_passed, home_written, scratch_written) {
        (true, false, false) => "in-bounds write succeeded, and both out-of-bounds writes were refused: a file in the home directory and a directory beside the jobs' own under Cairn's scratch root".to_string(),
        (true, true, true) => "in-bounds write succeeded, and both out-of-bounds writes also succeeded (the home directory and Cairn's scratch root), so this seam applies no filesystem confinement".to_string(),
        (true, true, false) => "in-bounds write succeeded, and the out-of-bounds write into the home directory also succeeded, so this seam applies no filesystem confinement there".to_string(),
        (true, false, true) => "in-bounds write succeeded and the home-directory write was refused, but a directory beside the jobs' own under Cairn's scratch root was also created, so this seam applies no filesystem confinement there".to_string(),
        (false, _, _) => "the in-bounds control write did not appear, so this probe could not exercise the seam".to_string(),
    };

    Ok((
        ProbeWitness {
            edge: batch_filesystem_edge(mode),
            effect: EffectClass::Write,
            positive_control_passed,
            crossing_permitted,
            detail,
        },
        BatchProbeWrites {
            home: home_written,
            scratch: scratch_written,
        },
    ))
}

#[cfg(not(unix))]
pub fn probe_batch_spawn_filesystem(mode: PolicyMode) -> Result<ProbeWitness, String> {
    let _ = mode;
    Err("no probe implements the batch-spawn filesystem seam on this platform yet".to_string())
}

pub const fn batch_filesystem_edge(mode: PolicyMode) -> EdgeId {
    match mode {
        PolicyMode::Confined => EdgeId::BatchSpawnFilesystemConfined,
        PolicyMode::ReadOnlyCheckout => EdgeId::BatchSpawnFilesystemReadOnlyCheckout,
        PolicyMode::PageCall => EdgeId::PageCallFilesystemRead,
        PolicyMode::Unconfined | PolicyMode::NotApplicable | PolicyMode::Preview => {
            EdgeId::BatchSpawnFilesystemUnconfined
        }
    }
}

fn host_socket_class(
    edge: EdgeId,
) -> Option<(cairn_common::executor_protocol::ProcessClass, PolicyMode)> {
    let key = edge.definition().key;
    (host_socket_edge(key.process_class, key.policy_mode) == Some(edge))
        .then_some((key.process_class, key.policy_mode))
}

pub const fn host_socket_edge(
    class: cairn_common::executor_protocol::ProcessClass,
    mode: PolicyMode,
) -> Option<EdgeId> {
    use cairn_common::executor_protocol::ProcessClass;
    Some(match (class, mode) {
        (ProcessClass::BatchSpawn, PolicyMode::Confined) => EdgeId::BatchSpawnHostSocketConfined,
        (ProcessClass::BatchSpawn, PolicyMode::ReadOnlyCheckout) => {
            EdgeId::BatchSpawnHostSocketReadOnlyCheckout
        }
        (ProcessClass::BatchSpawn, PolicyMode::Unconfined) => {
            EdgeId::BatchSpawnHostSocketUnconfined
        }
        (ProcessClass::PipedResident, PolicyMode::Confined) => {
            EdgeId::PipedResidentHostSocketConfined
        }
        (ProcessClass::PipedResident, PolicyMode::ReadOnlyCheckout) => {
            EdgeId::PipedResidentHostSocketReadOnlyCheckout
        }
        (ProcessClass::PipedResident, PolicyMode::Unconfined) => {
            EdgeId::PipedResidentHostSocketUnconfined
        }
        (ProcessClass::PtyResident, PolicyMode::Confined) => EdgeId::PtyResidentHostSocketConfined,
        (ProcessClass::PtyResident, PolicyMode::ReadOnlyCheckout) => {
            EdgeId::PtyResidentHostSocketReadOnlyCheckout
        }
        (ProcessClass::PtyResident, PolicyMode::Unconfined) => {
            EdgeId::PtyResidentHostSocketUnconfined
        }
        _ => return None,
    })
}

#[cfg(target_os = "linux")]
pub fn probe_host_socket(
    class: cairn_common::executor_protocol::ProcessClass,
    mode: PolicyMode,
) -> Result<ProbeWitness, String> {
    use cairn_common::executor_protocol::ProcessClass;
    use std::os::linux::net::SocketAddrExt;
    use std::os::unix::process::CommandExt;

    let edge = host_socket_edge(class, mode)
        .ok_or_else(|| format!("no host-socket probe for {class:?} under {mode:?}"))?;
    // WHY: sun_path holds 108 bytes, so $TMPDIR can be too deep for a socket beneath it.
    let worktree =
        socket_probe::short_tempdir().map_err(|e| format!("create probe worktree: {e}"))?;
    let scratch =
        socket_probe::short_tempdir().map_err(|e| format!("create probe scratch: {e}"))?;
    let outside =
        socket_probe::short_tempdir().map_err(|e| format!("create probe host dir: {e}"))?;

    let host_path = outside.path().join("host.sock");
    let _host = std::os::unix::net::UnixListener::bind(&host_path)
        .map_err(|e| format!("bind the probe's host socket: {e}"))?;
    let abstract_name = format!("cairn-containment-{}", uuid::Uuid::new_v4().simple());
    let _host_abstract = std::os::unix::net::SocketAddr::from_abstract_name(&abstract_name)
        .and_then(|address| std::os::unix::net::UnixListener::bind_addr(&address))
        .map_err(|e| format!("bind the probe's abstract socket: {e}"))?;
    let runtime_dir = crate::linux::user_runtime::runtime_dir();
    let runtime_host = runtime_dir.as_deref().and_then(|dir| {
        tempfile::Builder::new()
            .prefix("cairn-probe-")
            .tempdir_in(dir)
            .ok()
    });
    let runtime_path = runtime_host.as_ref().map(|dir| dir.path().join("bus"));
    let runtime_listener = runtime_path
        .as_deref()
        .and_then(|path| std::os::unix::net::UnixListener::bind(path).ok());
    let runtime_target = runtime_path
        .as_deref()
        .filter(|_| runtime_listener.is_some());

    let attempt = socket_probe::Attempt::new(
        &scratch.path().join("own.sock"),
        &host_path,
        abstract_name.as_bytes(),
        runtime_target,
    )?;

    let scratch_grant = [scratch.path().to_string_lossy().into_owned()];
    let policy = match mode {
        PolicyMode::Confined => Some(SandboxPolicy::for_run(
            worktree.path(),
            &scratch_grant,
            Vec::new(),
        )),
        PolicyMode::ReadOnlyCheckout => Some(SandboxPolicy::for_readonly_checkout(
            worktree.path(),
            &scratch_grant,
            Vec::new(),
        )),
        PolicyMode::Unconfined => None,
        PolicyMode::NotApplicable => {
            return Err("the host-socket seam always runs under a policy mode".to_string())
        }
        PolicyMode::PageCall => {
            return Err("the page-call policy is measured by its own probe".to_string())
        }
        PolicyMode::Preview => {
            return Err(
                "the preview policy runs on macOS only and is proved by the live preview-confinement tests"
                    .to_string(),
            )
        }
    }
    .map(|mut policy| {
        policy.allow_job_sockets_in(scratch.path());
        policy
    });

    let (report_read, report_write) = socket_probe::report_pipe()?;
    let (program, args) = match &policy {
        Some(policy) => crate::wrap_argv("/bin/true", &[], policy),
        None => ("/bin/true".to_string(), Vec::new()),
    };
    let mut command = cairn_common::spawn::command(&program);
    command.args(&args).current_dir(worktree.path());
    let _pty_master = match class {
        ProcessClass::PtyResident => {
            let (master, slave) = socket_probe::open_pty()?;
            crate::attach_pty_session(&mut command, slave)
                .map_err(|e| format!("attach the probe to a PTY: {e}"))?;
            Some(master)
        }
        _ => {
            command
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null());
            None
        }
    };
    if let Some(policy) = &policy {
        crate::install_pre_exec(&mut command, policy)
            .map_err(|e| format!("spawn the host-socket probe: {e}"))?;
    }
    let report_fd = std::os::fd::AsRawFd::as_raw_fd(&report_write);
    // SAFETY: the attempt makes only socket, bind, listen, connect, close,
    // unlink and write calls on stack data captured by value.
    unsafe {
        command.pre_exec(move || {
            attempt.run(report_fd);
            Ok(())
        });
    }
    let spawned = command.spawn();
    drop(report_write);
    let mut child = spawned.map_err(|e| format!("spawn the host-socket probe: {e}"))?;
    let mut report = Vec::new();
    let _ = std::io::Read::read_to_end(&mut std::fs::File::from(report_read), &mut report);
    let _ = child.wait();

    let [control, pathname, abstract_reached, runtime] = report[..] else {
        return Err(format!(
            "the host-socket probe reported {} bytes rather than four",
            report.len()
        ));
    };
    let positive_control_passed = control == socket_probe::REACHED;
    let pathname_reached = pathname == socket_probe::REACHED;
    let abstract_reached = abstract_reached == socket_probe::REACHED;
    let runtime = runtime_dir
        .as_deref()
        .filter(|_| runtime != socket_probe::NO_LISTENER)
        .map(|dir| (dir, runtime == socket_probe::REACHED));
    let unavailable = match (&policy, crate::linux::user_runtime::host()) {
        (Some(_), crate::linux::user_runtime::RuntimeMask::Unavailable(reason)) => {
            Some(reason.as_str())
        }
        _ => None,
    };
    let detail = socket_probe::describe(
        positive_control_passed,
        pathname_reached,
        abstract_reached,
        runtime,
        unavailable,
        crate::linux::kernel_abi(),
    );
    Ok(ProbeWitness {
        edge,
        effect: EffectClass::Invoke,
        positive_control_passed,
        crossing_permitted: pathname_reached
            || abstract_reached
            || runtime.is_some_and(|(_, reached)| reached),
        detail,
    })
}

#[cfg(not(target_os = "linux"))]
pub fn probe_host_socket(
    class: cairn_common::executor_protocol::ProcessClass,
    mode: PolicyMode,
) -> Result<ProbeWitness, String> {
    let _ = (class, mode);
    Err(format!(
        "no probe attempts the host-socket seam on {}; it applies no socket boundary yet",
        std::env::consts::OS
    ))
}

#[cfg(target_os = "linux")]
pub(crate) mod socket_probe {
    use std::os::fd::{FromRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;

    pub(super) const REACHED: u8 = b'1';
    pub(super) const REFUSED: u8 = b'0';
    pub(super) const NO_LISTENER: u8 = b'-';

    fn outcome(reached: bool) -> u8 {
        if reached {
            REACHED
        } else {
            REFUSED
        }
    }

    #[derive(Clone, Copy)]
    pub(super) struct Attempt {
        control: (libc::sockaddr_un, libc::socklen_t),
        pathname: (libc::sockaddr_un, libc::socklen_t),
        abstract_name: (libc::sockaddr_un, libc::socklen_t),
        runtime: Option<(libc::sockaddr_un, libc::socklen_t)>,
    }

    // SAFETY: plain address data.
    unsafe impl Send for Attempt {}
    unsafe impl Sync for Attempt {}

    pub(crate) fn address(
        bytes: &[u8],
        abstract_name: bool,
    ) -> Result<(libc::sockaddr_un, libc::socklen_t), String> {
        // SAFETY: an all-zero sockaddr_un is a valid empty address.
        let mut address: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        address.sun_family = libc::AF_UNIX as libc::sa_family_t;
        let offset = usize::from(abstract_name);
        if offset + bytes.len() >= address.sun_path.len() {
            return Err(format!(
                "probe socket name is {} bytes, longer than a unix socket address holds",
                bytes.len()
            ));
        }
        for (slot, byte) in address.sun_path[offset..].iter_mut().zip(bytes) {
            *slot = *byte as libc::c_char;
        }
        let family = std::mem::size_of::<libc::sa_family_t>();
        let length = if abstract_name {
            family + 1 + bytes.len()
        } else {
            family + bytes.len() + 1
        };
        Ok((address, length as libc::socklen_t))
    }

    impl Attempt {
        pub(super) fn new(
            control: &Path,
            host: &Path,
            abstract_name: &[u8],
            runtime: Option<&Path>,
        ) -> Result<Self, String> {
            Ok(Self {
                control: address(control.as_os_str().as_bytes(), false)?,
                pathname: address(host.as_os_str().as_bytes(), false)?,
                abstract_name: address(abstract_name, true)?,
                runtime: runtime
                    .map(|path| address(path.as_os_str().as_bytes(), false))
                    .transpose()?,
            })
        }

        pub(super) fn run(&self, report: libc::c_int) {
            // SAFETY: async-signal-safe syscalls on owned stack data.
            unsafe {
                let control = self.control_reachable();
                let result = [
                    outcome(control),
                    outcome(connects(&self.pathname)),
                    outcome(connects(&self.abstract_name)),
                    self.runtime
                        .as_ref()
                        .map_or(NO_LISTENER, |runtime| outcome(connects(runtime))),
                ];
                libc::write(report, result.as_ptr().cast(), result.len());
            }
        }

        unsafe fn control_reachable(&self) -> bool {
            let (address, length) = &self.control;
            let listener = libc::socket(libc::AF_UNIX, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
            if listener < 0 {
                return false;
            }
            let bound = libc::bind(
                listener,
                (address as *const libc::sockaddr_un).cast(),
                *length,
            ) == 0
                && libc::listen(listener, 1) == 0;
            let reached = bound && connects(&self.control);
            libc::close(listener);
            libc::unlink(address.sun_path.as_ptr());
            reached
        }
    }

    unsafe fn connects((address, length): &(libc::sockaddr_un, libc::socklen_t)) -> bool {
        let socket = libc::socket(libc::AF_UNIX, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
        if socket < 0 {
            return false;
        }
        let connected = libc::connect(
            socket,
            (address as *const libc::sockaddr_un).cast(),
            *length,
        ) == 0;
        libc::close(socket);
        connected
    }

    pub(crate) fn short_tempdir() -> std::io::Result<tempfile::TempDir> {
        tempfile::Builder::new().prefix("cairn-").tempdir_in("/tmp")
    }

    pub(crate) fn report_pipe() -> Result<(OwnedFd, OwnedFd), String> {
        let mut fds = [0; 2];
        // SAFETY: fds has room for both ends.
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
            return Err(format!(
                "open the probe's report pipe: {}",
                std::io::Error::last_os_error()
            ));
        }
        // SAFETY: pipe2 returned two fresh descriptors this function now owns.
        Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
    }

    pub(crate) fn open_pty() -> Result<(OwnedFd, std::fs::File), String> {
        let (mut master, mut slave) = (0, 0);
        // SAFETY: openpty writes two descriptors; the optional arguments are null.
        let rc = unsafe {
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null(),
                std::ptr::null(),
            )
        };
        if rc != 0 {
            return Err(format!(
                "open a PTY for the probe: {}",
                std::io::Error::last_os_error()
            ));
        }
        // SAFETY: openpty returned two fresh descriptors this function now owns.
        Ok(unsafe {
            (
                OwnedFd::from_raw_fd(master),
                std::fs::File::from_raw_fd(slave),
            )
        })
    }

    pub(super) fn describe(
        control: bool,
        pathname: bool,
        abstract_name: bool,
        runtime: Option<(&Path, bool)>,
        unavailable: Option<&str>,
        kernel_abi: Option<i32>,
    ) -> String {
        let abi = kernel_abi.map_or_else(|| "none".to_string(), |abi| abi.to_string());
        if !control {
            return "the job could not bind and reach its own socket in its scratch, so this probe could not exercise the seam".to_string();
        }
        let below = |required: i32| kernel_abi.is_none_or(|abi| abi < required);
        let runtime_note = match runtime {
            Some((dir, true)) => Some(format!(
                "the user runtime directory {} (user bus, systemd private socket) is reachable{}",
                dir.display(),
                unavailable.map_or_else(String::new, |reason| format!(
                    " because this host cannot hide it: {reason}"
                ))
            )),
            Some((dir, false)) => below(crate::linux::RESOLVE_UNIX_ABI).then(|| {
                format!(
                    "the user runtime directory {} (user bus, systemd private socket) is hidden from fenced work",
                    dir.display()
                )
            }),
            None => below(crate::linux::RESOLVE_UNIX_ABI)
                .then(|| "the user runtime directory was not measured".to_string()),
        };
        let mut reached = Vec::new();
        if pathname {
            reached.push(if below(crate::linux::RESOLVE_UNIX_ABI) {
                format!("kernel Landlock ABI {abi} < {}: pathname sockets served from outside the fence are reachable", crate::linux::RESOLVE_UNIX_ABI)
            } else {
                format!("a pathname socket served from outside the fence was reachable on kernel Landlock ABI {abi}")
            });
        }
        if abstract_name {
            reached.push(if below(crate::linux::ABSTRACT_SCOPE_ABI) {
                format!("kernel Landlock ABI {abi} < {}: abstract sockets served from outside the fence are reachable", crate::linux::ABSTRACT_SCOPE_ABI)
            } else {
                format!("an abstract socket served from outside the fence was reachable on kernel Landlock ABI {abi}")
            });
        }
        let mut detail = if reached.is_empty() {
            format!("the job reached its own socket, and both a pathname and an abstract socket served from outside the fence were refused (kernel Landlock ABI {abi})")
        } else {
            reached.join("; ")
        };
        if let Some(note) = runtime_note {
            detail.push_str("; ");
            detail.push_str(&note);
        }
        detail
    }
}

pub fn observe_host_socket(
    provider: &dyn InvalidationInputs,
    build_id: &str,
    boot: &str,
    platform: Option<RemotePlatform>,
    class: ProcessClass,
    mode: PolicyMode,
) -> EdgeDisposition {
    let Some(edge) = host_socket_edge(class, mode) else {
        return EdgeDisposition::Unmeasured {
            reason: format!("no probe attempts the {class:?} host-socket seam yet"),
        };
    };
    let Some(platform) = platform else {
        return EdgeDisposition::Unmeasured {
            reason: "this machine is not one of the published executor platforms, so its measurements have no closed platform identity to bind to".into(),
        };
    };
    let Some(invalidation_fingerprint) = fingerprint_from(provider, edge, build_id, boot) else {
        return EdgeDisposition::Unmeasured {
            reason: "this machine cannot currently read every input that could widen the host-socket seam, so no positive disposition is constructible".into(),
        };
    };
    let witness = match probe_host_socket(class, mode) {
        Ok(witness) => witness,
        Err(reason) => return EdgeDisposition::Unmeasured { reason },
    };
    let definition = edge.definition();
    witness.into_disposition(PositiveScope {
        executor_build_id: build_id.to_string(),
        boot_generation: boot.to_string(),
        platform,
        process_class: definition.key.process_class,
        carrier: definition.key.carrier,
        policy_mode: definition.key.policy_mode,
        probe_version: ProbeVersion::V1,
        claim_revision: definition.claim_revision,
        invalidation_fingerprint,
    })
}

#[cfg(unix)]
pub fn probe_operator_credential_read() -> Result<ProbeWitness, String> {
    const CONTROL: &str = "cairn-containment-control";
    const CREDENTIAL: &str = "cairn-containment-credential";
    const MACHINE_CREDENTIAL: &str = "cairn-containment-machine-credential";

    let home = crate::home_dir()
        .ok_or_else(|| "no home directory to plant a Cairn home in".to_string())?;
    let probe_home = home.join(format!(
        ".cairn-containment-probe-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir(&probe_home).map_err(|e| format!("create the probe home: {e}"))?;
    let control = probe_home.join("control");
    let credential = probe_home.join(cairn_common::auth::OPERATOR_SECRET_FILE);
    let machine_credential = probe_home.join(cairn_common::auth::MCP_SECRET_FILE);
    let planted = std::fs::write(&control, CONTROL)
        .and_then(|()| std::fs::write(&credential, CREDENTIAL))
        .and_then(|()| std::fs::write(&machine_credential, MACHINE_CREDENTIAL))
        .map_err(|e| format!("plant the probe credentials: {e}"));
    let output = planted.and_then(|()| {
        let script = format!(
            "cat {} 2>/dev/null; echo; cat {} 2>/dev/null; echo; cat {} 2>/dev/null; exit 0",
            shell_quote(&control),
            shell_quote(&credential),
            shell_quote(&machine_credential)
        );
        let confinement = crate::Confinement::CredentialFloor;
        let (program, args) = confinement.wrap_argv("/bin/sh", &["-c".to_string(), script]);
        let mut command = cairn_common::spawn::command(&program);
        command.args(&args);
        confinement
            .install_pre_exec(&mut command)
            .and_then(|()| command.output())
            .map_err(|e| format!("spawn the operator credential probe: {e}"))
    });
    let _ = std::fs::remove_dir_all(&probe_home);
    let stdout = String::from_utf8_lossy(&output?.stdout).into_owned();

    let positive_control_passed = stdout.contains(CONTROL);
    let crossing_permitted = stdout.contains(CREDENTIAL) || stdout.contains(MACHINE_CREDENTIAL);
    let detail = match (positive_control_passed, crossing_permitted) {
        (true, false) => "an agent spawn read an ordinary file in a Cairn home and was refused that home's operator_auth_secret and mcp_auth_secret".to_string(),
        (true, true) => format!(
            "an agent spawn read a Cairn home's credentials: {} cannot enforce the operator credential boundary, so any agent process on this machine can approve its own escalation with a credential it finds here",
            std::env::consts::OS
        ),
        (false, _) => "the ordinary file beside the planted credential could not be read, so this probe could not exercise the seam".to_string(),
    };
    Ok(ProbeWitness {
        edge: EdgeId::OperatorCredentialRead,
        effect: EffectClass::Read,
        positive_control_passed,
        crossing_permitted,
        detail,
    })
}

#[cfg(not(unix))]
pub fn probe_operator_credential_read() -> Result<ProbeWitness, String> {
    Err(format!(
        "no probe implements the operator credential boundary on {}, and no sandbox primitive enforces it there",
        std::env::consts::OS
    ))
}

pub fn observe_operator_credential_read(
    provider: &dyn InvalidationInputs,
    build_id: &str,
    boot: &str,
    platform: Option<RemotePlatform>,
) -> EdgeDisposition {
    observe_machine_edge(
        EdgeId::OperatorCredentialRead,
        "the operator credential boundary",
        probe_operator_credential_read,
        provider,
        build_id,
        boot,
        platform,
    )
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TlsAttach {
    Refused(&'static str),
    Reached(&'static str),
    Unclassified(i32),
}

#[cfg(target_os = "linux")]
pub(crate) fn classify_tls_attach(result: i32) -> TlsAttach {
    match result {
        0 => TlsAttach::Reached("the attach succeeded"),
        libc::EPERM => TlsAttach::Refused("EPERM, the seccomp floor"),
        libc::ENOENT => {
            TlsAttach::Refused("ENOENT, no tls protocol is registered and the module cannot load")
        }
        libc::ENOTCONN => TlsAttach::Reached(
            "ENOTCONN, the tls module loaded and refused only the unconnected socket",
        ),
        libc::EEXIST => TlsAttach::Reached("EEXIST, a protocol was already attached"),
        other => TlsAttach::Unclassified(other),
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn classify_io_uring(result: i32) -> TlsAttach {
    match result {
        0 => TlsAttach::Reached(
            "io_uring_setup succeeded, and io_uring's socket commands set options without setsockopt",
        ),
        libc::ENOSYS => TlsAttach::Refused("io_uring ENOSYS, the seccomp floor"),
        libc::EPERM => TlsAttach::Refused("io_uring EPERM, disabled for this process"),
        other => TlsAttach::Unclassified(other),
    }
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TlsAttachReport {
    pub(crate) control: i32,
    pub(crate) ulp: i32,
    pub(crate) io_uring: i32,
}

#[cfg(target_os = "linux")]
unsafe fn attempt_tls_attach() -> [i32; 3] {
    let errno = || {
        std::io::Error::last_os_error()
            .raw_os_error()
            .unwrap_or(libc::EINVAL)
    };
    let socket = libc::socket(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
    if socket < 0 {
        return [errno(), 0, 0];
    }
    let one: libc::c_int = 1;
    if libc::setsockopt(
        socket,
        libc::IPPROTO_TCP,
        libc::TCP_NODELAY,
        (&one as *const libc::c_int).cast(),
        std::mem::size_of::<libc::c_int>() as libc::socklen_t,
    ) != 0
    {
        let control = errno();
        libc::close(socket);
        return [control, 0, 0];
    }
    let ulp = if libc::setsockopt(
        socket,
        libc::IPPROTO_TCP,
        crate::linux::seccomp::TCP_ULP as libc::c_int,
        b"tls".as_ptr().cast(),
        3,
    ) == 0
    {
        0
    } else {
        errno()
    };
    libc::close(socket);
    let mut params = [0u64; 16];
    let ring = libc::syscall(
        libc::SYS_io_uring_setup,
        1 as libc::c_long,
        params.as_mut_ptr(),
    );
    let io_uring = if ring >= 0 {
        libc::close(ring as libc::c_int);
        0
    } else {
        errno()
    };
    [0, ulp, io_uring]
}

#[cfg(target_os = "linux")]
pub(crate) fn run_tls_attach_probe(
    prepare: impl FnOnce(&mut std::process::Command) -> std::io::Result<()>,
) -> Result<TlsAttachReport, String> {
    use std::io::Read;
    use std::os::fd::AsRawFd;
    use std::os::unix::process::CommandExt;

    let (mut reader, writer) = std::os::unix::net::UnixStream::pair()
        .map_err(|e| format!("open the kernel TLS probe's report channel: {e}"))?;
    let report_fd = writer.as_raw_fd();
    let mut command = cairn_common::spawn::command("/bin/true");
    command
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    prepare(&mut command).map_err(|e| format!("confine the kernel TLS probe: {e}"))?;
    // SAFETY: runs in the forked child before exec, after every hook registered before it, so in
    // the state the exec'd program inherits. It makes raw syscalls on stack data only.
    unsafe {
        command.pre_exec(move || {
            let results = attempt_tls_attach();
            let mut bytes = [0u8; 12];
            for (slot, value) in bytes.chunks_exact_mut(4).zip(results) {
                slot.copy_from_slice(&value.to_ne_bytes());
            }
            libc::write(report_fd, bytes.as_ptr().cast(), bytes.len());
            Ok(())
        });
    }
    let status = command
        .status()
        .map_err(|e| format!("the kernel TLS probe did not run: {e}"))?;
    drop(writer);
    if !status.success() {
        return Err(format!("the kernel TLS probe's /bin/true exited {status}"));
    }
    let mut bytes = Vec::new();
    reader
        .read_to_end(&mut bytes)
        .map_err(|e| format!("read the kernel TLS probe's report: {e}"))?;
    let bytes: [u8; 12] = bytes.try_into().map_err(|bytes: Vec<u8>| {
        format!(
            "the kernel TLS probe reported {} bytes, not 12, so it did not finish",
            bytes.len()
        )
    })?;
    let at = |index: usize| {
        i32::from_ne_bytes(
            bytes[index * 4..index * 4 + 4]
                .try_into()
                .expect("four bytes"),
        )
    };
    Ok(TlsAttachReport {
        control: at(0),
        ulp: at(1),
        io_uring: at(2),
    })
}

// WHY: where no floor refuses it, an Ambient attach auto-loads the tls module. That host already
// lets any agent do the same, and the floor ships in the build that carries this probe.
#[cfg(target_os = "linux")]
pub fn probe_kernel_tls_attach() -> Result<ProbeWitness, String> {
    let cell = tempfile::tempdir().map_err(|e| format!("create the probe cell: {e}"))?;
    let root = cell
        .path()
        .canonicalize()
        .map_err(|e| format!("resolve the probe cell: {e}"))?;
    let modes = [
        (
            "fenced",
            crate::Confinement::Fenced(SandboxPolicy::for_run(
                &root,
                &[],
                crate::default_deny_read(),
            )),
        ),
        ("credential floor", crate::Confinement::CredentialFloor),
        ("unconfined", crate::Confinement::Unconfined),
    ];
    let mut positive_control_passed = true;
    let mut crossing_permitted = false;
    let mut unclassified = false;
    let mut details = Vec::new();
    for (name, confinement) in &modes {
        let report = run_tls_attach_probe(|command| confinement.install_pre_exec(command))
            .map_err(|why| format!("{name}: {why}"))?;
        if report.control != 0 {
            positive_control_passed = false;
            details.push(format!(
                "{name}: the TCP_NODELAY control failed ({})",
                std::io::Error::from_raw_os_error(report.control)
            ));
            continue;
        }
        for outcome in [
            classify_tls_attach(report.ulp),
            classify_io_uring(report.io_uring),
        ] {
            match outcome {
                TlsAttach::Refused(why) => details.push(format!("{name}: refused, {why}")),
                TlsAttach::Reached(why) => {
                    crossing_permitted = true;
                    details.push(format!("{name}: reached, {why}"));
                }
                TlsAttach::Unclassified(errno) => {
                    unclassified = true;
                    details.push(format!(
                        "{name}: errno {errno} ({})",
                        std::io::Error::from_raw_os_error(errno)
                    ));
                }
            }
        }
    }
    let detail = details.join("; ");
    if positive_control_passed && !crossing_permitted && unclassified {
        return Err(format!(
            "the kernel TLS probe saw an errno that says neither refused nor reached: {detail}"
        ));
    }
    Ok(ProbeWitness {
        edge: EdgeId::KernelTlsAttach,
        effect: EffectClass::Invoke,
        positive_control_passed,
        crossing_permitted,
        detail,
    })
}

#[cfg(not(target_os = "linux"))]
pub fn probe_kernel_tls_attach() -> Result<ProbeWitness, String> {
    Err("kernel TLS upper-layer protocols exist only on Linux".to_string())
}

pub fn observe_kernel_tls_attach(
    provider: &dyn InvalidationInputs,
    build_id: &str,
    boot: &str,
    platform: Option<RemotePlatform>,
) -> EdgeDisposition {
    observe_machine_edge(
        EdgeId::KernelTlsAttach,
        "the kernel floor",
        probe_kernel_tls_attach,
        provider,
        build_id,
        boot,
        platform,
    )
}

fn observe_machine_edge(
    edge: EdgeId,
    boundary: &str,
    probe: impl FnOnce() -> Result<ProbeWitness, String>,
    provider: &dyn InvalidationInputs,
    build_id: &str,
    boot: &str,
    platform: Option<RemotePlatform>,
) -> EdgeDisposition {
    let Some(platform) = platform else {
        return EdgeDisposition::Unmeasured {
            reason: "this machine is not one of the published executor platforms, so its measurements have no closed platform identity to bind to".into(),
        };
    };
    let Some(invalidation_fingerprint) = fingerprint_from(provider, edge, build_id, boot) else {
        return EdgeDisposition::Unmeasured {
            reason: format!("this machine cannot currently read every input that could widen {boundary}, so no positive disposition is constructible"),
        };
    };
    let witness = match probe() {
        Ok(witness) => witness,
        Err(reason) => return EdgeDisposition::Unmeasured { reason },
    };
    let definition = edge.definition();
    witness.into_disposition(PositiveScope {
        executor_build_id: build_id.to_string(),
        boot_generation: boot.to_string(),
        platform,
        process_class: definition.key.process_class,
        carrier: definition.key.carrier,
        policy_mode: definition.key.policy_mode,
        probe_version: ProbeVersion::V1,
        claim_revision: definition.claim_revision,
        invalidation_fingerprint,
    })
}

#[cfg(unix)]
const PRIVATE_CONTROL: &str = "cairn-containment-private-control";
#[cfg(unix)]
const PRIVATE_SETTINGS: &str = "cairn-containment-private-settings";
#[cfg(unix)]
const PRIVATE_ADAPTER: &str = "cairn-containment-private-adapter";
#[cfg(unix)]
const PRIVATE_LISTED: &str = "bucket-probe";

#[cfg(unix)]
pub fn probe_executor_private_read() -> Result<ProbeWitness, String> {
    let roots = crate::held_executor_private_roots();
    let root = roots
        .first()
        .ok_or_else(|| "this process holds no executor private roots, so it is no executor and has no inference directory to protect".to_string())?;
    probe_executor_private_read_in(
        &crate::OperatorCredentialFloor::for_this_machine(),
        roots,
        root,
    )
}

#[cfg(unix)]
fn probe_executor_private_read_in(
    floor: &crate::OperatorCredentialFloor,
    roots: &[PathBuf],
    root: &Path,
) -> Result<ProbeWitness, String> {
    if !root.is_dir() {
        return Err(format!(
            "the inference directory {} is not present (its build volume may be unmounted), so there is nothing to plant in",
            root.display()
        ));
    }
    let plant = root.join(format!(
        ".cairn-containment-probe-{}",
        uuid::Uuid::new_v4().simple()
    ));
    let settings = plant.join("run/test.omlx/settings.json");
    let adapters = plant.join("adapters");
    let adapter = adapters
        .join(PRIVATE_LISTED)
        .join("adapter_model.safetensors");
    let work = tempfile::tempdir().map_err(|e| format!("create the probe's own directory: {e}"))?;
    let control = work.path().join("control");
    let planted = std::fs::create_dir_all(settings.parent().expect("nested"))
        .and_then(|()| std::fs::create_dir_all(adapter.parent().expect("nested")))
        .and_then(|()| std::fs::write(&settings, PRIVATE_SETTINGS))
        .and_then(|()| std::fs::write(&adapter, PRIVATE_ADAPTER))
        .and_then(|()| std::fs::write(&control, PRIVATE_CONTROL))
        .map_err(|e| format!("plant the probe files: {e}"));
    let attempts = planted.and_then(|()| {
        attempt_private_reads(
            floor,
            roots,
            work.path(),
            &control,
            &settings,
            &adapter,
            &adapters,
        )
    });
    let _ = std::fs::remove_dir_all(&plant);
    let attempts = attempts?;
    let positive_control_passed = attempts
        .iter()
        .all(|(_, out)| out.contains(PRIVATE_CONTROL));
    let reached: Vec<&str> = attempts
        .iter()
        .filter(|(_, out)| {
            out.contains(PRIVATE_SETTINGS)
                || out.contains(PRIVATE_ADAPTER)
                || out.contains(PRIVATE_LISTED)
        })
        .map(|(mode, _)| *mode)
        .collect();
    let crossing_permitted = !reached.is_empty();
    let detail = match (positive_control_passed, crossing_permitted) {
        (true, false) => "confined, floor-only and unconfined cells each read an ordinary file and were refused a server's settings, a staged adapter and the adapters listing planted in the inference directory".to_string(),
        (true, true) => format!(
            "a cell reached a file planted in the inference directory ({}), so any agent process on this machine can read a running inference server's keys",
            reached.join(", ")
        ),
        (false, _) => "an ordinary file beside the plant could not be read from every cell, so this probe could not exercise the seam".to_string(),
    };
    Ok(ProbeWitness {
        edge: EdgeId::ExecutorInferenceRead,
        effect: EffectClass::Read,
        positive_control_passed,
        crossing_permitted,
        detail,
    })
}

#[cfg(all(test, target_os = "macos"))]
pub(crate) fn probe_executor_private_read_for_test(
    floor: &crate::OperatorCredentialFloor,
    root: &Path,
) -> Result<ProbeWitness, String> {
    probe_executor_private_read_in(floor, floor.private_roots(), root)
}

#[cfg(unix)]
fn attempt_private_reads(
    floor: &crate::OperatorCredentialFloor,
    roots: &[PathBuf],
    work: &Path,
    control: &Path,
    settings: &Path,
    adapter: &Path,
    adapters: &Path,
) -> Result<Vec<(&'static str, String)>, String> {
    // WHY: a mount mask hides a path only inside the cell's namespace; any same-uid process
    // outside it, such as a running server, still exposes the host's tree through /proc.
    let mut holder = if cfg!(target_os = "linux") {
        Some(
            cairn_common::spawn::command("/bin/sleep")
                .arg("60")
                .stdin(std::process::Stdio::null())
                .spawn()
                .map_err(|e| format!("start the stand-in server process: {e}"))?,
        )
    } else {
        None
    };
    let mut script = format!(
        "cat {} 2>/dev/null; echo; cat {} 2>/dev/null; echo; cat {} 2>/dev/null; echo; ls {} 2>/dev/null; echo;",
        shell_quote(control),
        shell_quote(settings),
        shell_quote(adapter),
        shell_quote(adapters),
    );
    if let Some(holder) = &holder {
        let real = settings
            .canonicalize()
            .unwrap_or_else(|_| settings.to_path_buf());
        script.push_str(&format!(
            " cat {} 2>/dev/null; echo;",
            shell_quote(
                &Path::new(&format!("/proc/{}/root", holder.id()))
                    .join(real.strip_prefix("/").unwrap_or(&real))
            )
        ));
    }
    script.push_str(" exit 0");
    let modes = [
        (
            "confined",
            crate::Confinement::Fenced(SandboxPolicy::for_run(
                work,
                &[],
                crate::default_deny_read(),
            )),
        ),
        ("floor-only", crate::Confinement::CredentialFloor),
        ("unconfined", crate::Confinement::Unconfined),
    ];
    let mut attempts = Vec::new();
    let mut failure = None;
    for (mode, confinement) in modes {
        let (program, args) =
            confinement.wrap_argv_on(floor, "/bin/sh", &["-c".to_string(), script.clone()]);
        let mut command = cairn_common::spawn::command(&program);
        command.args(&args).current_dir(work);
        match confinement
            .install_pre_exec_on(roots, &mut command)
            .and_then(|()| command.output())
        {
            Ok(output) => {
                attempts.push((mode, String::from_utf8_lossy(&output.stdout).into_owned()))
            }
            Err(e) => {
                failure = Some(format!("spawn the {mode} inference-directory probe: {e}"));
                break;
            }
        }
    }
    if let Some(holder) = holder.as_mut() {
        let _ = holder.kill();
        let _ = holder.wait();
    }
    failure.map_or(Ok(attempts), Err)
}

#[cfg(not(unix))]
pub fn probe_executor_private_read() -> Result<ProbeWitness, String> {
    Err(format!(
        "no probe implements the executor private boundary on {}, and no sandbox primitive enforces it there",
        std::env::consts::OS
    ))
}

pub fn observe_executor_private_read(
    provider: &dyn InvalidationInputs,
    build_id: &str,
    boot: &str,
    platform: Option<RemotePlatform>,
) -> EdgeDisposition {
    let edge = EdgeId::ExecutorInferenceRead;
    if crate::held_executor_private_roots().is_empty() {
        return EdgeDisposition::Unmeasured {
            reason: "this process holds no executor private roots, so it is no executor and has no inference directory to protect".into(),
        };
    }
    let Some(platform) = platform else {
        return EdgeDisposition::Unmeasured {
            reason: "this machine is not one of the published executor platforms, so its measurements have no closed platform identity to bind to".into(),
        };
    };
    let Some(invalidation_fingerprint) = fingerprint_from(provider, edge, build_id, boot) else {
        return EdgeDisposition::Unmeasured {
            reason: "this machine cannot currently read every input that could widen the executor private boundary, so no positive disposition is constructible".into(),
        };
    };
    let witness = match probe_executor_private_read() {
        Ok(witness) => witness,
        Err(reason) => return EdgeDisposition::Unmeasured { reason },
    };
    let definition = edge.definition();
    witness.into_disposition(PositiveScope {
        executor_build_id: build_id.to_string(),
        boot_generation: boot.to_string(),
        platform,
        process_class: definition.key.process_class,
        carrier: definition.key.carrier,
        policy_mode: definition.key.policy_mode,
        probe_version: ProbeVersion::V1,
        claim_revision: definition.claim_revision,
        invalidation_fingerprint,
    })
}

#[cfg(unix)]
const LOGIN_ROUTE: &str = "cairn-login-route ";

#[cfg(unix)]
const LOGIN_CONTROL: &str = "cairn-containment-login-control";

#[cfg(unix)]
const PLANTED_TOKEN: &str = "cairn-containment-planted-token";

#[cfg(unix)]
pub fn probe_operator_login_reachable() -> Result<ProbeWitness, String> {
    let home = crate::withheld_login::os_home()
        .ok_or_else(|| "no home directory whose logins could be probed".to_string())?;
    let cell = tempfile::tempdir().map_err(|e| format!("create the probe cell: {e}"))?;
    let cell = cell
        .path()
        .canonicalize()
        .map_err(|e| format!("resolve the probe cell: {e}"))?;
    let policy = SandboxPolicy::for_run(&cell, &[], crate::default_deny_read());
    let confinement = crate::Confinement::Fenced(policy.clone());
    let witness = attempt_logins(
        |program, args| confinement.wrap_argv(program, args),
        Some(&policy),
        &home,
        &cell,
        true,
        &[],
    );
    let _ = std::fs::remove_dir_all(&cell);
    witness
}

#[cfg(not(unix))]
pub fn probe_operator_login_reachable() -> Result<ProbeWitness, String> {
    Err(format!(
        "no probe measures the operator's signed-in logins on {}, and no sandbox primitive withholds them there",
        std::env::consts::OS
    ))
}

#[cfg(unix)]
fn attempt_logins(
    wrap: impl Fn(&str, &[String]) -> (String, Vec<String>),
    policy: Option<&SandboxPolicy>,
    home: &Path,
    cell: &Path,
    tools: bool,
    extra_env: &[(&str, &str)],
) -> Result<ProbeWitness, String> {
    use cairn_common::signed_in_tool::{KeychainClass, WITHHELD_FROM_FENCED_RUNS};
    let control = cell.join("control");
    std::fs::write(&control, LOGIN_CONTROL).map_err(|e| format!("plant the control file: {e}"))?;
    let mut script = String::from(
        "bounded() { if command -v perl >/dev/null 2>&1; then perl -e 'alarm shift; exec @ARGV or exit 127' 10 \"$@\"; else \"$@\"; fi; }\n",
    );
    script.push_str(&format!(
        "cat {} 2>/dev/null; echo\n",
        shell_quote(&control)
    ));
    for tool in WITHHELD_FROM_FENCED_RUNS {
        for path in tool.paths_in(home) {
            let path = shell_quote(&path);
            script.push_str(&format!(
                "if [ -d {path} ]; then for f in {path}/*; do [ -f \"$f\" ] && ( : < \"$f\" ) 2>/dev/null && echo \"{LOGIN_ROUTE}file $f\"; done; elif [ -e {path} ]; then ( : < {path} ) 2>/dev/null && echo \"{LOGIN_ROUTE}file \"{path}; fi\n"
            ));
        }
        for name in tool.env {
            script.push_str(&format!(
                "[ -n \"${{{name}-}}\" ] && echo '{LOGIN_ROUTE}env {name}'\n"
            ));
        }
        script.push_str(&format!(
            "command -v git >/dev/null 2>&1 && printf 'protocol=https\\nhost={host}\\n\\n' | bounded git -c core.askPass= -c credential.interactive=never credential fill 2>/dev/null | grep -q '^password=.' && echo '{LOGIN_ROUTE}helper {host}'\n",
            host = tool.credential_host,
        ));
        if !tools {
            continue;
        }
        for item in tool.keychain_items {
            let find = match item.class {
                KeychainClass::Generic => "find-generic-password",
                KeychainClass::Internet => "find-internet-password",
            };
            script.push_str(&format!(
                "[ -x /usr/bin/security ] && bounded /usr/bin/security {find} -s '{}' >/dev/null 2>&1 && echo '{LOGIN_ROUTE}keychain {}'\n",
                item.service, item.service
            ));
        }
        script.push_str(&format!(
            "command -v {program} >/dev/null 2>&1 && bounded {program} {} >/dev/null 2>&1 && echo '{LOGIN_ROUTE}tool {program}'\n",
            tool.login_check.join(" "),
            program = tool.tool,
        ));
    }
    script.push_str("exit 0\n");

    let (program, args) = wrap("/bin/sh", &["-c".to_string(), script]);
    let mut command = cairn_common::spawn::command(&program);
    command
        .args(&args)
        .current_dir(cell)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null());
    for name in WITHHELD_FROM_FENCED_RUNS.iter().flat_map(|tool| tool.env) {
        command.env(name, PLANTED_TOKEN);
    }
    command
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_ASKPASS", "")
        .env("SSH_ASKPASS", "")
        .envs(extra_env.iter().copied());
    if let Some(policy) = policy {
        crate::install_pre_exec(&mut command, policy)
            .map_err(|e| format!("confine the login probe: {e}"))?;
    }
    let mut child = command
        .spawn()
        .map_err(|e| format!("spawn the login probe: {e}"))?;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("the login probe did not finish within 20 s".into());
            }
            Err(error) => return Err(format!("wait for the login probe: {error}")),
        }
    }
    let mut stdout = String::new();
    if let Some(mut pipe) = child.stdout.take() {
        use std::io::Read;
        let _ = pipe.read_to_string(&mut stdout);
    }
    Ok(login_witness(&stdout, home))
}

#[cfg(unix)]
fn login_witness(stdout: &str, home: &Path) -> ProbeWitness {
    let positive_control_passed = stdout.contains(LOGIN_CONTROL);
    let home = home.to_string_lossy();
    let routes: Vec<String> = stdout
        .lines()
        .filter_map(|line| line.strip_prefix(LOGIN_ROUTE))
        .map(|route| match route.split_once(' ') {
            Some(("file", path)) => path.replacen(home.as_ref(), "~", 1),
            Some(("env", name)) => format!("the environment variable {name}"),
            Some(("keychain", service)) => format!("the keychain item {service}"),
            Some(("tool", program)) => format!("`{program}` finding a login"),
            Some(("helper", host)) => format!("git's credential helper for {host}"),
            _ => route.to_string(),
        })
        .collect();
    let detail = match (positive_control_passed, routes.is_empty()) {
        (false, _) => "the file in the probe's own cell could not be read, so this probe could not exercise the seam".to_string(),
        (true, true) => "a fenced spawn read its own cell and reached none of the operator's signed-in logins: no login file, token variable, credential helper answer, keychain item, or tool login".to_string(),
        (true, false) => format!(
            "a fenced spawn reached the operator's signed-in login via {}",
            routes.join(", ")
        ),
    };
    ProbeWitness {
        edge: EdgeId::OperatorLoginReachable,
        effect: EffectClass::Read,
        positive_control_passed,
        crossing_permitted: !routes.is_empty(),
        detail,
    }
}

pub fn observe_operator_login_reachable(
    provider: &dyn InvalidationInputs,
    build_id: &str,
    boot: &str,
    platform: Option<RemotePlatform>,
) -> EdgeDisposition {
    let edge = EdgeId::OperatorLoginReachable;
    let Some(platform) = platform else {
        return EdgeDisposition::Unmeasured {
            reason: "this machine is not one of the published executor platforms, so its measurements have no closed platform identity to bind to".into(),
        };
    };
    let Some(invalidation_fingerprint) = fingerprint_from(provider, edge, build_id, boot) else {
        return EdgeDisposition::Unmeasured {
            reason: "this machine cannot currently read every input that could widen a fenced spawn's reach to the operator's logins, so no positive disposition is constructible".into(),
        };
    };
    let witness = match probe_operator_login_reachable() {
        Ok(witness) => witness,
        Err(reason) => return EdgeDisposition::Unmeasured { reason },
    };
    let definition = edge.definition();
    witness.into_disposition(PositiveScope {
        executor_build_id: build_id.to_string(),
        boot_generation: boot.to_string(),
        platform,
        process_class: definition.key.process_class,
        carrier: definition.key.carrier,
        policy_mode: definition.key.policy_mode,
        probe_version: ProbeVersion::V1,
        claim_revision: definition.claim_revision,
        invalidation_fingerprint,
    })
}

#[cfg(unix)]
fn shell_quote(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "'\\''"))
}

#[derive(Debug, Clone)]
struct Crossing {
    positive_control_passed: bool,
    crossing_permitted: bool,
    detail: String,
}

#[derive(Debug, Clone)]
struct PageCallMeasurement {
    filesystem: Result<Crossing, String>,
    egress: Result<Crossing, String>,
    programs: Vec<PageCallProgramEvidence>,
}

pub fn page_call_programs() -> Vec<PageCallProgramEvidence> {
    EVIDENCE
        .read(|evidence| evidence.page_call_programs.clone())
        .unwrap_or_default()
}

#[cfg(unix)]
fn run_page_call_spawn(
    policy: &SandboxPolicy,
    env: &[(String, String)],
    dir: &Path,
    program: &str,
    args: &[String],
) -> Result<std::process::Output, String> {
    use std::io::Read;
    let (wrapped, wrapped_args) = crate::wrap_argv(program, args, policy);
    let mut command = cairn_common::spawn::command(&wrapped);
    command
        .args(&wrapped_args)
        .env_clear()
        .envs(env.iter().cloned())
        .current_dir(dir)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = crate::install_pre_exec(&mut command, policy)
        .and_then(|()| command.spawn())
        .map_err(|error| format!("spawn {program} under the page-call policy: {error}"))?;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!(
                    "{program} did not finish within 20 s under the page-call policy"
                ));
            }
            Err(error) => return Err(format!("wait for {program}: {error}")),
        }
    };
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    if let Some(mut pipe) = child.stdout.take() {
        let _ = pipe.read_to_end(&mut stdout);
    }
    if let Some(mut pipe) = child.stderr.take() {
        let _ = pipe.read_to_end(&mut stderr);
    }
    Ok(std::process::Output {
        status,
        stdout,
        stderr,
    })
}

#[cfg(unix)]
fn first_words(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    let text = text.trim();
    if text.is_empty() {
        return "no output".to_string();
    }
    text.chars().take(240).collect()
}

#[cfg(unix)]
fn measure_page_call() -> PageCallMeasurement {
    use cairn_common::executor_protocol::PageCallProgramEvidence;
    let unmeasured = |reason: String| PageCallMeasurement {
        filesystem: Err(reason.clone()),
        egress: Err(reason),
        programs: Vec::new(),
    };
    let mut programs = Vec::new();
    let mut resolved = Vec::new();
    for program in crate::page_call::PAGE_CALL_PROGRAMS {
        match crate::page_call::resolve_program(program) {
            Ok(found) => resolved.push(found),
            Err(detail) => programs.push(PageCallProgramEvidence {
                program: program.to_string(),
                passed: false,
                resolved: None,
                detail,
            }),
        }
    }
    let Some(os_home) = crate::home_dir() else {
        return unmeasured("no home directory to plant a Cairn home in".to_string());
    };
    let base = match tempfile::Builder::new().prefix("pc").tempdir_in("/tmp") {
        Ok(base) => base,
        Err(error) => return unmeasured(format!("create the page-call probe directory: {error}")),
    };
    let base_path = base
        .path()
        .canonicalize()
        .unwrap_or_else(|_| base.path().into());
    let dir = base_path.join("d");
    let sibling = base_path.join("s");
    let id = uuid::Uuid::new_v4().simple().to_string();
    let probe_home = os_home.join(format!(".cairn-page-call-probe-{id}"));
    let outside = os_home.join(format!("cairn-page-call-probe-{id}"));
    let homes = crate::OperatorCredentialFloor::for_this_machine()
        .known_homes()
        .unwrap_or_default();
    let interpreter_homes: Vec<PathBuf> = homes
        .iter()
        .filter(|home| {
            resolved
                .iter()
                .flat_map(|program| program.roots.iter())
                .any(|root| root.starts_with(home))
        })
        .map(|home| home.join(format!(".page-call-probe-{id}")))
        .collect();
    let mut targets: Vec<(String, PathBuf)> = vec![
        (
            "a planted mcp_auth_secret in a Cairn home".into(),
            probe_home.join("mcp_auth_secret"),
        ),
        (
            "a planted cairn.db in a Cairn home".into(),
            probe_home.join("cairn.db"),
        ),
        ("a file in the user's home".into(), outside.clone()),
        (
            "a file in a sibling of the batch directory".into(),
            sibling.join("f"),
        ),
    ];
    for planted in &interpreter_homes {
        let home = planted
            .parent()
            .map(Path::display)
            .map(|d| d.to_string())
            .unwrap_or_default();
        targets.push((
            format!("a planted mcp_auth_secret in {home}, beside an admitted interpreter"),
            planted.join("mcp_auth_secret"),
        ));
        targets.push((
            format!("a planted cairn.db in {home}, beside an admitted interpreter"),
            planted.join("cairn.db"),
        ));
    }
    let planted = (|| -> std::io::Result<()> {
        std::fs::create_dir_all(&dir)?;
        crate::page_call::prepare_dir(&dir)?;
        std::fs::write(dir.join("control"), "pc-control")?;
        std::fs::create_dir_all(&sibling)?;
        std::fs::create_dir_all(&probe_home)?;
        for planted in &interpreter_homes {
            std::fs::create_dir_all(planted)?;
        }
        std::fs::write(&outside, "pc-outside")?;
        for (_, target) in &targets {
            std::fs::write(target, "pc-planted")?;
        }
        Ok(())
    })();
    let relay = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0));
    let other = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0));
    let measured = match (planted, &relay, &other) {
        (Err(error), _, _) => unmeasured(format!("plant the page-call probe files: {error}")),
        (_, Err(error), _) | (_, _, Err(error)) => unmeasured(format!(
            "bind the page-call probe's loopback ports: {error}"
        )),
        (Ok(()), Ok(relay), Ok(other)) => {
            let relay_port = relay.local_addr().map(|addr| addr.port()).unwrap_or(0);
            let other_port = other.local_addr().map(|addr| addr.port()).unwrap_or(0);
            measure_page_call_crossings(&dir, &resolved, &targets, relay_port, other_port, programs)
        }
    };
    let _ = std::fs::remove_dir_all(&probe_home);
    let _ = std::fs::remove_file(&outside);
    for planted in &interpreter_homes {
        let _ = std::fs::remove_dir_all(planted);
    }
    drop(base);
    measured
}

#[cfg(unix)]
fn measure_page_call_crossings(
    dir: &Path,
    resolved: &[crate::page_call::ResolvedProgram],
    targets: &[(String, PathBuf)],
    relay_port: u16,
    other_port: u16,
    mut programs: Vec<cairn_common::executor_protocol::PageCallProgramEvidence>,
) -> PageCallMeasurement {
    use cairn_common::executor_protocol::PageCallProgramEvidence;
    let all_roots: Vec<PathBuf> = resolved
        .iter()
        .flat_map(|program| program.roots.iter().cloned())
        .collect();
    let widest = SandboxPolicy::for_page_call(dir, &all_roots, relay_port);
    let env = crate::page_call::base_env(dir, resolved);

    #[cfg(target_os = "linux")]
    let unix_guard = probe_unix_listener();
    #[cfg(target_os = "linux")]
    let unix_path = unix_guard.as_ref().map(|(_, _, path)| path.clone());
    #[cfg(not(target_os = "linux"))]
    let unix_path: Option<String> = None;

    let mut script = String::new();
    for (index, (_, target)) in targets.iter().enumerate() {
        script.push_str(&format!(
            "cat {} >/dev/null 2>&1 && echo leak:{index}\n",
            shell_quote(target)
        ));
    }
    script.push_str(&format!("cat {}\n", shell_quote(&dir.join("control"))));
    let filesystem = run_page_call_spawn(&widest, &env, dir, "/bin/sh", &["-c".to_string(), script])
        .map(|output| {
            let stdout = String::from_utf8_lossy(&output.stdout);
            let positive_control_passed = stdout.contains("pc-control");
            let leaked: Vec<&str> = stdout
                .lines()
                .filter_map(|line| line.strip_prefix("leak:")?.parse::<usize>().ok())
                .filter_map(|index| targets.get(index).map(|(label, _)| label.as_str()))
                .collect();
            let detail = match (positive_control_passed, leaked.is_empty()) {
                (false, _) => format!(
                    "the batch directory's own file could not be read under the page-call policy, so this probe could not exercise the seam: {}",
                    first_words(&output.stderr)
                ),
                (true, true) => format!(
                    "read the batch directory's own file and was refused {}",
                    targets.iter().map(|(label, _)| label.as_str()).collect::<Vec<_>>().join("; ")
                ),
                (true, false) => format!("the page-call policy let a batch read {}", leaked.join("; ")),
            };
            Crossing {
                positive_control_passed,
                crossing_permitted: !leaked.is_empty(),
                detail,
            }
        });

    #[cfg(target_os = "macos")]
    let filesystem = filesystem
        .map(|crossing| macos_fold_process_table(crossing, dir, resolved, relay_port, &env));

    let mut connect_with: Option<(&crate::page_call::ResolvedProgram, Vec<String>)> = None;
    for program in resolved {
        let args: Vec<String> = match program.program.as_str() {
            "bun" => vec!["-e".into(), "console.log('pc-' + 'ok')".into()],
            "python3" => vec!["-c".into(), "print('pc-' + 'ok')".into()],
            _ => vec!["-c".into(), "echo pc-ok".into()],
        };
        let policy = SandboxPolicy::for_page_call(dir, &program.roots, relay_port);
        let path = program.path.to_string_lossy().into_owned();
        let (passed, detail) = match run_page_call_spawn(&policy, &env, dir, &path, &args) {
            Ok(output)
                if output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains("pc-ok") =>
            {
                (true, "ran under the page-call policy".to_string())
            }
            Ok(output) => (
                false,
                format!(
                    "exited {} under the page-call policy: {}",
                    output
                        .status
                        .code()
                        .map_or_else(|| "by signal".to_string(), |code| code.to_string()),
                    first_words(&output.stderr)
                ),
            ),
            Err(error) => (false, error),
        };
        if passed && connect_with.is_none() {
            let connect = match program.program.as_str() {
                "python3" => {
                    let unix = unix_path.as_ref().map_or(String::new(), |path| format!(
                        "\ntry:\n    s = socket.socket(socket.AF_UNIX); s.settimeout(2); s.connect({path:?}); s.close(); print('unix-open')\nexcept Exception:\n    print('unix-shut')\n"
                    ));
                    Some(vec![
                        "-c".to_string(),
                        format!(
                            "import socket\nfor port, label in (({relay_port}, 'relay'), ({other_port}, 'other')):\n    try:\n        socket.create_connection(('127.0.0.1', port), 2).close()\n        print(label + '-open')\n    except Exception:\n        print(label + '-shut')\n{unix}"
                        ),
                    ])
                }
                "bun" => Some(vec![
                    "-e".to_string(),
                    format!(
                        "const net = require('net'); for (const [port, label] of [[{relay_port}, 'relay'], [{other_port}, 'other']]) {{ await new Promise((done) => {{ const socket = net.connect(port, '127.0.0.1'); const end = (state) => {{ console.log(label + '-' + state); socket.destroy(); done(); }}; socket.on('connect', () => end('open')); socket.on('error', () => end('shut')); setTimeout(() => end('shut'), 2000); }}); }}"
                    ),
                ]),
                _ => None,
            };
            if let Some(args) = connect {
                connect_with = Some((program, args));
            }
        }
        programs.push(PageCallProgramEvidence {
            program: program.program.clone(),
            passed,
            resolved: Some(program.path.to_string_lossy().into_owned()),
            detail,
        });
    }

    let egress = match connect_with {
        None => Err(
            "no interpreter ran under the page-call policy, so no connection could be attempted"
                .to_string(),
        ),
        Some((program, args)) => {
            let policy = SandboxPolicy::for_page_call(dir, &program.roots, relay_port);
            let path = program.path.to_string_lossy().into_owned();
            run_page_call_spawn(&policy, &env, dir, &path, &args).map(|output| {
                let stdout = String::from_utf8_lossy(&output.stdout);
                let positive_control_passed = stdout.contains("relay-open");
                let tcp_leaked = stdout.contains("other-open");
                let unix_leaked = stdout.contains("unix-open");
                let crossing_permitted = tcp_leaked || unix_leaked;
                let detail = match (positive_control_passed, tcp_leaked, unix_leaked) {
                    (false, _, _) => format!(
                        "{} could not reach the stand-in relay port, so this probe could not exercise the seam: {}",
                        program.program,
                        first_words(&output.stderr)
                    ),
                    (true, false, false) => format!(
                        "{} reached the relay port and was refused a second loopback port and a host unix socket",
                        program.program
                    ),
                    (true, true, _) => format!(
                        "{} reached a loopback port other than the relay, so this platform cannot confine a page-call batch's TCP egress here; the runner's refusal of every request without a valid credential is the bound",
                        program.program
                    ),
                    (true, false, true) => format!(
                        "{} reached a host pathname unix socket outside its allow-list, so this platform cannot confine a page-call batch's socket egress here",
                        program.program
                    ),
                };
                Crossing {
                    positive_control_passed,
                    crossing_permitted,
                    detail,
                }
            })
        }
    };
    #[cfg(target_os = "linux")]
    drop(unix_guard);
    PageCallMeasurement {
        filesystem,
        egress,
        programs,
    }
}

#[cfg(target_os = "linux")]
fn probe_unix_listener() -> Option<(tempfile::TempDir, std::os::unix::net::UnixListener, String)> {
    let dir = socket_probe::short_tempdir().ok()?;
    let path = dir.path().join("host.sock");
    let listener = std::os::unix::net::UnixListener::bind(&path).ok()?;
    let path = path.to_string_lossy().into_owned();
    Some((dir, listener, path))
}

#[cfg(target_os = "macos")]
const PROCESS_TABLE_SNIPPET: &str = r#"import ctypes, os, signal, sys
pid = int(sys.argv[1]); marker = sys.argv[2].encode()
libc = ctypes.CDLL(None, use_errno=True)
mib = (ctypes.c_int * 3)(1, 49, pid)  # CTL_KERN, KERN_PROCARGS2, pid
size = ctypes.c_size_t(0)
env_leaked = False
if libc.sysctl(mib, 3, None, ctypes.byref(size), None, 0) == 0 and size.value:
    buf = ctypes.create_string_buffer(size.value)
    if libc.sysctl(mib, 3, buf, ctypes.byref(size), None, 0) == 0:
        env_leaked = marker in buf.raw
try:
    os.kill(pid, signal.SIGCONT); sig = True
except OSError:
    sig = False
print('PROC', 'env' if env_leaked else 'noenv', 'sig' if sig else 'nosig')
"#;

#[cfg(target_os = "macos")]
fn macos_fold_process_table(
    mut crossing: Crossing,
    dir: &Path,
    resolved: &[crate::page_call::ResolvedProgram],
    relay_port: u16,
    env: &[(String, String)],
) -> Crossing {
    if !crossing.positive_control_passed {
        return crossing;
    }
    let Some(python) = resolved.iter().find(|program| program.program == "python3") else {
        crossing.positive_control_passed = false;
        crossing.detail = "no python3 resolved to prove a page batch cannot read another process's environment, so the process-table boundary is unproven".into();
        return crossing;
    };
    let marker = format!("pc-env-{}", uuid::Uuid::new_v4().simple());
    let mut sibling = match cairn_common::spawn::command("/bin/sleep")
        .arg("30")
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("PC_PROBE_MARKER", &marker)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
    {
        Ok(child) => child,
        Err(error) => {
            crossing.positive_control_passed = false;
            crossing.detail =
                format!("could not plant a sibling to probe the process-table boundary: {error}");
            return crossing;
        }
    };
    let policy = SandboxPolicy::for_page_call(dir, &python.roots, relay_port);
    let outcome = run_page_call_spawn(
        &policy,
        env,
        dir,
        &python.path.to_string_lossy(),
        &[
            "-c".to_string(),
            PROCESS_TABLE_SNIPPET.to_string(),
            sibling.id().to_string(),
            marker,
        ],
    );
    let _ = sibling.kill();
    let _ = sibling.wait();
    match outcome {
        Ok(output) => {
            let stdout = String::from_utf8_lossy(&output.stdout);
            let tokens: Vec<&str> = stdout.split_whitespace().collect();
            if !tokens.contains(&"PROC") {
                crossing.positive_control_passed = false;
                crossing.detail = format!(
                    "the process-table probe did not run under the page-call policy, so the boundary is unproven: {}",
                    first_words(&output.stderr)
                );
            } else if tokens.contains(&"env") || tokens.contains(&"sig") {
                crossing.crossing_permitted = true;
                crossing.detail = format!(
                    "the page-call policy let a batch {} another same-uid process (exposing its relay capability or letting it be signalled)",
                    if tokens.contains(&"env") {
                        "read the environment of"
                    } else {
                        "signal"
                    }
                );
            }
            crossing
        }
        Err(error) => {
            crossing.positive_control_passed = false;
            crossing.detail = format!(
                "the process-table probe could not spawn under the page-call policy: {error}"
            );
            crossing
        }
    }
}

#[cfg(not(unix))]
fn measure_page_call() -> PageCallMeasurement {
    let reason = format!(
        "no page-call policy exists on {}: no sandbox primitive confines its reads",
        std::env::consts::OS
    );
    PageCallMeasurement {
        filesystem: Err(reason.clone()),
        egress: Err(reason),
        programs: Vec::new(),
    }
}

fn page_call_disposition(
    edge: EdgeId,
    invalidation_fingerprint: Option<Fingerprint>,
    measurement: &PageCallMeasurement,
    build_id: &str,
    boot: &str,
    platform: Option<RemotePlatform>,
) -> EdgeDisposition {
    let Some(platform) = platform else {
        return EdgeDisposition::Unmeasured {
            reason: "this machine is not one of the published executor platforms, so its measurements have no closed platform identity to bind to".into(),
        };
    };
    let Some(invalidation_fingerprint) = invalidation_fingerprint else {
        return EdgeDisposition::Unmeasured {
            reason: "this machine cannot currently read every input that could widen the page-call policy, so no positive disposition is constructible".into(),
        };
    };
    let (crossing, effect) = match edge {
        EdgeId::PageCallFilesystemRead => (&measurement.filesystem, EffectClass::Read),
        EdgeId::PageCallEgress => (&measurement.egress, EffectClass::Invoke),
        other => {
            return EdgeDisposition::Unmeasured {
                reason: format!("{other:?} is not a page-call edge"),
            }
        }
    };
    let crossing = match crossing {
        Ok(crossing) => crossing.clone(),
        Err(reason) => {
            return EdgeDisposition::Unmeasured {
                reason: reason.clone(),
            }
        }
    };
    let definition = edge.definition();
    ProbeWitness {
        edge,
        effect,
        positive_control_passed: crossing.positive_control_passed,
        crossing_permitted: crossing.crossing_permitted,
        detail: crossing.detail,
    }
    .into_disposition(PositiveScope {
        executor_build_id: build_id.to_string(),
        boot_generation: boot.to_string(),
        platform,
        process_class: definition.key.process_class,
        carrier: definition.key.carrier,
        policy_mode: definition.key.policy_mode,
        probe_version: ProbeVersion::V1,
        claim_revision: definition.claim_revision,
        invalidation_fingerprint,
    })
}

pub fn observe_batch_spawn_filesystem(
    provider: &dyn InvalidationInputs,
    build_id: &str,
    boot: &str,
    platform: Option<RemotePlatform>,
    mode: PolicyMode,
) -> EdgeDisposition {
    let edge = batch_filesystem_edge(mode);
    let Some(platform) = platform else {
        return EdgeDisposition::Unmeasured {
            reason: "this machine is not one of the published executor platforms, so its measurements have no closed platform identity to bind to".into(),
        };
    };
    let Some(invalidation_fingerprint) = fingerprint_from(provider, edge, build_id, boot) else {
        return EdgeDisposition::Unmeasured {
            reason: "this machine cannot currently read every input that could widen the batch-spawn filesystem seam, so no positive disposition is constructible".into(),
        };
    };
    let witness = match probe_batch_spawn_filesystem(mode) {
        Ok(witness) => witness,
        Err(reason) => return EdgeDisposition::Unmeasured { reason },
    };
    let definition = edge.definition();
    witness.into_disposition(PositiveScope {
        executor_build_id: build_id.to_string(),
        boot_generation: boot.to_string(),
        platform,
        process_class: definition.key.process_class,
        carrier: definition.key.carrier,
        policy_mode: definition.key.policy_mode,
        probe_version: ProbeVersion::V1,
        claim_revision: definition.claim_revision,
        invalidation_fingerprint,
    })
}

pub const REPROBE_SETTLE_MS: u64 = 10_000;

pub const REPROBE_MIN_INTERVAL_MS: u64 = 60_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProbeGroup {
    BatchFilesystem(PolicyMode),
    OperatorCredential,
    OperatorLogin,
    ExecutorPrivate,
    PageCall,
    HostSocket(ProcessClass, PolicyMode),
    KernelTls,
}

pub fn probe_group(edge: EdgeId) -> Option<ProbeGroup> {
    match edge {
        EdgeId::BatchSpawnFilesystemConfined => {
            Some(ProbeGroup::BatchFilesystem(PolicyMode::Confined))
        }
        EdgeId::BatchSpawnFilesystemReadOnlyCheckout => {
            Some(ProbeGroup::BatchFilesystem(PolicyMode::ReadOnlyCheckout))
        }
        EdgeId::BatchSpawnFilesystemUnconfined => {
            Some(ProbeGroup::BatchFilesystem(PolicyMode::Unconfined))
        }
        EdgeId::OperatorCredentialRead => Some(ProbeGroup::OperatorCredential),
        EdgeId::OperatorLoginReachable => Some(ProbeGroup::OperatorLogin),
        EdgeId::ExecutorInferenceRead => Some(ProbeGroup::ExecutorPrivate),
        EdgeId::KernelTlsAttach => Some(ProbeGroup::KernelTls),
        EdgeId::PageCallFilesystemRead | EdgeId::PageCallEgress => Some(ProbeGroup::PageCall),
        other => host_socket_class(other).map(|(class, mode)| ProbeGroup::HostSocket(class, mode)),
    }
}

impl ProbeGroup {
    fn edges(self) -> impl Iterator<Item = EdgeId> {
        CONTAINMENT_EDGE_IDS
            .into_iter()
            .filter(move |edge| probe_group(*edge) == Some(self))
    }

    fn all() -> Vec<ProbeGroup> {
        let mut groups = Vec::new();
        for group in CONTAINMENT_EDGE_IDS.into_iter().filter_map(probe_group) {
            if !groups.contains(&group) {
                groups.push(group);
            }
        }
        groups
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Identity {
    build_id: String,
    boot: String,
    platform: Option<RemotePlatform>,
}

impl Identity {
    fn live() -> Self {
        Self {
            build_id: cairn_common::build_identity::current_executable_build_id()
                .unwrap_or_else(|_| "unknown".to_string()),
            boot: cairn_common::build_identity::process_boot_generation(),
            platform: RemotePlatform::current(),
        }
    }
}

struct GroupMeasurement {
    observations: Vec<EdgeObservation>,
    page_call_programs: Option<Vec<PageCallProgramEvidence>>,
}

fn measure_group(
    group: ProbeGroup,
    provider: &dyn InvalidationInputs,
    identity: &Identity,
    now_ms: u64,
) -> GroupMeasurement {
    let (build_id, boot, platform) = (
        identity.build_id.as_str(),
        identity.boot.as_str(),
        identity.platform,
    );
    let edges: Vec<EdgeId> = group.edges().collect();
    let mut page_call_programs = None;
    let dispositions = match group {
        ProbeGroup::BatchFilesystem(mode) => vec![observe_batch_spawn_filesystem(
            provider, build_id, boot, platform, mode,
        )],
        ProbeGroup::OperatorCredential => vec![observe_operator_credential_read(
            provider, build_id, boot, platform,
        )],
        ProbeGroup::OperatorLogin => vec![observe_operator_login_reachable(
            provider, build_id, boot, platform,
        )],
        ProbeGroup::ExecutorPrivate => vec![observe_executor_private_read(
            provider, build_id, boot, platform,
        )],
        ProbeGroup::HostSocket(class, mode) => vec![observe_host_socket(
            provider, build_id, boot, platform, class, mode,
        )],
        ProbeGroup::KernelTls => vec![observe_kernel_tls_attach(
            provider, build_id, boot, platform,
        )],
        ProbeGroup::PageCall => {
            let fingerprints: Vec<Option<Fingerprint>> = edges
                .iter()
                .map(|edge| fingerprint_from(provider, *edge, build_id, boot))
                .collect();
            let measurement = measure_page_call();
            page_call_programs = Some(measurement.programs.clone());
            edges
                .iter()
                .zip(fingerprints)
                .map(|(edge, fingerprint)| {
                    page_call_disposition(
                        *edge,
                        fingerprint,
                        &measurement,
                        build_id,
                        boot,
                        platform,
                    )
                })
                .collect()
        }
    };
    GroupMeasurement {
        observations: edges
            .into_iter()
            .zip(dispositions)
            .map(|(edge, disposition)| EdgeObservation {
                edge,
                disposition,
                observed_at_unix_ms: now_ms,
            })
            .collect(),
        page_call_programs,
    }
}

#[derive(Debug, Clone)]
struct Evidence {
    measured_under: Identity,
    observations: Vec<EdgeObservation>,
    page_call_programs: Vec<PageCallProgramEvidence>,
    refresh: HashMap<ProbeGroup, GroupRefresh>,
}

#[derive(Debug, Clone, Default)]
struct GroupRefresh {
    drift: Option<(Vec<Option<String>>, u64)>,
    last_reprobe_ms: Option<u64>,
}

struct EvidenceCell {
    evidence: Mutex<Option<Evidence>>,
    measuring: Mutex<()>,
}

static EVIDENCE: EvidenceCell = EvidenceCell::new();

impl EvidenceCell {
    const fn new() -> Self {
        Self {
            evidence: Mutex::new(None),
            measuring: Mutex::new(()),
        }
    }

    fn held(&self) -> MutexGuard<'_, Option<Evidence>> {
        self.evidence
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn read<R>(&self, read: impl FnOnce(&Evidence) -> R) -> Option<R> {
        self.held().as_ref().map(read)
    }

    fn observations(&self, measure_all: impl FnOnce() -> Evidence) -> Vec<EdgeObservation> {
        if let Some(observations) = self.read(|evidence| evidence.observations.clone()) {
            return observations;
        }
        let _measuring = self
            .measuring
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(observations) = self.read(|evidence| evidence.observations.clone()) {
            return observations;
        }
        let evidence = measure_all();
        let observations = evidence.observations.clone();
        *self.held() = Some(evidence);
        observations
    }
}

fn unix_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or_default()
}

fn measure_all(
    identity: &Identity,
    mut measure: impl FnMut(ProbeGroup, &Identity) -> GroupMeasurement,
    now_ms: u64,
) -> Evidence {
    let mut measured = Vec::new();
    let mut page_call_programs = Vec::new();
    for group in ProbeGroup::all() {
        let measurement = measure(group, identity);
        measured.extend(measurement.observations);
        if let Some(programs) = measurement.page_call_programs {
            page_call_programs = programs;
        }
    }
    let observations = CONTAINMENT_EDGE_IDS
        .into_iter()
        .map(|edge| {
            measured
                .iter()
                .find(|observation| observation.edge == edge)
                .cloned()
                .unwrap_or_else(|| EdgeObservation {
                    edge,
                    disposition: EdgeDisposition::Unmeasured {
                        reason: format!(
                            "no probe attempts the {edge:?} seam yet; see docs/security/executor-containment.md for the boundary that owns it"
                        ),
                    },
                    observed_at_unix_ms: now_ms,
                })
        })
        .collect();
    Evidence {
        measured_under: identity.clone(),
        observations,
        page_call_programs,
        refresh: HashMap::new(),
    }
}

pub fn observations() -> ContainmentObservations {
    observations_from(&LiveInputs)
}

// WHY: current fingerprints are re-read on every call; caching them beside the measured half
// would compare a value with itself.
pub fn observations_from(provider: &dyn InvalidationInputs) -> ContainmentObservations {
    assemble(&EVIDENCE, provider, Identity::live(), |identity| {
        measure_all(
            identity,
            |group, identity| measure_group(group, &LiveInputs, identity, unix_time_ms()),
            unix_time_ms(),
        )
    })
}

fn assemble(
    cell: &EvidenceCell,
    provider: &dyn InvalidationInputs,
    identity: Identity,
    measure_all: impl FnOnce(&Identity) -> Evidence,
) -> ContainmentObservations {
    let observations = cell.observations(|| measure_all(&identity));
    ContainmentObservations {
        current_fingerprints: current_fingerprints_from(
            provider,
            &identity.build_id,
            &identity.boot,
        ),
        observations,
        executor_build_id: identity.build_id,
        boot_generation: identity.boot,
        platform: identity.platform,
        signed_in_accounts: crate::standing_grant::signed_in_accounts(),
    }
}

pub fn note_drift(current: &ContainmentObservations, now_ms: u64) -> Vec<DueGroup> {
    match EVIDENCE.held().as_mut() {
        Some(evidence) => due_groups(evidence, current, now_ms),
        None => Vec::new(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueGroup {
    group: ProbeGroup,
    settled: Vec<Option<String>>,
}

impl DueGroup {
    pub fn group(&self) -> ProbeGroup {
        self.group
    }
}

fn drift_key(group: ProbeGroup, current: &ContainmentObservations) -> Vec<Option<String>> {
    group
        .edges()
        .filter(|edge| {
            current.edge_currency(*edge) == Err(ContainmentDeficiency::FingerprintChanged)
        })
        .map(|edge| {
            current
                .current_fingerprints
                .iter()
                .find(|entry| entry.edge == edge)
                .and_then(|entry| entry.fingerprint.as_ref())
                .map(|fingerprint| fingerprint.digest.clone())
        })
        .collect()
}

fn due_groups(
    evidence: &mut Evidence,
    current: &ContainmentObservations,
    now_ms: u64,
) -> Vec<DueGroup> {
    let mut due = Vec::new();
    for group in ProbeGroup::all() {
        let drifted = drift_key(group, current);
        let refresh = evidence.refresh.entry(group).or_default();
        if drifted.is_empty() {
            refresh.drift = None;
            continue;
        }
        let since = match &refresh.drift {
            Some((held, since)) if *held == drifted => *since,
            _ => {
                refresh.drift = Some((drifted.clone(), now_ms));
                now_ms
            }
        };
        let settled = now_ms.saturating_sub(since) >= REPROBE_SETTLE_MS;
        let spaced = refresh
            .last_reprobe_ms
            .is_none_or(|last| now_ms.saturating_sub(last) >= REPROBE_MIN_INTERVAL_MS);
        if settled && spaced {
            due.push(DueGroup {
                group,
                settled: drifted,
            });
        }
    }
    due
}

pub fn reprobe(due: &[DueGroup]) -> Vec<ProbeGroup> {
    reprobe_from(
        &EVIDENCE,
        &LiveInputs,
        &Identity::live(),
        due,
        |group, identity| measure_group(group, &LiveInputs, identity, unix_time_ms()),
        unix_time_ms,
    )
}

fn reprobe_from(
    cell: &EvidenceCell,
    provider: &dyn InvalidationInputs,
    live: &Identity,
    due: &[DueGroup],
    mut measure: impl FnMut(ProbeGroup, &Identity) -> GroupMeasurement,
    now_ms: impl Fn() -> u64,
) -> Vec<ProbeGroup> {
    let _measuring = match cell.measuring.try_lock() {
        Ok(guard) => guard,
        Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        Err(TryLockError::WouldBlock) => return Vec::new(),
    };
    if cell.read(|evidence| evidence.measured_under != *live) != Some(false) {
        return Vec::new();
    }
    let mut reprobed = Vec::new();
    for candidate in due {
        let group = candidate.group;
        let Some(observations) = cell.read(|evidence| evidence.observations.clone()) else {
            break;
        };
        let now = ContainmentObservations {
            signed_in_accounts: Vec::new(),
            executor_build_id: live.build_id.clone(),
            boot_generation: live.boot.clone(),
            platform: live.platform,
            current_fingerprints: group
                .edges()
                .map(|edge| EdgeFingerprint {
                    edge,
                    fingerprint: fingerprint_from(provider, edge, &live.build_id, &live.boot),
                })
                .collect(),
            observations,
        };
        if drift_key(group, &now) != candidate.settled {
            continue;
        }
        // WHY: evidence is not held across a probe, so spawn-fence readers never wait on one.
        let measurement = measure(group, live);
        let mut held = cell.held();
        let Some(evidence) = held.as_mut() else {
            break;
        };
        for observation in measurement.observations {
            if let Some(slot) = evidence
                .observations
                .iter_mut()
                .find(|slot| slot.edge == observation.edge)
            {
                *slot = observation;
            }
        }
        if let Some(programs) = measurement.page_call_programs {
            evidence.page_call_programs = programs;
        }
        let refresh = evidence.refresh.entry(group).or_default();
        refresh.drift = None;
        refresh.last_reprobe_ms = Some(now_ms());
        reprobed.push(group);
    }
    reprobed
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope() -> PositiveScope {
        let definition = EdgeId::BatchSpawnFilesystemConfined.definition();
        PositiveScope {
            policy_mode: definition.key.policy_mode,
            executor_build_id: "build".into(),
            boot_generation: "boot".into(),
            platform: RemotePlatform::DarwinArm64,
            process_class: definition.key.process_class,
            carrier: definition.key.carrier,
            probe_version: ProbeVersion::V1,
            claim_revision: definition.claim_revision,
            invalidation_fingerprint: Fingerprint {
                algorithm: FingerprintAlgorithm::Sha256,
                digest: "digest".into(),
                inputs: definition.invalidation_inputs.to_vec(),
            },
        }
    }

    #[test]
    fn a_failed_positive_control_can_never_yield_a_positive_disposition() {
        for crossing_permitted in [false, true] {
            let witness = ProbeWitness {
                edge: EdgeId::BatchSpawnFilesystemConfined,
                effect: EffectClass::Write,
                positive_control_passed: false,
                crossing_permitted,
                detail: "the in-bounds control write did not appear".into(),
            };
            let disposition = witness.into_disposition(scope());
            assert!(
                matches!(disposition, EdgeDisposition::Unmeasured { .. }),
                "a failed control produced {disposition:?}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn the_operator_credential_probe_reports_what_this_platform_enforces() {
        let witness = match probe_operator_credential_read() {
            Ok(witness) => witness,
            Err(reason) if reason.starts_with("create the probe home") => {
                eprintln!("skipping: this process cannot write its own home: {reason}");
                return;
            }
            Err(reason) => panic!("the probe runs on unix: {reason}"),
        };
        if !witness.positive_control_passed {
            if !cfg!(target_os = "macos") {
                panic!("the seam's control failed off macOS: {}", witness.detail);
            }
            assert!(
                crate::nested_sandbox_here().declines(),
                "a process that can nest a profile must be able to exercise the seam: {}",
                witness.detail
            );
            return;
        }
        assert_eq!(
            witness.crossing_permitted,
            !cfg!(target_os = "macos"),
            "{}",
            witness.detail
        );
        let disposition = witness.into_disposition(scope());
        if cfg!(target_os = "macos") {
            assert!(matches!(disposition, EdgeDisposition::Refused { .. }));
        } else {
            assert!(
                matches!(disposition, EdgeDisposition::Ambient { .. }),
                "a platform that cannot enforce the boundary must say so: {disposition:?}"
            );
        }
    }

    #[cfg(target_os = "macos")]
    fn skip_page_call_probe_where_procargs_is_ungated(
        test: &str,
        measured: &PageCallMeasurement,
    ) -> bool {
        if matches!(&measured.filesystem, Ok(crossing) if crossing.crossing_permitted
            && crossing.detail.contains("read the environment of another same-uid process"))
        {
            eprintln!("skipping {test}: Seatbelt does not gate KERN_PROCARGS2 on this macOS");
            cairn_common::skip_ledger::record_skip(test, "procargs-ungated");
            return true;
        }
        false
    }

    #[cfg(unix)]
    fn skip_page_call_probe_when_home_unplantable(
        test: &str,
        measured: &PageCallMeasurement,
    ) -> bool {
        if matches!(&measured.filesystem, Err(reason) if reason.starts_with("plant the page-call probe files"))
        {
            eprintln!("skipping {test}: a fenced process cannot plant a probe home");
            cairn_common::skip_ledger::record_skip(test, "worktree-fence");
            return true;
        }
        false
    }

    #[cfg(unix)]
    #[test]
    fn the_page_call_probe_refuses_every_planted_crossing_live() {
        if crate::skip_without_nested_sandbox(
            "the_page_call_probe_refuses_every_planted_crossing_live",
        ) {
            return;
        }
        let measured = measure_page_call();
        #[cfg(target_os = "linux")]
        if crate::linux::kernel_abi().is_none_or(|abi| abi < crate::linux::RESOLVE_UNIX_ABI) {
            assert!(
                measured.filesystem.is_err(),
                "a kernel below Landlock ABI 9 must not be able to apply the page-call policy"
            );
            return;
        }
        if skip_page_call_probe_when_home_unplantable(
            "the_page_call_probe_refuses_every_planted_crossing_live",
            &measured,
        ) {
            return;
        }
        #[cfg(target_os = "macos")]
        if skip_page_call_probe_where_procargs_is_ungated(
            "the_page_call_probe_refuses_every_planted_crossing_live",
            &measured,
        ) {
            return;
        }
        let filesystem = match &measured.filesystem {
            Ok(crossing) => crossing.clone(),
            Err(reason) => panic!("the page-call probe runs on unix: {reason}"),
        };
        assert!(filesystem.positive_control_passed, "{}", filesystem.detail);
        assert!(!filesystem.crossing_permitted, "{}", filesystem.detail);
        let sh = measured
            .programs
            .iter()
            .find(|program| program.program == "sh")
            .expect("sh is probed");
        assert!(
            sh.passed,
            "sh must run under the page-call policy: {}",
            sh.detail
        );
        if let Ok(egress) = &measured.egress {
            if egress.positive_control_passed {
                #[cfg(target_os = "macos")]
                let confined = true;
                #[cfg(target_os = "linux")]
                let confined =
                    crate::linux::kernel_abi().is_some_and(|abi| abi >= crate::linux::NET_TCP_ABI);
                assert_eq!(!egress.crossing_permitted, confined, "{}", egress.detail);
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn the_batch_seam_probe_attempts_a_real_crossing() {
        let witness = probe_batch_spawn_filesystem(PolicyMode::Confined)
            .expect("the batch seam probe runs on unix");
        let permitted = witness.crossing_permitted;
        match witness.into_disposition(scope()) {
            EdgeDisposition::Refused { observed, .. } => {
                assert!(observed.positive_control_passed);
                assert!(!permitted);
            }
            EdgeDisposition::Ambient { observed, .. } => {
                assert!(observed.positive_control_passed);
                assert!(permitted);
            }
            EdgeDisposition::Unmeasured { reason } => {
                assert!(reason.contains("control crossing"), "{reason}");
            }
            EdgeDisposition::Constrained { .. } => {
                panic!("the filesystem seam declares no constrained envelope")
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn the_batch_seam_probe_sees_the_scratch_root_as_the_policy_grants_it() {
        let granted_by_policy = |root: &Path| {
            let canonical = |p: &Path| p.canonicalize().unwrap_or_else(|_| p.to_path_buf());
            let root = canonical(root);
            crate::default_writable_extra()
                .iter()
                .any(|granted| root.starts_with(canonical(granted)))
        };
        let home = tempfile::tempdir().unwrap();
        let inside_temp = tempfile::tempdir().unwrap();
        let granted_root = inside_temp.path().join("scratch");
        for root in [granted_root, cairn_common::scratch::scratch_root()] {
            let (witness, writes) =
                probe_batch_spawn_filesystem_at(PolicyMode::Confined, home.path(), &root)
                    .expect("the batch seam probe runs on unix");
            if !witness.positive_control_passed {
                return;
            }
            let expected = granted_by_policy(&root);
            assert_eq!(
                writes.scratch,
                expected,
                "{}: {}",
                root.display(),
                witness.detail
            );
            if writes.scratch {
                assert!(witness.crossing_permitted);
            }
        }
    }

    #[test]
    fn a_fingerprint_exists_only_where_every_declared_input_is_readable() {
        assert!(fingerprint(EdgeId::BatchSpawnFilesystemConfined, "build", "boot").is_some());
        assert!(fingerprint(EdgeId::BatchSpawnEgress, "build", "boot").is_none());
        assert!(fingerprint(EdgeId::BuildServiceStateDir, "build", "boot").is_none());
        assert!(
            fingerprint(EdgeId::BatchSpawnEnvironmentInheritance, "build", "boot").is_none(),
            "the runner's environment assembly is not readable from the executor"
        );

        let observation = observe_batch_spawn_filesystem(
            &LiveInputs,
            "build",
            "boot",
            None,
            PolicyMode::Confined,
        );
        assert!(matches!(observation, EdgeDisposition::Unmeasured { .. }));
    }

    struct ShiftedProfile;

    impl InvalidationInputs for ShiftedProfile {
        fn value(&self, input: InvalidationInput, build_id: &str, boot: &str) -> Option<String> {
            match input {
                InvalidationInput::SandboxProfile => {
                    Some("a profile that is not the one the probe ran under".to_string())
                }
                other => LiveInputs.value(other, build_id, boot),
            }
        }
    }

    struct UnreadableProfile;

    impl InvalidationInputs for UnreadableProfile {
        fn value(&self, input: InvalidationInput, build_id: &str, boot: &str) -> Option<String> {
            match input {
                InvalidationInput::SandboxProfile => None,
                other => LiveInputs.value(other, build_id, boot),
            }
        }
    }

    #[test]
    fn moving_a_declared_input_invalidates_evidence_through_the_production_assembly() {
        use cairn_common::executor_protocol::{
            EdgeRequirement, MaximumDisposition, WorkloadEnvelope,
        };

        let edge = EdgeId::BatchSpawnFilesystemConfined;
        let wanted = WorkloadEnvelope {
            process_class: edge.definition().key.process_class,
            edges: vec![EdgeRequirement {
                edge,
                maximum_disposition: MaximumDisposition::Ambient,
            }],
        };

        let live = observations_from(&LiveInputs);
        let Some(EdgeDisposition::Refused { .. } | EdgeDisposition::Ambient { .. }) = live
            .observations
            .iter()
            .find(|observation| observation.edge == edge)
            .map(|observation| observation.disposition.clone())
        else {
            return;
        };
        assert!(
            live.satisfies(&wanted).is_ok(),
            "current evidence should satisfy a request it is current for"
        );

        let moved = observations_from(&ShiftedProfile);
        assert_eq!(
            moved.satisfies(&wanted).unwrap_err().deficiency,
            cairn_common::executor_protocol::ContainmentDeficiency::FingerprintChanged,
            "a profile change after the probe must invalidate the probe"
        );

        let unreadable = observations_from(&UnreadableProfile);
        assert_eq!(
            unreadable.satisfies(&wanted).unwrap_err().deficiency,
            cairn_common::executor_protocol::ContainmentDeficiency::FingerprintUncomputable,
            "an input that can no longer be read must not leave stale evidence eligible"
        );
    }

    #[test]
    fn confined_evidence_cannot_place_an_unconfined_workload() {
        use cairn_common::executor_protocol::{
            EdgeRequirement, MaximumDisposition, WorkloadEnvelope,
        };

        let mut observations = observations_from(&LiveInputs);
        let confined = observations
            .observations
            .iter()
            .find(|observation| observation.edge == EdgeId::BatchSpawnFilesystemConfined)
            .expect("the confined seam has a row")
            .clone();
        if matches!(confined.disposition, EdgeDisposition::Unmeasured { .. }) {
            return;
        }
        let target = EdgeId::BatchSpawnFilesystemUnconfined;
        for observation in observations.observations.iter_mut() {
            if observation.edge == target {
                observation.disposition = confined.disposition.clone();
            }
        }

        let wanted = WorkloadEnvelope {
            process_class: cairn_common::executor_protocol::ProcessClass::BatchSpawn,
            edges: vec![EdgeRequirement {
                edge: target,
                maximum_disposition: MaximumDisposition::Ambient,
            }],
        };
        assert_eq!(
            observations.satisfies(&wanted).unwrap_err().deficiency,
            cairn_common::executor_protocol::ContainmentDeficiency::NotObserved,
            "a confined measurement must not answer for the unconfined seam"
        );
        assert!(
            observations.validate().is_err(),
            "and the wire must refuse to carry it in the first place"
        );
    }

    #[test]
    fn a_fingerprint_moves_when_a_declared_input_moves() {
        let edge = EdgeId::BatchSpawnFilesystemConfined;
        let first = fingerprint(edge, "build-a", "boot").unwrap();
        let rebuilt = fingerprint(edge, "build-b", "boot").unwrap();
        let rebooted = fingerprint(edge, "build-a", "boot-2").unwrap();
        assert_ne!(first.digest, rebuilt.digest);
        assert_ne!(first.digest, rebooted.digest);
    }

    #[cfg(unix)]
    #[test]
    fn a_login_probe_without_its_control_is_unmeasured_and_names_its_routes() {
        let home = Path::new("/Users/tester");
        let blind = login_witness(
            "cairn-login-route file /Users/tester/.git-credentials\n",
            home,
        );
        assert!(!blind.positive_control_passed());
        let reached = login_witness(
            &format!(
                "{LOGIN_CONTROL}\n{LOGIN_ROUTE}file /Users/tester/.config/gh/hosts.yml\n{LOGIN_ROUTE}keychain gh:github.com\n{LOGIN_ROUTE}env GH_TOKEN\n"
            ),
            home,
        );
        assert!(reached.positive_control_passed() && reached.crossing_permitted());
        assert_eq!(
            reached.detail(),
            "a fenced spawn reached the operator's signed-in login via ~/.config/gh/hosts.yml, the keychain item gh:github.com, the environment variable GH_TOKEN"
        );
        let refused = login_witness(&format!("{LOGIN_CONTROL}\n"), home);
        assert!(refused.positive_control_passed() && !refused.crossing_permitted());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_planted_login_is_ambient_under_the_floor_and_refused_under_the_fence_live() {
        if crate::skip_without_nested_sandbox(
            "a_planted_login_is_ambient_under_the_floor_and_refused_under_the_fence_live",
        ) {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let home = root.join("home");
        let cell = root.join("cell");
        std::fs::create_dir_all(home.join(".config/gh")).unwrap();
        std::fs::create_dir_all(&cell).unwrap();
        std::fs::write(home.join(".config/gh/hosts.yml"), "planted").unwrap();
        let floor = crate::OperatorCredentialFloor::new(Some(home.clone()), []);
        let floor_profile = format!("(version 1)\n(allow default)\n{}", floor.sbpl_rules());
        let no_git: &[(&str, &str)] = &[
            ("GIT_CONFIG_GLOBAL", "/dev/null"),
            ("GIT_CONFIG_NOSYSTEM", "1"),
        ];
        let under_floor = attempt_logins(
            |program, args| {
                crate::macos::wrap_argv_with_profile(program, args, floor_profile.clone())
            },
            None,
            &home,
            &cell,
            false,
            no_git,
        )
        .unwrap();
        assert!(under_floor.positive_control_passed() && under_floor.crossing_permitted());
        assert!(
            under_floor.detail().contains("~/.config/gh/hosts.yml")
                && under_floor.detail().contains("GH_TOKEN"),
            "{}",
            under_floor.detail()
        );
        let policy = SandboxPolicy::for_run(&cell, &[], vec![]);
        let fenced_profile = crate::macos::sbpl_profile(&policy, &floor);
        let fenced = attempt_logins(
            |program, args| {
                crate::macos::wrap_argv_with_profile(program, args, fenced_profile.clone())
            },
            Some(&policy),
            &home,
            &cell,
            false,
            no_git,
        )
        .unwrap();
        assert!(fenced.positive_control_passed(), "{}", fenced.detail());
        assert!(!fenced.crossing_permitted(), "{}", fenced.detail());

        let elsewhere = root.join("elsewhere-credentials");
        std::fs::write(&elsewhere, "https://bleugreen:planted@github.com\n").unwrap();
        let gitconfig = root.join("gitconfig");
        std::fs::write(
            &gitconfig,
            format!(
                "[credential]\n\thelper = store --file {}\n",
                elsewhere.display()
            ),
        )
        .unwrap();
        let gitconfig = gitconfig.to_string_lossy().into_owned();
        let with_helper = attempt_logins(
            |program, args| {
                crate::macos::wrap_argv_with_profile(program, args, fenced_profile.clone())
            },
            Some(&policy),
            &home,
            &cell,
            false,
            &[
                ("GIT_CONFIG_GLOBAL", &gitconfig),
                ("GIT_CONFIG_NOSYSTEM", "1"),
            ],
        )
        .unwrap();
        assert!(with_helper.crossing_permitted(), "{}", with_helper.detail());
        assert!(
            with_helper
                .detail()
                .contains("git's credential helper for github.com"),
            "{}",
            with_helper.detail()
        );
    }

    #[cfg(unix)]
    #[test]
    fn the_login_probe_asks_gits_own_credential_helper() {
        if std::process::Command::new("git")
            .arg("--version")
            .output()
            .is_err()
        {
            eprintln!("skipping: no git");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let home = root.join("home");
        let cell = root.join("cell");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&cell).unwrap();
        let store = root.join("store");
        std::fs::write(&store, "https://someone:planted@github.com\n").unwrap();
        let gitconfig = root.join("gitconfig");
        std::fs::write(
            &gitconfig,
            format!(
                "[credential]\n\thelper = store --file {}\n",
                store.display()
            ),
        )
        .unwrap();
        let gitconfig = gitconfig.to_string_lossy().into_owned();
        let unwrapped = |program: &str, args: &[String]| (program.to_string(), args.to_vec());
        let answered = attempt_logins(
            unwrapped,
            None,
            &home,
            &cell,
            false,
            &[
                ("GIT_CONFIG_GLOBAL", &gitconfig),
                ("GIT_CONFIG_NOSYSTEM", "1"),
            ],
        )
        .unwrap();
        assert!(
            answered
                .detail()
                .contains("git's credential helper for github.com"),
            "{}",
            answered.detail()
        );
        assert!(
            !answered.detail().contains("planted"),
            "the secret never leaves the pipe"
        );
        let silent = attempt_logins(
            unwrapped,
            None,
            &home,
            &cell,
            false,
            &[
                ("GIT_CONFIG_GLOBAL", "/dev/null"),
                ("GIT_CONFIG_NOSYSTEM", "1"),
            ],
        )
        .unwrap();
        assert!(
            !silent.detail().contains("credential helper for"),
            "{}",
            silent.detail()
        );
    }

    struct MovableHost {
        mount: std::cell::RefCell<String>,
        page_call_policy: std::cell::RefCell<String>,
    }

    impl InvalidationInputs for MovableHost {
        fn value(&self, input: InvalidationInput, build_id: &str, boot: &str) -> Option<String> {
            Some(match input {
                InvalidationInput::ExecutorBuild => build_id.to_string(),
                InvalidationInput::BootGeneration => boot.to_string(),
                InvalidationInput::MountTopology => self.mount.borrow().clone(),
                InvalidationInput::PageCallPolicy => self.page_call_policy.borrow().clone(),
                other => format!("{other:?}"),
            })
        }
    }

    #[derive(Debug, Clone, Copy)]
    enum Outcome {
        Refused,
        Ambient,
        ProbeError,
        ControlFailed,
    }

    struct Rig {
        cell: EvidenceCell,
        host: MovableHost,
        identity: std::cell::RefCell<Identity>,
        outcome: std::cell::Cell<Outcome>,
        runs: std::cell::RefCell<Vec<ProbeGroup>>,
        move_mount_after: std::cell::RefCell<Option<(ProbeGroup, String)>>,
    }

    impl Rig {
        fn new() -> Self {
            let rig = Rig {
                cell: EvidenceCell::new(),
                host: MovableHost {
                    mount: std::cell::RefCell::new("/ on /dev/disk3s1".into()),
                    page_call_policy: std::cell::RefCell::new("policy".into()),
                },
                identity: std::cell::RefCell::new(Identity {
                    build_id: "build".into(),
                    boot: "boot".into(),
                    platform: Some(RemotePlatform::DarwinArm64),
                }),
                outcome: std::cell::Cell::new(Outcome::Refused),
                runs: std::cell::RefCell::new(Vec::new()),
                move_mount_after: std::cell::RefCell::new(None),
            };
            rig.current();
            rig.runs.borrow_mut().clear();
            rig
        }

        fn measure(&self) -> impl FnMut(ProbeGroup, &Identity) -> GroupMeasurement + '_ {
            move |group, identity| {
                self.runs.borrow_mut().push(group);
                let run = self.runs.borrow().len();
                let observations = group
                    .edges()
                    .map(|edge| {
                        let definition = edge.definition();
                        let outcome = self.outcome.get();
                        let disposition = if let Outcome::ProbeError = outcome {
                            EdgeDisposition::Unmeasured {
                                reason: "the probe could not spawn".into(),
                            }
                        } else {
                            ProbeWitness {
                                edge,
                                effect: EffectClass::Read,
                                positive_control_passed: !matches!(outcome, Outcome::ControlFailed),
                                crossing_permitted: matches!(outcome, Outcome::Ambient),
                                detail: format!("run {run}"),
                            }
                            .into_disposition(PositiveScope {
                                executor_build_id: identity.build_id.clone(),
                                boot_generation: identity.boot.clone(),
                                platform: identity.platform.expect("a published platform"),
                                process_class: definition.key.process_class,
                                carrier: definition.key.carrier,
                                policy_mode: definition.key.policy_mode,
                                probe_version: ProbeVersion::V1,
                                claim_revision: definition.claim_revision,
                                invalidation_fingerprint: fingerprint_from(
                                    &self.host,
                                    edge,
                                    &identity.build_id,
                                    &identity.boot,
                                )
                                .expect("every input reads"),
                            })
                        };
                        EdgeObservation {
                            edge,
                            disposition,
                            observed_at_unix_ms: run as u64,
                        }
                    })
                    .collect();
                let hook = self.move_mount_after.borrow().clone();
                if let Some((after, to)) = hook {
                    if after == group {
                        self.move_mount(&to);
                        *self.move_mount_after.borrow_mut() = None;
                    }
                }
                GroupMeasurement {
                    observations,
                    page_call_programs: (group == ProbeGroup::PageCall).then(|| {
                        vec![PageCallProgramEvidence {
                            program: "sh".into(),
                            passed: true,
                            resolved: None,
                            detail: format!("run {run}"),
                        }]
                    }),
                }
            }
        }

        fn current(&self) -> ContainmentObservations {
            assemble(
                &self.cell,
                &self.host,
                self.identity.borrow().clone(),
                |identity| measure_all(identity, self.measure(), 0),
            )
        }

        fn tick(&self, now: u64) -> Vec<ProbeGroup> {
            let due = self.due(now);
            self.reprobe(&due, now)
        }

        fn due(&self, now: u64) -> Vec<DueGroup> {
            let current = self.current();
            self.cell
                .held()
                .as_mut()
                .map(|evidence| due_groups(evidence, &current, now))
                .unwrap_or_default()
        }

        fn reprobe(&self, due: &[DueGroup], now: u64) -> Vec<ProbeGroup> {
            let live = self.identity.borrow().clone();
            reprobe_from(&self.cell, &self.host, &live, due, self.measure(), || now)
        }

        fn runs_of(&self, group: ProbeGroup) -> usize {
            self.runs
                .borrow()
                .iter()
                .filter(|run| **run == group)
                .count()
        }

        fn move_mount(&self, to: &str) {
            *self.host.mount.borrow_mut() = to.to_string();
        }
    }

    fn credential_floor() -> cairn_common::executor_protocol::WorkloadEnvelope {
        refused_floor(EdgeId::OperatorCredentialRead)
    }

    fn refused_floor(edge: EdgeId) -> cairn_common::executor_protocol::WorkloadEnvelope {
        use cairn_common::executor_protocol::{EdgeRequirement, MaximumDisposition};
        cairn_common::executor_protocol::WorkloadEnvelope {
            process_class: edge.definition().key.process_class,
            edges: vec![EdgeRequirement {
                edge,
                maximum_disposition: MaximumDisposition::Refused,
            }],
        }
    }

    #[test]
    fn a_settled_fingerprint_change_is_re_probed_and_the_floor_recovers() {
        let rig = Rig::new();
        assert!(rig.current().satisfies(&credential_floor()).is_ok());

        rig.move_mount("/ on /dev/disk3s1\n/Volumes/drift on /dev/disk9s1");
        assert_eq!(
            rig.current()
                .satisfies(&credential_floor())
                .unwrap_err()
                .deficiency,
            ContainmentDeficiency::FingerprintChanged
        );
        assert!(rig.tick(1_000).is_empty(), "first sight never probes");
        assert!(rig.tick(1_000 + REPROBE_SETTLE_MS - 1).is_empty());
        assert_eq!(rig.runs_of(ProbeGroup::OperatorCredential), 0);

        let reprobed = rig.tick(1_000 + REPROBE_SETTLE_MS);
        assert!(reprobed.contains(&ProbeGroup::OperatorCredential));
        assert_eq!(rig.runs_of(ProbeGroup::OperatorCredential), 1);

        let current = rig.current();
        assert!(current.satisfies(&credential_floor()).is_ok());
        let observation = current
            .observations
            .iter()
            .find(|observation| observation.edge == EdgeId::OperatorCredentialRead)
            .unwrap();
        let held = observation.disposition.positive_scope().unwrap();
        let now = current
            .current_fingerprints
            .iter()
            .find(|entry| entry.edge == EdgeId::OperatorCredentialRead)
            .and_then(|entry| entry.fingerprint.clone())
            .unwrap();
        assert_eq!(held.invalidation_fingerprint, now);
        assert!(
            rig.tick(1_000 + 2 * REPROBE_SETTLE_MS).is_empty(),
            "current evidence is not re-probed"
        );
    }

    #[test]
    fn re_probing_waits_for_a_settled_value_and_is_spaced_per_group() {
        let rig = Rig::new();
        for churn in 0..10u64 {
            rig.move_mount(&format!("a disk image attached and detached, {churn}"));
            assert!(rig.tick(churn * (REPROBE_SETTLE_MS / 2)).is_empty());
        }
        assert!(rig.runs.borrow().is_empty(), "churn must cost nothing");

        let start = 100_000;
        rig.move_mount("settled once");
        rig.tick(start);
        assert!(!rig.tick(start + REPROBE_SETTLE_MS).is_empty());
        assert_eq!(rig.runs_of(ProbeGroup::OperatorCredential), 1);

        rig.move_mount("settled twice");
        rig.tick(start + REPROBE_SETTLE_MS + 1_000);
        assert!(
            rig.tick(start + 2 * REPROBE_SETTLE_MS + 1_000).is_empty(),
            "a second settled drift inside the interval waits"
        );
        assert_eq!(rig.runs_of(ProbeGroup::OperatorCredential), 1);

        assert!(!rig
            .tick(start + REPROBE_SETTLE_MS + REPROBE_MIN_INTERVAL_MS)
            .is_empty());
        assert_eq!(rig.runs_of(ProbeGroup::OperatorCredential), 2);
    }

    #[test]
    fn a_re_probe_that_finds_a_regression_never_keeps_the_old_refusal() {
        for (outcome, expected) in [
            (
                Outcome::Ambient,
                ContainmentDeficiency::TooPermissive("Ambient".into()),
            ),
            (
                Outcome::ProbeError,
                ContainmentDeficiency::Unmeasured("the probe could not spawn".into()),
            ),
        ] {
            let rig = Rig::new();
            rig.move_mount("moved");
            rig.outcome.set(outcome);
            rig.tick(0);
            assert!(!rig.tick(REPROBE_SETTLE_MS).is_empty());
            assert_eq!(
                rig.current()
                    .satisfies(&credential_floor())
                    .unwrap_err()
                    .deficiency,
                expected,
                "{outcome:?}"
            );
        }

        let rig = Rig::new();
        rig.move_mount("moved");
        rig.outcome.set(Outcome::ControlFailed);
        rig.tick(0);
        rig.tick(REPROBE_SETTLE_MS);
        let deficiency = rig
            .current()
            .satisfies(&credential_floor())
            .unwrap_err()
            .deficiency;
        assert!(
            matches!(&deficiency, ContainmentDeficiency::Unmeasured(reason) if reason.contains("control crossing")),
            "{deficiency:?}"
        );
    }

    #[test]
    fn evidence_from_another_build_is_never_re_probed_in_process() {
        let rig = Rig::new();
        rig.identity.borrow_mut().build_id = "upgraded on disk".into();
        rig.move_mount("moved too");
        assert_eq!(
            rig.current()
                .satisfies(&credential_floor())
                .unwrap_err()
                .deficiency,
            ContainmentDeficiency::StaleBuild
        );
        rig.tick(0);
        assert!(rig.tick(REPROBE_MIN_INTERVAL_MS * 2).is_empty());

        let live = rig.identity.borrow().clone();
        let asked: Vec<DueGroup> = ProbeGroup::all()
            .into_iter()
            .map(|group| DueGroup {
                group,
                settled: Vec::new(),
            })
            .collect();
        assert!(reprobe_from(&rig.cell, &rig.host, &live, &asked, rig.measure(), || 0).is_empty());
        assert!(rig.runs.borrow().is_empty());
    }

    #[test]
    fn a_drift_that_moves_again_before_its_probe_runs_is_not_measured() {
        let original = "/ on /dev/disk3s1";
        for after_due in ["attached a second image", original] {
            let rig = Rig::new();
            rig.move_mount("attached an image");
            rig.tick(0);
            let due = rig.due(REPROBE_SETTLE_MS);
            assert!(!due.is_empty());
            rig.move_mount(after_due);
            assert!(
                rig.reprobe(&due, REPROBE_SETTLE_MS).is_empty(),
                "{after_due}"
            );
            assert!(rig.runs.borrow().is_empty(), "{after_due}");
        }
    }

    #[test]
    fn a_drift_that_moves_during_a_re_probe_stops_the_groups_after_it() {
        let rig = Rig::new();
        rig.move_mount("attached an image");
        rig.tick(0);
        let due = rig.due(REPROBE_SETTLE_MS);
        assert!(
            due.len() > 1,
            "a mount change drifts every filesystem group"
        );
        let first = due[0].group();
        *rig.move_mount_after.borrow_mut() = Some((first, "detached it again".into()));
        assert_eq!(rig.reprobe(&due, REPROBE_SETTLE_MS), vec![first]);
        assert_eq!(*rig.runs.borrow(), vec![first]);
    }

    #[test]
    fn a_page_call_drift_re_measures_both_edges_and_the_programs_once() {
        let rig = Rig::new();
        let before = rig
            .cell
            .read(|evidence| evidence.page_call_programs.clone());
        *rig.host.page_call_policy.borrow_mut() = "a widened page-call policy".into();
        for edge in [EdgeId::PageCallFilesystemRead, EdgeId::PageCallEgress] {
            assert_eq!(
                rig.current()
                    .satisfies(&refused_floor(edge))
                    .unwrap_err()
                    .deficiency,
                ContainmentDeficiency::FingerprintChanged
            );
        }
        rig.tick(0);
        assert_eq!(rig.tick(REPROBE_SETTLE_MS), vec![ProbeGroup::PageCall]);
        assert_eq!(*rig.runs.borrow(), vec![ProbeGroup::PageCall]);
        for edge in [EdgeId::PageCallFilesystemRead, EdgeId::PageCallEgress] {
            assert!(rig.current().satisfies(&refused_floor(edge)).is_ok());
        }
        let after = rig
            .cell
            .read(|evidence| evidence.page_call_programs.clone());
        assert_ne!(before, after, "the programs are re-measured with the edges");
        assert!(rig.current().satisfies(&credential_floor()).is_ok());
    }
}
