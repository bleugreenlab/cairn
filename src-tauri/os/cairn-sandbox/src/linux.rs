mod credential_mask;
pub(crate) mod seccomp;
mod thread_names;
pub(crate) mod user_runtime;
mod workload_profile;

pub use user_runtime::{mask_support, measure_launcher_mask_support};

use super::{NetworkScope, ReadScope, SandboxPolicy};
use cairn_common::command_launcher::{HiddenPath, MaskSupport};
use std::io;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};

use landlock::{
    Access, AccessFs, AccessNet, BitFlags, CompatLevel, Compatible, NetPort, Ruleset, RulesetAttr,
    RulesetCreatedAttr, Scope, ABI,
};

pub(crate) const NET_TCP_ABI: i32 = 4;

// WHY: ABI 1 cannot grant REFER, so a cross-directory rename or link fails with EXDEV.
const FLOOR_ABI: ABI = ABI::V2;

const TARGET_ABI: ABI = ABI::V9;

pub(crate) const RESOLVE_UNIX_ABI: i32 = 9;

pub(crate) const ABSTRACT_SCOPE_ABI: i32 = 6;

pub(crate) const GLOB_WRITE_GRANTS_REFUSED: &str = "a policy with glob write grants cannot run under Landlock, which grants whole existing directory trees and cannot match a path pattern";

fn unenforceable(policy: &SandboxPolicy) -> Option<&'static str> {
    (!policy.writable_regex.is_empty()).then_some(GLOB_WRITE_GRANTS_REFUSED)
}

fn handled_rights() -> BitFlags<AccessFs> {
    AccessFs::from_write(TARGET_ABI)
}

fn writable_grant() -> BitFlags<AccessFs> {
    handled_rights() & !AccessFs::ResolveUnix
}

fn resolvable_grant() -> BitFlags<AccessFs> {
    AccessFs::ResolveUnix.into()
}

pub(crate) fn kernel_abi() -> Option<i32> {
    const LANDLOCK_CREATE_RULESET_VERSION: libc::c_uint = 1;
    // SAFETY: with a null attribute pointer, zero size and the VERSION flag the
    // syscall only reports the ABI; it creates nothing and touches no memory.
    let version = unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            std::ptr::null::<libc::c_void>(),
            0usize,
            LANDLOCK_CREATE_RULESET_VERSION,
        )
    };
    (version > 0).then_some(version as i32)
}

fn abi_from_kernel(version: i32) -> ABI {
    match version {
        i32::MIN..=0 => ABI::Unsupported,
        1 => ABI::V1,
        2 => ABI::V2,
        3 => ABI::V3,
        4 => ABI::V4,
        5 => ABI::V5,
        6 => ABI::V6,
        7 => ABI::V7,
        8 => ABI::V8,
        _ => ABI::V9,
    }
}

fn effective_on(version: Option<i32>) -> (BitFlags<AccessFs>, bool) {
    let abi = abi_from_kernel(version.unwrap_or(0));
    (
        handled_rights() & AccessFs::from_write(abi),
        version.is_some_and(|v| v >= ABSTRACT_SCOPE_ABI),
    )
}

pub(crate) fn enforcement_description(policy: &SandboxPolicy) -> String {
    let version = kernel_abi();
    let (rights, abstract_scoped) = effective_on(version);
    let mut writable: Vec<String> = policy
        .writable_extra
        .iter()
        .chain(std::iter::once(&policy.worktree))
        .map(|path| path.to_string_lossy().into_owned())
        .collect();
    writable.sort();
    let mut resolvable: Vec<String> = policy
        .socket_resolvable_paths()
        .iter()
        .map(|path| path.to_string_lossy().into_owned())
        .collect();
    resolvable.sort();
    let reads = match &policy.reach.reads {
        ReadScope::Broad => "broad".to_string(),
        ReadScope::Allowlist { roots } => {
            let mut roots: Vec<String> = roots
                .iter()
                .map(|path| path.to_string_lossy().into_owned())
                .collect();
            roots.sort();
            format!(
                "allow=[{}] handled={:?}",
                roots.join(","),
                AccessFs::from_read(abi_from_kernel(version.unwrap_or(0)))
            )
        }
    };
    let network = match &policy.reach.network {
        NetworkScope::Ambient => "ambient".to_string(),
        NetworkScope::RelayOnly { port: Some(port) } => format!(
            "tcp-connect-only={port} enforced={} sockets={}",
            version.is_some_and(|v| v >= NET_TCP_ABI),
            seccomp::Sockets::UnixAndTcp.describe()
        ),
        NetworkScope::RelayOnly { port: None } => {
            format!("sockets={}", seccomp::Sockets::UnixOnly.describe())
        }
    };
    let write_globs = if policy.writable_regex.is_empty() {
        "none".to_string()
    } else {
        format!("refused-on-linux[{}]", policy.writable_regex.len())
    };
    let launcher = LAUNCHER_SUPPORT.last();
    let user_runtime = launcher.as_ref().map_or_else(
        || user_runtime::host().summary(),
        user_runtime::launcher_summary,
    );
    let support = launcher.unwrap_or_else(user_runtime::last_mask_support);
    format!(
        "landlock kernel-abi={} floor={FLOOR_ABI:?} handled={rights:?} scopes=[{}] available={} write-allow=[{}] write-globs={write_globs} resolve-unix-allow=[{}] reads={reads} network={network} withheld-logins=[{}] credential-reads={} user-runtime={} kernel-floor={} own-thread-names={} launcher-own-thread-names={}",
        version.map_or_else(|| "none".to_string(), |v| v.to_string()),
        if abstract_scoped { "AbstractUnixSocket" } else { "" },
        is_available(),
        writable.join(","),
        resolvable.join(","),
        policy
            .withheld_logins
            .iter()
            .map(|tool| match support {
                MaskSupport::Able => format!("{}:masked", tool.provider),
                _ => format!("{}:environment-only", tool.provider),
            })
            .collect::<Vec<_>>()
            .join(","),
        support.summary(),
        user_runtime,
        seccomp::KERNEL_FLOOR_DESCRIPTION,
        thread_names::describe(policy, thread_names::Host::measure()),
        thread_names::describe_launcher(policy, thread_names::Host::measure()),
    )
}

pub fn is_available() -> bool {
    Ruleset::default()
        .set_compatibility(CompatLevel::HardRequirement)
        .handle_access(AccessFs::from_write(FLOOR_ABI))
        .and_then(|r| r.create())
        .is_ok()
}

pub(crate) fn fence_unavailable() -> Option<String> {
    static REASON: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    REASON
        .get_or_init(|| crate::landlock_floor_shortfall(kernel_abi(), is_available()))
        .clone()
}

pub fn install_pre_exec(cmd: &mut std::process::Command, policy: &SandboxPolicy) -> io::Result<()> {
    install_pre_exec_supported(cmd, policy, &mask_support())
}

pub(crate) fn install_pre_exec_supported(
    cmd: &mut std::process::Command,
    policy: &SandboxPolicy,
    support: &MaskSupport,
) -> io::Result<()> {
    install_pre_exec_hiding(
        cmd,
        policy,
        credential_masks(&hidden_credential_paths(policy, None), support)?,
    )
}

fn install_pre_exec_hiding(
    cmd: &mut std::process::Command,
    policy: &SandboxPolicy,
    credentials: Option<credential_mask::CredentialMasks>,
) -> io::Result<()> {
    install_pre_exec_given(
        cmd,
        policy,
        credentials,
        fence_unavailable(),
        thread_names::Host::measure(),
        None,
    )
}

pub(crate) fn install_pre_exec_with_bucket_view(
    cmd: &mut std::process::Command,
    policy: Option<&SandboxPolicy>,
    roots: &[user_runtime::LinuxBucketRoot],
    payload: Option<&Path>,
    uid: libc::uid_t,
    gid: libc::gid_t,
) -> io::Result<()> {
    let view = user_runtime::ProjectionMask::prepare(roots, payload, uid, gid)?;
    let Some(policy) = policy else {
        if payload.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "bucket inputs require a fenced Linux command",
            ));
        }
        cmd.env_remove("DBUS_SESSION_BUS_ADDRESS");
        cmd.env_remove("DBUS_SYSTEM_BUS_ADDRESS");
        cmd.env_remove("XDG_RUNTIME_DIR");
        let runtime_mask = user_runtime::bucket_runtime_mask()?;
        unsafe {
            cmd.pre_exec(move || {
                view.install(runtime_mask.as_ref(), None)?;
                restrict_process_inspection()
            });
        }
        return Ok(());
    };
    install_pre_exec_given(
        cmd,
        policy,
        credential_masks(&hidden_credential_paths(policy, None), &mask_support())?,
        fence_unavailable(),
        thread_names::Host::measure(),
        Some(view),
    )
}

fn install_pre_exec_given(
    cmd: &mut std::process::Command,
    policy: &SandboxPolicy,
    credentials: Option<credential_mask::CredentialMasks>,
    unavailable: Option<String>,
    host: thread_names::Host,
    bucket_view: Option<user_runtime::ProjectionMask>,
) -> io::Result<()> {
    cmd.env_remove("DBUS_SESSION_BUS_ADDRESS");
    cmd.env_remove("XDG_RUNTIME_DIR");
    let fence = resolve_fence_given(policy, unavailable)?;
    let runtime_mask = if bucket_view.is_some() {
        cmd.env_remove("DBUS_SYSTEM_BUS_ADDRESS");
        user_runtime::bucket_runtime_mask()?
    } else {
        match user_runtime::host() {
            user_runtime::RuntimeMask::Masked(mask) => Some(mask.clone()),
            _ => None,
        }
    };
    let namespace = user_runtime::Mask::new(Vec::new()).map_err(io::Error::other);
    let namespace = if runtime_mask.is_some() || credentials.is_some() {
        Some(namespace?)
    } else {
        None
    };
    let _ = seccomp::floor_with(sockets(&fence));
    // SAFETY: the closure uses prepared mask data and installs the kernel fence.
    unsafe {
        cmd.pre_exec(move || {
            if let Some(view) = &bucket_view {
                view.install(runtime_mask.as_ref(), credentials.as_ref())?;
            } else if let Some(namespace) = &namespace {
                namespace.install(runtime_mask.as_ref(), credentials.as_ref())?;
            }
            apply_linux_fence(&fence, None)
        });
    }
    if thread_names::withheld(policy, host).is_none() {
        if let Err(error) = thread_names::install(cmd) {
            tracing::warn!(
                %error,
                "a fenced command cannot name its own threads through /proc, so CUDA will not start in it"
            );
        }
    }
    Ok(())
}

pub fn hidden_credential_paths(
    policy: &SandboxPolicy,
    command_home: Option<&Path>,
) -> Vec<HiddenPath> {
    credential_mask::hidden_paths(
        policy,
        &crate::OperatorCredentialFloor::for_this_machine(),
        crate::executor_private::held_executor_home(),
        crate::withheld_login::os_home().as_deref(),
        command_home,
    )
}

fn credential_masks(
    hidden: &[HiddenPath],
    support: &MaskSupport,
) -> io::Result<Option<credential_mask::CredentialMasks>> {
    if *support != MaskSupport::Able {
        return Ok(None);
    }
    let masks = credential_mask::CredentialMasks::prepare(hidden)?;
    Ok((!masks.is_empty()).then_some(masks))
}

static LAUNCHER_SUPPORT: user_runtime::SettledSupport = user_runtime::SettledSupport::new();

pub fn settle_launcher_mask_support(measure: impl FnOnce() -> MaskSupport) -> MaskSupport {
    LAUNCHER_SUPPORT.settle(measure)
}

pub(crate) fn launcher_support() -> Option<MaskSupport> {
    LAUNCHER_SUPPORT.last()
}

// WHY: only the executor can start its root-owned launcher, so it lends the credential probe the
// path its commands really take.
pub struct LauncherProbe {
    pub command_home: &'static Path,
    pub cell: fn() -> io::Result<tempfile::TempDir>,
    pub share: fn(&Path) -> io::Result<()>,
    pub run: fn(&[String], &Path, &SandboxPolicy) -> io::Result<std::process::Output>,
}

static LAUNCHER_PROBE: std::sync::OnceLock<LauncherProbe> = std::sync::OnceLock::new();

pub fn register_launcher_probe(probe: LauncherProbe) {
    let _ = LAUNCHER_PROBE.set(probe);
}

pub(crate) fn launcher_probe() -> Option<&'static LauncherProbe> {
    LAUNCHER_PROBE.get()
}

pub(crate) fn hides_credentials() -> bool {
    mask_support() == MaskSupport::Able
}

// WHY: the launcher calls this after its credential drop, so whether the command account has a
// token is asked as that account.
pub fn skip_launcher_hidden_token(command: &mut std::process::Command, fence: &LinuxFence) {
    crate::sensitive_reads::skip_hugging_face_token_under(command, &fence.hidden);
}

fn restrict_process_inspection() -> io::Result<()> {
    // WHY: A scope-only domain prevents cross-domain procfs inspection without handling
    // filesystem rights, which would also prevent nested mounts.
    Ruleset::default()
        .set_compatibility(CompatLevel::HardRequirement)
        .scope(Scope::AbstractUnixSocket)
        .map_err(to_io)?
        .create()
        .map_err(to_io)?
        .restrict_self()
        .map_err(to_io)?;
    Ok(())
}

fn require_read_allowlist_abi(reads: &ReadScope, version: Option<i32>) -> io::Result<()> {
    if matches!(reads, ReadScope::Allowlist { .. }) && version.unwrap_or(0) < RESOLVE_UNIX_ABI {
        let found = version.map_or_else(|| "none".to_owned(), |abi| abi.to_string());
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "Linux filesystem read allowlists require Landlock ABI {RESOLVE_UNIX_ABI} (found {found})"
            ),
        ));
    }
    Ok(())
}

type LinuxFence = cairn_common::command_launcher::LinuxFence;

pub fn resolve_linux_fence(policy: &SandboxPolicy) -> io::Result<LinuxFence> {
    let mut fence = resolve_launcher_fence(policy)?;
    fence.runtime_mask_roots = user_runtime::launcher_roots()?;
    Ok(fence)
}

pub fn resolve_linux_projection_fence(
    policy: &SandboxPolicy,
    projection: cairn_common::command_launcher::ProjectionView,
) -> io::Result<LinuxFence> {
    let mut fence = resolve_launcher_fence(policy)?;
    if let Some(mask) = user_runtime::bucket_runtime_mask()? {
        fence.runtime_mask_roots = mask.roots().to_vec();
    }
    fence.projection = Some(projection);
    Ok(fence)
}

fn resolve_launcher_fence(policy: &SandboxPolicy) -> io::Result<LinuxFence> {
    let (fence, unsupervised) =
        resolve_launcher_fence_given(policy, fence_unavailable(), thread_names::Host::measure())?;
    if unsupervised {
        static REPORTED: std::sync::Once = std::sync::Once::new();
        REPORTED.call_once(|| {
            tracing::warn!(
                reason = thread_names::LAUNCHER_UNSUPERVISED,
                "a launched command cannot name its own threads through /proc, so CUDA will not start in it"
            );
        });
    }
    Ok(fence)
}

fn resolve_launcher_fence_given(
    policy: &SandboxPolicy,
    unavailable: Option<String>,
    host: thread_names::Host,
) -> io::Result<(LinuxFence, bool)> {
    let fence = resolve_fence_given(policy, unavailable)?;
    Ok((
        fence,
        thread_names::launcher_loses_supervision(policy, host),
    ))
}

fn resolve_fence_given(
    policy: &SandboxPolicy,
    unavailable: Option<String>,
) -> io::Result<LinuxFence> {
    if let Some(reason) = unavailable {
        return Err(crate::fence_unavailable_error(&reason));
    }
    if let Some(reason) = unenforceable(policy) {
        return Err(io::Error::new(io::ErrorKind::Unsupported, reason));
    }
    require_read_allowlist_abi(&policy.reach.reads, kernel_abi())?;
    let (writable, resolvable) = rule_paths(policy);
    let readable = match &policy.reach.reads {
        ReadScope::Broad => None,
        ReadScope::Allowlist { roots } => {
            let mut roots = roots.clone();
            roots.extend(policy.readonly_projections.iter().cloned());
            Some(roots)
        }
    };
    let (relay, unix_only) = match policy.reach.network {
        NetworkScope::Ambient => (None, false),
        NetworkScope::RelayOnly { port } => (port, port.is_none()),
    };
    Ok(LinuxFence {
        writable,
        resolvable,
        readable,
        relay,
        unix_only,
        runtime_mask_roots: Vec::new(),
        projection: None,
        node_scratch: None,
        hidden: Vec::new(),
    })
}

pub fn apply_linux_launcher_fence(
    fence: &LinuxFence,
    mut pins: Vec<std::os::fd::OwnedFd>,
) -> io::Result<()> {
    let scratch = fence
        .node_scratch
        .as_ref()
        .map(|view| {
            pins.pop().map(|pin| (view, pin)).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "missing node scratch pin")
            })
        })
        .transpose()?;
    let mounted_scratch = user_runtime::install_launcher_view(
        fence.projection.as_ref(),
        pins,
        &fence.runtime_mask_roots,
        &fence.hidden,
        scratch,
    )?;
    workload_profile::confine_workload()?;
    apply_linux_fence(fence, mounted_scratch)
}

fn sockets(fence: &LinuxFence) -> seccomp::Sockets {
    match (fence.unix_only, fence.relay) {
        (true, _) => seccomp::Sockets::UnixOnly,
        (false, Some(_)) => seccomp::Sockets::UnixAndTcp,
        (false, None) => seccomp::Sockets::Any,
    }
}

fn apply_linux_fence(fence: &LinuxFence, mounted_scratch: Option<std::fs::File>) -> io::Result<()> {
    let kernel_floor = seccomp::floor_with(sockets(fence));
    restrict(
        &fence.writable,
        &fence.resolvable,
        fence.readable.as_deref(),
        fence.relay,
        mounted_scratch,
    )?;
    seccomp::install(kernel_floor)
}

fn rule_paths(policy: &SandboxPolicy) -> (Vec<PathBuf>, Vec<PathBuf>) {
    let mut writable = policy.writable_paths();
    writable.push(PathBuf::from("/dev"));
    (writable, policy.socket_resolvable_paths())
}

fn restrict(
    writable: &[PathBuf],
    resolvable: &[PathBuf],
    readable: Option<&[PathBuf]>,
    relay: Option<u16>,
    mounted_scratch: Option<std::fs::File>,
) -> io::Result<()> {
    let handled = match readable {
        None => handled_rights(),
        Some(_) => AccessFs::from_all(TARGET_ABI),
    };
    let ruleset = if readable.is_some() {
        Ruleset::default()
            .set_compatibility(CompatLevel::HardRequirement)
            .handle_access(AccessFs::from_all(TARGET_ABI))
            .map_err(to_io)?
            .handle_access(AccessNet::ConnectTcp | AccessNet::BindTcp)
            .map_err(to_io)?
            .scope(Scope::AbstractUnixSocket | Scope::Signal)
            .map_err(to_io)?
            .create()
            .map_err(to_io)?
    } else {
        let mut ruleset = Ruleset::default()
            .set_compatibility(CompatLevel::HardRequirement)
            .handle_access(AccessFs::from_write(FLOOR_ABI))
            .map_err(to_io)?
            .set_compatibility(CompatLevel::BestEffort)
            .handle_access(handled)
            .map_err(to_io)?;
        if relay.is_some() {
            ruleset = ruleset
                .handle_access(AccessNet::ConnectTcp | AccessNet::BindTcp)
                .map_err(to_io)?;
        }
        ruleset
            .scope(Scope::AbstractUnixSocket)
            .map_err(to_io)?
            .create()
            .map_err(to_io)?
    };

    let write_grant = match readable {
        None => writable_grant(),
        Some(_) => handled & !AccessFs::ResolveUnix,
    };
    let mut ruleset = ruleset
        .add_rules(landlock::path_beneath_rules(writable, write_grant))
        .map_err(to_io)?
        .add_rules(landlock::path_beneath_rules(resolvable, resolvable_grant()))
        .map_err(to_io)?;
    if let Some(directory) = mounted_scratch {
        ruleset = ruleset
            .add_rule(landlock::PathBeneath::new(directory, write_grant))
            .map_err(to_io)?;
    }
    if let Some(readable) = readable {
        ruleset = ruleset
            .add_rules(landlock::path_beneath_rules(
                readable,
                AccessFs::from_read(TARGET_ABI),
            ))
            .map_err(to_io)?;
    }
    if let Some(port) = relay {
        ruleset = ruleset
            .add_rule(NetPort::new(port, AccessNet::ConnectTcp))
            .map_err(to_io)?;
    }

    ruleset.restrict_self().map_err(to_io)?;
    Ok(())
}

// WHY: pre_exec returns only an errno, and std maps an error without one to EINVAL.
fn to_io<E: std::error::Error + 'static>(e: E) -> io::Error {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&e);
    while let Some(error) = cause {
        if let Some(errno) = error
            .downcast_ref::<io::Error>()
            .and_then(io::Error::raw_os_error)
        {
            return io::Error::from_raw_os_error(errno);
        }
        cause = error.source();
    }
    io::Error::other(format!("landlock: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn fenced_commands_remove_inherited_and_explicit_user_bus_discovery() {
        use std::ffi::OsStr;

        let policy = SandboxPolicy::for_run(Path::new("/work/wt"), &[], Vec::new());
        let names = ["DBUS_SESSION_BUS_ADDRESS", "XDG_RUNTIME_DIR"];
        for explicit in [false, true] {
            let mut command = std::process::Command::new("/bin/true");
            if explicit {
                for name in names {
                    command.env(name, "host-runtime");
                }
            }
            install_pre_exec(&mut command, &policy).unwrap();
            for name in names {
                assert!(command
                    .get_envs()
                    .any(|(key, value)| key == OsStr::new(name) && value.is_none()));
            }
        }
    }

    #[test]
    fn a_relay_only_process_opens_no_socket_off_its_list_live() {
        const MPTCP: libc::c_int = 262;
        const SCTP: libc::c_int = 132;
        let (stream, dgram, raw) = (libc::SOCK_STREAM, libc::SOCK_DGRAM, libc::SOCK_RAW);
        let flags = libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK;
        let cases = [
            ("unix stream", libc::AF_UNIX, stream | flags, 0, true, true),
            ("unix datagram", libc::AF_UNIX, dgram, 0, true, true),
            ("tcp", libc::AF_INET, stream | flags, 0, false, true),
            (
                "tcp6",
                libc::AF_INET6,
                stream,
                libc::IPPROTO_TCP,
                false,
                true,
            ),
            ("udp", libc::AF_INET, dgram | flags, 0, false, false),
            ("udp6", libc::AF_INET6, dgram, 0, false, false),
            ("mptcp", libc::AF_INET, stream, MPTCP, false, false),
            ("sctp", libc::AF_INET, stream, SCTP, false, false),
            ("netlink", libc::AF_NETLINK, raw, 0, false, false),
            ("vsock", libc::AF_VSOCK, stream, 0, false, false),
        ];
        for port in [None, Some(4321)] {
            for (name, domain, kind, protocol, unix_only, with_tcp) in cases {
                let allowed = if port.is_none() { unix_only } else { with_tcp };
                let mut policy = SandboxPolicy::for_run(Path::new("/tmp"), &[], Vec::new());
                policy.reach.network = NetworkScope::RelayOnly { port };
                let mut command = std::process::Command::new("/bin/true");
                install_pre_exec(&mut command, &policy).unwrap();
                // SAFETY: the hook runs after the fence and makes only the socket call.
                unsafe {
                    command.pre_exec(move || {
                        if libc::socket(domain, kind, protocol) >= 0 {
                            return Ok(());
                        }
                        Err(io::Error::last_os_error())
                    });
                }
                let refused = command
                    .status()
                    .err()
                    .and_then(|error| error.raw_os_error());
                if allowed {
                    assert_eq!(refused, None, "{name} with port {port:?}");
                } else {
                    assert_eq!(refused, Some(libc::EPERM), "{name} with port {port:?}");
                }
            }
        }
    }

    #[test]
    fn read_allowlists_require_unix_path_resolution_without_raising_the_ordinary_floor() {
        let reads = ReadScope::Allowlist { roots: Vec::new() };
        for version in [None, Some(4), Some(8)] {
            let error = require_read_allowlist_abi(&reads, version).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::Unsupported);
            assert!(error.to_string().contains("require Landlock ABI 9"));
        }
        require_read_allowlist_abi(&reads, Some(9)).unwrap();
        require_read_allowlist_abi(&ReadScope::Broad, Some(4)).unwrap();
    }

    #[test]
    fn a_kernel_without_landlock_refuses_the_spawn_naming_landlock() {
        let policy = SandboxPolicy::for_run(Path::new("/work/wt"), &[], Vec::new());
        let mut command = std::process::Command::new("/bin/true");
        let refused = install_pre_exec_given(
            &mut command,
            &policy,
            None,
            crate::landlock_floor_shortfall(None, false),
            thread_names::Host::measure(),
            None,
        )
        .expect_err("no fence, no spawn");
        assert_eq!(refused.kind(), io::ErrorKind::Unsupported);
        assert_eq!(refused.raw_os_error(), None);
        let message = refused.to_string();
        assert!(message.contains("no Landlock (ABI none)"), "{message}");
    }

    #[test]
    fn a_gpu_host_keeps_the_launcher_fence_and_reports_unsupervised_thread_names() {
        let gpu = thread_names::Host {
            nvidia: true,
            executor_unit: true,
            kernel_shortfall: || None,
        };
        let plain = thread_names::Host {
            nvidia: false,
            ..gpu
        };
        for policy in [
            SandboxPolicy::for_run(Path::new("/work/wt"), &[], Vec::new()),
            SandboxPolicy::for_readonly_checkout(Path::new("/work/wt"), &[], Vec::new()),
        ] {
            let (fence, unsupervised) = resolve_launcher_fence_given(&policy, None, gpu).unwrap();
            let (writable, resolvable) = rule_paths(&policy);
            assert_eq!((fence.writable, fence.resolvable), (writable, resolvable));
            assert!(unsupervised);
            assert_eq!(thread_names::describe(&policy, gpu), "brokered");
            assert_eq!(
                thread_names::describe_launcher(&policy, gpu),
                format!("refused ({})", thread_names::LAUNCHER_UNSUPERVISED)
            );

            let (_, unsupervised) = resolve_launcher_fence_given(&policy, None, plain).unwrap();
            assert!(!unsupervised);
            assert_eq!(
                thread_names::describe_launcher(&policy, plain),
                thread_names::describe(&policy, plain)
            );

            let refused = resolve_launcher_fence_given(
                &policy,
                crate::landlock_floor_shortfall(None, false),
                gpu,
            )
            .expect_err("a GPU host without the filesystem fence is refused");
            assert_eq!(refused.kind(), io::ErrorKind::Unsupported);
        }
    }

    #[test]
    fn a_policy_with_glob_write_grants_is_refused_unsupported() {
        let policy = SandboxPolicy::for_service(
            Path::new("/svc/state"),
            &["/w/**/target/**".to_string()],
            Vec::new(),
        );
        let mut command = std::process::Command::new("/bin/true");
        let refused = install_pre_exec_given(
            &mut command,
            &policy,
            None,
            None,
            thread_names::Host::measure(),
            None,
        )
        .expect_err("a glob grant Landlock cannot express is refused");
        assert_eq!(refused.kind(), io::ErrorKind::Unsupported);
        assert_eq!(refused.raw_os_error(), None);
        assert!(
            refused.to_string().contains(GLOB_WRITE_GRANTS_REFUSED),
            "{refused}"
        );
        assert_eq!(
            crate::glob_write_grants_unenforceable(),
            Some(GLOB_WRITE_GRANTS_REFUSED)
        );
    }

    #[test]
    fn a_service_policy_without_glob_grants_installs() {
        let policy = SandboxPolicy::for_service(Path::new("/svc/state"), &[], Vec::new());
        let mut command = std::process::Command::new("/bin/true");
        install_pre_exec_given(
            &mut command,
            &policy,
            None,
            None,
            thread_names::Host::measure(),
            None,
        )
        .unwrap();
    }

    #[test]
    fn enforcement_description_names_the_glob_write_refusal() {
        let globbed = SandboxPolicy::for_service(
            Path::new("/svc/state"),
            &["/w/**/target/**".to_string()],
            Vec::new(),
        );
        let described = enforcement_description(&globbed);
        assert!(
            described.contains("write-globs=refused-on-linux[1]"),
            "{described}"
        );
        let plain = SandboxPolicy::for_service(Path::new("/svc/state"), &[], Vec::new());
        let described = enforcement_description(&plain);
        assert!(described.contains("write-globs=none"), "{described}");
    }

    #[test]
    fn the_rule_sets_stay_apart_and_exclude_shared_roots() {
        let mut policy = SandboxPolicy::for_run(Path::new("/work/wt"), &[], Vec::new());
        policy.allow_job_sockets_in(Path::new("/cairn/cells/a/scratch"));
        let (writable, resolvable) = rule_paths(&policy);
        assert!(writable.contains(&PathBuf::from("/dev")));
        assert_eq!(
            resolvable,
            vec![
                PathBuf::from("/work/wt"),
                PathBuf::from("/cairn/cells/a/scratch")
            ]
        );
    }

    #[test]
    fn a_granted_tmpdir_is_writable_live_and_its_sibling_is_refused() {
        let wt = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        let root = base.path().join("scratch");
        let own = root.join("P.1.1.builder");
        std::fs::create_dir_all(&own).unwrap();
        let mut policy = SandboxPolicy {
            worktree: wt.path().to_path_buf(),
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
        policy.grant_tmpdir(&own);
        let mkdir = |dir: &Path| {
            let mut command = std::process::Command::new("/bin/sh");
            command.args(["-c", &format!("mkdir '{}'", dir.display())]);
            install_pre_exec(&mut command, &policy).unwrap();
            command.output().unwrap()
        };

        let inside = own.join("x");
        assert!(mkdir(&inside).status.success());
        assert!(inside.is_dir());

        let sibling = root.join("sibling");
        let refused = mkdir(&sibling);
        assert!(!refused.status.success());
        assert!(
            !sibling.exists(),
            "a sibling under the scratch root is refused"
        );
    }

    #[test]
    fn a_job_directory_grant_never_reaches_the_folders_unconfined_agents_start_in_live() {
        let home = tempfile::tempdir().unwrap();
        let job = home.path().join("scratch/job");
        let tmpdir = home.path().join("replica");
        for dir in [&job, &tmpdir] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let mut policy = SandboxPolicy::for_run(&job, &[], Vec::new());
        policy.grant_tmpdir(&tmpdir);
        let touch = |path: &Path| {
            let mut command = std::process::Command::new("/bin/sh");
            command.args(["-c", &format!(": > '{}'", path.display())]);
            install_pre_exec(&mut command, &policy).unwrap();
            command.output().unwrap()
        };
        assert!(touch(&job.join("ordinary")).status.success());
        assert!(touch(&tmpdir.join("ordinary")).status.success());
        for folder in [
            "agent-start/empty/.git",
            "agy-sessions/job",
            "agy-home",
            "agy-profiles/acc",
        ] {
            let folder = home.path().join(folder);
            std::fs::create_dir_all(&folder).unwrap();
            std::os::unix::fs::symlink(&folder, job.join("alias")).unwrap();
            for path in [folder.join("new.json"), job.join("alias/new.json")] {
                assert!(!touch(&path).status.success(), "{}", path.display());
            }
            assert_eq!(std::fs::read_dir(&folder).unwrap().count(), 0);
            std::fs::remove_file(job.join("alias")).unwrap();
        }
    }

    #[test]
    fn a_default_policy_writes_its_tmpdir_and_no_host_temp_live() {
        let wt = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        let own = base.path().join("own");
        std::fs::create_dir_all(&own).unwrap();
        let mut policy = SandboxPolicy::for_run(wt.path(), &[], Vec::new());
        policy.grant_tmpdir(&own);
        let mkdir = |dir: &Path| {
            let mut command = std::process::Command::new("/bin/sh");
            command.args(["-c", &format!("mkdir '{}'", dir.display())]);
            install_pre_exec(&mut command, &policy).unwrap();
            command.output().unwrap()
        };

        let inside = own.join("x");
        assert!(mkdir(&inside).status.success());
        assert!(inside.is_dir());

        let name = format!("cairn-host-temp-probe-{}", std::process::id());
        for root in crate::host_temp_roots()
            .into_iter()
            .filter(|root| root.is_dir())
        {
            let probe = root.join(&name);
            let out = mkdir(&probe);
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
    fn an_approved_write_crossing_opens_that_path_and_nothing_beside_it_live() {
        let wt = tempfile::tempdir().unwrap();
        let outside = crate::approved_crossing::outside_cairn_state();
        let (a, b) = (outside.path().join("a"), outside.path().join("b"));
        std::fs::write(&a, "before").unwrap();
        std::fs::write(&b, "before").unwrap();
        let policy = SandboxPolicy {
            worktree: wt.path().to_path_buf(),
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
        let write = |policy: &SandboxPolicy, path: &Path| {
            let mut command = std::process::Command::new("/bin/sh");
            command.args(["-c", &format!("echo after > '{}'", path.display())]);
            install_pre_exec(&mut command, policy).unwrap();
            command.output().unwrap()
        };

        assert!(!write(&policy, &a).status.success());
        assert_eq!(std::fs::read_to_string(&a).unwrap(), "before");

        let mut approved = policy.clone();
        approved
            .grant_crossing(&a, cairn_common::executor_protocol::CrossingAccess::Write)
            .unwrap_or_else(|reason| panic!("{reason}"));
        let landed = write(&approved, &a);
        assert!(landed.status.success(), "{landed:?}");
        assert_eq!(std::fs::read_to_string(&a).unwrap(), "after\n");

        assert!(!write(&approved, &b).status.success());
        assert_eq!(
            std::fs::read_to_string(&b).unwrap(),
            "before",
            "a path beside the approved one stays refused"
        );
    }

    #[test]
    fn enforcement_description_names_the_kernel_floor() {
        let policy = SandboxPolicy::for_run(Path::new("/work/wt"), &[], Vec::new());
        let described = enforcement_description(&policy);
        assert!(
            described.contains("kernel-floor=seccomp:deny-tcp-ulp,enosys-io-uring"),
            "{described}"
        );
    }

    #[test]
    fn the_tls_attach_errno_is_classified_as_refused_or_reached() {
        use crate::containment::{classify_io_uring, classify_tls_attach, TlsAttach};
        for errno in [libc::EPERM, libc::ENOENT] {
            assert!(
                matches!(classify_tls_attach(errno), TlsAttach::Refused(_)),
                "{errno}"
            );
        }
        for result in [libc::ENOTCONN, libc::EEXIST, 0] {
            assert!(
                matches!(classify_tls_attach(result), TlsAttach::Reached(_)),
                "{result}"
            );
        }
        assert_eq!(
            classify_tls_attach(libc::EINVAL),
            TlsAttach::Unclassified(libc::EINVAL)
        );
        for errno in [libc::ENOSYS, libc::EPERM] {
            assert!(
                matches!(classify_io_uring(errno), TlsAttach::Refused(_)),
                "{errno}"
            );
        }
        assert!(matches!(classify_io_uring(0), TlsAttach::Reached(_)));
        assert_eq!(
            classify_io_uring(libc::ENOMEM),
            TlsAttach::Unclassified(libc::ENOMEM)
        );
    }

    #[test]
    fn a_probe_whose_spawn_fails_with_a_refusal_errno_is_not_a_refusal_live() {
        use std::os::unix::process::CommandExt;
        for errno in [libc::EPERM, libc::ENOENT] {
            let outcome = crate::containment::run_tls_attach_probe(|command| {
                // SAFETY: the hook only builds an error value.
                unsafe {
                    command.pre_exec(move || Err(std::io::Error::from_raw_os_error(errno)));
                }
                Ok(())
            });
            assert!(outcome.is_err(), "{errno}: {outcome:?}");
        }
    }

    fn status_fields(status: &str) -> (String, String) {
        let field = |name: &str| {
            status
                .lines()
                .find_map(|line| line.strip_prefix(name))
                .map(|value| value.trim().to_string())
                .unwrap_or_default()
        };
        (field("NoNewPrivs:"), field("Seccomp:"))
    }

    fn tls_loaded() -> bool {
        std::fs::read_to_string("/proc/modules")
            .is_ok_and(|modules| modules.lines().any(|line| line.starts_with("tls ")))
    }

    fn non_operator_confinements(root: &Path) -> Vec<(&'static str, crate::Confinement)> {
        vec![
            (
                "fenced",
                crate::Confinement::Fenced(SandboxPolicy::for_run(root, &[], Vec::new())),
            ),
            ("credential floor", crate::Confinement::CredentialFloor),
            ("unconfined", crate::Confinement::Unconfined),
        ]
    }

    fn confined_status(confinement: &crate::Confinement) -> (String, String) {
        let mut command = std::process::Command::new("/bin/sh");
        command.args(["-c", "cat /proc/self/status"]);
        confinement.install_pre_exec(&mut command).unwrap();
        let out = command.output().unwrap();
        assert!(out.status.success(), "{out:?}");
        status_fields(&String::from_utf8_lossy(&out.stdout))
    }

    #[test]
    fn every_non_operator_spawn_is_refused_tcp_ulp_and_nothing_else_live() {
        use std::os::unix::process::CommandExt;

        let root = tempfile::tempdir().unwrap();
        let loaded_before = tls_loaded();
        for (name, confinement) in non_operator_confinements(root.path()) {
            let report = crate::containment::run_tls_attach_probe(|command| {
                confinement.install_pre_exec(command)
            })
            .unwrap_or_else(|why| panic!("{name}: {why}"));
            assert_eq!(
                report,
                crate::containment::TlsAttachReport {
                    control: 0,
                    ulp: libc::EPERM,
                    io_uring: libc::ENOSYS,
                },
                "{name}"
            );

            let mut command = std::process::Command::new("/bin/true");
            confinement.install_pre_exec(&mut command).unwrap();
            // SAFETY: raw socket syscalls on stack data, after the confinement hook ran.
            unsafe {
                command.pre_exec(|| {
                    let socket = libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0);
                    if socket < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    let one: libc::c_int = 1;
                    for (level, name) in [
                        (libc::IPPROTO_TCP, libc::TCP_NODELAY),
                        (libc::SOL_SOCKET, libc::SO_REUSEADDR),
                        (libc::SOL_SOCKET, libc::SO_KEEPALIVE),
                    ] {
                        if libc::setsockopt(
                            socket,
                            level,
                            name,
                            (&one as *const libc::c_int).cast(),
                            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                        ) != 0
                        {
                            return Err(std::io::Error::last_os_error());
                        }
                    }
                    libc::close(socket);
                    Ok(())
                });
            }
            let status = command
                .status()
                .unwrap_or_else(|e| panic!("{name}: an ordinary option was refused: {e}"));
            assert!(status.success(), "{name}");

            let (no_new_privs, seccomp) = confined_status(&confinement);
            assert_eq!(no_new_privs, "1", "{name}");
            assert_eq!(seccomp, "2", "{name}");
        }
        if !loaded_before {
            assert!(!tls_loaded(), "a refused attach loaded the tls module");
        }
    }

    #[test]
    fn an_operator_act_adds_no_filter_and_no_no_new_privs_live() {
        let parent = status_fields(&std::fs::read_to_string("/proc/self/status").unwrap());
        if parent.1 == "2" {
            eprintln!(
                "this test process is already seccomp-filtered, so an operator act's child is filtered by inheritance; only equality with the parent is checked"
            );
        }
        assert_eq!(confined_status(&crate::Confinement::OperatorAct), parent);
    }

    #[test]
    fn a_page_call_policy_describes_its_read_and_network_scope() {
        let policy = SandboxPolicy::for_page_call(
            Path::new("/b/pc/1"),
            &[PathBuf::from("/opt/python/3.12")],
            4321,
        );
        let described = enforcement_description(&policy);
        assert!(described.contains("/opt/python/3.12"), "{described}");
        assert!(
            described.contains("network=tcp-connect-only=4321"),
            "{described}"
        );
        let (writable, resolvable) = rule_paths(&policy);
        assert_eq!(
            writable,
            vec![PathBuf::from("/b/pc/1"), PathBuf::from("/dev")]
        );
        assert_eq!(resolvable, vec![PathBuf::from("/b/pc/1")]);
    }
}
