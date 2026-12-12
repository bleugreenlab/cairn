//! Linux sandbox: a landlock ruleset installed in a `pre_exec` hook.
//!
//! landlock is allowlist-only (no deny rules), so each boundary is expressed by
//! *handling* an access right and granting it only beneath named paths;
//! everything else loses that right at the kernel. Two boundaries ride in the
//! one ruleset:
//!
//! - **Writes.** The write rights are granted beneath the writable set (the
//!   worktree, temp and toolchain dirs, session grants). Reads stay
//!   unrestricted so the toolchain (cargo/npm/git/compilers) works.
//! - **Host sockets.** `LANDLOCK_ACCESS_FS_RESOLVE_UNIX` (ABI 9) refuses
//!   `connect(2)` — and `sendmsg(2)` with an explicit address — to a pathname
//!   unix socket whose server was created outside the caller's Landlock domain,
//!   unless the right is granted beneath the socket's real location.
//!   `LANDLOCK_SCOPE_ABSTRACT_UNIX_SOCKET` (ABI 6) does the same for abstract
//!   sockets, with no exceptions. Together they close the session bus, the
//!   systemd and gpg/ssh agents, X11/Wayland, and every same-uid tmux server a
//!   batch did not start itself. A server the job started inside its own fence
//!   stays reachable: within one spawn by domain membership, and across the
//!   job's spawns (which are sibling domains) through the socket-resolvable
//!   set, which is only the cell's scratch and a writable worktree.
//!
//! The write floor is a hard requirement (ABI 2); everything above it is best
//! effort, so an older kernel still runs fenced work with what it can enforce
//! and [`enforcement_description`] says exactly what that is. Below ABI 9 the
//! socket boundary does not exist, and the containment probe measures it as
//! `Ambient` rather than letting the write fence imply it. There, on a host
//! that can build an unprivileged user namespace, [`user_runtime`] hides the
//! user manager's runtime directory from every fenced spawn instead.
//!
//! A page-call policy ([`SandboxPolicy::for_page_call`]) narrows two more
//! axes in the same ruleset. Its read scope is an allowlist, so the ruleset
//! also handles the read rights and grants them only beneath the allowlist
//! and the writable set. Its network scope is the relay port, so from ABI 4
//! the ruleset handles TCP connect and bind and grants connect to that port
//! alone; below ABI 4 it cannot, and the containment probe measures egress
//! as ambient there. UDP is never confined by Landlock.
//!
//! Not enforced on Linux: the sensitive-read denylist of a broad-read policy
//! (landlock would require allowlisting every readable root minus the
//! denylist), and signal scoping (`LANDLOCK_SCOPE_SIGNAL`), which would stop a
//! batch signalling its own job's processes from earlier batches and terminals.

pub(crate) mod user_runtime;

use super::{NetworkScope, ReadScope, SandboxPolicy};
use std::io;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;

use landlock::{
    Access, AccessFs, AccessNet, BitFlags, CompatLevel, Compatible, NetPort, Ruleset, RulesetAttr,
    RulesetCreatedAttr, Scope, ABI,
};

/// The first ABI that can confine TCP connect and bind.
pub(crate) const NET_TCP_ABI: i32 = 4;

/// The ABI every fenced spawn requires. ABI 1 cannot grant REFER, so it
/// rejects cross-directory rename/link with EXDEV and breaks package managers
/// that stage files in a temp directory before moving them into the checkout.
const FLOOR_ABI: ABI = ABI::V2;

/// The newest ABI whose rights this build asks for when the kernel offers them.
const TARGET_ABI: ABI = ABI::V9;

/// The first ABI that can refuse a pathname unix socket.
pub(crate) const RESOLVE_UNIX_ABI: i32 = 9;

/// The first ABI that can scope abstract unix sockets to the domain.
pub(crate) const ABSTRACT_SCOPE_ABI: i32 = 6;

/// Every right the ruleset handles. Handling a right is what takes it away
/// from everything not granted it.
fn handled_rights() -> BitFlags<AccessFs> {
    AccessFs::from_write(TARGET_ABI)
}

/// What the writable set is granted: every handled right except
/// `ResolveUnix`.
///
/// This exclusion is load-bearing. The writable set contains `/tmp`, `/dev`,
/// toolchain caches and job scratch directories, and granting the full write set beneath
/// them would re-open `/tmp/tmux-<uid>`, `/tmp/ssh-*`, `/dev/log` and every
/// other job's sockets -- exactly the crossings the socket boundary closes.
fn writable_grant() -> BitFlags<AccessFs> {
    handled_rights() & !AccessFs::ResolveUnix
}

/// What the socket-resolvable set is granted: `ResolveUnix` alone.
fn resolvable_grant() -> BitFlags<AccessFs> {
    AccessFs::ResolveUnix.into()
}

/// The running kernel's Landlock ABI, or `None` when Landlock is not
/// implemented or not enabled.
///
/// Read from the kernel rather than from this crate's constants: the same
/// ruleset is a different guarantee on a different kernel, and the socket
/// boundary in particular exists only from ABI 9.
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

/// The rights and scopes a ruleset built here actually enforces on a kernel at
/// `version`: the handled rights the kernel knows, and the abstract-socket
/// scope from ABI 6.
fn effective_on(version: Option<i32>) -> (BitFlags<AccessFs>, bool) {
    let abi = abi_from_kernel(version.unwrap_or(0));
    (
        handled_rights() & AccessFs::from_write(abi),
        version.is_some_and(|v| v >= ABSTRACT_SCOPE_ABI),
    )
}

/// The landlock ruleset this build installs on this kernel, as text that moves
/// whenever the enforcement does.
///
/// The kernel's ABI is part of it because the same paths under a different
/// ABI are a different guarantee: ABI 2 grants REFER where ABI 1 does not, and
/// only ABI 9 refuses a pathname socket. A measurement taken on one kernel is
/// therefore not a measurement of the other. The ABI is read from the running
/// kernel, and the rights are derived from it rather than observed; the probe
/// is what observes them.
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
        ReadScope::Withholding { .. } => "withholding refused-on-linux".to_string(),
    };
    let network = match &policy.reach.network {
        NetworkScope::Ambient => "ambient".to_string(),
        NetworkScope::RelayOnly { port } => format!(
            "tcp-connect-only={port} enforced={}",
            version.is_some_and(|v| v >= NET_TCP_ABI)
        ),
        NetworkScope::Loopback { .. } => "loopback refused-on-linux".to_string(),
    };
    format!(
        "landlock kernel-abi={} floor={FLOOR_ABI:?} handled={rights:?} scopes=[{}] available={} write-allow=[{}] resolve-unix-allow=[{}] reads={reads} network={network} withheld-logins=[{}] user-runtime={}",
        version.map_or_else(|| "none".to_string(), |v| v.to_string()),
        if abstract_scoped { "AbstractUnixSocket" } else { "" },
        is_available(),
        writable.join(","),
        resolvable.join(","),
        // Landlock cannot withhold one path under a home it leaves readable,
        // so a withheld login loses only its environment here.
        policy
            .withheld_logins
            .iter()
            .map(|tool| format!("{}:environment-only", tool.provider))
            .collect::<Vec<_>>()
            .join(","),
        user_runtime::host().summary(),
    )
}

/// Probe whether the running kernel supports the write floor (ABI ≥ 2).
///
/// Creates (but does not enforce) a ruleset; the `landlock_create_ruleset`
/// syscall fails on kernels without landlock or with it disabled.
pub fn is_available() -> bool {
    Ruleset::default()
        .set_compatibility(CompatLevel::HardRequirement)
        .handle_access(AccessFs::from_write(FLOOR_ABI))
        .and_then(|r| r.create())
        .is_ok()
}

/// Why this kernel cannot apply the write floor, read once per process: a
/// kernel's Landlock support is fixed at boot. See [`crate::fence_unavailable`].
pub(crate) fn fence_unavailable() -> Option<String> {
    static REASON: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    REASON
        .get_or_init(|| crate::landlock_floor_shortfall(kernel_abi(), is_available()))
        .clone()
}

/// Install a `pre_exec` hook that confines the child's writes to the policy's
/// writable set and its unix-socket connections to its own domain plus the
/// socket-resolvable set. Fail-closed: if the write floor cannot be applied,
/// the spawn fails rather than running unconfined.
///
/// What can be known before the fork is refused here, with its reason: a
/// kernel without the write floor, and a policy Landlock cannot express. A
/// failure inside the hook reaches the parent only as an errno, so the hook
/// is the backstop for what only the child can discover.
///
/// For a read-only-checkout policy the live checkout is absent from
/// [`SandboxPolicy::writable_paths`] and from
/// [`SandboxPolicy::socket_resolvable_paths`], so both boundaries exclude it
/// without a Linux-specific branch.
///
/// Below ABI 9, on a host whose [`user_runtime::host`] measured the mask as
/// buildable, the hook first hides the user runtime directory; a spawn whose
/// mask fails is refused like one whose write floor fails.
pub fn install_pre_exec(cmd: &mut std::process::Command, policy: &SandboxPolicy) -> io::Result<()> {
    install_pre_exec_given(cmd, policy, fence_unavailable())
}

/// [`install_pre_exec`] on a host whose ability to fence is `unavailable`.
fn install_pre_exec_given(
    cmd: &mut std::process::Command,
    policy: &SandboxPolicy,
    unavailable: Option<String>,
) -> io::Result<()> {
    // Keep clients such as libsystemd-linked tmux from discovering the host
    // user manager. On its own this is not isolation: an explicit address
    // still reaches a socket the runtime mask or Landlock does not cover.
    cmd.env_remove("DBUS_SESSION_BUS_ADDRESS");
    cmd.env_remove("XDG_RUNTIME_DIR");
    if let Some(reason) = unavailable {
        return Err(crate::fence_unavailable_error(&reason));
    }
    let runtime_mask = match user_runtime::host() {
        user_runtime::RuntimeMask::Masked(mask) => Some(mask.clone()),
        _ => None,
    };
    let (writable, resolvable) = rule_paths(policy);
    // Landlock allow-lists, so it cannot withhold a subtree inside a readable
    // tree, and a preview's reads are its boundary. Refuse the spawn rather
    // than run branch code with the operator's home readable.
    if matches!(policy.reach.reads, ReadScope::Withholding { .. })
        || matches!(policy.reach.network, NetworkScope::Loopback { .. })
    {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "a branch-preview policy withholds the operator's home, which Landlock cannot enforce; previews run on macOS",
        ));
    }
    let readable = match &policy.reach.reads {
        ReadScope::Broad => None,
        ReadScope::Allowlist { roots } => Some(roots.clone()),
        ReadScope::Withholding { .. } => unreachable!("refused above"),
    };
    let relay = match &policy.reach.network {
        NetworkScope::Ambient => None,
        NetworkScope::RelayOnly { port } => Some(*port),
        NetworkScope::Loopback { .. } => unreachable!("refused above"),
    };

    // SAFETY: the closure runs in the forked child before exec. The mask makes
    // only syscalls on prepared data; the ruleset calls landlock syscalls and
    // allocates -- no shared-state mutation that would be unsafe across the
    // fork.
    unsafe {
        cmd.pre_exec(move || {
            if let Some(mask) = &runtime_mask {
                mask.install()?;
            }
            restrict(&writable, &resolvable, readable.as_deref(), relay)
        });
    }
    Ok(())
}

/// The two rule sets a policy installs, never merged: the writable set (which
/// gets every handled right but `ResolveUnix`) and the socket-resolvable set
/// (which gets `ResolveUnix` alone).
fn rule_paths(policy: &SandboxPolicy) -> (Vec<PathBuf>, Vec<PathBuf>) {
    let mut writable = policy.writable_paths();
    // /dev is I/O plumbing (tty, null, fd) and must stay writable.
    writable.push(PathBuf::from("/dev"));
    (writable, policy.socket_resolvable_paths())
}

fn restrict(
    writable: &[PathBuf],
    resolvable: &[PathBuf],
    readable: Option<&[PathBuf]>,
    relay: Option<u16>,
) -> io::Result<()> {
    // An ordinary fence makes only the write floor (ABI 2) a hard requirement
    // and takes everything above it (TRUNCATE, IOCTL_DEV, RESOLVE_UNIX, the
    // abstract-socket scope, TCP) best effort, so an older kernel drops what
    // it cannot enforce rather than refusing to run fenced work.
    //
    // A page-call policy (a read allow-list) makes the whole target ABI a hard
    // requirement instead. Its reads, its pathname-socket confinement
    // (`RESOLVE_UNIX`, ABI 9) and its TCP confinement (ABI 4) are the boundary,
    // not best-effort hardening: a kernel that cannot enforce one of them must
    // refuse the spawn, because the containment probe measures the edge as
    // refused and placement would otherwise admit a machine where a page
    // batch reaches `/run/user/<uid>/bus`, a tmux server, or the ssh agent.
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

    // A missing path yields no fd and is skipped: nothing can be written or
    // bound there anyway. On a kernel without RESOLVE_UNIX the resolvable
    // rules carry no right it knows, and best effort drops them.
    // With reads handled, the writable set must also keep its reads.
    let write_grant = match readable {
        None => writable_grant(),
        Some(_) => handled & !AccessFs::ResolveUnix,
    };
    let mut ruleset = ruleset
        .add_rules(landlock::path_beneath_rules(writable, write_grant))
        .map_err(to_io)?
        .add_rules(landlock::path_beneath_rules(resolvable, resolvable_grant()))
        .map_err(to_io)?;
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

/// A ruleset failure as the hook's error. Only an errno crosses back to the
/// parent (std substitutes EINVAL for an error without one), so the
/// syscall's own errno is kept where the failure carries it: ENOSYS or
/// EOPNOTSUPP says what happened, EINVAL says nothing.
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

    /// On a kernel with no Landlock the fenced spawn is refused before the
    /// fork, with words naming Landlock, rather than failing in the hook and
    /// reaching the caller as `Invalid argument (os error 22)`.
    #[test]
    fn a_kernel_without_landlock_refuses_the_spawn_naming_landlock() {
        let policy = SandboxPolicy::for_run(Path::new("/work/wt"), &[], Vec::new());
        let mut command = std::process::Command::new("/bin/true");
        let refused = install_pre_exec_given(
            &mut command,
            &policy,
            crate::landlock_floor_shortfall(None, false),
        )
        .expect_err("no fence, no spawn");
        assert_eq!(refused.kind(), io::ErrorKind::Unsupported);
        assert_eq!(refused.raw_os_error(), None);
        let message = refused.to_string();
        assert!(message.contains("no Landlock (ABI none)"), "{message}");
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

    /// Live, through the same `install_pre_exec` a batch gets: the granted
    /// directory takes a `mkdir` and its sibling under the root refuses one.
    /// Not skipped without Landlock: the fence fails closed there, and so does
    /// this.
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

    /// Live, through the same `install_pre_exec` a batch gets and the default
    /// policy a batch is built from: the spawn's own `$TMPDIR` takes a write
    /// and no host temp root does, this process's own temp directory included.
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

    /// Live, through the same `install_pre_exec` a batch gets: an approved
    /// crossing reruns under the denied attempt's policy plus the one path, so
    /// the refused write to A lands and a write to B beside it is still
    /// refused. Linux recovers no denied path on its own, so the path here is
    /// the test's; what is under test is that the grant is exactly one rule.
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
