//! The user runtime directory, hidden from fenced work on kernels whose
//! Landlock cannot refuse a pathname unix socket (ABI < 9).
//!
//! `/run/user/<uid>` holds the user manager's D-Bus socket and its private
//! socket. Either one lets `systemd-run --user`, `systemctl --user` or a
//! libsystemd-linked tmux start processes in units outside the fence, its
//! cgroup and its ptrace rule. From ABI 9 `RESOLVE_UNIX` refuses those
//! sockets. Below it, a fenced child instead runs in a private user and mount
//! namespace in which `/run/user` (and the executor's `XDG_RUNTIME_DIR`, when
//! that lives elsewhere) is an empty read-only tmpfs. The uid and gid map to
//! themselves, so ownership and `id` are unchanged for everything the
//! executor's user owns; files of unmapped owners such as root read as
//! `nobody`.
//!
//! Whether a host can build that namespace is measured once, in the trusted
//! executor before its first fenced spawn, by a child that builds it and exits
//! without exec. A host that can is then held to it: every fenced spawn builds
//! the namespace before Landlock and is refused if any step fails, so no spawn
//! silently runs unmasked. A host that cannot runs fenced work without the
//! mask, and the containment probe reports its runtime directory as reachable.
//! The measured Ubuntu 24.04 hosts refuse the uid map with EPERM; the probe
//! does not isolate which host policy causes that refusal.
//!
//! This hides paths; it is not a socket boundary. A socket inode reachable by
//! another path (a bind mount or hard link elsewhere), the system bus, TCP and
//! descriptors a caller deliberately passes down stay outside it. Another
//! process's `/proc/<pid>/root` still shows the unmasked tree, which Landlock's
//! ptrace rule closes for every process outside the child's domain. The
//! namespace's capabilities are dropped before Landlock, so untrusted code
//! never holds one, and Landlock refuses every mount change afterwards; a
//! nested namespace the child builds inherits the mask as locked mounts.

use std::ffi::{CStr, CString, OsStr};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;

/// The parent of every per-user runtime directory on a systemd host.
const RUN_USER: &str = "/run/user";

/// How this host keeps fenced work away from the user runtime directory.
#[derive(Debug, Clone)]
pub(crate) enum RuntimeMask {
    /// Landlock refuses pathname sockets served from outside the fence.
    NotNeeded,
    /// Every fenced spawn runs with these directories hidden.
    Masked(Mask),
    /// This host cannot hide them, for the stated reason.
    Unavailable(String),
}

impl RuntimeMask {
    /// One line for the enforcement description, which moves whenever what a
    /// fenced spawn gets on this host does.
    pub(crate) fn summary(&self) -> String {
        match self {
            Self::NotNeeded => "not-needed".to_string(),
            Self::Masked(mask) => format!(
                "masked=[{}]",
                mask.roots
                    .iter()
                    .map(|root| root.to_string_lossy())
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            Self::Unavailable(reason) => format!("unavailable ({reason})"),
        }
    }
}

/// This host's answer, measured on first use and then fixed for the process.
pub(crate) fn host() -> &'static RuntimeMask {
    static HOST: OnceLock<RuntimeMask> = OnceLock::new();
    HOST.get_or_init(|| {
        detect(
            super::kernel_abi(),
            std::env::var_os("XDG_RUNTIME_DIR").as_deref(),
        )
    })
}

/// The executor's own runtime directory, where its user bus is served:
/// `XDG_RUNTIME_DIR` when set, else `/run/user/<euid>`.
pub(crate) fn runtime_dir() -> Option<PathBuf> {
    let dir = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .filter(|dir| dir.is_absolute())
        // SAFETY: geteuid cannot fail.
        .unwrap_or_else(|| Path::new(RUN_USER).join(unsafe { libc::geteuid() }.to_string()));
    dir.is_dir().then_some(dir)
}

fn detect(abi: Option<i32>, runtime: Option<&OsStr>) -> RuntimeMask {
    if abi.is_some_and(|abi| abi >= super::RESOLVE_UNIX_ABI) {
        return RuntimeMask::NotNeeded;
    }
    let mask = match Mask::new(runtime_roots(runtime.map(Path::new))) {
        Ok(mask) => mask,
        Err(reason) => return RuntimeMask::Unavailable(reason),
    };
    match mask.probe() {
        Ok(()) => RuntimeMask::Masked(mask),
        Err(reason) => RuntimeMask::Unavailable(reason),
    }
}

/// The directories to hide: `/run/user` and a runtime directory outside it,
/// canonical and existing. A directory that is an ancestor of one already
/// chosen is never masked, since that would hide system state such as
/// `/run/systemd/resolve`.
fn runtime_roots(runtime: Option<&Path>) -> Vec<PathBuf> {
    let mut roots: Vec<PathBuf> = Vec::new();
    for candidate in std::iter::once(Path::new(RUN_USER)).chain(runtime) {
        let Ok(root) = std::fs::canonicalize(candidate) else {
            continue;
        };
        let nested_or_ancestor = roots
            .iter()
            .any(|chosen| root.starts_with(chosen) || chosen.starts_with(&root));
        if root.is_dir() && !nested_or_ancestor {
            roots.push(root);
        }
    }
    roots
}

/// The namespace a fenced spawn builds, prepared in the parent so the forked
/// child only makes syscalls on data it already holds.
#[derive(Debug, Clone)]
pub(crate) struct Mask {
    roots: Vec<PathBuf>,
    c_roots: Vec<CString>,
    uid_map: CString,
    gid_map: CString,
}

/// One step of [`Mask::install`], named so a refused probe says which.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Step {
    ReadCwd = 1,
    Unshare,
    UidMap,
    Setgroups,
    GidMap,
    MakePrivate,
    MountMask,
    EnterCwd,
    DropCapabilities,
}

impl Step {
    const ALL: [Step; 9] = [
        Step::ReadCwd,
        Step::Unshare,
        Step::UidMap,
        Step::Setgroups,
        Step::GidMap,
        Step::MakePrivate,
        Step::MountMask,
        Step::EnterCwd,
        Step::DropCapabilities,
    ];

    fn describe(self) -> &'static str {
        match self {
            Step::ReadCwd => "read the working directory",
            Step::Unshare => "unshare a user and mount namespace",
            Step::UidMap => "write /proc/self/uid_map",
            Step::Setgroups => "write /proc/self/setgroups",
            Step::GidMap => "write /proc/self/gid_map",
            Step::MakePrivate => "make the mount tree private",
            Step::MountMask => "mount over the user runtime directory",
            Step::EnterCwd => "re-enter the working directory",
            Step::DropCapabilities => "drop the namespace's capabilities",
        }
    }
}

/// A failed step and its errno.
#[derive(Debug, Clone, Copy)]
pub(super) struct Failure {
    step: Step,
    errno: i32,
}

impl From<Failure> for io::Error {
    fn from(failure: Failure) -> Self {
        io::Error::from_raw_os_error(failure.errno)
    }
}

impl Mask {
    fn new(roots: Vec<PathBuf>) -> Result<Self, String> {
        if roots.is_empty() {
            return Err(format!("no {RUN_USER} directory exists to hide"));
        }
        // SAFETY: the id getters cannot fail.
        let (uid, euid, gid, egid) = unsafe {
            (
                libc::getuid(),
                libc::geteuid(),
                libc::getgid(),
                libc::getegid(),
            )
        };
        // Mapping an id into a new namespace unprivileged needs the real id
        // to be the effective one.
        if uid != euid || gid != egid {
            return Err("the executor runs with set-id credentials".to_string());
        }
        let c_roots = roots
            .iter()
            .map(|root| CString::new(root.as_os_str().as_bytes()))
            .collect::<Result<_, _>>()
            .map_err(|_| "a runtime directory path contains NUL".to_string())?;
        Ok(Self {
            roots,
            c_roots,
            uid_map: CString::new(format!("{uid} {uid} 1")).expect("digits"),
            gid_map: CString::new(format!("{gid} {gid} 1")).expect("digits"),
        })
    }

    /// Build the namespace in a child that exits without exec, and report
    /// which step refused, if one did.
    fn probe(&self) -> Result<(), String> {
        let mut command = Command::new("/bin/true");
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mask = self.clone();
        // SAFETY: `install` makes only syscalls on data prepared above, and
        // the report is one write to the child's own stdout. The child exits
        // before exec, which std reads as a successful spawn.
        unsafe {
            command.pre_exec(move || {
                let code = match mask.install() {
                    Ok(()) => 0,
                    Err(failure) => {
                        let errno = failure.errno.to_le_bytes();
                        let report = [failure.step as u8, errno[0], errno[1], errno[2], errno[3]];
                        libc::write(1, report.as_ptr().cast(), report.len());
                        1
                    }
                };
                libc::_exit(code)
            });
        }
        let output = command
            .output()
            .map_err(|error| format!("the namespace probe could not start: {error}"))?;
        if output.status.success() {
            return Ok(());
        }
        match output.stdout[..] {
            [step, a, b, c, d] => {
                let step = Step::ALL
                    .into_iter()
                    .find(|candidate| *candidate as u8 == step)
                    .map_or("an unknown step", Step::describe);
                Err(format!(
                    "could not {step}: {}",
                    io::Error::from_raw_os_error(i32::from_le_bytes([a, b, c, d]))
                ))
            }
            _ => Err(format!("the namespace probe exited {}", output.status)),
        }
    }

    /// Build the namespace in the forked child, before Landlock. Makes only
    /// syscalls on prepared data and allocates nothing.
    pub(super) fn install(&self) -> Result<(), Failure> {
        let mut cwd = [0 as libc::c_char; libc::PATH_MAX as usize];
        // SAFETY: syscalls on stack data and on C strings this mask owns.
        unsafe {
            // The working directory was entered before the mask, so a cwd
            // inside a hidden directory would still reach it. Re-resolve it
            // by path afterwards; a hidden one no longer exists.
            if libc::getcwd(cwd.as_mut_ptr(), cwd.len()).is_null() {
                return Err(failure(Step::ReadCwd));
            }
            check(
                Step::Unshare,
                libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNS),
            )?;
            write_proc(Step::UidMap, c"/proc/self/uid_map", &self.uid_map)?;
            write_proc(Step::Setgroups, c"/proc/self/setgroups", c"deny")?;
            write_proc(Step::GidMap, c"/proc/self/gid_map", &self.gid_map)?;
            check(
                Step::MakePrivate,
                libc::mount(
                    std::ptr::null(),
                    c"/".as_ptr(),
                    std::ptr::null(),
                    libc::MS_REC | libc::MS_PRIVATE,
                    std::ptr::null(),
                ),
            )?;
            for root in &self.c_roots {
                check(
                    Step::MountMask,
                    libc::mount(
                        c"tmpfs".as_ptr(),
                        root.as_ptr(),
                        c"tmpfs".as_ptr(),
                        libc::MS_RDONLY | libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
                        c"mode=0555".as_ptr().cast(),
                    ),
                )?;
            }
            check(Step::EnterCwd, libc::chdir(cwd.as_ptr()))?;
            drop_capabilities()?;
        }
        Ok(())
    }
}

/// Clear the effective, permitted and inheritable sets the new namespace
/// granted. Ambient was already empty, and with no permitted capability an
/// exec cannot gain one: Landlock sets no-new-privs, and file capabilities are
/// ignored in a namespace that does not map host root.
unsafe fn drop_capabilities() -> Result<(), Failure> {
    #[repr(C)]
    struct Header {
        version: u32,
        pid: libc::c_int,
    }
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct Data {
        effective: u32,
        permitted: u32,
        inheritable: u32,
    }
    const LINUX_CAPABILITY_VERSION_3: u32 = 0x2008_0522;
    let header = Header {
        version: LINUX_CAPABILITY_VERSION_3,
        pid: 0,
    };
    let data = [Data {
        effective: 0,
        permitted: 0,
        inheritable: 0,
    }; 2];
    check(
        Step::DropCapabilities,
        libc::syscall(libc::SYS_capset, &header as *const Header, data.as_ptr()) as libc::c_int,
    )
}

fn failure(step: Step) -> Failure {
    Failure {
        step,
        errno: io::Error::last_os_error().raw_os_error().unwrap_or(0),
    }
}

fn check(step: Step, result: libc::c_int) -> Result<(), Failure> {
    if result < 0 {
        Err(failure(step))
    } else {
        Ok(())
    }
}

unsafe fn write_proc(step: Step, path: &CStr, value: &CStr) -> Result<(), Failure> {
    let fd = libc::open(path.as_ptr(), libc::O_WRONLY | libc::O_CLOEXEC);
    if fd < 0 {
        return Err(failure(step));
    }
    let bytes = value.to_bytes();
    let written = libc::write(fd, bytes.as_ptr().cast(), bytes.len());
    let result = if written < 0 {
        Err(failure(step))
    } else if written as usize != bytes.len() {
        Err(Failure {
            step,
            errno: libc::EIO,
        })
    } else {
        Ok(())
    };
    libc::close(fd);
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_kernel_that_refuses_outside_sockets_needs_no_mask() {
        assert!(matches!(
            detect(Some(super::super::RESOLVE_UNIX_ABI), None),
            RuntimeMask::NotNeeded
        ));
    }

    #[test]
    fn the_roots_never_include_an_ancestor_of_the_user_runtime_root() {
        let outside = tempfile::tempdir().unwrap();
        let roots = runtime_roots(Some(outside.path()));
        assert!(roots.contains(&std::fs::canonicalize(outside.path()).unwrap()));
        assert!(runtime_roots(Some(Path::new("/")))
            .iter()
            .all(|root| root != Path::new("/")));
        if Path::new(RUN_USER).is_dir() {
            assert!(runtime_roots(Some(Path::new("/run")))
                .iter()
                .all(|root| root != Path::new("/run")));
        }
    }
}
