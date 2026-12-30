use std::ffi::{CStr, CString, OsStr};
use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::OnceLock;

const RUN_USER: &str = "/run/user";

#[derive(Debug, Clone)]
pub(crate) enum RuntimeMask {
    NotNeeded,
    Masked(Mask),
    Unavailable(String),
}

impl RuntimeMask {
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

pub(crate) fn host() -> &'static RuntimeMask {
    static HOST: OnceLock<RuntimeMask> = OnceLock::new();
    HOST.get_or_init(|| {
        detect(
            super::kernel_abi(),
            std::env::var_os("XDG_RUNTIME_DIR").as_deref(),
        )
    })
}

pub(crate) fn runtime_dir() -> Option<PathBuf> {
    let dir = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .filter(|dir| dir.is_absolute())
        // SAFETY: geteuid cannot fail.
        .unwrap_or_else(|| Path::new(RUN_USER).join(unsafe { libc::geteuid() }.to_string()));
    dir.is_dir().then_some(dir)
}

pub(super) fn bucket_runtime_mask() -> io::Result<Option<Mask>> {
    let runtime = std::env::var_os("XDG_RUNTIME_DIR");
    let mut roots = runtime_roots(runtime.as_deref().map(Path::new));
    match std::fs::canonicalize("/run/dbus") {
        Ok(root) if root.is_dir() => {
            roots.retain(|other| !other.starts_with(&root));
            if !roots.iter().any(|other| root.starts_with(other)) {
                roots.push(root);
            }
        }
        Ok(_) => return Err(io::Error::other("unexpected host process broker path")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    if roots
        .iter()
        .any(|root| Path::new("/run/systemd/resolve").starts_with(root))
    {
        return Err(io::Error::other(
            "host process broker mask overlaps resolver state",
        ));
    }
    let mut control_sockets = Vec::new();
    for (path, socket) in [
        ("/run/systemd/private", c"/run/systemd/private"),
        ("/run/docker.sock", c"/run/docker.sock"),
        ("/run/podman/podman.sock", c"/run/podman/podman.sock"),
    ] {
        match std::fs::symlink_metadata(path) {
            Ok(metadata) if metadata.file_type().is_socket() => control_sockets.push(socket),
            Ok(_) => {
                return Err(io::Error::other(format!(
                    "unexpected process control path: {path}"
                )))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error)
                if error.kind() == io::ErrorKind::PermissionDenied
                    && unsafe { libc::geteuid() } != 0
                    && has_root_private_ancestor(Path::new(path)) => {}
            Err(error) => return Err(error),
        }
    }
    if roots.is_empty() && control_sockets.is_empty() {
        return Ok(None);
    }
    let mut mask = Mask::new(roots).map_err(io::Error::other)?;
    mask.control_sockets = control_sockets;
    Ok(Some(mask))
}

fn has_root_private_ancestor(path: &Path) -> bool {
    path.ancestors().skip(1).any(|parent| {
        std::fs::symlink_metadata(parent).is_ok_and(|metadata| {
            metadata.is_dir() && root_private_directory(metadata.uid(), metadata.mode())
        })
    })
}

fn root_private_directory(owner: u32, mode: u32) -> bool {
    owner == 0 && mode & 0o077 == 0
}

fn detect(abi: Option<i32>, runtime: Option<&OsStr>) -> RuntimeMask {
    if abi.is_some_and(|abi| abi >= super::RESOLVE_UNIX_ABI) {
        return RuntimeMask::NotNeeded;
    }
    let roots = runtime_roots(runtime.map(Path::new));
    if roots.is_empty() {
        return RuntimeMask::Unavailable(format!("no {RUN_USER} directory exists to hide"));
    }
    let mask = match Mask::new(roots) {
        Ok(mask) => mask,
        Err(reason) => return RuntimeMask::Unavailable(reason),
    };
    match mask.probe() {
        Ok(()) => RuntimeMask::Masked(mask),
        Err(reason) => RuntimeMask::Unavailable(reason),
    }
}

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

#[derive(Debug, Clone)]
pub(crate) struct Mask {
    roots: Vec<PathBuf>,
    c_roots: Vec<CString>,
    control_sockets: Vec<&'static CStr>,
    uid_map: CString,
    gid_map: CString,
}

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
    ProjectionMount,
    NoNewPrivileges,
    CheckIdentity,
    SetDumpable,
}

impl Step {
    const ALL: [Step; 13] = [
        Step::ReadCwd,
        Step::Unshare,
        Step::UidMap,
        Step::Setgroups,
        Step::GidMap,
        Step::MakePrivate,
        Step::MountMask,
        Step::EnterCwd,
        Step::DropCapabilities,
        Step::ProjectionMount,
        Step::NoNewPrivileges,
        Step::CheckIdentity,
        Step::SetDumpable,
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
            Step::ProjectionMount => "install the projection mounts",
            Step::NoNewPrivileges => "set no-new-privileges",
            Step::CheckIdentity => "confirm the workload credentials",
            Step::SetDumpable => "set proc ownership for namespace mapping",
        }
    }
}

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
        // SAFETY: the id getters cannot fail.
        let (uid, euid, gid, egid) = unsafe {
            (
                libc::getuid(),
                libc::geteuid(),
                libc::getgid(),
                libc::getegid(),
            )
        };
        if uid != euid || gid != egid {
            return Err("the executor runs with set-id credentials".to_string());
        }
        Self::with_identity(roots, uid, gid)
    }

    fn with_identity(
        roots: Vec<PathBuf>,
        uid: libc::uid_t,
        gid: libc::gid_t,
    ) -> Result<Self, String> {
        let c_roots = roots
            .iter()
            .map(|root| CString::new(root.as_os_str().as_bytes()))
            .collect::<Result<_, _>>()
            .map_err(|_| "a runtime directory path contains NUL".to_string())?;
        Ok(Self {
            roots,
            c_roots,
            control_sockets: Vec::new(),
            uid_map: CString::new(format!("{uid} {uid} 1")).expect("digits"),
            gid_map: CString::new(format!("{gid} {gid} 1")).expect("digits"),
        })
    }

    fn probe(&self) -> Result<(), String> {
        let mut command = cairn_common::spawn::command("/bin/true");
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

    pub(super) fn install(&self) -> Result<(), Failure> {
        self.install_view(Some(self), None)
    }

    // WHY: this runs between fork and exec, so it allocates nothing.
    fn install_view(
        &self,
        runtime: Option<&Mask>,
        projection: Option<&ProjectionMask>,
    ) -> Result<(), Failure> {
        let mut cwd = [0 as libc::c_char; libc::PATH_MAX as usize];
        // SAFETY: syscalls on stack data and on C strings this mask owns.
        unsafe {
            // WHY: an open cwd handle would keep the hidden directory reachable, so the cwd is
            // re-entered by path.
            if libc::getcwd(cwd.as_mut_ptr(), cwd.len()).is_null() {
                return Err(failure(Step::ReadCwd));
            }
            if let Some(projection) = projection {
                projection.check_identity()?;
                // WHY: changing UID/GID resets dumpability, which controls ownership of the
                // proc map files. Make the files writable by the child only for map setup.
                set_dumpable(1)?;
            }
            check(
                Step::Unshare,
                libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNS),
            )?;
            write_proc(Step::UidMap, c"/proc/self/uid_map", &self.uid_map)?;
            write_proc(Step::Setgroups, c"/proc/self/setgroups", c"deny")?;
            write_proc(Step::GidMap, c"/proc/self/gid_map", &self.gid_map)?;
            if projection.is_some() {
                set_dumpable(0)?;
            }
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
            if let Some(projection) = projection {
                projection.mount_view()?;
                check(
                    Step::NoNewPrivileges,
                    libc::prctl(
                        libc::PR_SET_NO_NEW_PRIVS,
                        1 as libc::c_ulong,
                        0 as libc::c_ulong,
                        0 as libc::c_ulong,
                        0 as libc::c_ulong,
                    ),
                )?;
            }
            if let Some(runtime) = runtime {
                for root in &runtime.c_roots {
                    mount_mask(root, true, c"mode=0555", Step::MountMask)?;
                }
                for socket in &runtime.control_sockets {
                    check(
                        Step::MountMask,
                        libc::mount(
                            c"/dev/null".as_ptr(),
                            socket.as_ptr(),
                            std::ptr::null(),
                            libc::MS_BIND,
                            std::ptr::null(),
                        ),
                    )?;
                }
            }
            check(Step::EnterCwd, libc::chdir(cwd.as_ptr()))?;
            drop_capabilities()?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct LinuxBucketRoot {
    path: PathBuf,
    c_path: CString,
    device: u64,
    inode: u64,
}

impl LinuxBucketRoot {
    pub fn from_directory(path: &Path, directory: &File) -> io::Result<Self> {
        let metadata = directory.metadata()?;
        let normalized: PathBuf = path.components().collect();
        if !metadata.is_dir()
            || !path.is_absolute()
            || path.parent().is_none()
            || path.as_os_str() != normalized.as_os_str()
            || path
                .components()
                .any(|part| part == std::path::Component::ParentDir)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "bucket backing roots must be normalized absolute directory paths other than /",
            ));
        }
        Ok(Self {
            path: path.to_owned(),
            c_path: CString::new(path.as_os_str().as_bytes())?,
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }

    unsafe fn open_verified(&self) -> Result<OwnedFd, Failure> {
        let fd = open_directory(libc::AT_FDCWD, &self.c_path, 0)?;
        let mut stat = std::mem::MaybeUninit::<libc::stat64>::uninit();
        check(
            Step::ProjectionMount,
            libc::fstat64(fd.as_raw_fd(), stat.as_mut_ptr()),
        )?;
        let stat = stat.assume_init();
        if (stat.st_dev, stat.st_ino) != (self.device, self.inode) {
            return Err(Failure {
                step: Step::ProjectionMount,
                errno: libc::ESTALE,
            });
        }
        Ok(fd)
    }
}

#[derive(Debug, Clone)]
pub(super) struct ProjectionMask {
    namespace: Mask,
    roots: Vec<LinuxBucketRoot>,
    payload: Option<Payload>,
    uid: libc::uid_t,
    gid: libc::gid_t,
}

#[derive(Debug, Clone)]
struct Payload {
    root_index: usize,
    batch: Option<CString>,
    name: CString,
}

impl ProjectionMask {
    pub(super) fn prepare(
        roots: &[LinuxBucketRoot],
        payload: Option<&Path>,
        uid: libc::uid_t,
        gid: libc::gid_t,
    ) -> io::Result<Self> {
        if roots.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "projection masks need at least one backing root",
            ));
        }
        for (index, root) in roots.iter().enumerate() {
            if roots[..index].iter().any(|existing| {
                existing.path.starts_with(&root.path)
                    || root.path.starts_with(&existing.path)
                    || (existing.device, existing.inode) == (root.device, root.inode)
            }) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "projection backing roots must be disjoint",
                ));
            }
        }
        let payload = payload
            .map(|path| {
                roots
                    .iter()
                    .enumerate()
                    .find_map(|(index, root)| {
                        let relative = path.strip_prefix(&root.path).ok()?;
                        let mut components = relative.components();
                        let std::path::Component::Normal(first) = components.next()? else {
                            return None;
                        };
                        match (components.next(), components.next()) {
                            (None, None) => Some((index, None, first)),
                            (Some(std::path::Component::Normal(name)), None) if name == "files" => {
                                Some((index, Some(first), name))
                            }
                            _ => None,
                        }
                    })
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "projection payload must be a direct child or a batch files directory",
                        )
                    })
                    .and_then(|(root_index, batch, name)| {
                        Ok(Payload {
                            root_index,
                            batch: batch
                                .map(|batch| CString::new(batch.as_bytes()))
                                .transpose()?,
                            name: CString::new(name.as_bytes())?,
                        })
                    })
            })
            .transpose()?;
        let namespace = Mask::with_identity(Vec::new(), uid, gid).map_err(io::Error::other)?;
        Ok(Self {
            namespace,
            roots: roots.to_vec(),
            payload,
            uid,
            gid,
        })
    }

    pub(super) fn install(&self, runtime: Option<&Mask>) -> io::Result<()> {
        self.namespace.install_view(runtime, Some(self))?;
        Ok(())
    }

    unsafe fn check_identity(&self) -> Result<(), Failure> {
        if libc::getuid() == self.uid
            && libc::geteuid() == self.uid
            && libc::getgid() == self.gid
            && libc::getegid() == self.gid
        {
            Ok(())
        } else {
            Err(Failure {
                step: Step::CheckIdentity,
                errno: libc::EPERM,
            })
        }
    }

    unsafe fn mount_view(&self) -> Result<(), Failure> {
        for (index, root) in self.roots.iter().enumerate() {
            let target = root.open_verified()?;
            if let Some(payload) = self
                .payload
                .as_ref()
                .filter(|payload| payload.root_index == index)
            {
                mount_payload_view(target.as_raw_fd(), payload)?;
            } else {
                let mask = new_tmpfs(c"000")?;
                readonly(mask.as_raw_fd())?;
                attach_mount(mask.as_raw_fd(), target.as_raw_fd())?;
            }
        }
        Ok(())
    }
}

unsafe fn open_directory(
    parent: libc::c_int,
    path: &CStr,
    resolve: u64,
) -> Result<OwnedFd, Failure> {
    let mut how: libc::open_how = std::mem::zeroed();
    how.flags = (libc::O_PATH | libc::O_DIRECTORY | libc::O_CLOEXEC) as u64;
    how.resolve = resolve | libc::RESOLVE_NO_SYMLINKS;
    projection_fd(libc::syscall(
        libc::SYS_openat2,
        parent,
        path.as_ptr(),
        &how as *const libc::open_how,
        std::mem::size_of_val(&how),
    ))
}

unsafe fn open_child(parent: libc::c_int, name: &CStr) -> Result<OwnedFd, Failure> {
    open_directory(parent, name, libc::RESOLVE_BENEATH | libc::RESOLVE_NO_XDEV)
}

unsafe fn projection_fd(result: libc::c_long) -> Result<OwnedFd, Failure> {
    let fd = result as libc::c_int;
    check(Step::ProjectionMount, fd)?;
    Ok(OwnedFd::from_raw_fd(fd))
}

unsafe fn new_tmpfs(mode: &CStr) -> Result<OwnedFd, Failure> {
    const FSOPEN_CLOEXEC: u32 = 1;
    const FSMOUNT_CLOEXEC: u32 = 1;
    const FSCONFIG_SET_STRING: u32 = 1;
    const FSCONFIG_CMD_CREATE: u32 = 6;
    let context = projection_fd(libc::syscall(
        libc::SYS_fsopen,
        c"tmpfs".as_ptr(),
        FSOPEN_CLOEXEC,
    ))?;
    let fd = context.as_raw_fd();
    check(
        Step::ProjectionMount,
        libc::syscall(
            libc::SYS_fsconfig,
            fd,
            FSCONFIG_SET_STRING,
            c"mode".as_ptr(),
            mode.as_ptr(),
            0u32,
        ) as libc::c_int,
    )?;
    check(
        Step::ProjectionMount,
        libc::syscall(
            libc::SYS_fsconfig,
            fd,
            FSCONFIG_CMD_CREATE,
            std::ptr::null::<libc::c_char>(),
            std::ptr::null::<libc::c_void>(),
            0u32,
        ) as libc::c_int,
    )?;
    projection_fd(libc::syscall(libc::SYS_fsmount, fd, FSMOUNT_CLOEXEC, 0u32))
}

unsafe fn attach_mount(mount: libc::c_int, target: libc::c_int) -> Result<(), Failure> {
    check(
        Step::ProjectionMount,
        libc::syscall(
            libc::SYS_move_mount,
            mount,
            c"".as_ptr(),
            target,
            c"".as_ptr(),
            libc::MOVE_MOUNT_F_EMPTY_PATH | libc::MOVE_MOUNT_T_EMPTY_PATH,
        ) as libc::c_int,
    )
}

unsafe fn mount_payload_view(target: libc::c_int, payload: &Payload) -> Result<(), Failure> {
    let batch = payload
        .batch
        .as_ref()
        .map(|name| open_child(target, name))
        .transpose()?;
    let source = open_child(
        batch.as_ref().map_or(target, AsRawFd::as_raw_fd),
        &payload.name,
    )?;
    // WHY: clone only this directory, without importing nested mounts, and make it
    // read-only before attaching it anywhere in the namespace.
    let detached = projection_fd(libc::syscall(
        libc::SYS_open_tree,
        source.as_raw_fd(),
        c"".as_ptr(),
        libc::OPEN_TREE_CLONE | libc::OPEN_TREE_CLOEXEC | libc::AT_EMPTY_PATH as libc::c_uint,
    ))?;
    readonly(detached.as_raw_fd())?;

    let mask = new_tmpfs(c"0755")?;
    let mask_fd = mask.as_raw_fd();
    let batch = payload
        .batch
        .as_ref()
        .map(|name| create_mount_dir(mask_fd, name, 0o755))
        .transpose()?;
    let destination = create_mount_dir(
        batch.as_ref().map_or(mask_fd, AsRawFd::as_raw_fd),
        &payload.name,
        0o555,
    )?;
    readonly(mask_fd)?;
    attach_mount(mask_fd, target)?;
    attach_mount(detached.as_raw_fd(), destination.as_raw_fd())
}

unsafe fn create_mount_dir(
    parent: libc::c_int,
    name: &CStr,
    mode: libc::mode_t,
) -> Result<OwnedFd, Failure> {
    check(
        Step::ProjectionMount,
        libc::mkdirat(parent, name.as_ptr(), mode),
    )?;
    open_child(parent, name)
}

unsafe fn set_dumpable(value: libc::c_ulong) -> Result<(), Failure> {
    check(
        Step::SetDumpable,
        libc::prctl(
            libc::PR_SET_DUMPABLE,
            value,
            0 as libc::c_ulong,
            0 as libc::c_ulong,
            0 as libc::c_ulong,
        ),
    )
}

unsafe fn mount_mask(root: &CStr, readonly: bool, mode: &CStr, step: Step) -> Result<(), Failure> {
    let flags = libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC;
    let flags = if readonly {
        flags | libc::MS_RDONLY
    } else {
        flags
    };
    check(
        step,
        libc::mount(
            c"tmpfs".as_ptr(),
            root.as_ptr(),
            c"tmpfs".as_ptr(),
            flags,
            mode.as_ptr().cast(),
        ),
    )
}

unsafe fn readonly(fd: libc::c_int) -> Result<(), Failure> {
    // WHY: set flags before exec without clearing existing mount restrictions. A descendant
    // can regain mount capability only in a less-privileged namespace, where Linux locks the
    // inherited overmounts together and locks their read-only flags.
    let attr = libc::mount_attr {
        attr_set: libc::MOUNT_ATTR_RDONLY
            | libc::MOUNT_ATTR_NOSUID
            | libc::MOUNT_ATTR_NODEV
            | libc::MOUNT_ATTR_NOEXEC,
        attr_clr: 0,
        propagation: 0,
        userns_fd: 0,
    };
    check(
        Step::ProjectionMount,
        libc::syscall(
            libc::SYS_mount_setattr,
            fd,
            c"".as_ptr(),
            libc::AT_EMPTY_PATH,
            &attr as *const libc::mount_attr,
            std::mem::size_of_val(&attr),
        ) as libc::c_int,
    )
}

// WHY: exec cannot regain capabilities: Landlock sets no-new-privs, and a namespace that
// maps no host root ignores file capabilities.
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
    fn only_root_private_ancestors_make_inaccessible_brokers_safe_to_omit() {
        use std::os::unix::fs::PermissionsExt as _;

        assert!(root_private_directory(0, 0o700));
        assert!(!root_private_directory(1000, 0o700));
        assert!(!root_private_directory(0, 0o710));
        assert!(!root_private_directory(0, 0o701));

        let fixture = tempfile::tempdir().unwrap();
        let parent = fixture.path().join("private");
        std::fs::create_dir(&parent).unwrap();
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o000)).unwrap();
        let owner = std::fs::symlink_metadata(&parent).unwrap().uid();
        assert_eq!(
            has_root_private_ancestor(&parent.join("broker.sock")),
            owner == 0 || has_root_private_ancestor(&parent)
        );
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    fn identity() -> (libc::uid_t, libc::gid_t) {
        unsafe { (libc::getuid(), libc::getgid()) }
    }

    fn measure(path: &Path) -> LinuxBucketRoot {
        LinuxBucketRoot::from_directory(path, &File::open(path).unwrap()).unwrap()
    }

    #[test]
    fn projection_rejects_a_replaced_directory_but_keeps_the_verified_target_pinned() {
        use std::os::fd::AsFd;

        let fixture = tempfile::tempdir().unwrap();
        let ancestor = fixture.path().join("original");
        let moved = fixture.path().join("moved");
        let path = ancestor.join("backing");
        std::fs::create_dir_all(&path).unwrap();
        let directory = File::open(&path).unwrap();
        let root = LinuxBucketRoot::from_directory(&path, &directory).unwrap();
        let pinned = unsafe { root.open_verified() }.unwrap();

        std::fs::rename(&ancestor, &moved).unwrap();
        std::fs::create_dir_all(&path).unwrap();
        assert_eq!(
            unsafe { root.open_verified() }.unwrap_err().errno,
            libc::ESTALE
        );
        let metadata = File::from(pinned.as_fd().try_clone_to_owned().unwrap())
            .metadata()
            .unwrap();
        assert_eq!(
            metadata.ino(),
            std::fs::metadata(moved.join("backing")).unwrap().ino()
        );
        assert_ne!(metadata.ino(), std::fs::metadata(&path).unwrap().ino());
    }

    #[test]
    fn projection_rejects_a_symlink_to_the_measured_directory() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().join("original");
        let moved = fixture.path().join("moved");
        let path = root.join("backing");
        std::fs::create_dir_all(&path).unwrap();
        let directory = File::open(&path).unwrap();
        let identity = LinuxBucketRoot::from_directory(&path, &directory).unwrap();

        std::fs::rename(&root, &moved).unwrap();
        std::os::unix::fs::symlink(&moved, &root).unwrap();
        assert_eq!(
            unsafe { identity.open_verified() }.unwrap_err().errno,
            libc::ELOOP
        );
    }

    #[test]
    fn projection_paths_reject_overlapping_roots_and_unrelated_payloads() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().join("backing");
        let payload = root.join("mine/files");
        std::fs::create_dir_all(&payload).unwrap();
        let other = fixture.path().join("other");
        std::fs::create_dir(&other).unwrap();
        let alias = root.join("alias");
        std::os::unix::fs::symlink(&other, &alias).unwrap();
        let (uid, gid) = identity();

        let root = measure(&root);
        let roots = std::slice::from_ref(&root);
        assert!(ProjectionMask::prepare(roots, Some(&payload), uid, gid).is_ok());
        assert!(ProjectionMask::prepare(roots, Some(&other), uid, gid).is_err());
        let target = unsafe { root.open_verified() }.unwrap();
        assert_eq!(
            unsafe { open_child(target.as_raw_fd(), c"alias") }
                .unwrap_err()
                .errno,
            libc::ELOOP,
        );
        assert!(ProjectionMask::prepare(&[root, measure(&payload)], None, uid, gid).is_err());
        let slash = Path::new("/");
        assert!(LinuxBucketRoot::from_directory(slash, &File::open(slash).unwrap()).is_err());
        assert!(ProjectionMask::prepare(&[], None, uid, gid).is_err());
    }

    #[test]
    fn projection_refuses_to_start_under_the_wrong_workload_identity() {
        let fixture = tempfile::tempdir().unwrap();
        let (uid, gid) = identity();
        let mask = ProjectionMask::prepare(&[measure(fixture.path())], None, uid ^ 1, gid).unwrap();
        let mut child = cairn_common::spawn::command("/bin/true");
        unsafe {
            child.pre_exec(move || mask.install(None));
        }
        assert_eq!(child.spawn().unwrap_err().raw_os_error(), Some(libc::EPERM));
    }

    #[test]
    #[ignore = "requires a Linux host permitting nested user and mount namespaces"]
    fn projection_masks_and_readonly_payload_survive_nested_namespaces() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().join("backing");
        let payload = root.join("mine/files");
        let sibling = root.join("sibling/files");
        let cache = fixture.path().join("cache");
        let runtime = fixture.path().join("runtime");
        let scratch = fixture.path().join("scratch");
        for dir in [&payload, &sibling, &cache, &runtime, &scratch] {
            std::fs::create_dir_all(dir).unwrap();
        }
        std::fs::write(payload.join("content"), b"mine").unwrap();
        std::fs::write(root.join("mine/.owner"), b"owner").unwrap();
        std::fs::write(sibling.join("content"), b"sibling").unwrap();
        std::fs::write(cache.join("content"), b"cache").unwrap();
        std::fs::write(runtime.join("content"), b"runtime").unwrap();
        let (uid, gid) = identity();

        let script = r#"
deny() {
    if "$@"; then
        printf 'unexpected success: %s\n' "$*" >&2
        exit 1
    fi
}
test ! -e "$2/content"
test ! -e "$3/content"
if test "$6" = ordinary; then
    deny ls "$1"
    deny ls "$2"
    test ! -e "$1/mine/files/content"
else
    test "$(cat "$1/mine/files/content")" = mine
    test ! -e "$1/sibling/files/content"
    test ! -e "$1/mine/.owner"
    deny sh -c 'echo changed >> "$1"' _ "$1/mine/files/content"
    deny touch "$1/mine/files/new"
    deny rm "$1/mine/files/content"
    deny mv "$1/mine/files/content" "$1/mine/files/moved"
    deny chmod 000 "$1/mine/files/content"
    if test "$6" = nested; then
        mount -t tmpfs tmpfs "$4"
        deny umount -l "$1"
        deny umount -l "$2"
        deny umount -l "$1/mine/files"
        deny mount -o remount,bind,rw "$1/mine/files"
        test "$(cat "$1/mine/files/content")" = mine
        test ! -e "$1/sibling/files/content"
        umount "$4"
    else
        deny ls "$2"
        unshare --user --map-root-user --mount /bin/sh -e -c "$5" _ "$1" "$2" "$3" "$4" "" nested
    fi
fi
"#;
        let runtime_mask = Mask::new(vec![runtime.clone()]).unwrap();
        for (mode, own_payload) in [("ordinary", None), ("consumer", Some(payload.as_path()))] {
            let mask =
                ProjectionMask::prepare(&[measure(&root), measure(&cache)], own_payload, uid, gid)
                    .unwrap();
            let runtime_mask = runtime_mask.clone();
            let mut child = cairn_common::spawn::command("/bin/sh");
            child.args(["-e", "-c", script, "_"]);
            child
                .arg(&root)
                .arg(&cache)
                .arg(&runtime)
                .arg(&scratch)
                .arg(script)
                .arg(mode);
            unsafe {
                child.pre_exec(move || mask.install(Some(&runtime_mask)));
            }
            let output = child
                .output()
                .unwrap_or_else(|error| panic!("{mode}: {error}"));
            assert!(
                output.status.success(),
                "{mode}: {}\n{}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
        }
        assert_eq!(std::fs::read(payload.join("content")).unwrap(), b"mine");
        assert_eq!(std::fs::read(sibling.join("content")).unwrap(), b"sibling");
    }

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
