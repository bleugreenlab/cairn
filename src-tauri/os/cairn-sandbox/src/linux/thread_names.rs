use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::sync::OnceLock;
use std::thread::JoinHandle;

use super::seccomp::{
    data_arg_low, jump, statement, AUDIT_ARCH, BPF_ABS, BPF_JEQ, BPF_JMP, BPF_K, BPF_LD, BPF_RET,
    BPF_W, DATA_ARCH, DATA_NR, SECCOMP_RET_ALLOW,
};
use crate::SandboxPolicy;

const SECCOMP_RET_USER_NOTIF: u32 = 0x7fc0_0000;
const SECCOMP_SET_MODE_FILTER: libc::c_uint = 1;
const FILTER_NEW_LISTENER: libc::c_ulong = 1 << 3;
const FILTER_WAIT_KILLABLE_RECV: libc::c_ulong = 1 << 5;
const NOTIF_FD_SYNC_WAKE_UP: libc::c_ulong = 1;
const ADDFD_SEND: u32 = 1 << 1;
const RESPOND_CONTINUE: u32 = 1;

const IOCTL_RECV: u32 = 0xc050_2100;
const IOCTL_SEND: u32 = 0xc018_2101;
const IOCTL_ID_VALID: u32 = 0x4008_2102;
const IOCTL_ADDFD: u32 = 0x4018_2103;
const IOCTL_SET_FLAGS: u32 = 0x4008_2104;

// WHY: libcuda's own call, a C `fopen(path, "w")`. A seccomp filter cannot read the path, so every
// open with this exact shape reaches the supervisor.
const NAMING_FLAGS: libc::c_int = libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC;
const NAMING_MODE: u32 = 0o666;

const REJECTED: u8 = 0;
const ACCEPTED: u8 = 1;
// WHY: the forked child inherits the supervisor's end of the channel too, so it never reads an end
// of file if the supervisor is gone; only a timeout bounds that wait.
const ACCEPTANCE_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

const PATH_WINDOW: usize = 40;
const SMALLEST_PAGE: u64 = 4096;
const NVIDIA_CONTROL: &str = "/dev/nvidiactl";

#[repr(C)]
#[derive(Clone, Copy)]
struct Notification {
    id: u64,
    pid: u32,
    flags: u32,
    nr: i32,
    arch: u32,
    instruction_pointer: u64,
    args: [u64; 6],
}

#[repr(C)]
struct Response {
    id: u64,
    val: i64,
    error: i32,
    flags: u32,
}

#[repr(C)]
struct AddDescriptor {
    id: u64,
    flags: u32,
    source: u32,
    target: u32,
    target_flags: u32,
}

const _: () = assert!(std::mem::size_of::<Notification>() == 80);
const _: () = assert!(std::mem::size_of::<Response>() == 24);
const _: () = assert!(std::mem::size_of::<AddDescriptor>() == 24);

#[derive(Debug, Clone, Copy)]
pub(super) struct Host {
    pub(super) nvidia: bool,
    pub(super) executor_unit: bool,
    pub(super) kernel_shortfall: fn() -> Option<&'static str>,
}

impl Host {
    pub(super) fn measure() -> Self {
        static EXECUTOR_UNIT: OnceLock<bool> = OnceLock::new();
        Self {
            nvidia: Path::new(NVIDIA_CONTROL).exists(),
            executor_unit: *EXECUTOR_UNIT
                .get_or_init(cairn_common::service::this_process_is_the_executor_unit),
            kernel_shortfall,
        }
    }
}

pub(super) fn withheld(policy: &SandboxPolicy, host: Host) -> Option<String> {
    if !policy.reach.own_thread_names {
        return Some("not in this policy".to_string());
    }
    if !host.nvidia {
        return Some(format!("no {NVIDIA_CONTROL}"));
    }
    // WHY: when the supervising process dies, the kernel answers every waiting and later matching
    // open with ENOSYS. Only a systemd unit promises that no command outlives its executor.
    if !host.executor_unit {
        return Some("this process is not the executor's systemd unit".to_string());
    }
    (host.kernel_shortfall)().map(str::to_string)
}

pub(super) fn describe(policy: &SandboxPolicy, host: Host) -> String {
    match withheld(policy, host) {
        None => "brokered".to_string(),
        Some(reason) => format!("refused ({reason})"),
    }
}

pub(super) const LAUNCHER_UNSUPERVISED: &str =
    "the command launcher does not carry the thread-name supervisor";

pub(super) fn launcher_loses_supervision(policy: &SandboxPolicy, host: Host) -> bool {
    withheld(policy, host).is_none()
}

pub(super) fn describe_launcher(policy: &SandboxPolicy, host: Host) -> String {
    let reason = withheld(policy, host).unwrap_or_else(|| LAUNCHER_UNSUPERVISED.to_string());
    format!("refused ({reason})")
}

// WHY: a filter cannot be removed once installed, so support is learned on a thread that exits, not
// on the spawn itself. A seccomp filter and no-new-privs both bind only the calling thread.
fn kernel_shortfall() -> Option<&'static str> {
    static SHORTFALL: OnceLock<Option<String>> = OnceLock::new();
    SHORTFALL
        .get_or_init(|| {
            let probe = std::thread::Builder::new()
                .name("fence-name-probe".to_string())
                .spawn(|| {
                    let filter = naming_filter();
                    // SAFETY: prctl and seccomp act on this thread only, with a live program.
                    unsafe {
                        if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
                            return Err(last_errno());
                        }
                        let listener = OwnedFd::from_raw_fd(listen(&filter)?);
                        wake_on_the_callers_cpu(listener.as_raw_fd())
                    }
                });
            let measured = match probe {
                Ok(probe) => probe.join().unwrap_or(Err(libc::EINVAL)),
                Err(error) => Err(error.raw_os_error().unwrap_or(libc::EAGAIN)),
            };
            match measured {
                Ok(()) => None,
                Err(libc::EBUSY) => {
                    Some("an outer fence already supervises this process".to_string())
                }
                Err(errno) => Some(format!(
                    "the kernel offers no killable, same-CPU seccomp notification (Linux 6.6): {}",
                    io::Error::from_raw_os_error(errno)
                )),
            }
        })
        .as_deref()
}

fn naming_filter() -> Vec<libc::sock_filter> {
    let load = BPF_LD | BPF_W | BPF_ABS;
    let equal = BPF_JMP | BPF_JEQ | BPF_K;
    vec![
        statement(load, DATA_ARCH),
        jump(equal, AUDIT_ARCH, 0, 7),
        statement(load, DATA_NR),
        jump(equal, libc::SYS_openat as u32, 0, 5),
        statement(load, data_arg_low(2)),
        jump(equal, NAMING_FLAGS as u32, 0, 3),
        statement(load, data_arg_low(3)),
        jump(equal, NAMING_MODE, 0, 1),
        statement(BPF_RET | BPF_K, SECCOMP_RET_USER_NOTIF),
        statement(BPF_RET | BPF_K, SECCOMP_RET_ALLOW),
    ]
}

fn last_errno() -> i32 {
    io::Error::last_os_error()
        .raw_os_error()
        .unwrap_or(libc::EIO)
}

unsafe fn listen(filter: &[libc::sock_filter]) -> Result<RawFd, i32> {
    let program = libc::sock_fprog {
        len: filter.len() as libc::c_ushort,
        filter: filter.as_ptr().cast_mut(),
    };
    let listener = libc::syscall(
        libc::SYS_seccomp,
        SECCOMP_SET_MODE_FILTER,
        FILTER_NEW_LISTENER | FILTER_WAIT_KILLABLE_RECV,
        &program as *const libc::sock_fprog,
    );
    if listener < 0 {
        Err(last_errno())
    } else {
        Ok(listener as RawFd)
    }
}

unsafe fn wake_on_the_callers_cpu(listener: RawFd) -> Result<(), i32> {
    if libc::ioctl(listener, IOCTL_SET_FLAGS as _, NOTIF_FD_SYNC_WAKE_UP) != 0 {
        return Err(last_errno());
    }
    Ok(())
}

pub(super) fn install(command: &mut std::process::Command) -> io::Result<JoinHandle<()>> {
    let (ours, theirs) = UnixStream::pair()?;
    theirs.set_read_timeout(Some(ACCEPTANCE_WAIT))?;
    // WHY: one thread per spawn: reading a caller's memory can block on a page that caller
    // controls, and a shared thread would let it stall every other batch.
    let supervisor = std::thread::Builder::new()
        .name("fence-thread-name".to_string())
        .stack_size(256 * 1024)
        .spawn(move || supervise(ours))?;
    let filter = naming_filter();
    // SAFETY: runs in the forked child before exec, on data built before the fork, and makes only
    // syscalls.
    unsafe {
        command.pre_exec(move || hand_over(&filter, theirs.as_raw_fd()));
    }
    Ok(supervisor)
}

unsafe fn hand_over(filter: &[libc::sock_filter], channel: RawFd) -> io::Result<()> {
    let listener = match listen(filter) {
        Ok(listener) => listener,
        Err(errno) => {
            let _ = send(channel, errno, None);
            return Ok(());
        }
    };
    // WHY: from here the filter cannot be removed, and without a supervisor every matching open
    // fails, so any failure refuses the spawn.
    wake_on_the_callers_cpu(listener).map_err(io::Error::from_raw_os_error)?;
    send(channel, 0, Some(listener))?;
    await_acceptance(channel)?;
    libc::close(listener);
    Ok(())
}

unsafe fn await_acceptance(channel: RawFd) -> io::Result<()> {
    let mut reply = REJECTED;
    loop {
        let read = libc::read(channel, (&mut reply as *mut u8).cast(), 1);
        if read == 1 && reply == ACCEPTED {
            return Ok(());
        }
        if read < 0 && last_errno() == libc::EINTR {
            continue;
        }
        return Err(io::Error::from_raw_os_error(libc::EPIPE));
    }
}

#[repr(C, align(8))]
struct ControlBuffer([u8; 32]);

unsafe fn send(channel: RawFd, errno: i32, listener: Option<RawFd>) -> io::Result<()> {
    let mut payload = errno;
    let mut part = libc::iovec {
        iov_base: (&mut payload as *mut i32).cast(),
        iov_len: std::mem::size_of::<i32>(),
    };
    let mut control = ControlBuffer([0; 32]);
    let mut message: libc::msghdr = std::mem::zeroed();
    message.msg_iov = &mut part;
    message.msg_iovlen = 1;
    if let Some(listener) = listener {
        let size = std::mem::size_of::<RawFd>() as u32;
        message.msg_control = control.0.as_mut_ptr().cast();
        message.msg_controllen = libc::CMSG_SPACE(size) as _;
        let header = libc::CMSG_FIRSTHDR(&message);
        (*header).cmsg_level = libc::SOL_SOCKET;
        (*header).cmsg_type = libc::SCM_RIGHTS;
        (*header).cmsg_len = libc::CMSG_LEN(size) as _;
        std::ptr::write_unaligned(libc::CMSG_DATA(header).cast::<RawFd>(), listener);
    }
    if libc::sendmsg(channel, &message, libc::MSG_NOSIGNAL) < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

enum Handover {
    Listener(OwnedFd),
    Unavailable(i32),
    Lost,
    Closed,
}

fn receive(channel: &UnixStream) -> Handover {
    let mut payload = 0i32;
    let mut part = libc::iovec {
        iov_base: (&mut payload as *mut i32).cast(),
        iov_len: std::mem::size_of::<i32>(),
    };
    let mut control = ControlBuffer([0; 32]);
    // SAFETY: the header points at live stack buffers of the stated sizes, and a descriptor taken
    // from the control message is new to this process.
    unsafe {
        let mut message: libc::msghdr = std::mem::zeroed();
        message.msg_iov = &mut part;
        message.msg_iovlen = 1;
        message.msg_control = control.0.as_mut_ptr().cast();
        message.msg_controllen = control.0.len() as _;
        let read = loop {
            let read = libc::recvmsg(channel.as_raw_fd(), &mut message, libc::MSG_CMSG_CLOEXEC);
            if read >= 0 || last_errno() != libc::EINTR {
                break read;
            }
        };
        if read <= 0 {
            return Handover::Closed;
        }
        let header = libc::CMSG_FIRSTHDR(&message);
        if header.is_null() || (*header).cmsg_type != libc::SCM_RIGHTS {
            // WHY: at this process's descriptor limit the kernel delivers the message and drops the
            // descriptor in it.
            return match payload {
                0 => Handover::Lost,
                errno => Handover::Unavailable(errno),
            };
        }
        let listener = std::ptr::read_unaligned(libc::CMSG_DATA(header).cast::<RawFd>());
        Handover::Listener(OwnedFd::from_raw_fd(listener))
    }
}

fn supervise(channel: UnixStream) {
    let mut channel = Some(channel);
    let mut listeners: Vec<OwnedFd> = Vec::new();
    let mut waits: Vec<libc::pollfd> = Vec::new();
    while channel.is_some() || !listeners.is_empty() {
        waits.clear();
        waits.extend(
            listeners
                .iter()
                .map(|listener| listener.as_raw_fd())
                .chain(channel.iter().map(|channel| channel.as_raw_fd()))
                .map(|fd| libc::pollfd {
                    fd,
                    events: libc::POLLIN,
                    revents: 0,
                }),
        );
        // SAFETY: the array is live and its length is its own.
        if unsafe { libc::poll(waits.as_mut_ptr(), waits.len() as libc::nfds_t, -1) } < 0 {
            if last_errno() != libc::EINTR {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            continue;
        }
        let ready = |fd: RawFd| {
            waits
                .iter()
                .find(|wait| wait.fd == fd)
                .map_or(0, |wait| wait.revents)
        };
        listeners.retain(|listener| {
            let events = ready(listener.as_raw_fd());
            if events & libc::POLLIN != 0 {
                answer(listener);
                return true;
            }
            events & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) == 0
        });
        let offered = channel
            .as_ref()
            .filter(|channel| ready(channel.as_raw_fd()) != 0)
            .map(|channel| (receive(channel), channel));
        match offered {
            None => {}
            Some((Handover::Listener(listener), channel)) => {
                listeners.push(listener);
                let _ = io::Write::write_all(&mut &*channel, &[ACCEPTED]);
            }
            Some((Handover::Lost, channel)) => {
                let _ = io::Write::write_all(&mut &*channel, &[REJECTED]);
                tracing::warn!(
                    "refused a fenced spawn: its thread-name listener was lost in transfer, most likely because this process is at its descriptor limit"
                );
            }
            Some((Handover::Unavailable(errno), _)) => tracing::warn!(
                error = %io::Error::from_raw_os_error(errno),
                "a fenced command cannot name its own threads through /proc, so CUDA will not start in it"
            ),
            Some((Handover::Closed, _)) => channel = None,
        }
    }
}

fn answer(listener: &OwnedFd) {
    // SAFETY: the kernel requires a zeroed notification, which it then fills.
    let mut call: Notification = unsafe { std::mem::zeroed() };
    // SAFETY: the buffer is a live notification of the size the request encodes.
    if unsafe { libc::ioctl(listener.as_raw_fd(), IOCTL_RECV as _, &mut call) } != 0 {
        return;
    }
    let named = own_thread(&call);
    // WHY: checked after both the read and the open, so neither can belong to a process that took
    // over the caller's pid.
    // SAFETY: the request reads one live u64.
    if unsafe { libc::ioctl(listener.as_raw_fd(), IOCTL_ID_VALID as _, &call.id) } != 0 {
        return;
    }
    if let Some(comm) = named {
        // WHY: installing and replying in one step means an interrupted caller is never left
        // holding a descriptor it does not know about.
        let descriptor = AddDescriptor {
            id: call.id,
            flags: ADDFD_SEND,
            source: comm.as_raw_fd() as u32,
            target: 0,
            target_flags: 0,
        };
        // SAFETY: the request reads one live struct of the size it encodes.
        if unsafe { libc::ioctl(listener.as_raw_fd(), IOCTL_ADDFD as _, &descriptor) } >= 0 {
            return;
        }
    }
    let response = Response {
        id: call.id,
        val: 0,
        error: 0,
        flags: RESPOND_CONTINUE,
    };
    // SAFETY: the request reads one live struct of the size it encodes.
    unsafe {
        libc::ioctl(listener.as_raw_fd(), IOCTL_SEND as _, &response);
    }
}

// WHY: the path opened is built from two integers and never from the caller's bytes, and the kernel
// resolves `/proc/<pid>/task/<tid>` only for a thread of that process, so whatever the caller wrote
// or rewrote, it can receive nothing but its own thread's name.
fn own_thread(call: &Notification) -> Option<std::fs::File> {
    let thread = named_thread(&caller_bytes(call.pid, call.args[1])?)?;
    std::fs::OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_CLOEXEC)
        .open(format!("/proc/{}/task/{thread}/comm", call.pid))
        .ok()
}

fn caller_bytes(pid: u32, address: u64) -> Option<[u8; PATH_WINDOW]> {
    if pid == 0 {
        return None;
    }
    let mut bytes = [0u8; PATH_WINDOW];
    let here = libc::iovec {
        iov_base: bytes.as_mut_ptr().cast(),
        iov_len: bytes.len(),
    };
    // WHY: a short path can end just before an unmapped page, and a read that touches one may
    // transfer only whole iovecs, so the window is split at the page boundary.
    let first = ((SMALLEST_PAGE - address % SMALLEST_PAGE) as usize).min(PATH_WINDOW);
    let there = [
        libc::iovec {
            iov_base: address as *mut libc::c_void,
            iov_len: first,
        },
        libc::iovec {
            iov_base: address.wrapping_add(first as u64) as *mut libc::c_void,
            iov_len: PATH_WINDOW - first,
        },
    ];
    // SAFETY: the local iovec covers one live buffer; the remote addresses are only ever
    // interpreted in the other process.
    let read =
        unsafe { libc::process_vm_readv(pid as libc::pid_t, &here, 1, there.as_ptr(), 2, 0) };
    (read > 0).then_some(bytes)
}

fn named_thread(bytes: &[u8]) -> Option<u32> {
    let end = bytes.iter().position(|byte| *byte == 0)?;
    let digits = bytes[..end]
        .strip_prefix(b"/proc/self/task/")?
        .strip_suffix(b"/comm")?;
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(digits).ok()?.parse().ok()
}

#[cfg(test)]
#[path = "thread_names_tests.rs"]
mod tests;
