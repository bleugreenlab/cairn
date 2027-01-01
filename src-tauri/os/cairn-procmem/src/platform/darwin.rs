use crate::census::{Census, CensusRow, SchedulingTimes};
use crate::identity::{KernelProcess, KernelRead, StartKey};
fn bsd_info(pid: u32, include_zombie: bool) -> Result<libc::proc_bsdinfo, std::io::Error> {
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    let read = unsafe {
        libc::proc_pidinfo(
            pid as i32,
            libc::PROC_PIDTBSDINFO,
            u64::from(include_zombie),
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size,
        )
    };
    if read == size {
        Ok(info)
    } else {
        Err(std::io::Error::last_os_error())
    }
}

fn kernel_process(pid: u32, info: &libc::proc_bsdinfo) -> KernelProcess {
    KernelProcess {
        pid,
        parent_pid: info.pbi_ppid,
        process_group_id: info.pbi_pgid,
        session_id: Some(unsafe { libc::getsid(pid as i32) })
            .filter(|id| *id >= 0)
            .map(|id| id as u32),
        start: StartKey(info.pbi_start_tvsec, info.pbi_start_tvusec),
    }
}

pub fn read_kernel_state(pid: u32) -> KernelRead {
    match bsd_info(pid, false) {
        Ok(info) if info.pbi_status == libc::SZOMB => KernelRead::Gone,
        Ok(info) => KernelRead::Live(kernel_process(pid, &info)),
        Err(error) if error.raw_os_error() == Some(libc::ESRCH) => KernelRead::Gone,
        Err(_) => KernelRead::Unreadable,
    }
}

#[repr(C)]
pub struct ProcBsdShortInfo {
    pub pbsi_pid: u32,
    pub pbsi_ppid: u32,
    pub pbsi_pgid: u32,
    pub pbsi_status: u32,
    pub pbsi_comm: [libc::c_char; 16],
    pub pbsi_flags: u32,
    pub pbsi_uid: libc::uid_t,
    pub pbsi_gid: libc::gid_t,
    pub pbsi_ruid: libc::uid_t,
    pub pbsi_rgid: libc::gid_t,
    pub pbsi_svuid: libc::uid_t,
    pub pbsi_svgid: libc::gid_t,
    pub pbsi_rfu: u32,
}

const PROC_PIDT_SHORTBSDINFO: libc::c_int = 13;

impl ProcBsdShortInfo {
    pub fn command(&self) -> String {
        crate::fd_census::c_name(&self.pbsi_comm)
    }

    pub fn is_another_users(&self, uid: libc::uid_t) -> bool {
        uid != 0 && ![self.pbsi_uid, self.pbsi_ruid, self.pbsi_svuid].contains(&uid)
    }
}

pub fn read_short_info(pid: u32) -> Result<ProcBsdShortInfo, std::io::Error> {
    let mut short: ProcBsdShortInfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<ProcBsdShortInfo>() as libc::c_int;
    // SAFETY: the kernel writes at most `size` bytes into a caller-owned
    // struct of exactly that size.
    let read = unsafe {
        libc::proc_pidinfo(
            pid as libc::c_int,
            PROC_PIDT_SHORTBSDINFO,
            0,
            (&mut short as *mut ProcBsdShortInfo).cast(),
            size,
        )
    };
    if read == size {
        Ok(short)
    } else {
        Err(std::io::Error::last_os_error())
    }
}

// WHY: libproc answers 0 both for an empty listing and for a failure, and only errno tells them
// apart.
fn listed<T>(
    buffer: &mut [T],
    call: impl FnOnce(*mut libc::c_void, libc::c_int) -> libc::c_int,
) -> std::io::Result<usize> {
    let bytes =
        libc::c_int::try_from(std::mem::size_of_val(buffer)).map_err(std::io::Error::other)?;
    let pointer = if buffer.is_empty() {
        std::ptr::null_mut()
    } else {
        buffer.as_mut_ptr().cast()
    };
    // SAFETY: errno is this thread's own.
    unsafe { *libc::__error() = 0 };
    let answer = call(pointer, bytes);
    if answer > 0 {
        return Ok(answer as usize);
    }
    let error = std::io::Error::last_os_error();
    if answer == 0 && error.raw_os_error() == Some(0) {
        Ok(0)
    } else {
        Err(error)
    }
}

pub fn list_all_pids() -> std::io::Result<Vec<u32>> {
    let pids = crate::listing::read_whole(0_i32, |buffer| {
        // SAFETY: the kernel is told the buffer's size in bytes. It answers a count of pids.
        listed(buffer, |pointer, bytes| unsafe {
            libc::proc_listallpids(pointer, bytes)
        })
    })?;
    if pids.is_empty() {
        return Err(std::io::Error::other("the kernel listed no processes"));
    }
    Ok(pids
        .into_iter()
        .filter(|pid| *pid > 0)
        .map(|pid| pid as u32)
        .collect())
}

pub fn list_descriptors(pid: u32) -> std::io::Result<Vec<libc::proc_fdinfo>> {
    let blank = libc::proc_fdinfo {
        proc_fd: 0,
        proc_fdtype: 0,
    };
    crate::listing::read_whole(blank, |buffer| {
        // SAFETY: the kernel is told the buffer's size in bytes. It answers in bytes.
        listed(buffer, |pointer, bytes| unsafe {
            libc::proc_pidinfo(pid as libc::c_int, libc::PROC_PIDLISTFDS, 0, pointer, bytes)
        })
        .map(|bytes| bytes / std::mem::size_of::<libc::proc_fdinfo>())
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VnodeIdentity {
    pub dev: u32,
    pub ino: u64,
}

const PROC_PIDFDVNODEINFO: libc::c_int = 1;

#[repr(C)]
struct VnodeFdInfo {
    pfi: ProcFileInfo,
    pvi: libc::vnode_info,
}

const _: () = assert!(
    std::mem::size_of::<VnodeFdInfo>() == 176,
    "sizeof(struct vnode_fdinfo) in the macOS SDK; the kernel fills exactly this or refuses"
);

// WHY: the kernel authorises the process first, then the file exactly as `stat` by this caller
// would be. PROC_PIDFDVNODEPATHINFO adds a path check, so it can refuse a file `stat` allows.
pub fn vnode_identity(pid: u32, fd: i32) -> std::io::Result<VnodeIdentity> {
    let size = std::mem::size_of::<VnodeFdInfo>() as libc::c_int;
    // SAFETY: all-zero is a valid value for these plain C structs.
    let mut info: VnodeFdInfo = unsafe { std::mem::zeroed() };
    // SAFETY: the buffer is `size` bytes and the kernel is told so.
    let filled = unsafe {
        libc::proc_pidfdinfo(
            pid as libc::c_int,
            fd,
            PROC_PIDFDVNODEINFO,
            (&mut info as *mut VnodeFdInfo).cast(),
            size,
        )
    };
    if filled != size {
        return Err(std::io::Error::last_os_error());
    }
    Ok(VnodeIdentity {
        dev: info.pvi.vi_stat.vst_dev,
        ino: info.pvi.vi_stat.vst_ino,
    })
}

pub fn read_unreaped_child(pid: u32) -> Result<KernelProcess, String> {
    bsd_info(pid, true)
        .map(|info| kernel_process(pid, &info))
        .map_err(|error| format!("read process info for pid {pid}: {error}"))
}
#[cfg(target_os = "macos")]
pub fn mach_timebase() -> (u32, u32) {
    #[repr(C)]
    struct MachTimebaseInfo {
        numer: u32,
        denom: u32,
    }
    extern "C" {
        fn mach_timebase_info(info: *mut MachTimebaseInfo) -> libc::c_int;
    }
    static TIMEBASE: std::sync::OnceLock<(u32, u32)> = std::sync::OnceLock::new();
    *TIMEBASE.get_or_init(|| {
        let mut info = MachTimebaseInfo { numer: 0, denom: 0 };
        // SAFETY: fills the two fields of a caller-owned struct.
        let status = unsafe { mach_timebase_info(&mut info) };
        if status == 0 && info.numer > 0 && info.denom > 0 {
            (info.numer, info.denom)
        } else {
            tracing::warn!(
                status,
                "mach_timebase_info failed; CPU time assumes a 1/1 timebase"
            );
            (1, 1)
        }
    })
}

fn mach_ticks_to_wide_nanos(ticks: u64, (numer, denom): (u32, u32)) -> u128 {
    u128::from(ticks) * u128::from(numer) / u128::from(denom.max(1))
}

fn mach_ticks_to_nanos(ticks: u64, timebase: (u32, u32)) -> u64 {
    u64::try_from(mach_ticks_to_wide_nanos(ticks, timebase)).unwrap_or(u64::MAX)
}

fn mach_ticks_to_ms(ticks: u64, timebase: (u32, u32)) -> u64 {
    u64::try_from(mach_ticks_to_wide_nanos(ticks, timebase) / 1_000_000).unwrap_or(u64::MAX)
}

#[cfg(target_os = "macos")]
pub fn census(out: &mut Census) -> bool {
    let timebase = mach_timebase();
    let needed = unsafe { libc::proc_listallpids(std::ptr::null_mut(), 0) };
    if needed <= 0 {
        return false;
    }
    thread_local! {
        static PIDS: std::cell::RefCell<Vec<i32>> = const { std::cell::RefCell::new(Vec::new()) };
    }
    PIDS.with(|buffer| {
        let mut pids = buffer.borrow_mut();
        let capacity = pids.len().max(needed as usize + 64);
        pids.resize(capacity, 0);
        let count = unsafe {
            libc::proc_listallpids(
                pids.as_mut_ptr().cast(),
                (pids.len() * std::mem::size_of::<i32>()) as libc::c_int,
            )
        };
        if count <= 0 {
            return false;
        }
        out.enumeration_incomplete |= count as usize >= pids.len();
        for pid in pids
            .iter()
            .copied()
            .take(count as usize)
            .filter(|pid| *pid > 0)
        {
            let process = match read_kernel_state(pid as u32) {
                KernelRead::Live(process) => process,
                KernelRead::Gone => continue,
                KernelRead::Unreadable => {
                    out.unreadable.push(pid as u32);
                    continue;
                }
            };
            let task = macos_task_info(pid);
            if let Some(task) = task {
                out.cpu_times.push(crate::census::CpuTimes {
                    process,
                    user_ms: mach_ticks_to_ms(task.pti_total_user, timebase),
                    system_ms: mach_ticks_to_ms(task.pti_total_system, timebase),
                });
            }
            let usage = macos_rusage(pid);
            let storage_io_bytes = usage
                .as_ref()
                .filter(|_| out.wants_storage(pid as u32))
                .map(rusage_storage_bytes);
            if !matches!(read_kernel_state(pid as u32), KernelRead::Live(current) if current.start == process.start) {
                out.unreadable.push(pid as u32);
                continue;
            }
            out.rows.push(CensusRow {
                process,
                resident_bytes: task.map(|task| task.pti_resident_size),
                physical_footprint_bytes: usage.as_ref().map(|usage| usage.info.ri_phys_footprint),
                cpu_ms: task.map(|task| macos_task_cpu_ms(&task, timebase)),
                // WHY: Darwin exposes no per-process uninterruptible state.
                uninterruptible: false,
                storage_io_bytes,
                write_evidence: usage.as_ref()
                    .filter(|_| out.wants_storage(pid as u32))
                    .map(|usage| crate::WriteEvidence::Darwin {
                        disk_bytes_written: usage.info.ri_diskio_byteswritten,
                    }),
                scheduling: usage
                    .as_ref()
                    .map(|usage| rusage_scheduling(usage, timebase)),
            });
        }
        true
    })
}

pub fn census_process_group(process_group_id: u32, out: &mut Census) -> bool {
    const PROC_PGRP_ONLY: u32 = 2;
    let pid_size = std::mem::size_of::<i32>();
    let needed =
        unsafe { libc::proc_listpids(PROC_PGRP_ONLY, process_group_id, std::ptr::null_mut(), 0) };
    if needed <= 0 {
        return false;
    }
    let mut pids = vec![0_i32; needed as usize / pid_size + 64];
    let filled = unsafe {
        libc::proc_listpids(
            PROC_PGRP_ONLY,
            process_group_id,
            pids.as_mut_ptr().cast(),
            (pids.len() * pid_size) as i32,
        )
    };
    // WHY: proc_listpids returns 0 for an empty group and for failure alike; zero proves nothing.
    if filled <= 0 {
        return false;
    }
    out.enumeration_incomplete |=
        filled as usize >= pids.len() * pid_size || !(filled as usize).is_multiple_of(pid_size);
    for pid in pids
        .into_iter()
        .take(filled as usize / pid_size)
        .filter(|pid| *pid > 0)
    {
        match read_kernel_state(pid as u32) {
            KernelRead::Live(process) => out.rows.push(CensusRow {
                process,
                resident_bytes: None,
                physical_footprint_bytes: None,
                cpu_ms: None,
                uninterruptible: false,
                storage_io_bytes: None,
                write_evidence: None,
                scheduling: None,
            }),
            KernelRead::Gone => {}
            KernelRead::Unreadable => out.unreadable.push(pid as u32),
        }
    }
    true
}

pub fn child_pids(ppid: u32) -> Option<Vec<u32>> {
    const PROC_PPID_ONLY: u32 = 6;
    let pid_size = std::mem::size_of::<i32>();
    let needed = unsafe { libc::proc_listpids(PROC_PPID_ONLY, ppid, std::ptr::null_mut(), 0) };
    if needed < 0 {
        return None;
    }
    let mut pids = vec![0_i32; needed.max(0) as usize / pid_size + 64];
    let filled = unsafe {
        libc::proc_listpids(
            PROC_PPID_ONLY,
            ppid,
            pids.as_mut_ptr().cast(),
            (pids.len() * pid_size) as i32,
        )
    };
    if filled < 0
        || filled as usize >= pids.len() * pid_size
        || !(filled as usize).is_multiple_of(pid_size)
    {
        return None;
    }
    Some(
        pids.into_iter()
            .take(filled as usize / pid_size)
            .filter(|pid| *pid > 0)
            .map(|pid| pid as u32)
            .collect(),
    )
}

const PROX_FDTYPE_PIPE: u32 = 6;
const PROC_PIDFDPIPEINFO: libc::c_int = 6;

// WHY: mirrors `struct proc_fileinfo` from <sys/proc_info.h>.
#[repr(C)]
pub struct ProcFileInfo {
    fi_openflags: u32,
    fi_status: u32,
    fi_offset: libc::off_t,
    fi_type: i32,
    fi_guardflags: u32,
}

#[repr(C)]
struct PipeInfo {
    pipe_stat: libc::vinfo_stat,
    pipe_handle: u64,
    pipe_peerhandle: u64,
    pipe_status: libc::c_int,
    rfu_1: libc::c_int,
}

#[repr(C)]
struct PipeFdInfo {
    pfi: ProcFileInfo,
    pipeinfo: PipeInfo,
}

const _: () = assert!(
    std::mem::size_of::<PipeFdInfo>() == 184,
    "sizeof(struct pipe_fdinfo) in the macOS SDK; the kernel fills exactly this or refuses"
);

fn pipe_end(pid: i32, fd: i32) -> Result<Option<crate::fd_census::PipeEnd>, ()> {
    let size = std::mem::size_of::<PipeFdInfo>() as libc::c_int;
    // SAFETY: all-zero is a valid value for these plain C structs.
    let mut info: PipeFdInfo = unsafe { std::mem::zeroed() };
    // SAFETY: the buffer is `size` bytes and the kernel is told so.
    let filled = unsafe {
        libc::proc_pidfdinfo(
            pid,
            fd,
            PROC_PIDFDPIPEINFO,
            (&mut info as *mut PipeFdInfo).cast(),
            size,
        )
    };
    if filled != size {
        return match std::io::Error::last_os_error().raw_os_error() {
            Some(libc::EBADF) | Some(libc::ESRCH) => Ok(None),
            _ => Err(()),
        };
    }
    let (own, peer) = (info.pipeinfo.pipe_handle, info.pipeinfo.pipe_peerhandle);
    Ok(Some(crate::fd_census::PipeEnd {
        pair: if peer == 0 { own } else { own.min(peer) },
        buffer_bytes: info.pipeinfo.pipe_stat.vst_blksize.max(0) as u32,
    }))
}
const PROC_PIDPATHINFO_MAXSIZE: usize = 4 * 1024;

pub fn fd_census_into(deadline: std::time::Instant, out: &mut crate::fd_census::FdCensus) -> bool {
    // SAFETY: getuid cannot fail.
    let uid = unsafe { libc::getuid() };
    out.pipe_buffers_measured = true;
    let needed = unsafe { libc::proc_listallpids(std::ptr::null_mut(), 0) };
    if needed <= 0 {
        out.partial = true;
        return true;
    }
    let mut pids = vec![0_i32; needed as usize + 64];
    // SAFETY: the buffer holds `pids.len()` pids and the kernel is told so.
    let count = unsafe {
        libc::proc_listallpids(
            pids.as_mut_ptr().cast(),
            (pids.len() * std::mem::size_of::<i32>()) as libc::c_int,
        )
    };
    if count <= 0 {
        out.partial = true;
        return true;
    }
    out.partial |= count as usize >= pids.len();
    for pid in pids.into_iter().take(count as usize).filter(|pid| *pid > 0) {
        if std::time::Instant::now() >= deadline {
            out.partial = true;
            break;
        }
        let Ok(info) = bsd_info(pid as u32, false) else {
            continue;
        };
        if info.pbi_uid != uid || info.pbi_status == libc::SZOMB {
            continue;
        }
        let (pipe_fds, total_fds, pipes) = match descriptor_counts(pid) {
            Ok(Descriptors {
                pipe_fds,
                total_fds,
                pipes,
                pipe_reads_failed,
            }) => {
                if pipe_reads_failed > 0 {
                    out.pipe_reads_failed += pipe_reads_failed;
                    out.partial = true;
                }
                (pipe_fds, total_fds, pipes)
            }
            Err(error) if error.raw_os_error() == Some(libc::ESRCH) => continue,
            Err(_) => {
                out.unreadable += 1;
                out.partial = true;
                continue;
            }
        };
        let name = crate::fd_census::c_name(&info.pbi_name);
        out.processes.push(crate::fd_census::FdCensusRow {
            pid: pid as u32,
            start: StartKey(info.pbi_start_tvsec, info.pbi_start_tvusec),
            parent_pid: info.pbi_ppid,
            comm: if name.is_empty() {
                crate::fd_census::c_name(&info.pbi_comm)
            } else {
                name
            },
            path_basename: executable_basename(pid),
            pipe_fds,
            total_fds,
            pipes,
        });
    }
    true
}

struct Descriptors {
    pipe_fds: u32,
    total_fds: u32,
    pipes: Vec<crate::fd_census::PipeEnd>,
    pipe_reads_failed: u32,
}

fn descriptor_counts(pid: i32) -> std::io::Result<Descriptors> {
    let entries = list_descriptors(pid as u32)?;
    let pipe_fds: Vec<i32> = entries
        .iter()
        .filter(|entry| entry.proc_fdtype == PROX_FDTYPE_PIPE)
        .map(|entry| entry.proc_fd)
        .collect();
    let mut pipes = Vec::with_capacity(pipe_fds.len());
    let mut pipe_reads_failed = 0;
    for fd in &pipe_fds {
        match pipe_end(pid, *fd) {
            Ok(Some(pipe)) => pipes.push(pipe),
            Ok(None) => {}
            Err(()) => pipe_reads_failed += 1,
        }
    }
    Ok(Descriptors {
        pipe_fds: pipe_fds.len() as u32,
        total_fds: entries.len() as u32,
        pipes,
        pipe_reads_failed,
    })
}

fn executable_basename(pid: i32) -> Option<String> {
    let mut buffer = vec![0_u8; PROC_PIDPATHINFO_MAXSIZE];
    // SAFETY: the buffer is as large as the kernel is told.
    let length =
        unsafe { libc::proc_pidpath(pid, buffer.as_mut_ptr().cast(), buffer.len() as u32) };
    if length <= 0 {
        return None;
    }
    buffer.truncate(length as usize);
    let path = String::from_utf8_lossy(&buffer).into_owned();
    std::path::Path::new(&path)
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
}

#[cfg(target_os = "macos")]
pub fn macos_task_info(pid: i32) -> Option<libc::proc_taskinfo> {
    let mut task: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let task_size = std::mem::size_of::<libc::proc_taskinfo>() as libc::c_int;
    // SAFETY: the kernel fills a caller-owned struct of the size it is told.
    let read = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTASKINFO,
            0,
            (&mut task as *mut libc::proc_taskinfo).cast(),
            task_size,
        )
    } == task_size;
    read.then_some(task)
}

#[cfg(target_os = "macos")]
pub fn macos_task_cpu_ms(task: &libc::proc_taskinfo, timebase: (u32, u32)) -> u64 {
    mach_ticks_to_ms(
        task.pti_total_user.saturating_add(task.pti_total_system),
        timebase,
    )
}

const RUSAGE_INFO_V6: libc::c_int = 6;

#[repr(C)]
#[derive(Clone, Copy)]
struct RusageInfo {
    _ri_uuid: [u8; 16],
    ri_user_time: u64,
    ri_system_time: u64,
    _pkg_idle_wkups_through_wired_size: [u64; 4],
    ri_resident_size: u64,
    ri_phys_footprint: u64,
    _proc_start_abstime_through_child_elapsed_abstime: [u64; 8],
    ri_diskio_bytesread: u64,
    ri_diskio_byteswritten: u64,
    _cpu_time_qos_default_through_logical_writes: [u64; 10],
    ri_lifetime_max_phys_footprint: u64,
    _instructions_through_interval_max_phys_footprint: [u64; 5],
    ri_runnable_time: u64,
    _ri_flags: u64,
    ri_user_ptime: u64,
    ri_system_ptime: u64,
    _pinstructions_through_pcycles: [u64; 2],
    ri_energy_nj: u64,
    _penergy_nj_through_reserved: [u64; 15],
}

struct Rusage {
    info: RusageInfo,
    v6: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct OwnUsage {
    pub physical_footprint_bytes: u64,
    pub resident_bytes: u64,
    pub cpu_nanos: u64,
    pub cpu_energy_nanojoules: Option<u64>,
}

static RUSAGE_V6_UNSUPPORTED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

fn macos_rusage(pid: i32) -> Option<Rusage> {
    use std::sync::atomic::Ordering;
    let mut info: RusageInfo = unsafe { std::mem::zeroed() };
    loop {
        let v6 = !RUSAGE_V6_UNSUPPORTED.load(Ordering::Relaxed);
        let flavor = if v6 {
            RUSAGE_INFO_V6
        } else {
            libc::RUSAGE_INFO_V4
        };
        // SAFETY: the kernel fills a caller-owned struct at least as large as
        // the flavor named.
        let status =
            unsafe { libc::proc_pid_rusage(pid, flavor, (&mut info as *mut RusageInfo).cast()) };
        if status == 0 {
            return Some(Rusage { info, v6 });
        }
        if !(v6 && std::io::Error::last_os_error().raw_os_error() == Some(libc::EINVAL)) {
            return None;
        }
        RUSAGE_V6_UNSUPPORTED.store(true, Ordering::Relaxed);
        tracing::info!(
            "proc_pid_rusage refused RUSAGE_INFO_V6; reading V4, without performance-core time or energy"
        );
    }
}

fn rusage_scheduling(usage: &Rusage, timebase: (u32, u32)) -> SchedulingTimes {
    let info = &usage.info;
    SchedulingTimes {
        runnable_ms: mach_ticks_to_ms(info.ri_runnable_time, timebase),
        cpu_ms: mach_ticks_to_ms(
            info.ri_user_time.saturating_add(info.ri_system_time),
            timebase,
        ),
        performance_cpu_ms: usage.v6.then(|| {
            mach_ticks_to_ms(
                info.ri_user_ptime.saturating_add(info.ri_system_ptime),
                timebase,
            )
        }),
    }
}

fn rusage_storage_bytes(usage: &Rusage) -> u64 {
    usage
        .info
        .ri_diskio_bytesread
        .saturating_add(usage.info.ri_diskio_byteswritten)
}

#[cfg(target_os = "macos")]
pub fn macos_storage_io_bytes(pid: i32) -> Option<u64> {
    macos_rusage(pid).as_ref().map(rusage_storage_bytes)
}

pub fn own_usage() -> Option<OwnUsage> {
    let Rusage { info, v6 } = macos_rusage(std::process::id() as i32)?;
    Some(OwnUsage {
        physical_footprint_bytes: info.ri_phys_footprint,
        resident_bytes: info.ri_resident_size,
        cpu_nanos: mach_ticks_to_nanos(
            info.ri_user_time.saturating_add(info.ri_system_time),
            mach_timebase(),
        ),
        // WHY: ri_billed_energy counts only work other processes do for this one. Kernels built
        // without per-task energy accounting leave ri_energy_nj at zero.
        cpu_energy_nanojoules: (v6 && info.ri_energy_nj > 0).then_some(info.ri_energy_nj),
    })
}

pub fn process_footprint_bytes(pid: u32) -> Option<u64> {
    macos_rusage(pid as i32).map(|usage| usage.info.ri_phys_footprint)
}

pub fn process_lifetime_peak_footprint_bytes(pid: u32) -> Option<u64> {
    macos_rusage(pid as i32).map(|usage| usage.info.ri_lifetime_max_phys_footprint)
}

pub fn process_rss_bytes(pid: u32) -> Option<u64> {
    macos_task_info(pid as i32).map(|task| task.pti_resident_size)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_pipes_two_ends_share_a_pair_and_report_their_buffer() {
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
        let mut fds = [0 as libc::c_int; 2];
        // SAFETY: `pipe` writes two descriptors into the array.
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        // SAFETY: just created, owned by nothing else.
        let [read, write] = fds.map(|fd| unsafe { OwnedFd::from_raw_fd(fd) });
        let pid = std::process::id() as i32;
        let untouched = pipe_end(pid, read.as_raw_fd())
            .unwrap()
            .expect("the read end reads");
        assert!(untouched.buffer_bytes <= 16_384, "{untouched:?}");
        // SAFETY: setting O_NONBLOCK on a descriptor this test owns.
        unsafe {
            let flags = libc::fcntl(write.as_raw_fd(), libc::F_GETFL);
            libc::fcntl(write.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK);
        }
        // WHY: a host whose pipe budget is spent never grows a buffer, so fill the pipe
        // rather than write a fixed 64 KiB.
        let chunk = [0_u8; 512];
        let mut accepted = 0_u32;
        loop {
            // SAFETY: writes from a live 512-byte buffer.
            let wrote =
                unsafe { libc::write(write.as_raw_fd(), chunk.as_ptr().cast(), chunk.len()) };
            if wrote <= 0 {
                break;
            }
            accepted += wrote as u32;
        }
        let read_end = pipe_end(pid, read.as_raw_fd()).unwrap().unwrap();
        let write_end = pipe_end(pid, write.as_raw_fd()).unwrap().unwrap();
        assert_eq!(read_end.pair, write_end.pair);
        assert_eq!(
            read_end.buffer_bytes,
            accepted.max(16_384),
            "accepted {accepted}"
        );
        assert_eq!(write_end.buffer_bytes, read_end.buffer_bytes);
        drop(read);
        assert_eq!(
            pipe_end(pid, 987_654),
            Ok(None),
            "a closed descriptor is gone, not a failed read"
        );
    }

    #[test]
    fn every_descriptor_is_listed_and_a_files_identity_is_what_stat_says() {
        use std::os::fd::AsRawFd;
        use std::os::unix::fs::MetadataExt;
        let file = std::fs::File::open("/dev/null").unwrap();
        let held: Vec<_> = (0..100).map(|_| file.try_clone().unwrap()).collect();
        let pid = std::process::id();
        let listed = list_descriptors(pid).unwrap();
        for file in &held {
            assert!(listed.iter().any(|entry| entry.proc_fd == file.as_raw_fd()));
        }
        let metadata = file.metadata().unwrap();
        assert_eq!(
            vnode_identity(pid, file.as_raw_fd()).unwrap(),
            VnodeIdentity {
                dev: metadata.dev() as u32,
                ino: metadata.ino(),
            }
        );
        assert_eq!(
            vnode_identity(pid, -1).unwrap_err().raw_os_error(),
            Some(libc::EBADF)
        );
    }

    #[test]
    fn another_users_descriptors_are_refused_not_reported_empty() {
        // SAFETY: geteuid cannot fail.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let listed = list_descriptors(1).map(|entries| entries.len());
        assert_eq!(listed.unwrap_err().raw_os_error(), Some(libc::EPERM));
        assert_eq!(
            vnode_identity(1, -1).unwrap_err().raw_os_error(),
            Some(libc::EPERM)
        );
        assert!(list_all_pids().unwrap().contains(&1));
    }

    #[test]
    fn mach_conversion_preserves_apple_silicon_timebase() {
        assert_eq!(mach_ticks_to_ms(24_000_000, (125, 3)), 1000);
        assert_eq!(mach_ticks_to_ms(1_000_000_000, (1, 1)), 1000);
        assert_eq!(mach_ticks_to_ms(u64::MAX, (u32::MAX, 1)), u64::MAX);
    }

    #[test]
    fn mach_ticks_become_nanoseconds_under_each_timebase() {
        assert_eq!(mach_ticks_to_nanos(24_000_000, (125, 3)), 1_000_000_000);
        assert_eq!(mach_ticks_to_nanos(1_000_000_000, (1, 1)), 1_000_000_000);
        assert_eq!(mach_ticks_to_nanos(u64::MAX, (125, 3)), u64::MAX);
    }

    #[test]
    fn the_v6_struct_matches_the_sdk_layout() {
        assert_eq!(
            std::mem::size_of::<RusageInfo>(),
            464,
            "sizeof(struct rusage_info_v6), Xcode 26 SDK, read with clang"
        );
        assert_eq!(std::mem::offset_of!(RusageInfo, ri_runnable_time), 288);
        assert_eq!(std::mem::offset_of!(RusageInfo, ri_user_ptime), 304);
        assert_eq!(std::mem::offset_of!(RusageInfo, ri_energy_nj), 336);
        assert_eq!(
            std::mem::offset_of!(RusageInfo, ri_resident_size),
            std::mem::offset_of!(libc::rusage_info_v4, ri_resident_size)
        );
        assert_eq!(std::mem::offset_of!(RusageInfo, ri_phys_footprint), 72);
        assert_eq!(
            std::mem::offset_of!(RusageInfo, ri_lifetime_max_phys_footprint),
            std::mem::offset_of!(libc::rusage_info_v4, ri_lifetime_max_phys_footprint)
        );
        assert_eq!(
            std::mem::offset_of!(RusageInfo, _ri_flags),
            std::mem::size_of::<libc::rusage_info_v4>(),
            "everything through ri_runnable_time is libc's rusage_info_v4"
        );
    }

    #[test]
    fn own_scheduling_reads_runnable_covering_cpu() {
        // WHY: spin on the thread CPU clock, not wall time; a loaded host deschedules the thread.
        let thread_cpu_ms = || {
            let mut now = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut now) };
            assert_eq!(rc, 0, "thread cpu clock");
            now.tv_sec as u64 * 1000 + now.tv_nsec as u64 / 1_000_000
        };
        let wall_cap = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let spin_from = thread_cpu_ms();
        let mut spin = 0_u64;
        while thread_cpu_ms() - spin_from < 200 {
            assert!(
                std::time::Instant::now() < wall_cap,
                "200 ms of thread CPU not reached within 10 s of wall time"
            );
            spin = std::hint::black_box(spin.wrapping_add(1));
        }
        let usage = macos_rusage(std::process::id() as i32).expect("own rusage");
        let times = rusage_scheduling(&usage, mach_timebase());
        assert!(times.cpu_ms >= 150, "{times:?}");
        assert!(
            times.runnable_ms + 50 >= times.cpu_ms,
            "Darwin runnable time includes running time, allowing for accounting granularity: {times:?}"
        );
        if let Some(performance) = times.performance_cpu_ms {
            assert!(performance <= times.cpu_ms, "{times:?}");
        }
    }

    #[test]
    fn a_parents_children_are_listed_by_the_kernel() {
        let mut child = std::process::Command::new("sleep")
            .arg("5")
            .spawn()
            .unwrap();
        let listed = child_pids(std::process::id()).expect("own children");
        let _ = child.kill();
        let _ = child.wait();
        assert!(listed.contains(&child.id()), "{listed:?}");
        assert_eq!(child_pids(child.id()), Some(Vec::new()));
    }

    #[test]
    fn own_footprint_is_read_and_bounded_by_rss_scale() {
        let pid = std::process::id();
        let footprint = process_footprint_bytes(pid).expect("own footprint");
        let peak = process_lifetime_peak_footprint_bytes(pid).expect("own peak");
        assert!(peak >= footprint, "{peak} < {footprint}");
        let rss = process_rss_bytes(pid).expect("own rss");
        assert!(footprint > 0);
        assert!(
            footprint <= rss.saturating_mul(4),
            "footprint counts compressed pages RSS omits, but not 4x RSS for a test binary: {footprint} vs rss {rss}"
        );
        let mut out = Census::default();
        assert!(census(&mut out));
        let row = out.rows.iter().find(|row| row.process.pid == pid).unwrap();
        assert!(row.physical_footprint_bytes.is_some_and(|bytes| bytes > 0));
    }
}
