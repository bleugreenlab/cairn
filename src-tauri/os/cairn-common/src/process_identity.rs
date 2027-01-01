pub fn process_start_token(pid: u32) -> Option<String> {
    cairn_procmem::platform::read_start_token(pid)
}

pub const START_TOKENS_SUPPORTED: bool = cairn_procmem::platform::MEMORY_SUPPORTED;

// WHY: kill and killpg read 0 as the caller's own process group, and a u32 above i32::MAX wraps to
// a negative id, which names another group or, at -1, every process this user may signal.
#[cfg(unix)]
pub fn signalable_pid(pid: u32) -> Option<libc::pid_t> {
    libc::pid_t::try_from(pid).ok().filter(|pid| *pid > 0)
}

#[cfg(unix)]
pub fn process_is_alive(pid: u32) -> bool {
    // WHY: signal 0 runs the existence and permission checks without delivering anything; EPERM
    // means a process of another user, still alive.
    let probed = unsafe { libc::kill(pid as libc::pid_t, 0) };
    probed == 0 || std::io::Error::last_os_error().kind() == std::io::ErrorKind::PermissionDenied
}

#[cfg(windows)]
pub fn process_is_alive(pid: u32) -> bool {
    use windows_sys::Win32::Foundation::{CloseHandle, ERROR_ACCESS_DENIED, STILL_ACTIVE};
    use windows_sys::Win32::System::Threading::{
        GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
    };

    let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if handle.is_null() {
        // WHY: a process this user may not query still exists.
        return std::io::Error::last_os_error().raw_os_error() == Some(ERROR_ACCESS_DENIED as i32);
    }
    // WHY: an exited process stays openable while anyone holds a handle to it.
    let mut code = 0;
    let alive =
        unsafe { GetExitCodeProcess(handle, &mut code) } != 0 && code == STILL_ACTIVE as u32;
    unsafe { CloseHandle(handle) };
    alive
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessPresence {
    Present,
    Gone,
    Reused,
    Unverifiable,
}

impl ProcessPresence {
    pub fn is_gone(self) -> bool {
        matches!(self, Self::Gone | Self::Reused)
    }
}

pub fn process_presence(pid: u32, expected_start_token: &str) -> ProcessPresence {
    #[cfg(any(target_os = "macos", windows))]
    {
        // WHY: capture identity survives exit for Darwin zombies and held Windows process objects;
        // only the live-state reader tells them from running processes.
        presence_from_kernel_read(
            cairn_procmem::platform::read_kernel_state(pid),
            expected_start_token,
        )
    }
    #[cfg(not(any(target_os = "macos", windows)))]
    {
        // WHY: Linux can retain a zombie thread-group leader while other threads still hold
        // resources.
        match process_start_token(pid) {
            Some(actual) if actual == expected_start_token => ProcessPresence::Present,
            Some(_) => ProcessPresence::Reused,
            None if START_TOKENS_SUPPORTED => ProcessPresence::Gone,
            None if process_is_alive(pid) => ProcessPresence::Unverifiable,
            None => ProcessPresence::Gone,
        }
    }
}

#[cfg(any(target_os = "macos", windows))]
fn presence_from_kernel_read(
    reading: cairn_procmem::KernelRead,
    expected_start_token: &str,
) -> ProcessPresence {
    match reading {
        cairn_procmem::KernelRead::Live(process)
            if process.start.token() == expected_start_token =>
        {
            ProcessPresence::Present
        }
        cairn_procmem::KernelRead::Live(_) => ProcessPresence::Reused,
        cairn_procmem::KernelRead::Gone => ProcessPresence::Gone,
        cairn_procmem::KernelRead::Unreadable => ProcessPresence::Unverifiable,
    }
}

#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalOutcome {
    Delivered { group: bool },
    Gone,
    Reused,
}

#[cfg(unix)]
pub fn signal_verified(
    pid: u32,
    expected_start_token: &str,
    process_group_id: Option<u32>,
    signal: libc::c_int,
) -> Result<SignalOutcome, String> {
    match process_presence(pid, expected_start_token) {
        ProcessPresence::Present => {}
        ProcessPresence::Gone => return Ok(SignalOutcome::Gone),
        ProcessPresence::Reused => return Ok(SignalOutcome::Reused),
        ProcessPresence::Unverifiable => {
            return Err(format!(
            "cannot verify which process pid {pid} names on this platform; refusing to signal it"
        ))
        }
    }
    let group = process_group_id.filter(|group| {
        *group == pid && unsafe { libc::getpgid(pid as libc::pid_t) } == *group as libc::pid_t
    });
    let mut group_delivered = false;
    if let Some(group) = group {
        if unsafe { libc::kill(-(group as libc::pid_t), signal) } == 0 {
            group_delivered = true;
        } else {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::ESRCH) {
                return Err(format!("signal process group {group}: {error}"));
            }
        }
    }
    if unsafe { libc::kill(pid as libc::pid_t, signal) } != 0 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            return Ok(if group_delivered {
                SignalOutcome::Delivered { group: true }
            } else {
                SignalOutcome::Gone
            });
        }
        return Err(format!("signal pid {pid}: {error}"));
    }
    Ok(SignalOutcome::Delivered {
        group: group.is_some(),
    })
}

#[cfg(unix)]
pub fn process_group_is_alive(process_group_id: u32) -> bool {
    #[cfg(target_os = "macos")]
    {
        // WHY: Darwin returns EPERM, not ESRCH, for a zombie-only group, and EPERM can also mean a
        // live member we may not signal.
        if unsafe { libc::kill(-(process_group_id as libc::pid_t), 0) } != 0
            && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
        {
            return false;
        }
        let mut census = cairn_procmem::Census::default();
        let complete = cairn_procmem::platform::census_process_group(process_group_id, &mut census);
        group_may_be_live_in_census(process_group_id, complete, &census)
    }
    #[cfg(not(target_os = "macos"))]
    {
        let probed = unsafe { libc::kill(-(process_group_id as libc::pid_t), 0) };
        probed == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
    }
}

#[cfg(any(target_os = "macos", all(test, target_os = "linux")))]
fn group_may_be_live_in_census(
    process_group_id: u32,
    complete: bool,
    census: &cairn_procmem::Census,
) -> bool {
    !complete
        || census.enumeration_incomplete
        || !census.unreadable.is_empty()
        || census
            .rows
            .iter()
            .any(|row| row.process.process_group_id == process_group_id)
}

// WHY: a thread in uninterruptible sleep leaves the kernel only when its wait returns, SIGKILL
// included; until then the leader can read as an unreported zombie while the group's files and
// locks stay open.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KernelThreadStates {
    pub leader: Option<char>,
    pub threads: usize,
    pub uninterruptible: Vec<(u32, Option<String>)>,
}

impl KernelThreadStates {
    pub fn waiting_in_kernel(&self) -> bool {
        !self.uninterruptible.is_empty()
    }
}

impl std::fmt::Display for KernelThreadStates {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let leader_exited = self.leader == Some('Z');
        if self.uninterruptible.is_empty() {
            return match (leader_exited, self.threads) {
                (true, 0 | 1) => formatter
                    .write_str("a zombie: it has exited, and only its parent's reap is outstanding"),
                (true, threads) => write!(
                    formatter,
                    "its main thread has exited and {} other thread(s) have not, none in uninterruptible sleep",
                    threads - 1
                ),
                (false, threads) => write!(
                    formatter,
                    "{threads} thread(s), none in uninterruptible sleep; main thread state {}",
                    self.leader.unwrap_or('?')
                ),
            };
        }
        if leader_exited {
            formatter.write_str("its main thread has exited; ")?;
        }
        write!(
            formatter,
            "{} of {} thread(s) in uninterruptible sleep, which no signal interrupts (",
            self.uninterruptible.len(),
            self.threads
        )?;
        for (index, (tid, wchan)) in self.uninterruptible.iter().enumerate() {
            if index > 0 {
                formatter.write_str(", ")?;
            }
            match wchan {
                Some(wchan) => write!(formatter, "{tid} in {wchan}")?,
                None => write!(formatter, "{tid}")?,
            }
        }
        formatter.write_str(")")
    }
}

#[cfg(target_os = "linux")]
pub fn kernel_thread_states(pid: u32) -> Option<KernelThreadStates> {
    let tasks = std::fs::read_dir(format!("/proc/{pid}/task")).ok()?;
    let mut states = KernelThreadStates {
        leader: None,
        threads: 0,
        uninterruptible: Vec::new(),
    };
    for tid in tasks
        .flatten()
        .filter_map(|entry| entry.file_name().to_str()?.parse::<u32>().ok())
    {
        let Some(state) = std::fs::read_to_string(format!("/proc/{pid}/task/{tid}/stat"))
            .ok()
            .as_deref()
            .and_then(thread_state)
        else {
            continue;
        };
        states.threads += 1;
        if tid == pid {
            states.leader = Some(state);
        }
        if state == 'D' {
            // WHY: `0` is the kernel declining to name the function.
            let wchan = std::fs::read_to_string(format!("/proc/{pid}/task/{tid}/wchan"))
                .ok()
                .map(|wchan| wchan.trim().to_owned())
                .filter(|wchan| !wchan.is_empty() && wchan != "0");
            states.uninterruptible.push((tid, wchan));
        }
    }
    states.uninterruptible.sort();
    (states.threads > 0).then_some(states)
}

#[cfg(not(target_os = "linux"))]
pub fn kernel_thread_states(_pid: u32) -> Option<KernelThreadStates> {
    None
}

// WHY: comm may hold spaces and parentheses, so the state letter is the first field after its final
// `)`.
#[cfg(target_os = "linux")]
fn thread_state(stat: &str) -> Option<char> {
    stat.rsplit_once(')')?
        .1
        .split_whitespace()
        .next()?
        .chars()
        .next()
}

// WHY: `full`, not `some`: only `full` is time nothing on the host could run, and under `some` a
// host where something always waits on disk reads as permanently stalled.
#[cfg(target_os = "linux")]
pub fn host_io_full_stall() -> Option<std::time::Duration> {
    io_full_stall_total(&std::fs::read_to_string("/proc/pressure/io").ok()?)
}

#[cfg(not(target_os = "linux"))]
pub fn host_io_full_stall() -> Option<std::time::Duration> {
    None
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn io_full_stall_total(pressure: &str) -> Option<std::time::Duration> {
    let micros = pressure
        .lines()
        .find(|line| line.starts_with("full "))?
        .split_whitespace()
        .find_map(|field| field.strip_prefix("total="))?
        .parse::<u64>()
        .ok()?;
    Some(std::time::Duration::from_micros(micros))
}

#[cfg(target_os = "linux")]
pub fn boot_id() -> Option<String> {
    let id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    let id = id.trim();
    (!id.is_empty()).then(|| id.to_owned())
}

#[cfg(target_os = "macos")]
pub fn boot_id() -> Option<String> {
    let mut buffer = [0_u8; 64];
    let mut size = buffer.len();
    let read = unsafe {
        libc::sysctlbyname(
            c"kern.bootsessionuuid".as_ptr().cast(),
            buffer.as_mut_ptr().cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if read != 0 {
        return None;
    }
    let id = std::str::from_utf8(buffer.get(..size)?)
        .ok()?
        .trim_end_matches('\0')
        .trim();
    (!id.is_empty()).then(|| id.to_owned())
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn boot_id() -> Option<String> {
    None
}

// WHY: both clocks count time asleep and ignore changes to the wall clock. On macOS the uptime clock stops during sleep, and on Linux CLOCK_MONOTONIC does.
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub fn ms_since_boot() -> Option<i64> {
    #[cfg(target_os = "macos")]
    const CLOCK: libc::clockid_t = libc::CLOCK_MONOTONIC_RAW;
    #[cfg(target_os = "linux")]
    const CLOCK: libc::clockid_t = libc::CLOCK_BOOTTIME;
    let mut now = std::mem::MaybeUninit::<libc::timespec>::uninit();
    if unsafe { libc::clock_gettime(CLOCK, now.as_mut_ptr()) } != 0 {
        return None;
    }
    let now = unsafe { now.assume_init() };
    now.tv_sec
        .checked_mul(1000)?
        .checked_add(now.tv_nsec / 1_000_000)
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn ms_since_boot() -> Option<i64> {
    None
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessAnchor {
    pub pid: u32,
    pub start_token: String,
}

#[cfg(target_os = "linux")]
pub fn process_group_members(process_group_id: u32) -> Result<Vec<ProcessAnchor>, String> {
    let entries =
        std::fs::read_dir("/proc").map_err(|error| format!("enumerate /proc: {error}"))?;
    Ok(entries
        .flatten()
        .filter_map(|entry| entry.file_name().to_str()?.parse::<u32>().ok())
        .filter_map(|pid| {
            let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
            let fields: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
            if *fields.first()? == "Z" || fields.get(2)?.parse::<u32>().ok()? != process_group_id {
                return None;
            }
            Some(ProcessAnchor {
                pid,
                start_token: (*fields.get(19)?).to_owned(),
            })
        })
        .collect())
}

// WHY: selector from the macOS SDK's sys/proc_info.h; the libc crate does not export it.
#[cfg(target_os = "macos")]
const PROC_PGRP_ONLY: u32 = 2;

#[cfg(target_os = "macos")]
pub fn process_group_members(process_group_id: u32) -> Result<Vec<ProcessAnchor>, String> {
    let pid_size = std::mem::size_of::<libc::c_int>();
    let needed =
        unsafe { libc::proc_listpids(PROC_PGRP_ONLY, process_group_id, std::ptr::null_mut(), 0) };
    if needed < 0 {
        return Err(format!(
            "list process group {process_group_id}: {}",
            std::io::Error::last_os_error()
        ));
    }
    let mut pids = vec![0 as libc::c_int; needed as usize / pid_size + 64];
    let filled = unsafe {
        libc::proc_listpids(
            PROC_PGRP_ONLY,
            process_group_id,
            pids.as_mut_ptr().cast(),
            (pids.len() * pid_size) as libc::c_int,
        )
    };
    if filled < 0 {
        return Err(format!(
            "list process group {process_group_id}: {}",
            std::io::Error::last_os_error()
        ));
    }
    pids.truncate(filled as usize / pid_size);
    Ok(pids
        .into_iter()
        .filter(|pid| *pid > 0)
        .filter_map(|pid| {
            let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
            let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
            let read = unsafe {
                libc::proc_pidinfo(
                    pid,
                    libc::PROC_PIDTBSDINFO,
                    0,
                    (&mut info as *mut libc::proc_bsdinfo).cast(),
                    size,
                )
            };
            (read == size && info.pbi_status != libc::SZOMB && info.pbi_pgid == process_group_id)
                .then(|| ProcessAnchor {
                    pid: pid as u32,
                    start_token: format!("{}:{}", info.pbi_start_tvsec, info.pbi_start_tvusec),
                })
        })
        .collect())
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn process_group_members(_process_group_id: u32) -> Result<Vec<ProcessAnchor>, String> {
    Err("process group membership cannot be read on this platform".into())
}

// WHY: the kernel never hands out a pid still in use as a group id, so an anchor still in the group
// proves it is the leader's. Darwin has no unprivileged process handle to close the gap before the
// signal, so the anchor's start token is checked last to keep it to two syscalls.
#[cfg(unix)]
pub fn signal_anchored_group(
    process_group_id: u32,
    anchors: &[ProcessAnchor],
    signal: libc::c_int,
) -> Result<Option<u32>, String> {
    let Some(anchor) = anchors.iter().find(|anchor| {
        process_presence(anchor.pid, &anchor.start_token) == ProcessPresence::Present
            && unsafe { libc::getpgid(anchor.pid as libc::pid_t) }
                == process_group_id as libc::pid_t
            && process_presence(anchor.pid, &anchor.start_token) == ProcessPresence::Present
    }) else {
        return Ok(None);
    };
    if unsafe { libc::kill(-(process_group_id as libc::pid_t), signal) } != 0 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ESRCH) {
            return Err(format!("signal process group {process_group_id}: {error}"));
        }
    }
    Ok(Some(anchor.pid))
}

#[cfg(all(test, unix))]
mod signalable_pid_tests {
    use super::signalable_pid;

    #[test]
    fn only_a_positive_pid_is_signalable() {
        for refused in [0, i32::MAX as u32 + 1, u32::MAX] {
            assert_eq!(signalable_pid(refused), None, "{refused}");
        }
        assert_eq!(signalable_pid(1), Some(1));
        assert_eq!(signalable_pid(i32::MAX as u32), Some(i32::MAX));
    }
}

#[cfg(all(test, any(target_os = "macos", windows)))]
mod kernel_presence_tests {
    use super::*;

    #[test]
    fn an_unreadable_identity_is_not_proof_of_exit() {
        let presence = presence_from_kernel_read(cairn_procmem::KernelRead::Unreadable, "123");
        assert_eq!(presence, ProcessPresence::Unverifiable);
        assert!(!presence.is_gone());
        assert_eq!(
            presence_from_kernel_read(cairn_procmem::KernelRead::Gone, "123"),
            ProcessPresence::Gone
        );
    }
}

#[cfg(all(test, windows))]
mod windows_presence_tests {
    use super::*;

    struct Child(std::process::Child);
    impl Drop for Child {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    #[test]
    fn a_retained_exited_child_keeps_its_token_but_is_not_present() {
        let mut child = Child(
            std::process::Command::new("bun")
                .args(["-e", "setInterval(() => {}, 1000)"])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .expect("spawn a long-lived child"),
        );
        let pid = child.0.id();
        let token = process_start_token(pid).expect("live child token");
        assert_eq!(process_presence(pid, &token), ProcessPresence::Present);
        assert_eq!(
            process_presence(pid, "not-the-token"),
            ProcessPresence::Reused
        );
        child.0.kill().expect("terminate the child");
        child.0.wait().expect("wait for child exit");
        assert!(!process_is_alive(pid));
        assert_eq!(
            process_start_token(pid),
            Some(token.clone()),
            "the retained process handle must preserve capture identity"
        );
        assert_eq!(process_presence(pid, &token), ProcessPresence::Gone);
    }
}

#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
mod tests {
    use super::*;

    #[test]
    fn group_census_gaps_never_prove_absence() {
        let mut census = cairn_procmem::Census::default();
        assert!(!group_may_be_live_in_census(42, true, &census));
        assert!(group_may_be_live_in_census(42, false, &census));
        census.enumeration_incomplete = true;
        assert!(group_may_be_live_in_census(42, true, &census));
        census.enumeration_incomplete = false;
        census.unreadable.push(123);
        assert!(group_may_be_live_in_census(42, true, &census));
        census.unreadable.clear();
        census.rows.push(cairn_procmem::CensusRow {
            process: cairn_procmem::KernelProcess {
                pid: 123,
                parent_pid: 1,
                process_group_id: 42,
                session_id: None,
                start: cairn_procmem::StartKey(1, 0),
            },
            resident_bytes: None,
            physical_footprint_bytes: None,
            cpu_ms: None,
            uninterruptible: false,
            storage_io_bytes: None,
            write_evidence: None,
            scheduling: None,
        });
        assert!(group_may_be_live_in_census(42, true, &census));
        assert!(!group_may_be_live_in_census(43, true, &census));
    }

    #[test]
    fn the_running_process_is_present_under_its_own_token() {
        let pid = std::process::id();
        let token = process_start_token(pid).expect("own start token");
        assert_eq!(process_presence(pid, &token), ProcessPresence::Present);
        assert_eq!(
            process_presence(pid, "not-the-token"),
            ProcessPresence::Reused
        );
        assert!(process_is_alive(pid));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn an_unreaped_child_keeps_its_token_but_is_not_present() {
        struct Child(std::process::Child);
        impl Drop for Child {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
        let mut child = Child(
            std::process::Command::new("sleep")
                .arg("600")
                .spawn()
                .unwrap(),
        );
        let pid = child.0.id();
        let token = process_start_token(pid).expect("live child token");
        child.0.kill().unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !matches!(
            cairn_procmem::platform::read_kernel_state(pid),
            cairn_procmem::KernelRead::Gone
        ) {
            assert!(
                std::time::Instant::now() < deadline,
                "child did not finish exiting"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(
            process_start_token(pid),
            Some(token.clone()),
            "capture must include unreaped children"
        );
        assert_eq!(process_presence(pid, &token), ProcessPresence::Gone);
        assert_eq!(
            signal_verified(pid, &token, None, libc::SIGKILL).unwrap(),
            SignalOutcome::Gone
        );
    }

    #[test]
    fn a_reaped_child_reads_gone_and_is_never_signalled() {
        let mut child = std::process::Command::new("sh")
            .args(["-c", "exit 0"])
            .spawn()
            .unwrap();
        let pid = child.id();
        let token = process_start_token(pid).unwrap_or_default();
        child.wait().unwrap();
        assert!(process_presence(pid, &token).is_gone());
        assert!(matches!(
            signal_verified(pid, &token, Some(pid), libc::SIGKILL).unwrap(),
            SignalOutcome::Gone | SignalOutcome::Reused
        ));
    }

    #[test]
    fn a_verified_signal_reaches_the_recorded_group() {
        use std::os::unix::process::CommandExt;
        let mut child = std::process::Command::new("sh")
            .args(["-c", "sleep 60 & wait"])
            .process_group(0)
            .spawn()
            .unwrap();
        let pid = child.id();
        let token = process_start_token(pid).unwrap();
        assert_eq!(
            signal_verified(pid, &token, Some(pid), libc::SIGKILL).unwrap(),
            SignalOutcome::Delivered { group: true }
        );
        child.wait().unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while process_group_is_alive(pid) {
            assert!(
                std::time::Instant::now() < deadline,
                "the group's sleep survived"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    #[test]
    fn a_leader_its_group_signal_killed_and_a_reaper_took_is_delivered_not_gone() {
        use std::os::unix::process::CommandExt;
        for _ in 0..32 {
            let mut child = std::process::Command::new("sleep")
                .arg("60")
                .process_group(0)
                .spawn()
                .unwrap();
            let pid = child.id();
            let token = process_start_token(pid).unwrap();
            let reaper = std::thread::spawn(move || child.wait());
            assert_eq!(
                signal_verified(pid, &token, Some(pid), libc::SIGKILL).unwrap(),
                SignalOutcome::Delivered { group: true }
            );
            reaper.join().unwrap().unwrap();
        }
    }

    #[test]
    fn the_host_io_stall_is_the_full_lines_cumulative_total() {
        let pressure = "some avg10=41.20 avg60=38.00 avg300=12.00 total=93000000\n\
                        full avg10=22.50 avg60=19.00 avg300=6.00 total=51000000\n";
        assert_eq!(
            io_full_stall_total(pressure),
            Some(std::time::Duration::from_secs(51))
        );
        // WHY: a kernel that keeps only `some` has no answer here, which is not a zero.
        assert_eq!(
            io_full_stall_total("some avg10=0.00 avg60=0.00 avg300=0.00 total=12\n"),
            None
        );
    }

    #[test]
    fn only_a_thread_in_uninterruptible_sleep_puts_a_process_in_the_kernels_hands() {
        let zombie = KernelThreadStates {
            leader: Some('Z'),
            threads: 1,
            uninterruptible: Vec::new(),
        };
        assert!(!zombie.waiting_in_kernel());
        let syncing = KernelThreadStates {
            leader: Some('S'),
            threads: 7,
            uninterruptible: vec![(4243, Some("ext4_sync_file".into()))],
        };
        assert!(syncing.waiting_in_kernel());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_running_process_lists_its_threads_under_a_live_leader() {
        let states = kernel_thread_states(std::process::id()).expect("own threads");
        assert!(states.threads >= 1, "{states:?}");
        assert!(!matches!(states.leader, None | Some('Z')), "{states:?}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_exited_child_nobody_has_reaped_reads_as_a_zombie_with_nothing_left_waiting() {
        let mut child = std::process::Command::new("sh")
            .args(["-c", "exit 0"])
            .spawn()
            .unwrap();
        let pid = child.id();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let states = loop {
            let states = kernel_thread_states(pid).expect("an unreaped child is still listed");
            if states.leader == Some('Z') {
                break states;
            }
            assert!(std::time::Instant::now() < deadline, "{states:?}");
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        assert_eq!(states.threads, 1, "{states:?}");
        assert!(states.uninterruptible.is_empty(), "{states:?}");
        child.wait().unwrap();
        assert_eq!(kernel_thread_states(pid), None);
    }
}
