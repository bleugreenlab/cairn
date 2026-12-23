#[derive(Debug, Clone, Copy, Default)]
pub struct HostResourceReading {
    pub(crate) total_memory_bytes: Option<u64>,
    pub(crate) available_memory_bytes: Option<u64>,
    pub(crate) load_average: Option<[f64; 3]>,
}

pub(crate) fn read_host_resources() -> HostResourceReading {
    let (total_memory_bytes, available_memory_bytes) = host_memory();
    HostResourceReading {
        total_memory_bytes,
        available_memory_bytes,
        load_average: host_load_average(),
    }
}

#[cfg(unix)]
pub(crate) fn host_load_average() -> Option<[f64; 3]> {
    let mut load = [0.0_f64; 3];
    // SAFETY: `getloadavg` writes at most the requested three doubles.
    (unsafe { libc::getloadavg(load.as_mut_ptr(), 3) } == 3).then_some(load)
}

#[cfg(not(unix))]
pub(crate) fn host_load_average() -> Option<[f64; 3]> {
    // WHY: Windows CPU utilization requires timed samples; a single reading cannot stand in for Unix load averages.
    None
}

#[cfg(target_os = "macos")]
fn host_memory() -> (Option<u64>, Option<u64>) {
    let name = std::ffi::CString::new("hw.memsize").expect("static sysctl name");
    let mut value = 0_u64;
    let mut size = std::mem::size_of::<u64>();
    // SAFETY: the output buffer and length match a u64 `hw.memsize` value.
    let rc = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            &mut value as *mut _ as *mut libc::c_void,
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    ((rc == 0).then_some(value), None)
}

#[cfg(target_os = "linux")]
fn host_memory() -> (Option<u64>, Option<u64>) {
    let Ok(meminfo) = std::fs::read_to_string("/proc/meminfo") else {
        return (None, None);
    };
    let value = |key: &str| {
        meminfo.lines().find_map(|line| {
            let rest = line.strip_prefix(key)?;
            rest.split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
                .map(|kb| kb * 1024)
        })
    };
    (value("MemTotal:"), value("MemAvailable:"))
}

#[cfg(target_os = "windows")]
fn host_memory() -> (Option<u64>, Option<u64>) {
    use windows_sys::Win32::System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX};

    // SAFETY: `MEMORYSTATUSEX` is a plain C data structure whose required
    // `dwLength` field is initialized before the operating-system call.
    let mut status: MEMORYSTATUSEX = unsafe { std::mem::zeroed() };
    status.dwLength = std::mem::size_of::<MEMORYSTATUSEX>() as u32;
    // SAFETY: `status` is a valid, writable `MEMORYSTATUSEX` for the duration
    // of the call.
    if unsafe { GlobalMemoryStatusEx(&mut status) } == 0 {
        return (None, None);
    }

    (Some(status.ullTotalPhys), Some(status.ullAvailPhys))
}

#[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
fn host_memory() -> (Option<u64>, Option<u64>) {
    (None, None)
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ResourceReading {
    pub(crate) phys_footprint_bytes: Option<u64>,
    pub(crate) rss_bytes: u64,
    pub(crate) cpu_time_nanos: u64,
    // WHY: Some macOS versions report zero billed energy when the metric is unavailable.
    pub(crate) energy_nanojoules: Option<u64>,
}

impl ResourceReading {
    pub(crate) fn cpu_percent_since(
        &self,
        prev: &ResourceReading,
        elapsed_nanos: u128,
    ) -> Option<f64> {
        if elapsed_nanos == 0 {
            return None;
        }
        let delta = self.cpu_time_nanos.saturating_sub(prev.cpu_time_nanos) as f64;
        Some(delta / elapsed_nanos as f64 * 100.0)
    }
}

#[cfg(target_os = "macos")]
pub(crate) fn read_process_resources() -> ResourceReading {
    // SAFETY: `proc_pid_rusage` fills a zeroed `rusage_info_v4` for our own pid;
    // the cast matches the C `(rusage_info_t *)&buf` calling convention.
    unsafe {
        let mut info: libc::rusage_info_v4 = std::mem::zeroed();
        let rc = libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V4,
            &mut info as *mut _ as *mut libc::rusage_info_t,
        );
        if rc != 0 {
            return ResourceReading::default();
        }
        ResourceReading {
            // WHY: Unlike RSS, the macOS physical footprint accounts for compressed memory.
            phys_footprint_bytes: Some(info.ri_phys_footprint),
            rss_bytes: info.ri_resident_size,
            // WHY: The kernel reports these times in Mach ticks, which are not nanoseconds on Apple Silicon.
            cpu_time_nanos: cairn_procmem::platform::mach_ticks_to_nanos(
                info.ri_user_time.saturating_add(info.ri_system_time),
                cairn_procmem::platform::mach_timebase(),
            ),
            energy_nanojoules: (info.ri_billed_energy > 0).then_some(info.ri_billed_energy),
        }
    }
}

#[cfg(target_os = "linux")]
pub fn read_process_resources() -> ResourceReading {
    ResourceReading {
        phys_footprint_bytes: None,
        rss_bytes: read_linux_rss_bytes().unwrap_or(0),
        cpu_time_nanos: read_getrusage_cpu_nanos(),
        energy_nanojoules: None,
    }
}

#[cfg(target_os = "linux")]
fn read_linux_rss_bytes() -> Option<u64> {
    // WHY: Linux statm field 1 reports resident pages, not bytes.
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let resident_pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    // SAFETY: sysconf with a constant name; returns the page size or -1.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    let page = if page > 0 { page as u64 } else { 4096 };
    Some(resident_pages.saturating_mul(page))
}

#[cfg(target_os = "linux")]
fn read_getrusage_cpu_nanos() -> u64 {
    // SAFETY: getrusage fills a zeroed rusage for RUSAGE_SELF.
    unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut usage) != 0 {
            return 0;
        }
        timeval_nanos(usage.ru_utime).saturating_add(timeval_nanos(usage.ru_stime))
    }
}

#[cfg(target_os = "linux")]
fn timeval_nanos(tv: libc::timeval) -> u64 {
    (tv.tv_sec as u64)
        .saturating_mul(1_000_000_000)
        .saturating_add((tv.tv_usec as u64).saturating_mul(1_000))
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn read_process_resources() -> ResourceReading {
    ResourceReading::default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn reads_nonzero_process_resources_on_host() {
        let reading = read_process_resources();
        assert!(
            reading.rss_bytes > 0,
            "RSS should be nonzero for this process"
        );
        assert!(
            reading.cpu_time_nanos > 0,
            "cumulative CPU time should be nonzero for this process"
        );
        #[cfg(target_os = "macos")]
        assert!(
            reading.phys_footprint_bytes.unwrap_or(0) > 0,
            "phys_footprint should be nonzero on macOS"
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_cpu_time_agrees_with_getrusage() {
        const GRANULARITY_NANOS: u64 = 20_000_000;
        let getrusage_nanos = || {
            // SAFETY: getrusage fills a zeroed rusage for the calling process.
            let usage = unsafe {
                let mut usage: libc::rusage = std::mem::zeroed();
                assert_eq!(libc::getrusage(libc::RUSAGE_SELF, &mut usage), 0);
                usage
            };
            [usage.ru_utime, usage.ru_stime]
                .iter()
                .map(|time| time.tv_sec as u64 * 1_000_000_000 + time.tv_usec as u64 * 1_000)
                .sum::<u64>()
        };
        let wall_cap = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let spin_from = getrusage_nanos();
        while getrusage_nanos() - spin_from < 200_000_000 {
            assert!(
                std::time::Instant::now() < wall_cap,
                "200 ms of CPU not reached within 10 s of wall time"
            );
        }
        let before = getrusage_nanos();
        let read = read_process_resources().cpu_time_nanos;
        let after = getrusage_nanos();
        assert!(
            read + GRANULARITY_NANOS >= before && read <= after + GRANULARITY_NANOS,
            "read {read} ns, getrusage {before}..{after} ns"
        );
    }

    #[test]
    fn cpu_percent_since_computes_utilization() {
        let prev = ResourceReading {
            cpu_time_nanos: 1_000_000_000,
            ..Default::default()
        };
        let now = ResourceReading {
            cpu_time_nanos: 1_500_000_000,
            ..Default::default()
        };
        assert_eq!(now.cpu_percent_since(&prev, 1_000_000_000), Some(50.0));
        assert_eq!(now.cpu_percent_since(&prev, 0), None);
    }
}
