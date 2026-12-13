//! Native CPU counters for executor telemetry and direct maintenance probes.

use cairn_common::executor_protocol::{CpuCluster, CpuClusters, CpuPressure};
use cairn_common::wire_vocabulary::{Measurement, MeasurementGap};

fn logical_cores() -> Option<usize> {
    std::thread::available_parallelism().ok().map(usize::from)
}

// ── I/O ─────────────────────────────────────────────────────────────────────

/// Cumulative processor time, in whatever unit the platform counts in.
///
/// Only differences between two of these are ever used, so the unit cancels and
/// the three platforms' counters become one measurement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CpuTicks {
    user: u64,
    system: u64,
    idle: u64,
}

enum TicksError {
    /// No implementation exists for this platform. Constructed only in the
    /// fallback reader, so a build that supports every target never sees it.
    #[allow(dead_code)]
    Unsupported,
    Failed(String),
}

/// The utilisation between two cumulative readings, or `None` when no processor
/// time elapsed between them and the ratio is undefined.
///
/// Platform-independent on purpose: the per-platform code does nothing but read
/// counters, so the arithmetic every platform depends on is exercised by the
/// tests on whichever platform runs them.
fn cpu_pressure_between(
    previous: CpuTicks,
    current: CpuTicks,
    logical_cores: usize,
) -> Option<CpuPressure> {
    let user = current.user.saturating_sub(previous.user);
    let system = current.system.saturating_sub(previous.system);
    let idle = current.idle.saturating_sub(previous.idle);
    let total = user.saturating_add(system).saturating_add(idle);
    if total == 0 {
        return None;
    }
    let total = total as f64;
    let user = user as f64 / total;
    let system = system as f64 / total;
    Some(CpuPressure {
        utilization: user + system,
        user,
        system,
        logical_cores,
        clusters: None,
    })
}

/// Which kind of core a logical CPU is. Only Apple silicon's registry names
/// one, so elsewhere the variants are built by tests alone.
#[cfg_attr(
    not(all(target_os = "macos", target_arch = "aarch64")),
    allow(dead_code)
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CoreKind {
    Efficiency,
    Performance,
}

/// The window's utilisation of each core kind, from per-CPU readings indexed
/// as `kinds` is, or `None` when the readings and the map do not line up, a
/// kind has no CPUs, or no time elapsed on one of them.
fn cluster_pressure_between(
    previous: &[CpuTicks],
    current: &[CpuTicks],
    kinds: &[CoreKind],
) -> Option<CpuClusters> {
    if previous.len() != kinds.len() || current.len() != kinds.len() {
        return None;
    }
    let cluster = |kind: CoreKind| -> Option<CpuCluster> {
        let (mut busy, mut total, mut cpus) = (0_u64, 0_u64, 0_usize);
        for ((previous, current), _) in previous
            .iter()
            .zip(current)
            .zip(kinds)
            .filter(|(_, cpu_kind)| **cpu_kind == kind)
        {
            let user = current.user.saturating_sub(previous.user);
            let system = current.system.saturating_sub(previous.system);
            let idle = current.idle.saturating_sub(previous.idle);
            busy = busy.saturating_add(user).saturating_add(system);
            total = total
                .saturating_add(user)
                .saturating_add(system)
                .saturating_add(idle);
            cpus += 1;
        }
        (cpus > 0 && total > 0).then(|| CpuCluster {
            logical_cpus: cpus,
            utilization: busy as f64 / total as f64,
        })
    };
    Some(CpuClusters {
        efficiency: cluster(CoreKind::Efficiency)?,
        performance: cluster(CoreKind::Performance)?,
    })
}

/// The cluster map read from the registry, held only when it agrees with the
/// kernel: every logical CPU named once, and as many of each kind as
/// `hw.perflevelN.logicalcpu` counts. Never assumed from enumeration order.
#[cfg_attr(
    not(all(target_os = "macos", target_arch = "aarch64")),
    allow(dead_code)
)]
fn validated_cluster_map(
    named: &[(usize, CoreKind)],
    logical_cpus: usize,
    performance_cpus: usize,
    efficiency_cpus: usize,
) -> Result<Vec<CoreKind>, String> {
    let mut kinds: Vec<Option<CoreKind>> = vec![None; logical_cpus];
    for (cpu, kind) in named {
        match kinds.get_mut(*cpu) {
            Some(slot @ None) => *slot = Some(*kind),
            Some(Some(_)) => return Err(format!("logical CPU {cpu} is named twice")),
            None => {
                return Err(format!(
                    "logical CPU {cpu} is outside the {logical_cpus} the kernel counts"
                ))
            }
        }
    }
    let kinds: Vec<CoreKind> = kinds
        .into_iter()
        .enumerate()
        .map(|(cpu, kind)| kind.ok_or_else(|| format!("logical CPU {cpu} has no cluster")))
        .collect::<Result<_, _>>()?;
    let count = |wanted| kinds.iter().filter(|kind| **kind == wanted).count();
    if count(CoreKind::Performance) != performance_cpus
        || count(CoreKind::Efficiency) != efficiency_cpus
    {
        return Err(format!(
            "the registry names {} performance and {} efficiency CPUs, the kernel counts {performance_cpus} and {efficiency_cpus}",
            count(CoreKind::Performance),
            count(CoreKind::Efficiency)
        ));
    }
    Ok(kinds)
}

/// Per-CPU readings and the cluster map they are grouped by: Apple silicon
/// only, where the kernel names each CPU's cluster.
#[derive(Default)]
struct ClusterProbe {
    /// Read once, at the probe's first sample. The error is why there are no
    /// clusters on this machine, said once in the journal.
    map: Option<Result<Vec<CoreKind>, String>>,
    previous: Option<Vec<CpuTicks>>,
}

impl ClusterProbe {
    fn sample(&mut self) -> Option<CpuClusters> {
        let kinds = match self.map.get_or_insert_with(|| {
            let map = read_cluster_map();
            if let Err(reason) = &map {
                tracing::info!(
                    reason = %reason,
                    "CPU clusters are not reported on this machine; the host's utilisation stands alone"
                );
            }
            map
        }) {
            Ok(kinds) => kinds.clone(),
            Err(_) => return None,
        };
        let current = match read_per_cpu_ticks() {
            Ok(current) => current,
            Err(reason) => {
                tracing::debug!(%reason, "per-CPU ticks unavailable for this sample");
                self.previous = None;
                return None;
            }
        };
        let previous = self.previous.replace(current.clone())?;
        cluster_pressure_between(&previous, &current, &kinds)
    }
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
fn read_cluster_map() -> Result<Vec<CoreKind>, String> {
    let sysctl = |name: &str| -> Result<usize, String> {
        let name = std::ffi::CString::new(name).expect("static sysctl name");
        let mut value: libc::c_int = 0;
        let mut size = std::mem::size_of::<libc::c_int>();
        // SAFETY: an integer sysctl read into a caller-owned integer.
        let status = unsafe {
            libc::sysctlbyname(
                name.as_ptr(),
                (&mut value as *mut libc::c_int).cast(),
                &mut size,
                std::ptr::null_mut(),
                0,
            )
        };
        (status == 0 && value >= 0)
            .then_some(value as usize)
            .ok_or_else(|| format!("sysctl {} unreadable", name.to_string_lossy()))
    };
    let logical = sysctl("hw.logicalcpu_max")?;
    // perflevel0 is the highest-performance level on Apple silicon.
    let performance = sysctl("hw.perflevel0.logicalcpu")?;
    let efficiency = sysctl("hw.perflevel1.logicalcpu")?;
    let named = apple_clusters::named_cpus()?;
    validated_cluster_map(&named, logical, performance, efficiency)
}

#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
fn read_cluster_map() -> Result<Vec<CoreKind>, String> {
    Err("this platform does not name each CPU's cluster".into())
}

/// Each processor's cumulative ticks, indexed by processor number.
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
fn read_per_cpu_ticks() -> Result<Vec<CpuTicks>, String> {
    let mut count: libc::natural_t = 0;
    let mut info: libc::processor_info_array_t = std::ptr::null_mut();
    let mut info_count: libc::mach_msg_type_number_t = 0;
    // SAFETY: the kernel allocates the array and reports its length; it is
    // read within that length and handed back below.
    let status = with_mach_host(|host| unsafe {
        libc::host_processor_info(
            host,
            libc::PROCESSOR_CPU_LOAD_INFO,
            &mut count,
            &mut info,
            &mut info_count,
        )
    });
    if status != libc::KERN_SUCCESS || info.is_null() {
        return Err(format!(
            "host_processor_info(PROCESSOR_CPU_LOAD_INFO) returned {status}"
        ));
    }
    let states = libc::CPU_STATE_MAX as usize;
    let entries = (count as usize).min(info_count as usize / states);
    // SAFETY: `info` holds `info_count` integers, `states` per processor.
    let ticks = unsafe { std::slice::from_raw_parts(info, entries * states) };
    let tick =
        |cpu: usize, state: libc::c_int| u64::from(ticks[cpu * states + state as usize] as u32);
    let readings = (0..entries)
        .map(|cpu| CpuTicks {
            user: tick(cpu, libc::CPU_STATE_USER).saturating_add(tick(cpu, libc::CPU_STATE_NICE)),
            system: tick(cpu, libc::CPU_STATE_SYSTEM),
            idle: tick(cpu, libc::CPU_STATE_IDLE),
        })
        .collect();
    // SAFETY: the array the call above allocated in this task, at its size.
    #[allow(deprecated)]
    unsafe {
        libc::vm_deallocate(
            libc::mach_task_self(),
            info as libc::vm_address_t,
            (info_count as usize * std::mem::size_of::<libc::integer_t>()) as libc::vm_size_t,
        );
    }
    Ok(readings)
}

#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
fn read_per_cpu_ticks() -> Result<Vec<CpuTicks>, String> {
    Err("no per-CPU reader on this platform".into())
}

/// The registry's own answer to which cluster each CPU is in: the
/// `IODeviceTree:/cpus` children's `logical-cpu-id` and `cluster-type`.
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
mod apple_clusters {
    use std::ffi::c_char;

    use core_foundation::base::{kCFAllocatorDefault, CFAllocatorRef, CFType, CFTypeRef, TCFType};
    use core_foundation::data::CFData;
    use core_foundation::number::CFNumber;
    use core_foundation::string::{CFString, CFStringRef};

    use super::CoreKind;

    type IoObject = u32;
    type KernReturn = i32;
    const KERN_SUCCESS: KernReturn = 0;
    /// `kIOMainPortDefault`, which is `MACH_PORT_NULL`.
    const MAIN_PORT_DEFAULT: u32 = 0;

    #[link(name = "IOKit", kind = "framework")]
    extern "C" {
        fn IORegistryEntryFromPath(main_port: u32, path: *const c_char) -> IoObject;
        fn IORegistryEntryGetChildIterator(
            entry: IoObject,
            plane: *const c_char,
            iterator: *mut IoObject,
        ) -> KernReturn;
        fn IOIteratorNext(iterator: IoObject) -> IoObject;
        fn IORegistryEntryCreateCFProperty(
            entry: IoObject,
            key: CFStringRef,
            allocator: CFAllocatorRef,
            options: u32,
        ) -> CFTypeRef;
        fn IOObjectRelease(object: IoObject) -> KernReturn;
    }

    struct Owned(IoObject);

    impl Drop for Owned {
        fn drop(&mut self) {
            // SAFETY: the object came from IOKit with a reference this value owns.
            unsafe {
                IOObjectRelease(self.0);
            }
        }
    }

    fn property(entry: IoObject, key: &str) -> Option<CFType> {
        let key = CFString::new(key);
        // SAFETY: a live registry entry and a valid key; the result follows the
        // create rule, so it is wrapped as owned.
        unsafe {
            let value = IORegistryEntryCreateCFProperty(
                entry,
                key.as_concrete_TypeRef(),
                kCFAllocatorDefault,
                0,
            );
            (!value.is_null()).then(|| CFType::wrap_under_create_rule(value))
        }
    }

    /// Device-tree properties are bytes: a little-endian integer, or a
    /// NUL-terminated string.
    fn bytes(entry: IoObject, key: &str) -> Option<Vec<u8>> {
        let value = property(entry, key)?;
        if let Some(number) = value.downcast::<CFNumber>() {
            return number
                .to_i64()
                .map(|number| (number as u32).to_le_bytes().to_vec());
        }
        Some(value.downcast::<CFData>()?.bytes().to_vec())
    }

    pub(super) fn named_cpus() -> Result<Vec<(usize, CoreKind)>, String> {
        // SAFETY: a static NUL-terminated path.
        let cpus =
            unsafe { IORegistryEntryFromPath(MAIN_PORT_DEFAULT, c"IODeviceTree:/cpus".as_ptr()) };
        if cpus == 0 {
            return Err("IODeviceTree:/cpus is not in the registry".into());
        }
        let cpus = Owned(cpus);
        let mut iterator: IoObject = 0;
        // SAFETY: a live entry and a static plane name.
        let status = unsafe {
            IORegistryEntryGetChildIterator(cpus.0, c"IODeviceTree".as_ptr(), &mut iterator)
        };
        if status != KERN_SUCCESS {
            return Err(format!(
                "IORegistryEntryGetChildIterator(cpus) returned {status:#x}"
            ));
        }
        let iterator = Owned(iterator);
        let mut named = Vec::new();
        loop {
            // SAFETY: a live iterator this function owns.
            let entry = unsafe { IOIteratorNext(iterator.0) };
            if entry == 0 {
                break;
            }
            let entry = Owned(entry);
            let Some(id) = bytes(entry.0, "logical-cpu-id") else {
                continue;
            };
            let id = id
                .get(..4)
                .map(|id| u32::from_le_bytes([id[0], id[1], id[2], id[3]]) as usize)
                .ok_or("a CPU's logical-cpu-id is not four bytes")?;
            let kind = match bytes(entry.0, "cluster-type").as_deref() {
                Some([b'E', ..]) => CoreKind::Efficiency,
                Some([b'P', ..]) => CoreKind::Performance,
                other => {
                    return Err(format!(
                        "logical CPU {id} has cluster-type {:?}",
                        other.map(String::from_utf8_lossy)
                    ))
                }
            };
            named.push((id, kind));
        }
        Ok(named)
    }
}

/// Stateful because utilisation is a difference: a single reading of a
/// cumulative counter says nothing about the present.
#[derive(Default)]
pub struct CpuProbe {
    previous: Option<CpuTicks>,
    clusters: ClusterProbe,
}

impl CpuProbe {
    /// Read the next executor telemetry window, retaining the baseline for the next call.
    pub fn sample(&mut self, now_unix_ms: u64) -> Measurement<CpuPressure> {
        let Some(cores) = logical_cores() else {
            return Measurement::unavailable_with(
                now_unix_ms,
                MeasurementGap::SamplingFailed,
                "logical core count unavailable",
            );
        };
        let ticks = match read_cpu_ticks() {
            Ok(ticks) => ticks,
            Err(TicksError::Unsupported) => {
                return Measurement::unavailable(now_unix_ms, MeasurementGap::UnsupportedPlatform)
            }
            Err(TicksError::Failed(detail)) => {
                return Measurement::unavailable_with(
                    now_unix_ms,
                    MeasurementGap::SamplingFailed,
                    detail,
                )
            }
        };
        let Some(previous) = self.previous.replace(ticks) else {
            return Measurement::unavailable_with(
                now_unix_ms,
                MeasurementGap::NotSampled,
                "first sample establishes the baseline the next difference is measured against",
            );
        };
        // Read after the aggregate, so a cluster window never covers less
        // time than the host window it is context for.
        let clusters = self.clusters.sample();
        match cpu_pressure_between(previous, ticks, cores) {
            Some(pressure) => Measurement::measured(
                now_unix_ms,
                CpuPressure {
                    clusters,
                    ..pressure
                },
            ),
            None => Measurement::unavailable_with(
                now_unix_ms,
                MeasurementGap::SamplingFailed,
                "no processor time elapsed between samples",
            ),
        }
    }
}

/// Measure a fresh utilization window without using or mutating the executor's
/// telemetry baselines. `None` means the host has no native tick reader.
/// Apple Silicon must also supply a valid efficiency/performance breakdown.
pub async fn probe_cpu_pressure() -> Result<Option<(f64, Option<CpuClusters>)>, String> {
    let read = |kinds: Option<Vec<CoreKind>>, prime| async move {
        tokio::task::spawn_blocking(move || {
            let kinds = if prime && cfg!(all(target_os = "macos", target_arch = "aarch64")) {
                Some(read_cluster_map()?)
            } else {
                kinds
            };
            let aggregate = match read_cpu_ticks() {
                Ok(ticks) => ticks,
                Err(TicksError::Unsupported) => return Ok(None),
                Err(TicksError::Failed(reason)) => return Err(reason),
            };
            let per_cpu = kinds.as_ref().map(|_| read_per_cpu_ticks()).transpose()?;
            Ok(Some((aggregate, per_cpu, kinds)))
        })
        .await
        .map_err(|error| format!("CPU sampler task failed: {error}"))?
    };

    let Some((before, before_per_cpu, kinds)) = read(None, true).await? else {
        return Ok(None);
    };
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let (after, after_per_cpu, kinds) = read(kinds, false)
        .await?
        .ok_or_else(|| "CPU tick source disappeared during sampling".to_string())?;
    let utilization = checked_cpu_delta(before, after)
        .and_then(|(busy, total)| (total > 0).then(|| busy as f64 / total as f64))
        .ok_or_else(|| "aggregate CPU counters did not produce a valid delta".to_string())?;
    let clusters = kinds
        .as_deref()
        .map(|kinds| {
            checked_cluster_pressure(
                before_per_cpu.as_deref().unwrap_or_default(),
                after_per_cpu.as_deref().unwrap_or_default(),
                kinds,
            )
            .ok_or_else(|| "per-CPU counters did not produce valid cluster deltas".to_string())
        })
        .transpose()?;
    Ok(Some((utilization, clusters)))
}

// Placement telemetry tolerates partial counter rewinds; maintenance must not
// infer headroom from one. Validate its native deltas before using them.
fn checked_cpu_delta(previous: CpuTicks, current: CpuTicks) -> Option<(u64, u64)> {
    let user = current.user.checked_sub(previous.user)?;
    let system = current.system.checked_sub(previous.system)?;
    let idle = current.idle.checked_sub(previous.idle)?;
    let busy = user.checked_add(system)?;
    Some((busy, busy.checked_add(idle)?))
}

fn checked_cluster_pressure(
    previous: &[CpuTicks],
    current: &[CpuTicks],
    kinds: &[CoreKind],
) -> Option<CpuClusters> {
    for (&before, &after) in previous.iter().zip(current) {
        checked_cpu_delta(before, after)?;
    }
    cluster_pressure_between(previous, current, kinds)
}

#[cfg(target_os = "macos")]
fn with_mach_host<T>(read: impl FnOnce(libc::mach_port_t) -> T) -> T {
    unsafe extern "C" {
        fn mach_port_deallocate(
            task: libc::mach_port_t,
            name: libc::mach_port_t,
        ) -> libc::kern_return_t;
    }
    // SAFETY: release the host send right in this task once the native read ends.
    #[allow(deprecated)]
    unsafe {
        let host = libc::mach_host_self();
        let result = read(host);
        mach_port_deallocate(libc::mach_task_self(), host);
        result
    }
}

/// The mach host's aggregate tick counters — the same source Activity Monitor
/// reads. Nice time folds into user, as every platform tool presents it.
#[cfg(target_os = "macos")]
fn read_cpu_ticks() -> Result<CpuTicks, TicksError> {
    let mut info: libc::host_cpu_load_info = unsafe { std::mem::zeroed() };
    let mut count = libc::HOST_CPU_LOAD_INFO_COUNT;
    let result = with_mach_host(|host| unsafe {
        libc::host_statistics(
            host,
            libc::HOST_CPU_LOAD_INFO,
            &mut info as *mut _ as libc::host_info_t,
            &mut count,
        )
    });
    if result != libc::KERN_SUCCESS {
        return Err(TicksError::Failed(format!(
            "host_statistics(HOST_CPU_LOAD_INFO) returned {result}"
        )));
    }
    let tick = |state: libc::c_int| u64::from(info.cpu_ticks[state as usize]);
    Ok(CpuTicks {
        user: tick(libc::CPU_STATE_USER).saturating_add(tick(libc::CPU_STATE_NICE)),
        system: tick(libc::CPU_STATE_SYSTEM),
        idle: tick(libc::CPU_STATE_IDLE),
    })
}

/// `/proc/stat`'s aggregate line. Waiting on I/O is not the processor working,
/// so iowait joins idle; the interrupt and steal columns are kernel time.
#[cfg(target_os = "linux")]
fn read_cpu_ticks() -> Result<CpuTicks, TicksError> {
    let content = std::fs::read_to_string("/proc/stat")
        .map_err(|error| TicksError::Failed(format!("read /proc/stat: {error}")))?;
    let line = content
        .lines()
        .next()
        .filter(|line| line.starts_with("cpu "))
        .ok_or_else(|| TicksError::Failed("/proc/stat has no aggregate cpu line".into()))?;
    let fields: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .map(|field| field.parse::<u64>().unwrap_or(0))
        .collect();
    if fields.len() < 4 {
        return Err(TicksError::Failed(
            "/proc/stat cpu line is missing columns".into(),
        ));
    }
    let at = |index: usize| fields.get(index).copied().unwrap_or(0);
    Ok(CpuTicks {
        user: at(0).saturating_add(at(1)),
        system: at(2)
            .saturating_add(at(5))
            .saturating_add(at(6))
            .saturating_add(at(7)),
        idle: at(3).saturating_add(at(4)),
    })
}

/// `GetSystemTimes`. Windows folds idle into kernel time, so the kernel share is
/// what is left after taking idle back out.
#[cfg(windows)]
fn read_cpu_ticks() -> Result<CpuTicks, TicksError> {
    use windows_sys::Win32::Foundation::FILETIME;
    use windows_sys::Win32::System::Threading::GetSystemTimes;

    let mut idle: FILETIME = unsafe { std::mem::zeroed() };
    let mut kernel: FILETIME = unsafe { std::mem::zeroed() };
    let mut user: FILETIME = unsafe { std::mem::zeroed() };
    if unsafe { GetSystemTimes(&mut idle, &mut kernel, &mut user) } == 0 {
        return Err(TicksError::Failed(format!(
            "GetSystemTimes failed: {}",
            std::io::Error::last_os_error()
        )));
    }
    let idle = filetime_ticks(idle);
    Ok(CpuTicks {
        user: filetime_ticks(user),
        system: filetime_ticks(kernel).saturating_sub(idle),
        idle,
    })
}

#[cfg(windows)]
fn filetime_ticks(value: windows_sys::Win32::Foundation::FILETIME) -> u64 {
    (u64::from(value.dwHighDateTime) << 32) | u64::from(value.dwLowDateTime)
}

#[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
fn read_cpu_ticks() -> Result<CpuTicks, TicksError> {
    Err(TicksError::Unsupported)
}

// ── Executor process diagnostics ────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    /// The arithmetic every platform's counters feed into, exercised wherever
    /// the suite runs rather than only on the machine that produced the
    /// counters.
    #[test]
    fn utilization_is_the_non_idle_share_of_elapsed_processor_time() {
        let previous = CpuTicks {
            user: 100,
            system: 50,
            idle: 850,
        };
        // 300 user, 100 system, 600 idle across the window.
        let current = CpuTicks {
            user: 400,
            system: 150,
            idle: 1_450,
        };
        let pressure = cpu_pressure_between(previous, current, 16).unwrap();
        assert_eq!(pressure.user, 0.3);
        assert_eq!(pressure.system, 0.1);
        assert_eq!(pressure.utilization, 0.4);
        assert_eq!(pressure.logical_cores, 16);

        // A fully loaded machine reads as exactly one machine's worth of work,
        // never as a multiple of itself.
        let saturated = cpu_pressure_between(
            previous,
            CpuTicks {
                user: 1_100,
                system: 50,
                idle: 850,
            },
            16,
        )
        .unwrap();
        assert_eq!(saturated.utilization, 1.0);

        // No elapsed time is undefined, not zero utilization.
        assert!(cpu_pressure_between(previous, previous, 16).is_none());

        // Counters that went backwards — a reset, a wrapped field — cannot
        // produce a negative share. A full rewind leaves no elapsed time at all,
        // which is undefined rather than zero utilization.
        assert!(cpu_pressure_between(
            current,
            CpuTicks {
                user: 0,
                system: 0,
                idle: 10,
            },
            16,
        )
        .is_none());

        // A partial rewind still yields a share, and it stays in range.
        let partial = cpu_pressure_between(
            current,
            CpuTicks {
                user: 0,
                system: 200,
                idle: 1_650,
            },
            16,
        )
        .unwrap();
        assert_eq!(partial.user, 0.0);
        assert!((0.0..=1.0).contains(&partial.utilization));
    }

    fn ticks(user: u64, system: u64, idle: u64) -> CpuTicks {
        CpuTicks { user, system, idle }
    }

    /// local's specimen (cairn/6980): the four efficiency CPUs full, the
    /// twelve performance CPUs a quarter busy, while the host reads 44%.
    #[test]
    fn per_cpu_ticks_group_into_their_clusters() {
        use CoreKind::{Efficiency as E, Performance as P};
        let kinds = [vec![E; 4], vec![P; 12]].concat();
        let previous = vec![ticks(0, 0, 0); 16];
        let mut current = vec![ticks(90, 10, 0); 4];
        current.extend(vec![ticks(20, 5, 75); 12]);
        let clusters = cluster_pressure_between(&previous, &current, &kinds).unwrap();
        assert_eq!(clusters.efficiency.logical_cpus, 4);
        assert_eq!(clusters.efficiency.utilization, 1.0);
        assert_eq!(clusters.performance.logical_cpus, 12);
        assert_eq!(clusters.performance.utilization, 0.25);
        // Readings that do not line up with the map group into nothing.
        assert_eq!(
            cluster_pressure_between(&previous[..15], &current[..15], &kinds),
            None
        );
        // Nor does a window in which one kind's CPUs counted no time.
        assert_eq!(cluster_pressure_between(&previous, &previous, &kinds), None);
    }

    /// The map is the registry's, held only when it agrees with the kernel's
    /// own counts; any disagreement leaves no clusters rather than a guess.
    #[test]
    fn a_cluster_map_that_disagrees_with_the_kernel_is_refused() {
        use CoreKind::{Efficiency as E, Performance as P};
        let named: Vec<(usize, CoreKind)> = (0..4)
            .map(|cpu| (cpu, E))
            .chain((4..16).map(|cpu| (cpu, P)))
            .collect();
        assert_eq!(
            validated_cluster_map(&named, 16, 12, 4).unwrap(),
            [vec![E; 4], vec![P; 12]].concat()
        );
        assert!(
            validated_cluster_map(&named, 16, 8, 8).is_err(),
            "counts differ"
        );
        assert!(
            validated_cluster_map(&named[1..], 16, 12, 3).is_err(),
            "a CPU unnamed"
        );
        assert!(
            validated_cluster_map(&named, 12, 12, 4).is_err(),
            "a CPU out of range"
        );
        let mut twice = named.clone();
        twice[1].0 = 0;
        assert!(
            validated_cluster_map(&twice, 16, 12, 4).is_err(),
            "a CPU named twice"
        );
    }

    #[test]
    fn direct_cpu_probe_rejects_bad_counter_windows() {
        use CoreKind::{Efficiency as E, Performance as P};

        let before = ticks(10, 10, 10);
        let after = ticks(18, 11, 11);
        assert_eq!(checked_cpu_delta(before, after), Some((9, 10)));
        assert_eq!(checked_cpu_delta(before, before), Some((0, 0)));
        assert_eq!(checked_cpu_delta(before, ticks(9, 11, 11)), None);
        assert_eq!(
            checked_cpu_delta(ticks(0, 0, 0), ticks(u64::MAX, 1, 0)),
            None
        );

        let baseline = [before; 2];
        assert!(checked_cluster_pressure(&baseline, &[after; 2], &[E, P]).is_some());
        assert!(checked_cluster_pressure(&baseline, &[after], &[E, P]).is_none());
        assert!(checked_cluster_pressure(&baseline, &[after, before], &[E, P]).is_none());
        assert!(checked_cluster_pressure(&baseline, &[after, ticks(9, 11, 11)], &[E, P]).is_none());
    }

    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    #[tokio::test]
    async fn native_cpu_probe_produces_a_utilization_window() {
        let (utilization, clusters) = probe_cpu_pressure().await.unwrap().unwrap();
        assert!((0.0..=1.0).contains(&utilization));
        if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
            let clusters = clusters.expect("Apple Silicon must report both clusters");
            for cluster in [clusters.efficiency, clusters.performance] {
                assert!(cluster.logical_cpus > 0);
                assert!((0.0..=1.0).contains(&cluster.utilization));
            }
        } else {
            assert!(clusters.is_none());
        }
        eprintln!("native window: aggregate={utilization:.3}; clusters={clusters:?}");
    }

    /// On Apple silicon the registry's map agrees with the kernel and a
    /// second sample carries both clusters.
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    #[test]
    fn apple_silicon_reports_its_clusters() {
        let map = read_cluster_map().expect("the registry names every CPU's cluster");
        assert!(map.contains(&CoreKind::Efficiency) && map.contains(&CoreKind::Performance));
        let mut probe = ClusterProbe::default();
        assert_eq!(probe.sample(), None, "the first sample is a baseline");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            std::thread::sleep(std::time::Duration::from_millis(50));
            if let Some(clusters) = probe.sample() {
                assert_eq!(
                    clusters.efficiency.logical_cpus + clusters.performance.logical_cpus,
                    map.len()
                );
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no window ever elapsed"
            );
        }
    }

    /// This platform can read the counters at all, and the second reading is a
    /// real utilisation rather than a gap.
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    #[test]
    fn a_supported_platform_produces_a_second_reading_in_range() {
        let mut probe = CpuProbe::default();
        assert_eq!(probe.sample(1).gap(), Some(MeasurementGap::NotSampled));

        // Sample until the machine's counters have actually moved, rather than
        // for some wall-clock interval. The property under test is that this
        // platform can produce a reading at all; how long its tick counters take
        // to advance is the machine's business, and on a loaded one — a full test
        // suite, say — an interval short enough to be quick is not reliably long
        // enough to be true.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut second = probe.sample(2);
        while second.value().is_none() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(20));
            second = probe.sample(2);
        }
        let Some(pressure) = second.value().copied() else {
            panic!(
                "a platform with tick counters must produce a reading once it has a \
                 baseline, but got {second:?}"
            )
        };
        assert!((0.0..=1.0).contains(&pressure.utilization));
        assert!((0.0..=1.0).contains(&pressure.user));
        assert!((0.0..=1.0).contains(&pressure.system));
        assert!((pressure.utilization - (pressure.user + pressure.system)).abs() < 1e-9);
    }
}
