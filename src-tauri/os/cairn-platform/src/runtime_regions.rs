use std::cell::RefCell;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

struct ThreadSlot {
    thread_name: String,
    runtime: OnceLock<&'static str>,
    running_since: AtomicU64,
    handed_off_since: AtomicU64,
    regions: Mutex<Vec<ActiveRegion>>,
    cpu_clock: ThreadCpuClock,
    cpu_epoch: AtomicU64,
    cpu_baseline: AtomicU64,
}

impl ThreadSlot {
    fn epoch(&self) -> u64 {
        let running_since = self.running_since.load(Ordering::Acquire);
        if running_since != 0 {
            return running_since;
        }
        let handed_off_since = self.handed_off_since.load(Ordering::Acquire);
        if handed_off_since != 0 {
            return handed_off_since;
        }
        self.regions
            .try_lock()
            .ok()
            .and_then(|regions| regions.last().map(|region| region.entered_at))
            .unwrap_or(0)
    }
}

struct ThreadCpuClock {
    #[cfg(target_os = "linux")]
    clock: Option<libc::clockid_t>,
    #[cfg(target_os = "macos")]
    port: std::sync::atomic::AtomicU32,
}

#[cfg(target_os = "macos")]
mod mach {
    #[repr(C)]
    #[derive(Default)]
    pub(super) struct TimeValue {
        pub seconds: i32,
        pub microseconds: i32,
    }

    #[repr(C)]
    #[derive(Default)]
    pub(super) struct ThreadBasicInfo {
        pub user_time: TimeValue,
        pub system_time: TimeValue,
        pub cpu_usage: i32,
        pub policy: i32,
        pub run_state: i32,
        pub flags: i32,
        pub suspend_count: i32,
        pub sleep_time: i32,
    }

    pub(super) const THREAD_BASIC_INFO: u32 = 3;

    extern "C" {
        pub(super) static mach_task_self_: u32;
        pub(super) fn mach_thread_self() -> u32;
        pub(super) fn mach_port_deallocate(task: u32, name: u32) -> i32;
        pub(super) fn thread_info(thread: u32, flavor: u32, info: *mut i32, count: *mut u32)
            -> i32;
    }
}

impl ThreadCpuClock {
    fn current() -> Self {
        #[cfg(target_os = "linux")]
        {
            let mut clock: libc::clockid_t = 0;
            // SAFETY: writes one clockid for the calling thread.
            let ok = unsafe { libc::pthread_getcpuclockid(libc::pthread_self(), &mut clock) } == 0;
            Self {
                clock: ok.then_some(clock),
            }
        }
        #[cfg(target_os = "macos")]
        {
            // SAFETY: returns a send right to the calling thread, released in
            // `release`.
            let port = unsafe { mach::mach_thread_self() };
            Self {
                port: std::sync::atomic::AtomicU32::new(port),
            }
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        Self {}
    }

    fn read_ns(&self) -> Option<u64> {
        #[cfg(target_os = "linux")]
        {
            let clock = self.clock?;
            let mut now = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            // SAFETY: reads one clock into a local.
            (unsafe { libc::clock_gettime(clock, &mut now) } == 0).then(|| {
                (now.tv_sec as u64)
                    .saturating_mul(1_000_000_000)
                    .saturating_add(now.tv_nsec as u64)
            })
        }
        #[cfg(target_os = "macos")]
        {
            let port = self.port.load(Ordering::Acquire);
            if port == 0 {
                return None;
            }
            let mut info = mach::ThreadBasicInfo::default();
            let mut count = (std::mem::size_of::<mach::ThreadBasicInfo>() / 4) as u32;
            // SAFETY: `info` is a correctly sized thread_basic_info and
            // `count` its length in natural_t words.
            let status = unsafe {
                mach::thread_info(
                    port,
                    mach::THREAD_BASIC_INFO,
                    (&mut info as *mut mach::ThreadBasicInfo).cast(),
                    &mut count,
                )
            };
            let micros = |time: &mach::TimeValue| {
                (time.seconds.max(0) as u64) * 1_000_000 + time.microseconds.max(0) as u64
            };
            (status == 0).then(|| (micros(&info.user_time) + micros(&info.system_time)) * 1_000)
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        None
    }

    fn release(&self) {
        #[cfg(target_os = "macos")]
        {
            let port = self.port.swap(0, Ordering::AcqRel);
            if port != 0 {
                // SAFETY: releases the send right `current` took.
                unsafe {
                    mach::mach_port_deallocate(mach::mach_task_self_, port);
                }
            }
        }
    }
}

struct ActiveRegion {
    label: &'static str,
    detail: Option<Arc<str>>,
    entered_at: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ThreadReport {
    pub thread_name: String,
    pub running_for: Option<Duration>,
    pub handed_off_for: Option<Duration>,
    pub cpu: Option<Duration>,
    pub region: Option<RegionReport>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RegionReport {
    pub label: &'static str,
    pub detail: Option<Arc<str>>,
    pub elapsed: Duration,
}

static REGISTRY: Mutex<Vec<Arc<ThreadSlot>>> = Mutex::new(Vec::new());

fn origin() -> Instant {
    static ORIGIN: OnceLock<Instant> = OnceLock::new();
    *ORIGIN.get_or_init(Instant::now)
}

fn now_nanos() -> u64 {
    u64::try_from(origin().elapsed().as_nanos())
        .unwrap_or(u64::MAX)
        .max(1)
}

fn since(nanos: u64) -> Duration {
    Duration::from_nanos(now_nanos().saturating_sub(nanos))
}

struct Registration(Arc<ThreadSlot>);

impl Drop for Registration {
    fn drop(&mut self) {
        if let Ok(mut registry) = REGISTRY.lock() {
            registry.retain(|slot| !Arc::ptr_eq(slot, &self.0));
        }
        self.0.cpu_clock.release();
    }
}

thread_local! {
    static SLOT: RefCell<Option<Registration>> = const { RefCell::new(None) };
}

fn with_slot<R>(f: impl FnOnce(&ThreadSlot) -> R) -> Option<R> {
    SLOT.try_with(|cell| {
        let mut cell = cell.borrow_mut();
        let registration = cell.get_or_insert_with(|| {
            let slot = Arc::new(ThreadSlot {
                thread_name: std::thread::current()
                    .name()
                    .unwrap_or("<unnamed>")
                    .to_string(),
                runtime: OnceLock::new(),
                running_since: AtomicU64::new(0),
                handed_off_since: AtomicU64::new(0),
                regions: Mutex::new(Vec::new()),
                cpu_clock: ThreadCpuClock::current(),
                cpu_epoch: AtomicU64::new(0),
                cpu_baseline: AtomicU64::new(0),
            });
            if let Ok(mut registry) = REGISTRY.lock() {
                registry.push(slot.clone());
            }
            Registration(slot)
        });
        f(&registration.0)
    })
    .ok()
}

pub fn register_runtime_thread(runtime: &'static str) {
    with_slot(|slot| {
        let _ = slot.runtime.set(runtime);
    });
}

pub fn mark_running() {
    with_slot(|slot| slot.running_since.store(now_nanos(), Ordering::Release));
}

pub fn mark_parked() {
    with_slot(|slot| slot.running_since.store(0, Ordering::Release));
}

pub fn hand_off_and_block<R>(blocking: impl FnOnce() -> R) -> R {
    let _handoff = HandOff::begin();
    tokio::task::block_in_place(blocking)
}

struct HandOff {
    enclosing: Option<u64>,
}

impl HandOff {
    fn begin() -> Self {
        let enclosing = with_slot(|slot| {
            slot.running_since.store(0, Ordering::Release);
            let enclosing = slot.handed_off_since.load(Ordering::Acquire);
            if enclosing == 0 {
                slot.handed_off_since.store(now_nanos(), Ordering::Release);
            }
            enclosing
        });
        Self { enclosing }
    }
}

impl Drop for HandOff {
    fn drop(&mut self) {
        if let Some(enclosing) = self.enclosing {
            with_slot(|slot| slot.handed_off_since.store(enclosing, Ordering::Release));
        }
    }
}

#[must_use = "the region ends when the guard is dropped"]
pub struct RegionGuard {
    depth: Option<usize>,
    // WHY: deliberately `!Send`, so holding a region across `.await` is a compile
    // error rather than a report that names the wrong thread.
    _not_send: PhantomData<*const ()>,
}

impl Drop for RegionGuard {
    fn drop(&mut self) {
        if let Some(depth) = self.depth {
            with_slot(|slot| {
                if let Ok(mut regions) = slot.regions.lock() {
                    regions.truncate(depth);
                }
            });
        }
    }
}

pub fn enter(label: &'static str) -> RegionGuard {
    push_region(label, None)
}

pub fn enter_with(label: &'static str, detail: Arc<str>) -> RegionGuard {
    push_region(label, Some(detail))
}

pub fn set_innermost_detail(label: &'static str, detail: Arc<str>) {
    with_slot(|slot| {
        if let Ok(mut regions) = slot.regions.lock() {
            if let Some(region) = regions.last_mut().filter(|region| region.label == label) {
                region.detail = Some(detail);
            }
        }
    });
}

fn push_region(label: &'static str, detail: Option<Arc<str>>) -> RegionGuard {
    let depth = with_slot(|slot| {
        let mut regions = slot.regions.lock().ok()?;
        let depth = regions.len();
        regions.push(ActiveRegion {
            label,
            detail,
            entered_at: now_nanos(),
        });
        Some(depth)
    })
    .flatten();
    RegionGuard {
        depth,
        _not_send: PhantomData,
    }
}

fn slots_of(runtime: &str) -> Vec<Arc<ThreadSlot>> {
    match REGISTRY.lock() {
        Ok(registry) => registry
            .iter()
            .filter(|slot| slot.runtime.get().is_some_and(|name| *name == runtime))
            .cloned()
            .collect(),
        Err(_) => Vec::new(),
    }
}

pub fn process_cpu_time() -> Option<Duration> {
    #[cfg(unix)]
    {
        // SAFETY: fills one rusage for the calling process.
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) } != 0 {
            return None;
        }
        let total = |time: libc::timeval| {
            Duration::from_secs(time.tv_sec.max(0) as u64)
                + Duration::from_micros(time.tv_usec.max(0) as u64)
        };
        Some(total(usage.ru_utime) + total(usage.ru_stime))
    }
    #[cfg(not(unix))]
    None
}

pub fn sample_cpu(runtime: &str) {
    for slot in slots_of(runtime) {
        let epoch = slot.epoch();
        if epoch != 0 && slot.cpu_epoch.load(Ordering::Acquire) != epoch {
            if let Some(cpu) = slot.cpu_clock.read_ns() {
                slot.cpu_baseline.store(cpu, Ordering::Release);
                slot.cpu_epoch.store(epoch, Ordering::Release);
            }
        }
    }
}

pub fn runtime_threads(runtime: &str) -> Vec<ThreadReport> {
    slots_of(runtime)
        .iter()
        .filter_map(|slot| {
            let running_since = slot.running_since.load(Ordering::Acquire);
            let running_for = (running_since != 0).then(|| since(running_since));
            let handed_off_since = slot.handed_off_since.load(Ordering::Acquire);
            let handed_off_for = (handed_off_since != 0).then(|| since(handed_off_since));
            let region = slot.regions.try_lock().ok().and_then(|regions| {
                regions.last().map(|region| RegionReport {
                    label: region.label,
                    detail: region.detail.clone(),
                    elapsed: since(region.entered_at),
                })
            });
            let epoch = slot.epoch();
            let cpu = (epoch != 0 && slot.cpu_epoch.load(Ordering::Acquire) == epoch)
                .then(|| slot.cpu_clock.read_ns())
                .flatten()
                .map(|now| {
                    Duration::from_nanos(
                        now.saturating_sub(slot.cpu_baseline.load(Ordering::Acquire)),
                    )
                });
            (running_for.is_some() || handed_off_for.is_some() || region.is_some()).then(|| {
                ThreadReport {
                    thread_name: slot.thread_name.clone(),
                    running_for,
                    handed_off_for,
                    cpu,
                    region,
                }
            })
        })
        .collect()
}

pub fn split_handed_off(reports: &[ThreadReport]) -> (Vec<ThreadReport>, Vec<ThreadReport>) {
    reports
        .iter()
        .cloned()
        .partition(|report| report.handed_off_for.is_none())
}

pub fn format_thread_reports(reports: &[ThreadReport]) -> String {
    if reports.is_empty() {
        return "none".to_string();
    }
    reports
        .iter()
        .map(|report| {
            let clock = match (report.running_for, report.handed_off_for) {
                (Some(running), _) => format!("unparked_ms={}", running.as_millis()),
                (None, Some(handed_off)) => format!("handed_off_ms={}", handed_off.as_millis()),
                (None, None) => "unparked_ms=parked".to_string(),
            };
            let interval = report
                .running_for
                .or(report.handed_off_for)
                .or(report.region.as_ref().map(|region| region.elapsed));
            let cpu = match (report.cpu, interval) {
                (Some(cpu), Some(interval)) => format!(
                    " cpu_ms={} off_cpu_ms={}",
                    cpu.as_millis(),
                    interval.saturating_sub(cpu).as_millis()
                ),
                _ => String::new(),
            };
            let region = match &report.region {
                Some(region) => format!(
                    "region={}{} region_ms={}",
                    region.label,
                    region
                        .detail
                        .as_ref()
                        .map(|detail| format!("[{detail}]"))
                        .unwrap_or_default(),
                    region.elapsed.as_millis(),
                ),
                None => "region=none".to_string(),
            };
            format!("{}({clock}{cpu} {region})", report.thread_name)
        })
        .collect::<Vec<_>>()
        .join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    fn spawn_registered<F>(runtime: &'static str, body: F) -> std::thread::JoinHandle<()>
    where
        F: FnOnce() + Send + 'static,
    {
        std::thread::Builder::new()
            .name(format!("{runtime}-thread"))
            .spawn(move || {
                register_runtime_thread(runtime);
                body();
            })
            .unwrap()
    }

    #[test]
    fn nested_regions_restore_the_enclosing_one() {
        let (step_tx, step_rx) = mpsc::channel();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let thread = spawn_registered("regions-nesting", move || {
            let detail: Arc<str> = Arc::from("exec-1");
            let _outer = enter_with("outer", detail);
            {
                let _inner = enter("inner");
                step_tx.send(()).unwrap();
                go_rx.recv().unwrap();
            }
            step_tx.send(()).unwrap();
            go_rx.recv().unwrap();
        });

        step_rx.recv().unwrap();
        let reports = runtime_threads("regions-nesting");
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].region.as_ref().unwrap().label, "inner");

        go_tx.send(()).unwrap();
        step_rx.recv().unwrap();
        let reports = runtime_threads("regions-nesting");
        let region = reports[0].region.as_ref().unwrap();
        assert_eq!(region.label, "outer");
        assert_eq!(region.detail.as_deref(), Some("exec-1"));
        assert!(format_thread_reports(&reports).contains("region=outer[exec-1]"));

        go_tx.send(()).unwrap();
        thread.join().unwrap();
        assert!(
            runtime_threads("regions-nesting").is_empty(),
            "an exited thread leaves the registry"
        );
    }

    #[test]
    fn a_parked_thread_outside_any_region_is_not_reported() {
        let (step_tx, step_rx) = mpsc::channel();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let thread = spawn_registered("regions-parking", move || {
            mark_running();
            step_tx.send(()).unwrap();
            go_rx.recv().unwrap();
            mark_parked();
            step_tx.send(()).unwrap();
            go_rx.recv().unwrap();
        });

        step_rx.recv().unwrap();
        std::thread::sleep(Duration::from_millis(20));
        let reports = runtime_threads("regions-parking");
        assert_eq!(reports.len(), 1);
        assert!(reports[0].running_for.unwrap() >= Duration::from_millis(20));
        assert!(reports[0].region.is_none());
        assert!(format_thread_reports(&reports).contains("region=none"));

        go_tx.send(()).unwrap();
        step_rx.recv().unwrap();
        assert!(runtime_threads("regions-parking").is_empty());

        go_tx.send(()).unwrap();
        thread.join().unwrap();
    }

    #[test]
    fn a_thread_that_hands_its_core_off_reads_apart_from_the_workers() {
        const RUNTIME: &str = "regions-handoff";
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let tokio = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name_fn(|| format!("{RUNTIME}-{}", NEXT.fetch_add(1, Ordering::Relaxed)))
            .on_thread_start(|| register_runtime_thread(RUNTIME))
            .build()
            .unwrap();
        let own = || {
            let name = std::thread::current().name().unwrap().to_string();
            runtime_threads(RUNTIME)
                .into_iter()
                .find(|report| report.thread_name == name)
        };
        let task = tokio.spawn(async move {
            mark_running();
            let before = own();
            let (outer, nested, after_nested) = hand_off_and_block(|| {
                let outer = own();
                let nested = hand_off_and_block(own);
                (outer, nested, own())
            });
            (before, outer, nested, after_nested, own())
        });
        let (before, outer, nested, after_nested, after) = tokio.block_on(task).unwrap();
        tokio.shutdown_background();

        let before = before.expect("the worker reads as running before the handoff");
        assert!(
            before.running_for.is_some() && before.handed_off_for.is_none(),
            "{before:?}"
        );
        for inside in [&outer, &nested, &after_nested] {
            let inside = inside.as_ref().expect("a handed-off thread is reported");
            assert_eq!(inside.running_for, None, "{inside:?}");
            assert!(inside.handed_off_for.is_some(), "{inside:?}");
        }
        let outer = outer.unwrap();
        let (workers, handed_off) = split_handed_off(std::slice::from_ref(&outer));
        assert!(workers.is_empty(), "{workers:?}");
        assert!(
            format_thread_reports(&handed_off)
                .starts_with(&format!("{}(handed_off_ms=", outer.thread_name)),
            "{handed_off:?}"
        );
        assert!(after.is_none(), "{after:?}");
    }

    #[test]
    fn threads_of_other_runtimes_are_not_reported() {
        let (step_tx, step_rx) = mpsc::channel();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let thread = spawn_registered("regions-elsewhere", move || {
            let _region = enter("busy");
            step_tx.send(()).unwrap();
            go_rx.recv().unwrap();
        });
        step_rx.recv().unwrap();
        assert!(runtime_threads("regions-watched").is_empty());
        assert_eq!(format_thread_reports(&[]), "none");
        go_tx.send(()).unwrap();
        thread.join().unwrap();
    }
}
