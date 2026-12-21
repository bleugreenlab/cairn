use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::wire_vocabulary::{
    CellAdmissionKind, CellPriority, Measurement, MeasurementGap, MeasurementReading,
};

// WHY: a large first write can take the kernel's unconditional initial-allocation path and read
// healthy on an exhausted host.
pub const PROBE_CHUNK_BYTES: usize = 512;
pub const PROBE_CAP_BYTES: u64 = 64 * 1024;
pub const PROBE_MAX_ATTEMPTS: u32 = 2 * (PROBE_CAP_BYTES as u32 / PROBE_CHUNK_BYTES as u32);

// WHY: xnu's PIPE_KVAMAX (bsd/sys/pipe.h), which sys_pipe.c sets maxpipekva to whatever the host's
// RAM.
pub const KERNEL_PIPE_BUDGET_BYTES: u64 = 16 * 1024 * 1024;

pub const SAMPLE_INTERVAL_MS: u64 = 5_000;
// WHY: measured: well above the observed 512 B failure, below a healthy macOS pipe's 16-64 KiB.
pub const DEGRADED_BELOW_BYTES: u64 = 4_096;
pub const RECOVERED_AT_BYTES: u64 = 16_384;
pub const RECOVERY_SAMPLES: u8 = 2;
pub const RECOVERY_SPACING_MS: u64 = SAMPLE_INTERVAL_MS - 1_000;
pub const FRESH_FOR_MS: u64 = 30_000;
pub const STALE_HOLD_MS: u64 = 2 * SAMPLE_INTERVAL_MS;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase")]
pub struct PipeCapacity {
    pub accepted_bytes: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub at_least: bool,
}

impl PipeCapacity {
    pub fn describe(&self) -> String {
        if self.at_least {
            format!("at least {} B", self.accepted_bytes)
        } else {
            format!("{} B", self.accepted_bytes)
        }
    }
}

pub trait ProbeWriter {
    fn write_chunk(&mut self, chunk: &[u8]) -> std::io::Result<usize>;
}

pub fn fill_until_full(writer: &mut impl ProbeWriter) -> Result<PipeCapacity, String> {
    let chunk = [0u8; PROBE_CHUNK_BYTES];
    let mut accepted = 0u64;
    for _ in 0..PROBE_MAX_ATTEMPTS {
        if accepted >= PROBE_CAP_BYTES {
            break;
        }
        match writer.write_chunk(&chunk) {
            Ok(0) => return Err("a pipe write accepted zero bytes".into()),
            Ok(written) => accepted = accepted.saturating_add(written as u64),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                return Ok(PipeCapacity {
                    accepted_bytes: accepted,
                    at_least: false,
                });
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(format!("pipe write failed: {error}")),
        }
    }
    if accepted >= PROBE_CAP_BYTES {
        return Ok(PipeCapacity {
            accepted_bytes: accepted,
            at_least: true,
        });
    }
    Err(format!(
        "the pipe neither filled nor reached {PROBE_CAP_BYTES} B within {PROBE_MAX_ATTEMPTS} \
         write attempts"
    ))
}

// WHY: no subprocess, shell or reader thread: the probe must not depend on the resource it
// measures.
#[cfg(target_os = "macos")]
pub fn sample_fresh_pipe(now_unix_ms: u64) -> Measurement<PipeCapacity> {
    match probe_macos() {
        Ok(capacity) => Measurement::measured(now_unix_ms, capacity),
        Err(detail) => {
            Measurement::unavailable_with(now_unix_ms, MeasurementGap::SamplingFailed, detail)
        }
    }
}

#[cfg(not(target_os = "macos"))]
pub fn sample_fresh_pipe(now_unix_ms: u64) -> Measurement<PipeCapacity> {
    Measurement::unavailable(now_unix_ms, MeasurementGap::UnsupportedPlatform)
}

#[cfg(target_os = "macos")]
fn probe_macos() -> Result<PipeCapacity, String> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    struct FdWriter<'a>(&'a OwnedFd);
    impl ProbeWriter for FdWriter<'_> {
        fn write_chunk(&mut self, chunk: &[u8]) -> std::io::Result<usize> {
            // SAFETY: the descriptor is open for the borrow and the buffer is
            // valid for `chunk.len()` bytes.
            let written =
                unsafe { libc::write(self.0.as_raw_fd(), chunk.as_ptr().cast(), chunk.len()) };
            if written < 0 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(written as usize)
            }
        }
    }

    fn set_flag(
        fd: &OwnedFd,
        get: libc::c_int,
        set: libc::c_int,
        flag: libc::c_int,
    ) -> Result<(), String> {
        // SAFETY: fcntl on an owned, open descriptor with integer arguments.
        let flags = unsafe { libc::fcntl(fd.as_raw_fd(), get) };
        if flags < 0 || unsafe { libc::fcntl(fd.as_raw_fd(), set, flags | flag) } < 0 {
            return Err(format!("fcntl: {}", std::io::Error::last_os_error()));
        }
        Ok(())
    }

    let mut fds = [0 as libc::c_int; 2];
    // SAFETY: `pipe` writes two descriptors into the two-element array.
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(format!("pipe: {}", std::io::Error::last_os_error()));
    }
    // SAFETY: both descriptors were just returned by `pipe` and nothing else
    // owns them. Owning them before any fallible step closes them on every path.
    let (reader, writer) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
    // WHY: macOS has no pipe2, so close-on-exec is set straight after creation.
    set_flag(&reader, libc::F_GETFD, libc::F_SETFD, libc::FD_CLOEXEC)?;
    set_flag(&writer, libc::F_GETFD, libc::F_SETFD, libc::FD_CLOEXEC)?;
    set_flag(&writer, libc::F_GETFL, libc::F_SETFL, libc::O_NONBLOCK)?;
    let result = fill_until_full(&mut FdWriter(&writer));
    drop(writer);
    drop(reader);
    result
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase")]
pub struct PipeCapacityObservation {
    pub measured_at_unix_ms: u64,
    pub capacity: PipeCapacity,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase")]
pub struct PipeHealth {
    pub applies: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_capacity: Option<PipeCapacityObservation>,
    #[serde(default)]
    pub last_attempt: Measurement<PipeCapacity>,
    #[serde(default)]
    pub degraded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_since_unix_ms: Option<u64>,
}

impl Default for PipeHealth {
    fn default() -> Self {
        Self::for_this_platform()
    }
}

impl PipeHealth {
    pub fn new(applies: bool) -> Self {
        Self {
            applies,
            last_capacity: None,
            last_attempt: Measurement::default(),
            degraded: false,
            recovery_since_unix_ms: None,
        }
    }

    pub fn for_this_platform() -> Self {
        Self::new(cfg!(target_os = "macos"))
    }

    pub fn observe(&mut self, sample: Measurement<PipeCapacity>) {
        let at = sample.measured_at_unix_ms;
        let latest = self.last_attempt.measured_at_unix_ms;
        if at < latest || (at == latest && sample == self.last_attempt) {
            return;
        }
        match sample.reading {
            MeasurementReading::Measured { value: capacity } => {
                let continuous = self.last_capacity.is_some_and(|last| {
                    at.saturating_sub(last.measured_at_unix_ms) <= FRESH_FOR_MS
                });
                if !continuous {
                    self.recovery_since_unix_ms = None;
                }
                if capacity.accepted_bytes < DEGRADED_BELOW_BYTES {
                    self.degraded = true;
                    self.recovery_since_unix_ms = None;
                } else if self.degraded {
                    if capacity.accepted_bytes >= RECOVERED_AT_BYTES {
                        match self.recovery_since_unix_ms {
                            Some(first) if at.saturating_sub(first) >= RECOVERY_SPACING_MS => {
                                self.degraded = false;
                                self.recovery_since_unix_ms = None;
                            }
                            Some(_) => {}
                            None => self.recovery_since_unix_ms = Some(at),
                        }
                    } else {
                        self.recovery_since_unix_ms = None;
                    }
                }
                self.last_capacity = Some(PipeCapacityObservation {
                    measured_at_unix_ms: at,
                    capacity,
                });
                self.last_attempt = Measurement::measured(at, capacity);
            }
            MeasurementReading::Unavailable { reason, detail } => {
                self.recovery_since_unix_ms = None;
                self.last_attempt = Measurement {
                    measured_at_unix_ms: at,
                    reading: MeasurementReading::Unavailable { reason, detail },
                };
            }
        }
    }

    pub fn assess(&self, now_unix_ms: u64) -> PipeHealthAssessment {
        let mut assessment = PipeHealthAssessment {
            admission: PipeAdmission::Unmeasured,
            capacity: None,
            measured_at_unix_ms: None,
            age_ms: None,
            degraded_latch: self.degraded,
            recovery_samples: u8::from(self.degraded && self.recovery_since_unix_ms.is_some()),
            stale_hold_until_unix_ms: None,
            gap: None,
            last_failure: self.last_failure(),
        };
        if !self.applies {
            assessment.gap = Some(
                "pipe health: not applicable; the fresh-pipe floor is measured on macOS only"
                    .into(),
            );
            return assessment;
        }
        let Some(last) = self.last_capacity else {
            let reason = assessment
                .last_failure
                .clone()
                .unwrap_or_else(|| "no sample has completed yet".into());
            assessment.gap = Some(format!("pipe health: not measured; {reason}"));
            return assessment;
        };
        let age = now_unix_ms.saturating_sub(last.measured_at_unix_ms);
        assessment.capacity = Some(last.capacity);
        assessment.measured_at_unix_ms = Some(last.measured_at_unix_ms);
        assessment.age_ms = Some(age);
        if age <= FRESH_FOR_MS {
            assessment.admission = if self.degraded {
                PipeAdmission::Degraded
            } else {
                PipeAdmission::Healthy
            };
            return assessment;
        }
        assessment.recovery_samples = 0;
        let hold_until = last
            .measured_at_unix_ms
            .saturating_add(FRESH_FOR_MS + STALE_HOLD_MS);
        if now_unix_ms < hold_until {
            assessment.admission = PipeAdmission::StaleHold;
            assessment.stale_hold_until_unix_ms = Some(hold_until);
            return assessment;
        }
        let why = assessment
            .last_failure
            .clone()
            .unwrap_or_else(|| "no sample has completed since".into());
        assessment.gap = Some(format!(
            "pipe health: stale; last measured {} {}s ago, admitting without current evidence ({why})",
            last.capacity.describe(),
            age / 1_000,
        ));
        assessment
    }

    pub fn next_transition_at(&self, now_unix_ms: u64) -> Option<u64> {
        let last = self.last_capacity?.measured_at_unix_ms;
        let expires = last.saturating_add(FRESH_FOR_MS + 1);
        let released = last.saturating_add(FRESH_FOR_MS + STALE_HOLD_MS);
        [expires, released]
            .into_iter()
            .find(|&instant| instant > now_unix_ms)
    }

    fn last_failure(&self) -> Option<String> {
        match &self.last_attempt.reading {
            MeasurementReading::Measured { .. } => None,
            MeasurementReading::Unavailable { reason, detail } => {
                if *reason == MeasurementGap::NotSampled
                    && self.last_attempt.measured_at_unix_ms == 0
                {
                    return None;
                }
                Some(match detail {
                    Some(detail) => format!("{}: {detail}", reason.describe()),
                    None => reason.describe().to_string(),
                })
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase")]
pub enum PipeAdmission {
    Healthy,
    Degraded,
    StaleHold,
    Unmeasured,
}

impl PipeAdmission {
    pub fn admits(self) -> bool {
        matches!(self, Self::Healthy | Self::Unmeasured)
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Healthy => "measured healthy",
            Self::Degraded => "measured degraded",
            Self::StaleHold => "bounded stale hold",
            Self::Unmeasured => "admit with gap",
        }
    }
}

// WHY: never sent: older peers decode PipeAdmission's enum whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldPhase {
    Degraded,
    Recovering,
    Stale,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipeFloorWork {
    ShortCommand,
    Process,
}

impl PipeFloorWork {
    pub fn of(priority: CellPriority, kind: CellAdmissionKind) -> Self {
        if priority == CellPriority::AgentInteractive && kind == CellAdmissionKind::Command {
            Self::ShortCommand
        } else {
            Self::Process
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase")]
pub struct PipeHealthAssessment {
    pub admission: PipeAdmission,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity: Option<PipeCapacity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measured_at_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_ms: Option<u64>,
    #[serde(default)]
    pub degraded_latch: bool,
    #[serde(default)]
    pub recovery_samples: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_hold_until_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gap: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_failure: Option<String>,
}

impl PipeHealthAssessment {
    pub fn not_reported(reason: impl Into<String>) -> Self {
        Self {
            admission: PipeAdmission::Unmeasured,
            capacity: None,
            measured_at_unix_ms: None,
            age_ms: None,
            degraded_latch: false,
            recovery_samples: 0,
            stale_hold_until_unix_ms: None,
            gap: Some(format!("pipe health: not measured; {}", reason.into())),
            last_failure: None,
        }
    }

    pub fn admits(&self) -> bool {
        self.admission.admits()
    }

    pub fn hold_phase(&self) -> Option<HoldPhase> {
        if self.admits() {
            return None;
        }
        let above_floor = self.latest_at_or_above_floor();
        Some(match (above_floor, self.degraded_latch) {
            (false, _) => HoldPhase::Degraded,
            (true, true) => HoldPhase::Recovering,
            (true, false) => HoldPhase::Stale,
        })
    }

    pub fn admits_short_command(&self) -> bool {
        self.admits() || self.latest_at_or_above_floor()
    }

    pub fn admits_work(&self, work: PipeFloorWork) -> bool {
        match work {
            PipeFloorWork::ShortCommand => self.admits_short_command(),
            PipeFloorWork::Process => self.admits(),
        }
    }

    fn latest_at_or_above_floor(&self) -> bool {
        self.capacity
            .is_some_and(|capacity| capacity.accepted_bytes >= DEGRADED_BELOW_BYTES)
    }

    pub fn describe(&self) -> String {
        let reading = match (self.capacity, self.age_ms) {
            (Some(capacity), Some(age)) => {
                format!(
                    "fresh pipe held {} {:.1}s ago",
                    capacity.describe(),
                    age as f64 / 1_000.0
                )
            }
            _ => "no reading".into(),
        };
        match self.admission {
            PipeAdmission::Healthy => format!(
                "pipe health: measured healthy; {reading} (degraded below {DEGRADED_BELOW_BYTES} B)"
            ),
            PipeAdmission::Degraded => self.describe_degraded(),
            PipeAdmission::StaleHold => format!(
                "pipe health: bounded stale hold; {reading}, older than {FRESH_FOR_MS} ms; new \
                 processes wait {:.1}s more, then admit with a gap{}",
                (FRESH_FOR_MS + STALE_HOLD_MS).saturating_sub(self.age_ms.unwrap_or_default())
                    as f64
                    / 1_000.0,
                self.last_failure
                    .as_ref()
                    .map(|failure| format!(" (latest attempt: {failure})"))
                    .unwrap_or_default()
            ),
            PipeAdmission::Unmeasured => self
                .gap
                .clone()
                .unwrap_or_else(|| "pipe health: not measured".into()),
        }
    }

    fn describe_degraded(&self) -> String {
        let spacing_s = RECOVERY_SPACING_MS / 1_000;
        let Some(capacity) = self.capacity.filter(|_| self.latest_at_or_above_floor()) else {
            let reading = match (self.capacity, self.age_ms) {
                (Some(capacity), Some(age)) => format!(
                    "fresh pipe held {} {:.1} s ago",
                    capacity.describe(),
                    age as f64 / 1_000.0
                ),
                _ => "no reading".into(),
            };
            return format!(
                "pipe health: degraded; {reading} (floor {DEGRADED_BELOW_BYTES} B); new processes \
                 wait until {RECOVERY_SAMPLES} readings {spacing_s} s apart reach \
                 {RECOVERED_AT_BYTES} B"
            );
        };
        if capacity.accepted_bytes >= RECOVERED_AT_BYTES {
            let next_in_s = SAMPLE_INTERVAL_MS
                .saturating_sub(self.age_ms.unwrap_or_default())
                .div_ceil(1_000);
            format!(
                "pipe health: recovering; pipe healthy again ({}), floor lifts after \
                 {RECOVERY_SAMPLES} readings {spacing_s} s apart; {} of {RECOVERY_SAMPLES}, next in \
                 ~{next_in_s} s",
                capacity.describe(),
                self.recovery_samples
            )
        } else {
            format!(
                "pipe health: recovering; fresh pipe held {}, above the {DEGRADED_BELOW_BYTES} B \
                 floor but below the {RECOVERED_AT_BYTES} B recovery level; {} of \
                 {RECOVERY_SAMPLES}",
                capacity.describe(),
                self.recovery_samples
            )
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipeHealthTransition {
    pub from: PipeAdmission,
    pub to: PipeHealthAssessment,
}

impl PipeHealthTransition {
    pub fn engaged(&self) -> bool {
        self.from.admits() && !self.to.admits()
    }

    pub fn cleared(&self) -> bool {
        !self.from.admits() && self.to.admits()
    }

    pub fn clearance(&self) -> Option<&'static str> {
        self.cleared().then_some(match self.to.admission {
            PipeAdmission::Healthy => "measured recovery",
            _ => "admitting with a gap; evidence expired, not recovered",
        })
    }
}

fn unix_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Clone, Default)]
pub struct PipeHealthMonitor {
    evidence: Arc<Mutex<PipeHealth>>,
}

impl PipeHealthMonitor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_evidence(evidence: PipeHealth) -> Self {
        Self {
            evidence: Arc::new(Mutex::new(evidence)),
        }
    }

    pub fn evidence(&self) -> PipeHealth {
        self.evidence.lock().unwrap().clone()
    }

    pub fn assess(&self, now_unix_ms: u64) -> PipeHealthAssessment {
        self.evidence.lock().unwrap().assess(now_unix_ms)
    }

    pub fn assess_now(&self) -> PipeHealthAssessment {
        self.assess(unix_time_ms())
    }

    pub fn observe(&self, sample: Measurement<PipeCapacity>) {
        self.evidence.lock().unwrap().observe(sample);
    }

    // WHY: a thread rather than a task: a host in trouble is when syscalls stall, and a stalled
    // probe must only age the evidence, never occupy a runtime worker.
    pub fn spawn_sampler(
        &self,
        on_transition: impl FnMut(PipeHealthTransition) + Send + 'static,
    ) -> std::io::Result<std::thread::JoinHandle<()>> {
        self.spawn_sampler_with(
            sample_fresh_pipe,
            Duration::from_millis(SAMPLE_INTERVAL_MS),
            on_transition,
        )
    }

    pub fn spawn_sampler_with(
        &self,
        mut probe: impl FnMut(u64) -> Measurement<PipeCapacity> + Send + 'static,
        interval: Duration,
        mut on_transition: impl FnMut(PipeHealthTransition) + Send + 'static,
    ) -> std::io::Result<std::thread::JoinHandle<()>> {
        let evidence: Weak<Mutex<PipeHealth>> = Arc::downgrade(&self.evidence);
        std::thread::Builder::new()
            .name("cairn-pipe-health".into())
            .spawn(move || {
                let interval_ms = interval.as_millis().max(1) as u64;
                let key = |answer: &PipeHealthAssessment| {
                    (
                        answer.admission,
                        answer.hold_phase(),
                        answer.recovery_samples,
                    )
                };
                let mut previous = {
                    let Some(evidence) = evidence.upgrade() else {
                        return;
                    };
                    let answer = evidence.lock().unwrap().assess(unix_time_ms());
                    key(&answer)
                };
                let mut next_sample = 0u64;
                loop {
                    let now = unix_time_ms();
                    if now >= next_sample {
                        let sample = probe(now);
                        let Some(shared) = evidence.upgrade() else {
                            return;
                        };
                        shared.lock().unwrap().observe(sample);
                        next_sample = now.saturating_add(interval_ms);
                    }
                    let Some(shared) = evidence.upgrade() else {
                        return;
                    };
                    let now = unix_time_ms();
                    let (current, wake_at) = {
                        let health = shared.lock().unwrap();
                        (health.assess(now), health.next_transition_at(now))
                    };
                    drop(shared);
                    let current_key = key(&current);
                    if current_key != previous {
                        let (from, _, _) = std::mem::replace(&mut previous, current_key);
                        on_transition(PipeHealthTransition { from, to: current });
                    }
                    let wake_at = wake_at.map_or(next_sample, |at| at.min(next_sample));
                    let now = unix_time_ms();
                    std::thread::sleep(Duration::from_millis(wake_at.saturating_sub(now).max(1)));
                }
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::io::{Error, ErrorKind};

    struct Scripted {
        outcomes: VecDeque<std::io::Result<usize>>,
        calls: u32,
    }

    impl Scripted {
        fn new(outcomes: Vec<std::io::Result<usize>>) -> Self {
            Self {
                outcomes: outcomes.into(),
                calls: 0,
            }
        }
    }

    impl ProbeWriter for Scripted {
        fn write_chunk(&mut self, chunk: &[u8]) -> std::io::Result<usize> {
            assert_eq!(
                chunk.len(),
                PROBE_CHUNK_BYTES,
                "every write is a small chunk"
            );
            self.calls += 1;
            self.outcomes
                .pop_front()
                .unwrap_or_else(|| Err(Error::from(ErrorKind::WouldBlock)))
        }
    }

    fn full_chunks(count: usize) -> Vec<std::io::Result<usize>> {
        (0..count).map(|_| Ok(PROBE_CHUNK_BYTES)).collect()
    }

    #[test]
    fn the_cap_reports_a_lower_bound_without_another_write() {
        let mut writer = Scripted::new(full_chunks(500));
        let capacity = fill_until_full(&mut writer).unwrap();
        assert_eq!(
            capacity,
            PipeCapacity {
                accepted_bytes: 65_536,
                at_least: true
            }
        );
        assert_eq!(writer.calls, 128);
    }

    #[test]
    fn partial_writes_count_the_bytes_they_took() {
        let mut writer = Scripted::new(vec![
            Ok(512),
            Ok(100),
            Err(Error::from(ErrorKind::WouldBlock)),
        ]);
        assert_eq!(fill_until_full(&mut writer).unwrap().accepted_bytes, 612);
    }

    #[test]
    fn an_immediate_eagain_is_a_zero_byte_measurement() {
        let mut writer = Scripted::new(vec![Err(Error::from(ErrorKind::WouldBlock))]);
        assert_eq!(fill_until_full(&mut writer).unwrap().accepted_bytes, 0);
    }

    #[test]
    fn interrupts_retry_within_a_bound_and_then_fail() {
        let mut writer = Scripted::new(vec![
            Ok(512),
            Err(Error::from(ErrorKind::Interrupted)),
            Ok(512),
        ]);
        assert_eq!(fill_until_full(&mut writer).unwrap().accepted_bytes, 1_024);

        let endless = (0..10_000)
            .map(|_| Err(Error::from(ErrorKind::Interrupted)))
            .collect();
        let mut writer = Scripted::new(endless);
        fill_until_full(&mut writer).unwrap_err();
        assert_eq!(writer.calls, PROBE_MAX_ATTEMPTS);
    }

    #[test]
    fn zero_writes_and_other_errors_are_sampling_failures() {
        let mut writer = Scripted::new(vec![Ok(0)]);
        assert!(fill_until_full(&mut writer).is_err());
        let mut writer = Scripted::new(vec![Ok(512), Err(Error::from(ErrorKind::BrokenPipe))]);
        assert!(fill_until_full(&mut writer)
            .unwrap_err()
            .contains("pipe write failed"));
    }

    fn reading(at: u64, bytes: u64) -> Measurement<PipeCapacity> {
        Measurement::measured(
            at,
            PipeCapacity {
                accepted_bytes: bytes,
                at_least: false,
            },
        )
    }

    fn failure(at: u64) -> Measurement<PipeCapacity> {
        Measurement::unavailable_with(at, MeasurementGap::SamplingFailed, "pipe: EMFILE")
    }

    #[test]
    fn an_unsampled_host_admits_with_a_named_gap() {
        let health = PipeHealth::new(true);
        let answer = health.assess(5_000);
        assert_eq!(answer.admission, PipeAdmission::Unmeasured);
        assert!(answer.admits());
        assert_eq!(answer.capacity, None, "never a fabricated reading");
    }

    #[test]
    fn an_unsupported_platform_is_not_applicable_rather_than_green() {
        let mut health = PipeHealth::new(false);
        health.observe(Measurement::unavailable(
            1_000,
            MeasurementGap::UnsupportedPlatform,
        ));
        let answer = health.assess(1_000);
        assert_eq!(answer.admission, PipeAdmission::Unmeasured);
    }

    #[test]
    fn a_low_reading_degrades_at_once_and_an_initial_healthy_one_admits() {
        let mut health = PipeHealth::new(true);
        health.observe(reading(1_000, 4_096));
        assert_eq!(health.assess(1_000).admission, PipeAdmission::Healthy);
        health.observe(reading(6_000, 4_095));
        let answer = health.assess(6_000);
        assert_eq!(answer.admission, PipeAdmission::Degraded);
        assert!(!answer.admits());
    }

    #[test]
    fn recovery_needs_two_spaced_readings_and_resets_on_a_dip_or_failure() {
        let mut health = PipeHealth::new(true);
        health.observe(reading(0, 512));
        health.observe(reading(5_000, 8_192));
        assert_eq!(health.assess(5_000).admission, PipeAdmission::Degraded);
        health.observe(reading(10_000, 65_536));
        assert_eq!(health.assess(10_000).recovery_samples, 1);
        health.observe(reading(11_000, 65_536));
        assert_eq!(health.assess(11_000).admission, PipeAdmission::Degraded);
        health.observe(reading(15_000, 8_192));
        assert_eq!(health.assess(15_000).recovery_samples, 0);
        health.observe(reading(20_000, 65_536));
        health.observe(failure(25_000));
        assert_eq!(health.assess(25_000).recovery_samples, 0);
        assert_eq!(health.assess(25_000).measured_at_unix_ms, Some(20_000));
        health.observe(reading(30_000, 65_536));
        health.observe(reading(35_000, 65_536));
        assert_eq!(health.assess(35_000).admission, PipeAdmission::Healthy);
    }

    #[test]
    fn the_hold_sentence_names_its_phase() {
        let mut health = PipeHealth::new(true);
        health.observe(reading(0, 512));
        let degraded = health.assess(3_500);
        assert_eq!(degraded.hold_phase(), Some(HoldPhase::Degraded));
        assert!(!degraded.admits_short_command());

        health.observe(reading(5_000, 65_536));
        let recovering = health.assess(6_000);
        assert_eq!(recovering.hold_phase(), Some(HoldPhase::Recovering));
        assert!(recovering.admits_short_command());
        assert!(!recovering.admits(), "long-lived processes still wait");

        health.observe(reading(10_000, 8_192));
        let between = health.assess(10_000);
        assert_eq!(between.hold_phase(), Some(HoldPhase::Recovering));
        assert!(between.admits_short_command());
    }

    #[test]
    fn a_stale_hold_names_its_phase_and_admits_short_commands_only_above_the_floor() {
        let mut low = PipeHealth::new(true);
        low.observe(reading(0, 512));
        let held = low.assess(FRESH_FOR_MS + 1);
        assert_eq!(held.admission, PipeAdmission::StaleHold);
        assert_eq!(held.hold_phase(), Some(HoldPhase::Degraded));
        assert!(!held.admits_short_command());

        let mut healthy = PipeHealth::new(true);
        healthy.observe(reading(0, 65_536));
        let held = healthy.assess(FRESH_FOR_MS + 1);
        assert_eq!(held.hold_phase(), Some(HoldPhase::Stale));
        assert!(held.admits_short_command());

        assert_eq!(healthy.assess(0).hold_phase(), None);
        assert!(PipeHealthAssessment::not_reported("x").admits_short_command());
    }

    #[test]
    fn only_an_agent_command_cell_is_a_short_command() {
        use CellAdmissionKind::{Command, Residency};
        use CellPriority::{AgentInteractive, ReviewCheck};
        assert_eq!(
            PipeFloorWork::of(AgentInteractive, Command),
            PipeFloorWork::ShortCommand
        );
        for (priority, kind) in [(AgentInteractive, Residency), (ReviewCheck, Command)] {
            assert_eq!(PipeFloorWork::of(priority, kind), PipeFloorWork::Process);
        }
        let mut health = PipeHealth::new(true);
        health.observe(reading(0, 512));
        health.observe(reading(5_000, 65_536));
        let recovering = health.assess(5_000);
        assert!(recovering.admits_work(PipeFloorWork::ShortCommand));
        assert!(!recovering.admits_work(PipeFloorWork::Process));
    }

    #[test]
    fn duplicate_and_reordered_samples_change_nothing() {
        let mut health = PipeHealth::new(true);
        health.observe(reading(0, 512));
        health.observe(reading(10_000, 65_536));
        let before = health.clone();
        health.observe(reading(10_000, 65_536));
        health.observe(reading(5_000, 65_536));
        assert_eq!(health, before);
    }

    #[test]
    fn expired_evidence_holds_for_a_bounded_time_then_admits_with_a_gap() {
        let mut health = PipeHealth::new(true);
        health.observe(reading(0, 512));
        assert_eq!(
            health.assess(FRESH_FOR_MS).admission,
            PipeAdmission::Degraded
        );
        for at in (FRESH_FOR_MS..FRESH_FOR_MS + STALE_HOLD_MS + 5_000).step_by(1_000) {
            health.observe(failure(at));
        }
        let held = health.assess(FRESH_FOR_MS + 1);
        assert_eq!(held.admission, PipeAdmission::StaleHold);
        assert_eq!(
            held.stale_hold_until_unix_ms,
            Some(FRESH_FOR_MS + STALE_HOLD_MS)
        );
        assert!(held.describe().contains("EMFILE"), "{}", held.describe());
        let released = health.assess(FRESH_FOR_MS + STALE_HOLD_MS);
        assert_eq!(released.admission, PipeAdmission::Unmeasured);
        assert!(released.admits());
        assert!(released.degraded_latch);
        let at = FRESH_FOR_MS + STALE_HOLD_MS + 6_000;
        health.observe(reading(at, 65_536));
        assert_eq!(health.assess(at).admission, PipeAdmission::Degraded);
        health.observe(reading(at + 5_000, 65_536));
        assert_eq!(health.assess(at + 5_000).admission, PipeAdmission::Healthy);
    }

    #[test]
    fn a_gap_in_readings_restarts_recovery() {
        let mut health = PipeHealth::new(true);
        health.observe(reading(0, 512));
        health.observe(reading(5_000, 65_536));
        health.observe(reading(5_000 + FRESH_FOR_MS + 1, 65_536));
        assert_eq!(
            health.assess(5_000 + FRESH_FOR_MS + 1).admission,
            PipeAdmission::Degraded
        );
    }

    #[test]
    fn the_next_transition_is_expiry_then_release() {
        let mut health = PipeHealth::new(true);
        assert_eq!(health.next_transition_at(0), None);
        health.observe(reading(1_000, 65_536));
        assert_eq!(
            health.next_transition_at(1_000),
            Some(1_000 + FRESH_FOR_MS + 1)
        );
        assert_eq!(
            health.next_transition_at(1_000 + FRESH_FOR_MS + 1),
            Some(1_000 + FRESH_FOR_MS + STALE_HOLD_MS)
        );
        assert_eq!(
            health.next_transition_at(1_000 + FRESH_FOR_MS + STALE_HOLD_MS),
            None
        );
    }

    #[test]
    fn evidence_round_trips_and_a_missing_report_is_a_gap() {
        let mut health = PipeHealth::new(true);
        health.observe(reading(0, 512));
        health.observe(failure(5_000));
        let json = serde_json::to_string(&health).unwrap();
        assert_eq!(serde_json::from_str::<PipeHealth>(&json).unwrap(), health);
        let minimal: PipeHealth = serde_json::from_str(r#"{"applies":true}"#).unwrap();
        assert_eq!(minimal.assess(1).admission, PipeAdmission::Unmeasured);
        let missing = PipeHealthAssessment::not_reported("the executor predates the probe");
        assert!(missing.admits());
        assert_eq!(missing.capacity, None);
    }

    #[test]
    fn transitions_name_measured_recovery_apart_from_expiry() {
        let mut health = PipeHealth::new(true);
        health.observe(reading(0, 512));
        let expired = PipeHealthTransition {
            from: PipeAdmission::StaleHold,
            to: health.assess(FRESH_FOR_MS + STALE_HOLD_MS),
        };
        assert!(expired.cleared());
        let engaged = PipeHealthTransition {
            from: PipeAdmission::Healthy,
            to: health.assess(0),
        };
        assert!(engaged.engaged());
    }

    #[test]
    fn the_sampler_publishes_transitions_and_ends_with_its_monitor() {
        let monitor = PipeHealthMonitor::with_evidence(PipeHealth::new(true));
        let (sender, receiver) = std::sync::mpsc::channel();
        let mut bytes = vec![65_536u64, 512, 512].into_iter();
        let handle = monitor
            .spawn_sampler_with(
                move |now| reading(now, bytes.next().unwrap_or(512)),
                Duration::from_millis(20),
                move |transition| {
                    let _ = sender.send(transition);
                },
            )
            .unwrap();
        let first = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(first.from, PipeAdmission::Unmeasured);
        assert_eq!(first.to.admission, PipeAdmission::Healthy);
        let second = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(second.engaged());
        assert_eq!(monitor.assess_now().admission, PipeAdmission::Degraded);
        drop(monitor);
        handle.join().unwrap();
    }

    #[test]
    fn the_sampler_publishes_a_hold_moving_from_degraded_to_recovering() {
        let monitor = PipeHealthMonitor::with_evidence(PipeHealth::new(true));
        let (sender, receiver) = std::sync::mpsc::channel();
        let mut bytes = vec![512u64].into_iter();
        let handle = monitor
            .spawn_sampler_with(
                move |now| reading(now, bytes.next().unwrap_or(65_536)),
                Duration::from_millis(20),
                move |transition| {
                    let _ = sender.send(transition);
                },
            )
            .unwrap();
        let engaged = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(engaged.engaged());
        assert_eq!(engaged.to.hold_phase(), Some(HoldPhase::Degraded));
        let moved = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(moved.from, PipeAdmission::Degraded);
        assert_eq!(moved.to.admission, PipeAdmission::Degraded, "still held");
        assert_eq!(moved.to.hold_phase(), Some(HoldPhase::Recovering));
        assert!(!moved.engaged() && !moved.cleared());
        drop(monitor);
        handle.join().unwrap();
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn the_real_probe_completes_quickly_and_leaks_no_descriptors() {
        let open_fds = || std::fs::read_dir("/dev/fd").unwrap().count();
        let before = open_fds();
        let started = std::time::Instant::now();
        for _ in 0..50 {
            let sample = sample_fresh_pipe(1);
            if let Some(capacity) = sample.value() {
                assert!(capacity.accepted_bytes <= PROBE_CAP_BYTES);
                assert_eq!(
                    capacity.at_least,
                    capacity.accepted_bytes >= PROBE_CAP_BYTES
                );
            }
        }
        assert!(started.elapsed() < Duration::from_secs(10));
        assert_eq!(open_fds(), before);
    }
}
