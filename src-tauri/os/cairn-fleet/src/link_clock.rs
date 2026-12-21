use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::OnceLock;
use std::time::Instant;

#[cfg(doc)]
use cairn_common::executor_protocol::EXECUTOR_HEARTBEAT_INTERVAL_MS;

pub const READER_ABSENT_AFTER_MS: u64 = 3_000;

const NANOS_PER_MS: u64 = 1_000_000;

const MONOTONIC_BASE_NS: u64 = 24 * 3_600 * 1_000 * NANOS_PER_MS;

// WHY: on macOS and Linux this clock does not advance while the host sleeps,
// so a suspended runner never charges its peers with silence.
pub fn monotonic_now_ns() -> u64 {
    static ORIGIN: OnceLock<Instant> = OnceLock::new();
    let origin = *ORIGIN.get_or_init(Instant::now);
    u64::try_from(origin.elapsed().as_nanos())
        .unwrap_or(u64::MAX)
        .saturating_add(MONOTONIC_BASE_NS)
}

pub fn awake_ms_since(at_ns: u64) -> u64 {
    monotonic_now_ns().saturating_sub(at_ns) / NANOS_PER_MS
}

#[cfg(any(test, feature = "test-utils"))]
pub fn stamp_awake_ms_ago(ago_ms: u64) -> u64 {
    monotonic_now_ns() - ago_ms * NANOS_PER_MS
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum IngestPhase {
    Idle = 0,
    Heartbeat = 1,
    Advertisement = 2,
    SnapshotApply = 3,
    Announce = 4,
    Message = 5,
    MachineSample = 6,
}

impl IngestPhase {
    fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::Heartbeat,
            2 => Self::Advertisement,
            3 => Self::SnapshotApply,
            4 => Self::Announce,
            5 => Self::Message,
            6 => Self::MachineSample,
            _ => Self::Idle,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Heartbeat => "heartbeat",
            Self::Advertisement => "advertisement",
            Self::SnapshotApply => "snapshot.apply",
            Self::Announce => "announce",
            Self::Message => "message",
            Self::MachineSample => "machine.sample",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkJudgement {
    Fresh,
    PeerSilent {
        silence_ms: u64,
    },
    JudgeAbsent {
        reader_silence_ms: u64,
        ingest_phase: IngestPhase,
        ingest_age_ms: u64,
    },
}

#[derive(Debug, Default)]
pub struct LinkClock {
    last_heartbeat_ns: AtomicU64,
    last_received_ns: AtomicU64,
    reader_tick_ns: AtomicU64,
    judge_resumed_ns: AtomicU64,
    ingest_phase: AtomicU8,
    ingest_since_ns: AtomicU64,
    heartbeats_received: AtomicU64,
    heartbeats_applied: AtomicU64,
    facts_recomputed_ns: AtomicU64,
}

impl LinkClock {
    // WHY: stamped on the awake clock, not the executor's wall-clock stamp:
    // wall time runs while the host sleeps, and a wake then read as frozen
    // facts and recycled a healthy colocated executor.
    pub fn facts_recomputed(&self) {
        self.facts_recomputed_ns
            .store(monotonic_now_ns(), Ordering::Relaxed);
    }

    pub fn facts_frozen_ms(&self, now_ns: u64) -> Option<u64> {
        stamped(self.facts_recomputed_ns.load(Ordering::Relaxed))
            .map(|at| now_ns.saturating_sub(at) / NANOS_PER_MS)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn stage_facts_recomputed(&self, ago_ms: u64) {
        let at = monotonic_now_ns() - ago_ms * NANOS_PER_MS;
        self.facts_recomputed_ns.store(at, Ordering::Relaxed);
    }

    pub fn attached(&self) {
        self.heartbeat_received_at(monotonic_now_ns());
    }

    pub fn heartbeat_received(&self) -> u64 {
        self.heartbeat_received_at(monotonic_now_ns());
        self.heartbeats_received.fetch_add(1, Ordering::AcqRel) + 1
    }

    fn heartbeat_received_at(&self, now_ns: u64) {
        self.last_heartbeat_ns.store(now_ns, Ordering::Relaxed);
    }

    pub fn heartbeat_applied(&self, sequence: u64) {
        self.heartbeats_applied
            .fetch_max(sequence, Ordering::AcqRel);
    }

    pub fn heartbeat_pending(&self) -> bool {
        self.heartbeats_received.load(Ordering::Acquire)
            > self.heartbeats_applied.load(Ordering::Acquire)
    }

    pub fn frame_received(&self) {
        self.frame_received_at(monotonic_now_ns());
    }

    pub fn reader_ticked(&self) {
        self.reader_ticked_at(monotonic_now_ns());
    }

    pub fn ingest(&self, phase: IngestPhase) -> IngestGuard<'_> {
        self.ingest_since_ns
            .store(monotonic_now_ns(), Ordering::Relaxed);
        self.ingest_phase.store(phase as u8, Ordering::Relaxed);
        IngestGuard { clock: self }
    }

    pub fn ingest_state(&self, now_ns: u64) -> (IngestPhase, u64) {
        let phase = IngestPhase::from_u8(self.ingest_phase.load(Ordering::Relaxed));
        let since = self.ingest_since_ns.load(Ordering::Relaxed);
        let age_ms = if phase == IngestPhase::Idle || since == 0 {
            0
        } else {
            now_ns.saturating_sub(since) / NANOS_PER_MS
        };
        (phase, age_ms)
    }

    pub fn received_silence_ms(&self, now_ns: u64) -> Option<u64> {
        stamped(self.last_received_ns.load(Ordering::Relaxed))
            .map(|at| now_ns.saturating_sub(at) / NANOS_PER_MS)
    }

    pub fn reader_silence_ms(&self, now_ns: u64) -> Option<u64> {
        stamped(self.reader_tick_ns.load(Ordering::Relaxed))
            .map(|at| now_ns.saturating_sub(at) / NANOS_PER_MS)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn stage(&self, received_ago_ms: u64, reader_ago_ms: u64) {
        self.stage_beats(received_ago_ms, received_ago_ms, reader_ago_ms);
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn stage_beats(&self, heartbeat_ago_ms: u64, frame_ago_ms: u64, reader_ago_ms: u64) {
        let now = monotonic_now_ns();
        let ago = |ms: u64| now - ms * NANOS_PER_MS;
        self.last_heartbeat_ns
            .store(ago(heartbeat_ago_ms), Ordering::Relaxed);
        self.last_received_ns
            .store(ago(frame_ago_ms), Ordering::Relaxed);
        self.reader_tick_ns
            .store(ago(reader_ago_ms), Ordering::Relaxed);
        self.judge_resumed_ns.store(
            ago(heartbeat_ago_ms.max(frame_ago_ms).max(reader_ago_ms)),
            Ordering::Relaxed,
        );
    }

    fn frame_received_at(&self, now_ns: u64) {
        self.last_received_ns.store(now_ns, Ordering::Relaxed);
    }

    fn reader_ticked_at(&self, now_ns: u64) {
        let previous = self.reader_tick_ns.swap(now_ns, Ordering::Relaxed);
        let absent_ns = READER_ABSENT_AFTER_MS * NANOS_PER_MS;
        if previous == 0 || now_ns.saturating_sub(previous) > absent_ns {
            self.judge_resumed_ns.store(now_ns, Ordering::Relaxed);
        }
    }

    pub fn judge(&self, now_ns: u64, wall_silence_ms: u64, bound_ms: u64) -> LinkJudgement {
        if stamped(self.last_received_ns.load(Ordering::Relaxed)).is_none() {
            return if wall_silence_ms > bound_ms {
                LinkJudgement::PeerSilent {
                    silence_ms: wall_silence_ms,
                }
            } else {
                LinkJudgement::Fresh
            };
        };
        if let Some(reader_silence_ms) = self.reader_silence_ms(now_ns) {
            if reader_silence_ms > READER_ABSENT_AFTER_MS {
                let (ingest_phase, ingest_age_ms) = self.ingest_state(now_ns);
                return LinkJudgement::JudgeAbsent {
                    reader_silence_ms,
                    ingest_phase,
                    ingest_age_ms,
                };
            }
        }
        let listening_since = self
            .last_heartbeat_ns
            .load(Ordering::Relaxed)
            .max(self.judge_resumed_ns.load(Ordering::Relaxed));
        let silence_ms = now_ns.saturating_sub(listening_since) / NANOS_PER_MS;
        if silence_ms > bound_ms {
            LinkJudgement::PeerSilent { silence_ms }
        } else {
            LinkJudgement::Fresh
        }
    }
}

fn stamped(at_ns: u64) -> Option<u64> {
    (at_ns != 0).then_some(at_ns)
}

pub struct IngestGuard<'a> {
    clock: &'a LinkClock,
}

impl Drop for IngestGuard<'_> {
    fn drop(&mut self) {
        self.clock
            .ingest_phase
            .store(IngestPhase::Idle as u8, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = NANOS_PER_MS;
    const BOUND_MS: u64 = 75_000;

    fn run(clock: &LinkClock, from_ms: u64, to_ms: u64, beating: bool) {
        let mut at = from_ms;
        while at <= to_ms {
            clock.reader_ticked_at(at * MS);
            if beating && at.is_multiple_of(30_000) {
                clock.frame_received_at(at * MS);
                clock.heartbeat_received_at(at * MS);
            }
            at += 1_000;
        }
    }

    #[test]
    fn frames_without_heartbeats_go_peer_silent() {
        let clock = LinkClock::default();
        run(&clock, 1_000, 30_000, true);
        for at in (31_000..=200_000).step_by(1_000) {
            clock.reader_ticked_at(at * MS);
            if at.is_multiple_of(5_000) {
                clock.frame_received_at(at * MS);
            }
        }
        assert_eq!(
            clock.judge(200_000 * MS, 0, BOUND_MS),
            LinkJudgement::PeerSilent {
                silence_ms: 170_000
            }
        );
    }

    #[test]
    fn the_attach_is_the_first_beat() {
        let clock = LinkClock::default();
        clock.heartbeat_received_at(1_000 * MS);
        for at in (1_000..=(1_000 + BOUND_MS + 1_000)).step_by(1_000) {
            clock.reader_ticked_at(at * MS);
            clock.frame_received_at(at * MS);
        }
        assert_eq!(
            clock.judge((1_000 + BOUND_MS) * MS, 0, BOUND_MS),
            LinkJudgement::Fresh
        );
        assert!(matches!(
            clock.judge((2_000 + BOUND_MS) * MS, 0, BOUND_MS),
            LinkJudgement::PeerSilent { .. }
        ));
    }

    #[test]
    fn a_reader_gap_with_frames_and_beats_stopped_is_judge_absent() {
        let clock = LinkClock::default();
        run(&clock, 1_000, 60_000, true);
        assert!(matches!(
            clock.judge(200_000 * MS, 0, BOUND_MS),
            LinkJudgement::JudgeAbsent {
                reader_silence_ms: 140_000,
                ..
            }
        ));
    }

    #[test]
    fn a_silent_peer_with_the_reader_listening_is_peer_silent() {
        let clock = LinkClock::default();
        run(&clock, 1_000, 30_000, true);
        run(&clock, 31_000, 200_000, false);
        assert_eq!(
            clock.judge(200_000 * MS, 0, BOUND_MS),
            LinkJudgement::PeerSilent {
                silence_ms: 170_000
            }
        );
    }

    #[test]
    fn a_reader_gap_with_the_peer_beating_never_reads_as_peer_silence() {
        let clock = LinkClock::default();
        run(&clock, 1_000, 60_000, true);
        let _ingest = clock.ingest(IngestPhase::SnapshotApply);
        for at in (61_000..=360_000).step_by(1_000) {
            let judgement = clock.judge(at * MS, 0, BOUND_MS);
            assert!(
                !matches!(judgement, LinkJudgement::PeerSilent { .. }),
                "at {at}ms: {judgement:?}"
            );
        }
        assert!(matches!(
            clock.judge(360_000 * MS, 0, BOUND_MS),
            LinkJudgement::JudgeAbsent {
                reader_silence_ms: 300_000,
                ingest_phase: IngestPhase::SnapshotApply,
                ..
            }
        ));
        drop(_ingest);
        run(&clock, 361_000, 400_000, true);
        assert_eq!(clock.judge(400_000 * MS, 0, BOUND_MS), LinkJudgement::Fresh);
    }

    #[test]
    fn a_dead_peer_behind_a_reader_gap_is_silent_one_window_after_the_reader_resumes() {
        let clock = LinkClock::default();
        run(&clock, 1_000, 60_000, true);
        run(&clock, 361_000, 361_000 + BOUND_MS, false);
        assert_eq!(
            clock.judge((361_000 + BOUND_MS) * MS, 0, BOUND_MS),
            LinkJudgement::Fresh
        );
        run(&clock, 362_000 + BOUND_MS, 362_000 + BOUND_MS, false);
        assert!(matches!(
            clock.judge((362_000 + BOUND_MS) * MS, 0, BOUND_MS),
            LinkJudgement::PeerSilent { .. }
        ));
    }

    #[test]
    fn an_unstamped_clock_defers_to_the_wall_clock_evidence() {
        let clock = LinkClock::default();
        assert_eq!(clock.judge(MS, 10_000, BOUND_MS), LinkJudgement::Fresh);
        assert_eq!(
            clock.judge(MS, 90_000, BOUND_MS),
            LinkJudgement::PeerSilent { silence_ms: 90_000 }
        );
    }
}
