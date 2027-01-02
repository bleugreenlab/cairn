use super::watchdog::{
    claude_lease_phase_after_delta, claude_lease_phase_after_event, CLAUDE_TURN_NO_PROGRESS_TIMEOUT,
};
use crate::runs::watchdog_ledger::{
    WatchdogIdentity, WatchdogPhase, WatchdogProgressWriter, WATCHDOG_PROGRESS_WRITE_INTERVAL_SECS,
};

enum Event {
    Delta,
    ToolCall,
    Settled,
}

struct Reader {
    identity: WatchdogIdentity,
    writer: WatchdogProgressWriter,
    phase: WatchdogPhase,
    stored: WatchdogPhase,
    writes: usize,
}

impl Reader {
    fn new() -> Self {
        Self {
            identity: WatchdogIdentity {
                run_id: "run".into(),
                session_id: "session".into(),
                provider_turn_id: "turn".into(),
                generation: "generation".into(),
            },
            writer: WatchdogProgressWriter::default(),
            phase: WatchdogPhase::ProviderProgress,
            stored: WatchdogPhase::ProviderProgress,
            writes: 0,
        }
    }

    fn refresh(&mut self, now: i64) {
        let deadline = now + CLAUDE_TURN_NO_PROGRESS_TIMEOUT.as_secs() as i64;
        let phase = self.phase;
        if self
            .writer
            .refresh(&self.identity, phase, deadline, now, || Ok::<_, ()>(true))
            .is_some()
        {
            self.stored = phase;
            self.writes += 1;
        }
    }

    fn handle(&mut self, event: Event, now: i64) {
        if matches!(event, Event::Delta) {
            self.phase = claude_lease_phase_after_delta(self.phase);
        }
        self.refresh(now);
        if !matches!(event, Event::Delta) {
            self.phase = claude_lease_phase_after_event(matches!(event, Event::ToolCall));
            self.refresh(now);
        }
    }
}

#[test]
fn a_delta_after_a_tool_result_restores_provider_progress() {
    let mut reader = Reader::new();
    reader.handle(Event::ToolCall, 0);
    assert_eq!(reader.stored, WatchdogPhase::ToolOutstanding);
    reader.handle(Event::Settled, 1);
    assert_eq!(reader.stored, WatchdogPhase::PostToolContinuation);

    let writes = reader.writes;
    reader.handle(Event::Delta, 2);
    assert_eq!(reader.stored, WatchdogPhase::ProviderProgress);
    assert_eq!(reader.writes, writes + 1);

    let writes = reader.writes;
    for now in 2..62 {
        for _ in 0..41 {
            reader.handle(Event::Delta, now);
        }
    }
    assert_eq!(reader.stored, WatchdogPhase::ProviderProgress);
    assert!(reader.writes - writes <= (60 / WATCHDOG_PROGRESS_WRITE_INTERVAL_SECS) as usize);

    let writes = reader.writes;
    reader.handle(Event::ToolCall, 62);
    assert_eq!(reader.stored, WatchdogPhase::ToolOutstanding);
    assert_eq!(reader.writes, writes + 1);
}

#[test]
fn a_subagent_delta_keeps_the_outstanding_tool_phase() {
    let mut reader = Reader::new();
    reader.handle(Event::ToolCall, 0);
    let writes = reader.writes;
    reader.handle(Event::Delta, 1);
    assert_eq!(reader.stored, WatchdogPhase::ToolOutstanding);
    assert_eq!(reader.writes, writes);
}

#[test]
fn ten_minutes_of_streaming_with_a_tool_round_a_minute_stays_bounded() {
    let mut reader = Reader::new();
    let rounds = 10;
    for now in 0..600 {
        match now % 60 {
            51..=54 => {}
            second => {
                for _ in 0..41 {
                    reader.handle(Event::Delta, now);
                }
                match second {
                    49 => reader.handle(Event::Settled, now),
                    50 => reader.handle(Event::ToolCall, now),
                    55 => reader.handle(Event::Settled, now),
                    _ => {}
                }
            }
        }
        if (51..=54).contains(&(now % 60)) {
            assert_eq!(reader.stored, WatchdogPhase::ToolOutstanding);
        }
    }
    assert_eq!(reader.stored, WatchdogPhase::ProviderProgress);
    let bound = 1 + (600 / WATCHDOG_PROGRESS_WRITE_INTERVAL_SECS) as usize + 5 * rounds;
    assert!(
        reader.writes <= bound,
        "{} writes exceed the bound {bound}",
        reader.writes
    );
}
