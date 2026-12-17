use std::io::{self, Read};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use crate::interface::session::InterruptCause;
use crate::wire::claude_stream::{parse_event, ClaudeEvent, ControlResponseInner};

#[derive(Clone, Default)]
pub struct ClaudeTurnEnds(Arc<(Mutex<Ledger>, Condvar)>);

#[derive(Default)]
struct Ledger {
    result_frames: u64,
    pending: Option<Pending>,
    answered: Option<InterruptCause>,
    answered_accepted_at_unix_ms: Option<i64>,
}

struct Pending {
    request_id: String,
    cause: InterruptCause,
    accepted_at_unix_ms: Option<i64>,
    refused: Option<String>,
}

pub(super) enum AwaitedEnd {
    Ended { accepted_at_ms: Option<i64> },
    Refused(String),
    TimedOut,
}

impl ClaudeTurnEnds {
    fn ledger(&self) -> MutexGuard<'_, Ledger> {
        self.0 .0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn expect(&self, request_id: &str, cause: InterruptCause) -> u64 {
        let mut ledger = self.ledger();
        ledger.pending = Some(Pending {
            request_id: request_id.to_string(),
            cause,
            accepted_at_unix_ms: None,
            refused: None,
        });
        ledger.result_frames
    }

    pub(super) fn withdraw(&self, request_id: &str) {
        let mut ledger = self.ledger();
        if ledger
            .pending
            .as_ref()
            .is_some_and(|pending| pending.request_id == request_id)
        {
            ledger.pending = None;
        }
    }

    pub(super) fn await_end(&self, request_id: &str, after: u64, deadline: Instant) -> AwaitedEnd {
        let (_, ended) = &*self.0;
        let mut ledger = self.ledger();
        loop {
            if ledger.result_frames > after {
                return AwaitedEnd::Ended {
                    accepted_at_ms: ledger.answered_accepted_at_unix_ms,
                };
            }
            let ours = ledger
                .pending
                .as_ref()
                .filter(|pending| pending.request_id == request_id);
            if let Some(refusal) = ours.and_then(|pending| pending.refused.clone()) {
                ledger.pending = None;
                return AwaitedEnd::Refused(refusal);
            }
            let now = Instant::now();
            if now >= deadline {
                if ours.is_some() {
                    ledger.pending = None;
                }
                return AwaitedEnd::TimedOut;
            }
            ledger = ended
                .wait_timeout(ledger, deadline - now)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    pub fn take_answered(&self) -> Option<InterruptCause> {
        self.ledger().answered.take()
    }

    pub fn observe(&self, line: &[u8]) {
        let Some(frame) = Frame::of(line) else {
            return;
        };
        let mut ledger = self.ledger();
        match frame {
            Frame::Result => {
                ledger.result_frames += 1;
                let answered = ledger.pending.take();
                ledger.answered_accepted_at_unix_ms = answered
                    .as_ref()
                    .and_then(|pending| pending.accepted_at_unix_ms);
                ledger.answered = answered.map(|pending| pending.cause);
            }
            Frame::ControlResponse {
                request_id,
                refusal,
            } => {
                let Some(pending) = ledger
                    .pending
                    .as_mut()
                    .filter(|pending| pending.request_id == request_id)
                else {
                    return;
                };
                match refusal {
                    Some(refusal) => pending.refused = Some(refusal),
                    None => {
                        pending.accepted_at_unix_ms = Some(chrono::Utc::now().timestamp_millis())
                    }
                }
            }
        }
        drop(ledger);
        self.0 .1.notify_all();
    }
}

enum Frame {
    Result,
    ControlResponse {
        request_id: String,
        refusal: Option<String>,
    },
}

impl Frame {
    fn of(line: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(line).ok()?;
        if !text.contains(r#""type":"result""#) && !text.contains(r#""type":"control_response""#) {
            return None;
        }
        match parse_event(text).ok()?.0 {
            ClaudeEvent::Result { .. } => Some(Self::Result),
            ClaudeEvent::ControlResponse {
                request_id,
                response,
            } => Some(Self::ControlResponse {
                request_id,
                refusal: match response {
                    ControlResponseInner::Success { .. } => None,
                    ControlResponseInner::Error { message } => {
                        Some(message.unwrap_or_else(|| "refused".to_string()))
                    }
                },
            }),
            _ => None,
        }
    }
}

pub struct ObservedStdout<R> {
    inner: R,
    turn_ends: ClaudeTurnEnds,
    partial: Vec<u8>,
}

impl<R> ObservedStdout<R> {
    pub fn new(inner: R, turn_ends: ClaudeTurnEnds) -> Self {
        Self {
            inner,
            turn_ends,
            partial: Vec::new(),
        }
    }
}

impl<R: Read> Read for ObservedStdout<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(buf)?;
        let mut rest = &buf[..read];
        while let Some(end) = rest.iter().position(|byte| *byte == b'\n') {
            self.partial.extend_from_slice(&rest[..end]);
            self.turn_ends.observe(&self.partial);
            self.partial.clear();
            rest = &rest[end + 1..];
        }
        self.partial.extend_from_slice(rest);
        Ok(read)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::BufRead;
    use std::time::Duration;

    const RESULT: &str =
        r#"{"type":"result","subtype":"error_during_execution","session_id":"s","is_error":true}"#;

    fn answer(request_id: &str, subtype: &str) -> String {
        format!(
            r#"{{"type":"control_response","response":{{"subtype":"{subtype}","request_id":"{request_id}","error":"no turn"}}}}"#
        )
    }

    #[test]
    fn the_result_after_an_interrupt_answers_it_through_the_reader() {
        let turn_ends = ClaudeTurnEnds::default();
        let after = turn_ends.expect("req", InterruptCause::WatchdogPostTool);
        let stream = format!(
            "{{\"type\":\"assistant\"}}\n{}\n{RESULT}\n",
            answer("req", "success")
        );
        let mut reader = std::io::BufReader::with_capacity(
            7,
            ObservedStdout::new(std::io::Cursor::new(stream), turn_ends.clone()),
        );
        let mut lines = 0;
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap() > 0 {
            lines += 1;
            line.clear();
        }
        assert_eq!(lines, 3, "the reader sees every line unchanged");
        assert!(matches!(
            turn_ends.await_end("req", after, Instant::now()),
            AwaitedEnd::Ended {
                accepted_at_ms: Some(_)
            }
        ));
        assert_eq!(
            turn_ends.take_answered(),
            Some(InterruptCause::WatchdogPostTool)
        );
        assert_eq!(turn_ends.take_answered(), None, "taken once");
    }

    #[test]
    fn a_timed_out_interrupt_is_withdrawn_before_a_late_result() {
        let turn_ends = ClaudeTurnEnds::default();
        let after = turn_ends.expect("req", InterruptCause::WatchdogPostTool);
        assert!(matches!(
            turn_ends.await_end("req", after, Instant::now() + Duration::from_millis(20)),
            AwaitedEnd::TimedOut
        ));
        turn_ends.observe(RESULT.as_bytes());
        assert_eq!(turn_ends.take_answered(), None);
    }

    #[test]
    fn a_refused_interrupt_stops_the_wait() {
        let turn_ends = ClaudeTurnEnds::default();
        let after = turn_ends.expect("req", InterruptCause::WatchdogPostTool);
        turn_ends.observe(answer("other", "error").as_bytes());
        turn_ends.observe(answer("req", "error").as_bytes());
        assert!(matches!(
            turn_ends.await_end("req", after, Instant::now() + Duration::from_secs(5)),
            AwaitedEnd::Refused(message) if message == "no turn"
        ));
        turn_ends.observe(RESULT.as_bytes());
        assert_eq!(turn_ends.take_answered(), None);
    }
}
