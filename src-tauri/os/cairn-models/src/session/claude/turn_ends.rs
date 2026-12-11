//! What a Claude CLI says back about an interrupt Cairn sent it: its answer to
//! the control request, and the `result` that ends the interrupted turn.
//!
//! Stream-json names no turn, so an interrupt is matched to the next `result`
//! the CLI writes after it. [`ClaudeTurnEnds`] is shared by the session's
//! [`super::ClaudeControl`], which records each interrupt it sends, and an
//! [`ObservedStdout`] around the CLI's stdout, which reports each `result` and
//! control answer as the session's reader takes it off the pipe: before the
//! reader acts on that line, so a caller waiting on the end is released before
//! the host's completion bookkeeping for it begins.

use std::io::{self, Read};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use crate::interface::session::InterruptCause;
use crate::wire::claude_stream::{parse_event, ClaudeEvent, ControlResponseInner};

/// One Claude process's interrupts and the turn ends that answer them.
#[derive(Clone, Default)]
pub struct ClaudeTurnEnds(Arc<(Mutex<Ledger>, Condvar)>);

#[derive(Default)]
struct Ledger {
    /// Terminal `result` frames seen so far.
    results: u64,
    /// The interrupt sent last that no `result` has answered yet.
    pending: Option<Pending>,
    /// The cause of the interrupt the latest `result` answered.
    answered: Option<InterruptCause>,
    /// When the CLI accepted that interrupt, in Unix milliseconds.
    answered_accepted_at_ms: Option<i64>,
}

struct Pending {
    request_id: String,
    cause: InterruptCause,
    /// When the CLI accepted the request, in Unix milliseconds.
    accepted_at_ms: Option<i64>,
    /// The CLI's refusal of the request.
    refused: Option<String>,
}

/// How the wait for an interrupted turn's end ended.
pub(super) enum AwaitedEnd {
    Ended { accepted_at_ms: Option<i64> },
    Refused(String),
    TimedOut,
}

impl ClaudeTurnEnds {
    fn ledger(&self) -> MutexGuard<'_, Ledger> {
        self.0 .0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Record an interrupt about to be sent as `request_id`. It replaces any
    /// earlier one still unanswered: the next turn end answers the latest ask.
    /// Returns the count of turn ends seen before it.
    pub(super) fn expect(&self, request_id: &str, cause: InterruptCause) -> u64 {
        let mut ledger = self.ledger();
        ledger.pending = Some(Pending {
            request_id: request_id.to_string(),
            cause,
            accepted_at_ms: None,
            refused: None,
        });
        ledger.results
    }

    /// Take back the interrupt sent as `request_id`, if no turn end answered
    /// it: a later abort must not be read as its answer.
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

    /// Wait until a turn end arrives after the `after`th, or the CLI refuses
    /// `request_id`, or `deadline` passes. A refused or timed-out interrupt is
    /// withdrawn.
    pub(super) fn await_end(&self, request_id: &str, after: u64, deadline: Instant) -> AwaitedEnd {
        let (_, ended) = &*self.0;
        let mut ledger = self.ledger();
        loop {
            if ledger.results > after {
                return AwaitedEnd::Ended {
                    accepted_at_ms: ledger.answered_accepted_at_ms,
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

    /// The cause of the interrupt the latest turn end answered, taken once.
    pub fn take_answered(&self) -> Option<InterruptCause> {
        self.ledger().answered.take()
    }

    /// One line of the CLI's stdout, without its newline.
    pub fn observe(&self, line: &[u8]) {
        let Some(frame) = Frame::of(line) else {
            return;
        };
        let mut ledger = self.ledger();
        match frame {
            Frame::Result => {
                ledger.results += 1;
                let answered = ledger.pending.take();
                ledger.answered_accepted_at_ms =
                    answered.as_ref().and_then(|pending| pending.accepted_at_ms);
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
                    None => pending.accepted_at_ms = Some(chrono::Utc::now().timestamp_millis()),
                }
            }
        }
        drop(ledger);
        self.0 .1.notify_all();
    }
}

/// The two stdout frames an interrupt's outcome is read from.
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
        // Nearly every line is a stream delta; only parse the two frames that
        // matter here. A string value carrying this text has its quotes
        // escaped, so it does not match.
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

/// A Claude CLI's stdout, reporting each line read through it to the
/// session's [`ClaudeTurnEnds`].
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

    /// Lines reach the ledger as the reader takes them, split across reads or
    /// not, and the interrupt's cause goes to the result that answered it.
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

    /// An interrupt nobody answered is taken back, so the next turn's end is
    /// not attributed to it.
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
