//! A hint that some job reached an ended status (complete, failed or
//! cancelled).
//!
//! [`crate::stored_status::notifications::job_status_written`] is the one call
//! every job-status writer makes, so it schedules [`job_ended`] with
//! `TrackedConnection::on_commit` whenever the written status ends the job; a
//! rolled-back or retried transaction sends nothing. Core installs the hook
//! that wakes the work a job's end releases (its node-scoped browsers). A hint
//! carries nothing: the receiver re-derives what ended from the database, and a
//! host with no hook drops it, which the receiver's own start-up pass covers.

use std::cell::Cell;
use std::sync::OnceLock;

static HOOK: OnceLock<fn()> = OnceLock::new();

thread_local! {
    static SENT: Cell<u64> = const { Cell::new(0) };
}

/// Install the hook. The first installation wins; there is one receiver per
/// process.
pub fn install(hook: fn()) {
    let _ = HOOK.set(hook);
}

/// Say that a job has ended.
pub fn job_ended() {
    SENT.with(|sent| sent.set(sent.get() + 1));
    if let Some(hook) = HOOK.get() {
        hook();
    }
}

/// How many hints this thread has sent. A hint is otherwise unobservable (a
/// host with no hook drops it), so a test reads this around a write to prove
/// the writer hinted; per thread, so parallel tests do not see each other's.
pub fn sent_on_this_thread() -> u64 {
    SENT.with(Cell::get)
}
