use std::cell::Cell;
use std::sync::OnceLock;

static HOOK: OnceLock<fn()> = OnceLock::new();

// WHY: per thread, so parallel tests count only their own hints.
thread_local! {
    static SENT: Cell<u64> = const { Cell::new(0) };
}

pub fn install(hook: fn()) {
    let _ = HOOK.set(hook);
}

pub fn evidence_changed() {
    SENT.with(|sent| sent.set(sent.get() + 1));
    if let Some(hook) = HOOK.get() {
        hook();
    }
}

pub fn sent_on_this_thread() -> u64 {
    SENT.with(Cell::get)
}
