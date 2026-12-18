use std::sync::atomic::{AtomicBool, Ordering};

static PREVIEW_RUNNER: AtomicBool = AtomicBool::new(false);

pub const UNROUTABLE_API_URL: &str = "http://127.0.0.1:9";

pub const AGENTS_REFUSED: &str = "This is a branch preview: no agent runs here. The data is a copy and nothing here is real; start agents in Cairn itself.";

pub fn mark_preview_runner() {
    PREVIEW_RUNNER.store(true, Ordering::SeqCst);
}

pub fn is_preview_runner() -> bool {
    PREVIEW_RUNNER.load(Ordering::SeqCst)
}
