// WHY: cairn-cmd's callback socket must sit strictly above this, or the agent
// sees a transport error for a write the host goes on to land.
pub const WRITE_STORE_LOCK_WAIT_MS: u64 = 600_000;

// WHY: the callback socket is sized from this ceiling, so it must not shrink
// below any wait the host can make.
pub const WRITE_CHECK_INLINE_WAIT_MS: u64 = 120_000;

pub const WRITE_CHECK_START_WAIT_MS: u64 = 15_000;

const _: () = assert!(WRITE_CHECK_START_WAIT_MS <= WRITE_CHECK_INLINE_WAIT_MS);
