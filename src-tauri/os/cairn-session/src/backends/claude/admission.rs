use crate::agent_process::memory::{MemoryProbe, OsMemoryProbe};

pub const CLAUDE_PROCESS_RSS_ESTIMATE: u64 = 450 * 1024 * 1024;

pub const CLAUDE_CALL_CONCURRENCY: crate::config::CallConcurrency =
    crate::config::CallConcurrency {
        cap: 64,
        unmeasured_host: 4,
    };

pub fn claude_call_admission_line(
    system: Option<crate::agent_process::memory::SystemMemory>,
) -> String {
    use crate::agent_process::gc::{memory_reserve, DEFAULT_SPAWN_RSS};
    let gib = |bytes: u64| format!("{:.1} GiB", bytes as f64 / (1u64 << 30) as f64);
    let crate::config::CallConcurrency {
        cap,
        unmeasured_host,
    } = CLAUDE_CALL_CONCURRENCY;
    match system {
        Some(memory) => {
            let reserve = memory_reserve(memory.total);
            let headroom = memory.available.saturating_sub(reserve);
            let calls = (headroom.saturating_sub(DEFAULT_SPAWN_RSS) / CLAUDE_PROCESS_RSS_ESTIMATE)
                .min(cap as u64);
            format!(
                "Claude ephemeral-call admission: measured host memory, {} headroom above a {} reserve; calls leave room for queued ordinary sessions (at least {}), so about {calls} calls of {} MiB fit now; fan-out cap {cap}",
                gib(headroom),
                gib(reserve),
                gib(DEFAULT_SPAWN_RSS),
                CLAUDE_PROCESS_RSS_ESTIMATE / (1024 * 1024),
            )
        }
        None => format!(
            "Claude ephemeral-call admission: host memory is unmeasurable, so at most {unmeasured_host} calls run at once (fan-out cap {cap})"
        ),
    }
}

pub fn log_claude_call_admission() {
    log::info!(
        "{}",
        claude_call_admission_line(OsMemoryProbe.system_memory())
    );
}
