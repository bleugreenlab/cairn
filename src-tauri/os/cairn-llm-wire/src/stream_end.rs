// WHY: the caller reads the cancel flag at this call, because a cancel
// requested while the reader is blocked never reaches the read loop.
pub fn require_terminal_event(
    provider_name: &str,
    terminal_events: &str,
    saw_terminal: bool,
    cancelled: bool,
) -> Result<(), String> {
    if cancelled || saw_terminal {
        return Ok(());
    }
    Err(format!(
        "{provider_name} stream ended before the generation completed (no {terminal_events}). \
         The connection was closed mid-generation, so this turn's output is incomplete and is \
         not being recorded as a result."
    ))
}
