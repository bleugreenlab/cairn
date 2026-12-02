//! The stdin messages a running process takes.
//!
//! There is exactly one: a user message. The CLI refuses `control_request`
//! (`stream input message event "control_request" is not supported yet`, and
//! the process exits), so a turn is interrupted with SIGINT, never a stdin
//! message. A user message written while a turn runs is accepted and queued
//! for the next turn, not delivered into the running one. The message has no
//! role or author field: anything other than the operator's words must be
//! labelled in its text, and that label is not a separate role the model is
//! told about.

use serde_json::json;

/// A message content this wire cannot carry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsupportedInput(pub &'static str);

impl std::fmt::Display for UnsupportedInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Antigravity's headless stream cannot carry {}", self.0)
    }
}

/// The stdin line that sends `text` as the next user message, newline
/// terminated. An empty message is refused rather than sent: the CLI would
/// start a turn about nothing.
pub fn user_message(text: &str) -> Result<String, UnsupportedInput> {
    if text.trim().is_empty() {
        return Err(UnsupportedInput("an empty message"));
    }
    let mut line = json!({"event": "user", "message": {"content": text}}).to_string();
    line.push('\n');
    Ok(line)
}
