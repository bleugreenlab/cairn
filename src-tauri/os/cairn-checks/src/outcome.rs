use std::sync::Arc;

use crate::check_parsers::ParsedCheckResult;
use crate::failure::CheckFailureKind;

#[derive(Clone)]
pub struct CheckOutcome {
    #[doc(hidden)]
    pub consumer_guard: Option<Arc<cairn_fleet::check_adoptions::CheckConsumerGuard<()>>>,
    #[doc(hidden)]
    pub left_running: Option<cairn_fleet::execution_lifetime::LeftRunningAttempt>,
    #[doc(hidden)]
    pub name: String,
    #[doc(hidden)]
    pub passed: bool,
    #[doc(hidden)]
    pub exit_code: Option<i32>,
    #[doc(hidden)]
    pub failure_kind: Option<CheckFailureKind>,
    #[doc(hidden)]
    pub parsed: Option<ParsedCheckResult>,
    #[doc(hidden)]
    pub output_tail: String,
    #[doc(hidden)]
    pub cached: bool,
    #[doc(hidden)]
    pub duration_ms: i64,
    #[doc(hidden)]
    pub suppressed_after: Option<i64>,
    #[doc(hidden)]
    pub recorded: Option<cairn_domain::RecordedCheckObservation>,
    #[doc(hidden)]
    pub not_recorded: Option<String>,
    #[doc(hidden)]
    pub cancelled: Option<cairn_fleet::execution_lifetime::CancelCause>,
}

impl CheckOutcome {
    #[doc(hidden)]
    pub fn base_compile_held(name: String, line: String) -> Self {
        Self::not_attempted(name, CheckFailureKind::BaseCompileHeld, line)
    }

    pub fn not_attempted(name: String, kind: CheckFailureKind, line: String) -> Self {
        Self {
            consumer_guard: None,
            cancelled: None,
            left_running: None,
            name,
            passed: false,
            exit_code: None,
            failure_kind: Some(kind),
            parsed: None,
            output_tail: line,
            cached: false,
            duration_ms: 0,
            suppressed_after: None,
            recorded: None,
            not_recorded: None,
        }
    }

    #[doc(hidden)]
    pub fn is_genuine_failure(&self) -> bool {
        !self.passed
            && self.left_running.is_none()
            && self.suppressed_after.is_none()
            && self
                .failure_kind
                .is_none_or(CheckFailureKind::is_verdict_about_the_code)
    }
}

#[doc(hidden)]
pub fn holds_no_verdict(outcome: &CheckOutcome) -> bool {
    outcome.left_running.is_some()
        || outcome
            .failure_kind
            .is_some_and(|kind| kind.attempted_nothing() || kind == CheckFailureKind::Cancelled)
}
