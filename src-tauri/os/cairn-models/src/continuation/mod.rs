mod digest;
mod transcript;

pub use digest::{
    cleaned_tool_name, code_summary_line, count_prefixed_diff_lines, figure_for_read_result,
    figure_for_run_result, first_nonempty_line, first_result_line, generic_rows, js_call_label,
    json_value_to_display, line_count, render_digest, render_digest_matches, render_verbatim,
    run_item_label, searchable_tool_input, single_line_preview, summarize_scalar,
    summarize_tool_input, tool_call_summary, truncate_with_info, turn_window, verbatim_bytes,
    DigestMatches, DigestOptions, DigestRow, FieldMatches, RowContext, ToolRenderers, TurnWindow,
    ERROR_LINE_PREVIEW, ROW_LABEL_PREVIEW,
};
pub use transcript::{Entry, Marker, ToolCall, ToolOutcome, Transcript, TranscriptBuilder, Turn};

use crate::types::catalog::{AGY_BACKEND_KEY, CLAUDE_FAMILY_BACKEND, CODEX_BACKEND};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeBackend {
    Claude,
    Codex,
    Agy,
    Other,
}

impl ResumeBackend {
    pub fn from_key(persisted: &str) -> Self {
        if persisted.eq_ignore_ascii_case(CLAUDE_FAMILY_BACKEND) {
            ResumeBackend::Claude
        } else if persisted.eq_ignore_ascii_case(CODEX_BACKEND) {
            ResumeBackend::Codex
        } else if persisted.eq_ignore_ascii_case(AGY_BACKEND_KEY) {
            ResumeBackend::Agy
        } else {
            ResumeBackend::Other
        }
    }
}

pub fn prompt_cache_horizon_secs(backend: ResumeBackend) -> Option<i64> {
    match backend {
        ResumeBackend::Claude => Some(60 * 60),
        ResumeBackend::Codex => Some(30 * 60),
        // WHY: Google publishes no lifetime. In Cairn's recorded turns most agy resumes
        // re-send their prefix uncached after two idle hours.
        ResumeBackend::Agy => Some(2 * 60 * 60),
        ResumeBackend::Other => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrefixCacheState {
    Warm,
    Cold,
    Unknown,
}

impl PrefixCacheState {
    pub fn as_str(self) -> &'static str {
        match self {
            PrefixCacheState::Warm => "warm",
            PrefixCacheState::Cold => "cold",
            PrefixCacheState::Unknown => "unknown",
        }
    }
}

pub fn prefix_cache_state(
    backend: ResumeBackend,
    last_provider_request_at: Option<i64>,
    now: i64,
) -> PrefixCacheState {
    let (Some(horizon), Some(last)) =
        (prompt_cache_horizon_secs(backend), last_provider_request_at)
    else {
        return PrefixCacheState::Unknown;
    };
    if now.saturating_sub(last) >= horizon {
        PrefixCacheState::Cold
    } else {
        PrefixCacheState::Warm
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColdCause {
    HorizonElapsed,
    AccountChanged,
}

impl ColdCause {
    pub fn as_str(self) -> &'static str {
        match self {
            ColdCause::HorizonElapsed => "horizon_elapsed",
            ColdCause::AccountChanged => "account_changed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrefixReading {
    pub state: PrefixCacheState,
    pub cold_cause: Option<ColdCause>,
}

impl From<PrefixCacheState> for PrefixReading {
    fn from(state: PrefixCacheState) -> Self {
        PrefixReading {
            state,
            cold_cause: (state == PrefixCacheState::Cold).then_some(ColdCause::HorizonElapsed),
        }
    }
}

pub fn prefix_cache_reading(
    backend: ResumeBackend,
    last_provider_request_at: Option<i64>,
    last_request_account: Option<&str>,
    launch_account: Option<&str>,
    now: i64,
) -> PrefixReading {
    if last_provider_request_at.is_some() {
        if let (Some(last), Some(launch)) = (last_request_account, launch_account) {
            if last != launch {
                return PrefixReading {
                    state: PrefixCacheState::Cold,
                    cold_cause: Some(ColdCause::AccountChanged),
                };
            }
        }
    }
    let state = prefix_cache_state(backend, last_provider_request_at, now);
    PrefixReading {
        state,
        cold_cause: (state == PrefixCacheState::Cold).then_some(ColdCause::HorizonElapsed),
    }
}

pub const COLD_RESEED_MIN_SAVINGS_RATIO: f64 = 0.5;

pub const COLD_RESEED_MIN_PREFIX_BYTES: i64 = 160 * 1024;

pub const RESEED_SKIPPED_INSUFFICIENT_SAVINGS: &str = "insufficient_savings";

pub const RESEED_SKIPPED_PREFIX_BELOW_FLOOR: &str = "prefix_below_floor";

pub const RESEED_SKIPPED_NOTHING_TO_FOLD: &str = "nothing_to_fold";

pub fn cold_reseed_pays(seed_bytes: i64, prefix_bytes: i64) -> bool {
    cold_reseed_halves(seed_bytes, prefix_bytes) && prefix_bytes >= COLD_RESEED_MIN_PREFIX_BYTES
}

fn cold_reseed_halves(seed_bytes: i64, prefix_bytes: i64) -> bool {
    let saved = prefix_bytes.saturating_sub(seed_bytes);
    saved > 0 && saved as f64 >= prefix_bytes as f64 * COLD_RESEED_MIN_SAVINGS_RATIO
}

pub fn window_pressure_reached(occupancy: Option<(i64, i64)>, threshold: f64) -> bool {
    let Some((used, window)) = occupancy else {
        return false;
    };
    if window <= 0 {
        return false;
    }
    used as f64 >= window as f64 * threshold
}

pub fn prefers_native_resume(backend: ResumeBackend, has_handle: bool) -> bool {
    backend == ResumeBackend::Codex && has_handle
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CacheDecision {
    pub decision: &'static str,
    pub cache_state: &'static str,
    pub reseed_skipped: Option<&'static str>,
    pub prefix_bytes: Option<i64>,
    pub candidate_seed_bytes: Option<i64>,
    pub threshold: Option<f64>,
    pub cold_cause: Option<ColdCause>,
}

impl CacheDecision {
    pub fn rebuilt() -> Self {
        Self {
            decision: "digest_reseed",
            cache_state: PrefixCacheState::Cold.as_str(),
            reseed_skipped: None,
            prefix_bytes: None,
            candidate_seed_bytes: None,
            threshold: None,
            cold_cause: None,
        }
    }

    pub fn with_cold_cause(mut self, cause: Option<ColdCause>) -> Self {
        self.cold_cause = cause;
        self
    }

    pub fn refused(cache: PrefixCacheState, prefix_bytes: i64, candidate_seed_bytes: i64) -> Self {
        Self {
            decision: "native_resume",
            cache_state: cache.as_str(),
            reseed_skipped: Some(RESEED_SKIPPED_INSUFFICIENT_SAVINGS),
            prefix_bytes: Some(prefix_bytes),
            candidate_seed_bytes: Some(candidate_seed_bytes),
            threshold: Some(COLD_RESEED_MIN_SAVINGS_RATIO),
            cold_cause: None,
        }
    }

    pub fn refused_below_floor(
        cache: PrefixCacheState,
        prefix_bytes: i64,
        candidate_seed_bytes: i64,
    ) -> Self {
        Self {
            decision: "native_resume",
            cache_state: cache.as_str(),
            reseed_skipped: Some(RESEED_SKIPPED_PREFIX_BELOW_FLOOR),
            prefix_bytes: Some(prefix_bytes),
            candidate_seed_bytes: Some(candidate_seed_bytes),
            threshold: None,
            cold_cause: None,
        }
    }

    pub fn refused_nothing_to_fold(cache: PrefixCacheState) -> Self {
        Self {
            decision: "native_resume",
            cache_state: cache.as_str(),
            reseed_skipped: Some(RESEED_SKIPPED_NOTHING_TO_FOLD),
            prefix_bytes: None,
            candidate_seed_bytes: None,
            threshold: None,
            cold_cause: None,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ContinueAction {
    RotateToBackend(String),
    RotateUnconfirmedStart,
    RetryStart,
    MaybeReseed,
    Resume,
}

pub fn decide_continue_action(
    session_backend: &str,
    session_backend_id: Option<&str>,
    desired_backend: Option<&str>,
    prefix_cache: PrefixCacheState,
    unconfirmed_spawned_launch: bool,
) -> ContinueAction {
    if let Some(want) = desired_backend.filter(|want| *want != session_backend) {
        return ContinueAction::RotateToBackend(want.to_string());
    }
    if session_backend_id.is_none() {
        if unconfirmed_spawned_launch {
            return ContinueAction::RotateUnconfirmedStart;
        }
        return ContinueAction::RetryStart;
    }
    if prefix_cache == PrefixCacheState::Cold {
        return ContinueAction::MaybeReseed;
    }
    if prefers_native_resume(
        ResumeBackend::from_key(session_backend),
        session_backend_id.is_some(),
    ) {
        return ContinueAction::Resume;
    }
    ContinueAction::MaybeReseed
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReseedStep {
    RebuildForWindow,
    PriceColdRebuild,
    Resume,
}

pub fn reseed_step(
    occupancy: Option<(i64, i64)>,
    threshold: f64,
    prefix_cache: PrefixCacheState,
) -> ReseedStep {
    if window_pressure_reached(occupancy, threshold) {
        ReseedStep::RebuildForWindow
    } else if prefix_cache == PrefixCacheState::Cold {
        ReseedStep::PriceColdRebuild
    } else {
        ReseedStep::Resume
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ColdRebuild {
    Pays(CacheDecision),
    Declined(CacheDecision),
}

pub fn price_cold_rebuild(seed_bytes: i64, prefix_bytes: i64) -> ColdRebuild {
    if !cold_reseed_halves(seed_bytes, prefix_bytes) {
        ColdRebuild::Declined(CacheDecision::refused(
            PrefixCacheState::Cold,
            prefix_bytes,
            seed_bytes,
        ))
    } else if prefix_bytes < COLD_RESEED_MIN_PREFIX_BYTES {
        ColdRebuild::Declined(CacheDecision::refused_below_floor(
            PrefixCacheState::Cold,
            prefix_bytes,
            seed_bytes,
        ))
    } else {
        ColdRebuild::Pays(CacheDecision::rebuilt())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn horizon(key: &str) -> Option<i64> {
        prompt_cache_horizon_secs(ResumeBackend::from_key(key))
    }

    #[test]
    fn prompt_cache_horizon_is_declared_per_provider() {
        assert_eq!(horizon("Claude"), Some(3_600));
    }

    #[test]
    fn the_cache_horizon_boundary_belongs_to_the_provider() {
        let at = |backend: &str, elapsed: i64| {
            prefix_cache_state(ResumeBackend::from_key(backend), Some(0), elapsed)
        };

        assert_eq!(at("claude", 3_599), PrefixCacheState::Warm);
        assert_eq!(at("claude", 3_600), PrefixCacheState::Cold);

        assert_eq!(at("codex", 1_799), PrefixCacheState::Warm);
        assert_eq!(at("codex", 1_800), PrefixCacheState::Cold);

        assert_eq!(at("agy", 7_199), PrefixCacheState::Warm);
        assert_eq!(at("agy", 7_200), PrefixCacheState::Cold);

        assert_eq!(
            at("openrouter", 10 * 24 * 60 * 60),
            PrefixCacheState::Unknown
        );

        assert_eq!(
            prefix_cache_state(ResumeBackend::Claude, None, 10 * 24 * 60 * 60),
            PrefixCacheState::Unknown
        );
    }

    #[test]
    fn an_account_change_reads_the_prefix_cold_inside_the_horizon() {
        let reading = prefix_cache_reading(ResumeBackend::Claude, Some(0), Some("a"), Some("b"), 5);
        assert_eq!(reading.state, PrefixCacheState::Cold);
        assert_eq!(reading.cold_cause, Some(ColdCause::AccountChanged));
        assert_eq!(
            decide_continue_action("claude", Some("sess"), Some("claude"), reading.state, false),
            ContinueAction::MaybeReseed
        );
        let codex = prefix_cache_reading(ResumeBackend::Codex, Some(0), Some("a"), Some("b"), 5);
        assert_eq!(codex.state, PrefixCacheState::Cold);
        let late =
            prefix_cache_reading(ResumeBackend::Claude, Some(0), Some("a"), Some("b"), 7_200);
        assert_eq!(late.cold_cause, Some(ColdCause::AccountChanged));
    }

    #[test]
    fn the_same_or_an_unknown_account_keeps_todays_reading() {
        for (last, launch) in [
            (Some("a"), Some("a")),
            (None, Some("b")),
            (Some("a"), None),
            (None, None),
        ] {
            for now in [5, 3_599, 3_600, 7_200] {
                let reading =
                    prefix_cache_reading(ResumeBackend::Claude, Some(0), last, launch, now);
                let today = prefix_cache_state(ResumeBackend::Claude, Some(0), now);
                assert_eq!(reading.state, today, "{last:?} -> {launch:?} at {now}");
                assert_eq!(
                    reading.cold_cause,
                    (today == PrefixCacheState::Cold).then_some(ColdCause::HorizonElapsed)
                );
            }
        }
        let none = prefix_cache_reading(ResumeBackend::Claude, None, Some("a"), Some("b"), 5);
        assert_eq!(none.state, PrefixCacheState::Unknown);
        assert_eq!(none.cold_cause, None);
    }

    #[test]
    fn a_cold_codex_prefix_reaches_the_pricing_decision() {
        assert_eq!(
            decide_continue_action(
                "codex",
                Some("thread-x"),
                Some("codex"),
                PrefixCacheState::Warm,
                false
            ),
            ContinueAction::Resume
        );
        assert_eq!(
            decide_continue_action(
                "codex",
                Some("thread-x"),
                Some("codex"),
                PrefixCacheState::Unknown,
                false
            ),
            ContinueAction::Resume,
            "an unmeasurable prefix must keep today's behaviour exactly"
        );
        assert_eq!(
            decide_continue_action(
                "codex",
                Some("thread-x"),
                Some("codex"),
                PrefixCacheState::Cold,
                false
            ),
            ContinueAction::MaybeReseed
        );
    }

    #[test]
    fn a_cold_rebuild_must_show_what_it_saves() {
        assert!(!cold_reseed_pays(20_000, 20_000));
        assert!(!cold_reseed_pays(20_000, 19_000));

        let prefix = 2 * COLD_RESEED_MIN_PREFIX_BYTES;
        assert!(cold_reseed_pays(prefix / 2, prefix));
        assert!(!cold_reseed_pays(prefix / 2 + 1, prefix));
    }

    #[test]
    fn a_cold_rebuild_needs_a_prefix_past_the_absolute_floor() {
        let floor = COLD_RESEED_MIN_PREFIX_BYTES;
        for prefix in [10_000, 92_000, floor - 1] {
            assert!(!cold_reseed_pays(1_000, prefix), "{prefix}");
            let ColdRebuild::Declined(kept) = price_cold_rebuild(1_000, prefix) else {
                panic!("a {prefix}-byte prefix is under the floor");
            };
            assert_eq!(kept.reseed_skipped, Some(RESEED_SKIPPED_PREFIX_BELOW_FLOOR));
            assert_eq!(kept.prefix_bytes, Some(prefix));
            assert_eq!(kept.candidate_seed_bytes, Some(1_000));
            assert_eq!(kept.threshold, None);
        }
        assert!(cold_reseed_pays(floor / 2, floor));
        assert!(matches!(
            price_cold_rebuild(floor / 2, floor),
            ColdRebuild::Pays(_)
        ));
        let ColdRebuild::Declined(kept) = price_cold_rebuild(9_000, 10_000) else {
            panic!("a seed over half the prefix is declined");
        };
        assert_eq!(
            kept.reseed_skipped,
            Some(RESEED_SKIPPED_INSUFFICIENT_SAVINGS)
        );
    }

    #[test]
    fn a_session_rebuilds_only_when_its_window_is_running_out() {
        assert!(!window_pressure_reached(Some((159_000, 200_000)), 0.8));
        assert!(
            !window_pressure_reached(Some((160_000, 1_000_000)), 0.8),
            "a 1M Claude session must not rotate at the old 200k threshold"
        );
        assert!(
            window_pressure_reached(Some((800_000, 1_000_000)), 0.8),
            "a 1M Claude session rotates at four fifths of its real window"
        );
        assert!(
            window_pressure_reached(Some((160_000, 200_000)), 0.8),
            "the threshold is inclusive: at four fifths of the window, give something up"
        );

        assert!(!window_pressure_reached(Some((120_000, 200_000)), 0.8));
        assert!(window_pressure_reached(Some((120_000, 200_000)), 0.6));
    }

    #[test]
    fn a_session_with_no_reading_is_left_alone() {
        assert!(!window_pressure_reached(None, 0.8));

        assert!(!window_pressure_reached(Some((500_000, 0)), 0.8));
    }

    #[test]
    fn codex_reply_with_thread_id_resumes_not_reseeds() {
        assert_eq!(
            decide_continue_action(
                "codex",
                Some("thread-existing"),
                None,
                PrefixCacheState::Warm,
                false
            ),
            ContinueAction::Resume
        );
    }

    #[test]
    fn matching_backend_without_native_handle_retries_startup() {
        assert_eq!(
            decide_continue_action("codex", None, Some("codex"), PrefixCacheState::Cold, false),
            ContinueAction::RetryStart
        );
    }

    #[test]
    fn a_launched_but_unconfirmed_session_rotates_instead_of_retrying() {
        for cache in [
            PrefixCacheState::Warm,
            PrefixCacheState::Cold,
            PrefixCacheState::Unknown,
        ] {
            assert_eq!(
                decide_continue_action("claude", None, Some("claude"), cache, true),
                ContinueAction::RotateUnconfirmedStart
            );
        }
        assert_eq!(
            decide_continue_action(
                "claude",
                None,
                Some("claude"),
                PrefixCacheState::Warm,
                false
            ),
            ContinueAction::RetryStart
        );
        assert_eq!(
            decide_continue_action("claude", None, Some("codex"), PrefixCacheState::Warm, true),
            ContinueAction::RotateToBackend("codex".to_string())
        );
        assert_eq!(
            decide_continue_action(
                "claude",
                Some("sess"),
                Some("claude"),
                PrefixCacheState::Warm,
                true
            ),
            ContinueAction::MaybeReseed
        );
    }

    #[test]
    fn cross_backend_model_change_rotates() {
        assert_eq!(
            decide_continue_action(
                "claude",
                Some("sess"),
                Some("codex"),
                PrefixCacheState::Warm,
                false
            ),
            ContinueAction::RotateToBackend("codex".to_string())
        );
        assert_eq!(
            decide_continue_action(
                "claude",
                Some("sess"),
                Some("codex"),
                PrefixCacheState::Cold,
                false
            ),
            ContinueAction::RotateToBackend("codex".to_string())
        );
    }

    #[test]
    fn native_resume_predicate_is_codex_with_handle_only() {
        assert!(prefers_native_resume(
            ResumeBackend::from_key("Codex"),
            true
        ));
        assert!(!prefers_native_resume(
            ResumeBackend::from_key("codex"),
            false
        ));
    }

    #[test]
    fn window_pressure_outranks_a_cold_prefix_in_the_reseed_step() {
        let full = Some((190_000, 200_000));
        let roomy = Some((20_000, 200_000));
        assert_eq!(
            reseed_step(full, 0.8, PrefixCacheState::Cold),
            ReseedStep::RebuildForWindow,
            "an obligation is asked before a choice"
        );
        assert_eq!(
            reseed_step(full, 0.8, PrefixCacheState::Warm),
            ReseedStep::RebuildForWindow
        );
        assert_eq!(
            reseed_step(roomy, 0.8, PrefixCacheState::Cold),
            ReseedStep::PriceColdRebuild
        );
        assert_eq!(
            reseed_step(None, 0.8, PrefixCacheState::Cold),
            ReseedStep::PriceColdRebuild
        );
        for state in [PrefixCacheState::Warm, PrefixCacheState::Unknown] {
            assert_eq!(reseed_step(roomy, 0.8, state), ReseedStep::Resume);
            assert_eq!(reseed_step(None, 0.8, state), ReseedStep::Resume);
        }
    }

    #[test]
    fn pricing_a_cold_rebuild_records_both_outcomes() {
        let prefix = 2 * COLD_RESEED_MIN_PREFIX_BYTES;
        let ColdRebuild::Pays(rebuilt) = price_cold_rebuild(prefix * 2 / 5, prefix) else {
            panic!("a seed under half the prefix pays");
        };
        assert_eq!(rebuilt, CacheDecision::rebuilt());
        assert_eq!(rebuilt.decision, "digest_reseed");
        assert_eq!(rebuilt.cache_state, "cold");
        assert_eq!(rebuilt.reseed_skipped, None);
        assert_eq!(rebuilt.prefix_bytes, None);

        let ColdRebuild::Declined(kept) = price_cold_rebuild(prefix * 3 / 5, prefix) else {
            panic!("a seed over half the prefix is declined");
        };
        assert_eq!(kept.decision, "native_resume");
        assert_eq!(kept.cache_state, "cold");
        assert_eq!(
            kept.reseed_skipped,
            Some(RESEED_SKIPPED_INSUFFICIENT_SAVINGS)
        );
        assert_eq!(kept.prefix_bytes, Some(prefix));
        assert_eq!(kept.candidate_seed_bytes, Some(prefix * 3 / 5));
        assert_eq!(kept.threshold, Some(COLD_RESEED_MIN_SAVINGS_RATIO));
    }
}
