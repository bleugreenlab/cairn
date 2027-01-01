use cairn_core::internal::orchestrator::lifecycle::watchdog_notice::testing::{
    reason_in_words, RUNNER_OUTAGE_RECOVERY,
};

#[test]
fn every_give_up_reason_reads_as_words() {
    for reason in [
        "provider_silence_recovery_budget_exhausted",
        "provider_silence_recovery_reservation_failed",
        "provider_silence_successor_failed",
        "post_tool_interrupt_successor_failed",
        "post_tool_interrupt_settlement_pending",
        "provider_silence_terminalization_failed",
        RUNNER_OUTAGE_RECOVERY,
        "watchdog_target_validation_failed",
    ] {
        let words = reason_in_words(reason, None);
        assert!(
            !words.contains('`') && !words.contains('_'),
            "{reason}: {words}"
        );
    }
}
