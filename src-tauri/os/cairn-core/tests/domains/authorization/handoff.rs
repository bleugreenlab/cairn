mod withdrawal_cause_tests {
    use cairn_core::internal::authorization::handoff::{withdrawn_cause, withdrawn_response_json};
    use cairn_core_base::handoff::WithdrawalCause;

    #[test]
    fn withdrawal_causes_round_trip_including_stored_handoff_values() {
        for (stored, cause) in [
            ("batch_cancelled", WithdrawalCause::BatchCancelled),
            (
                "executor_link_dropped",
                WithdrawalCause::ExecutorLinkDropped,
            ),
            ("batch_settled", WithdrawalCause::BatchSettled),
            ("context_dropped", WithdrawalCause::ContextDropped),
            ("operator_compact", WithdrawalCause::OperatorCompact),
            ("operator_stop", WithdrawalCause::OperatorStop),
            ("provider_change", WithdrawalCause::ProviderChange),
            ("superseded", WithdrawalCause::Superseded),
            ("retracted", WithdrawalCause::Retracted),
            ("inline_deadline", WithdrawalCause::InlineDeadline),
        ] {
            let row = format!(r#"{{"withdrawn":{{"cause":"{stored}"}}}}"#);
            assert_eq!(withdrawn_cause(Some(&row)), Some(cause));
            assert_eq!(
                withdrawn_cause(Some(&withdrawn_response_json(cause))),
                Some(cause)
            );
        }
    }
}
