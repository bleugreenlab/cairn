mod tests {
    use cairn_common::read::{RunBatchEnvelope, RunItemEnd};
    use cairn_core::internal::callback::calls::*;
    use cairn_db::storage::tool_calls::{self, CallStatus, Caller, ItemOutcome, NewCall, Verb};
    use serde_json::json;
    use ItemOutcome::*;

    fn write(report: serde_json::Value) -> Settlement {
        outcome_of(Verb::Write, &report.to_string()).unwrap()
    }

    fn change(index: usize) -> serde_json::Value {
        json!({"index": index, "target": "t", "mode": "append", "kind": "resource", "summary": "", "error": ""})
    }

    #[test]
    fn a_write_report_says_what_each_item_did() {
        let mut unconfirmed = change(3);
        unconfirmed["state"] = json!("unconfirmed");
        unconfirmed["note"] = json!("");
        assert_eq!(
            write(json!({
                "applied": [change(0)], "failures": [change(1)], "unsettled": [unconfirmed]
            })),
            (
                CallStatus::Partial,
                vec![Applied, Failed, NotStarted, Unconfirmed]
            )
        );
        assert_eq!(
            write(json!({"applied": [change(0)], "preview": true})),
            (CallStatus::Succeeded, vec![Succeeded]),
            "a preview applies nothing"
        );
        assert_eq!(
            outcome_of(Verb::Write, "Unsupported mode").unwrap(),
            (CallStatus::Refused, vec![])
        );
    }

    #[tokio::test]
    async fn an_interrupted_write_records_what_its_notice_established() {
        let db = cairn_core_base::storage::migrated_test_db("interrupted-calls.db").await;
        let report = format!(
            "Cairn restarted. Items under applied took effect.\n{}\n\nSend the rest.",
            json!({"applied": [change(0)], "failures": [change(1)]})
        );
        for (id, text, had_no_effect, expected) in [
            ("partial", report.as_str(), false, vec![Applied, Failed]),
            (
                "none",
                "None of its items ran.",
                true,
                vec![NotStarted, NotStarted],
            ),
            (
                "unknown",
                "It may have been committed.",
                false,
                vec![Unconfirmed, Unconfirmed],
            ),
        ] {
            tool_calls::open(
                &db,
                &NewCall {
                    id: id.into(),
                    job_id: "j".into(),
                    run_id: "r".into(),
                    tool_use_id: Some(id.into()),
                    verb: Verb::Write,
                    payload: Some(json!({"changes": [{}, {}]})),
                    source_uri: None,
                    caller: Caller::Model,
                    parent_number: None,
                    received_ms: 1,
                },
            )
            .await
            .unwrap();
            settle_interrupted(&db, "r", id, text, had_no_effect).await;
            let call = tool_calls::by_tool_use(&db, "r", id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (call.status, call.items),
                (CallStatus::Interrupted, expected),
                "{id}"
            );
        }
    }

    #[tokio::test]
    async fn a_suspended_write_settles_only_when_its_answer_arrives() {
        let parked = |text: &str| {
            json!({"applied": [change(0)], "failures": [change(1)], "blocking": {"text": text}})
                .to_string()
        };
        for text in [
            testing::PROMPT_SUSPENDED_MARKER,
            testing::REQUEST_WAIT_SUSPENDED_MARKER,
            cairn_core::execution::gates::resume_gate::RESUME_GATE_SUSPENDED_MARKER,
            "Delegated task 'a' suspended; the parent run will resume from the real child result(s).",
            "2 delegated tasks suspended; the run will resume from the real child result(s).",
        ] {
            assert!(is_suspended_write(&parked(text)), "{text}");
        }
        for summary in ["Delegated task 'Inspect'", "2 delegated tasks"] {
            let note = "Adjusted: agent 'Build' now runs as 'agent'.";
            let handoff = format!(
                "{note}\n{summary} suspended; the run will resume from the real child result(s)."
            );
            assert!(is_suspended_write(&parked(&handoff)));
        }
        assert!(!is_suspended_write(&parked("Blue")));
        assert!(!is_suspended_write(
            &json!({"applied": [change(0)]}).to_string()
        ));

        let db = cairn_core_base::storage::migrated_test_db("suspended-writes.db").await;
        let both = parked("Blue");
        for (id, noted, answer, is_error, expected) in [
            (
                "denied",
                vec![Applied],
                "declined",
                true,
                CallStatus::Failed,
            ),
            ("done", vec![Applied], "done", false, CallStatus::Succeeded),
            (
                "answered",
                vec![Applied, Failed],
                both.as_str(),
                false,
                CallStatus::Partial,
            ),
        ] {
            let call = NewCall {
                id: id.into(),
                job_id: "j".into(),
                run_id: "r".into(),
                tool_use_id: Some(id.into()),
                verb: Verb::Write,
                payload: Some(json!({"changes": [{}, {}]})),
                source_uri: None,
                caller: Caller::Model,
                parent_number: None,
                received_ms: 1,
            };
            tool_calls::open(&db, &call).await.unwrap();
            tool_calls::note_items(&db, id, &noted).await.unwrap();
            let stored = || async {
                let call = tool_calls::by_tool_use(&db, "r", id)
                    .await
                    .unwrap()
                    .unwrap();
                (call.status, call.items)
            };
            assert_eq!(stored().await, (CallStatus::Open, noted.clone()), "{id}");
            assert!(settle_resumed(&db, "r", id, answer, is_error)
                .await
                .unwrap()
                .starts_with("Call cairn:~/calls/"));
            assert_eq!(stored().await, (expected, noted), "{id}");
        }
    }

    #[test]
    fn a_suspended_run_stays_open_and_a_settled_one_reports_its_items() {
        let run = |envelope: RunBatchEnvelope| {
            outcome_of(Verb::Run, &serde_json::to_string(&envelope).unwrap())
        };
        let suspended = RunBatchEnvelope::text(
            cairn_core::runs::batches::settlement::RUN_BATCH_SUSPENDED_MARKER.to_string(),
        );
        assert_eq!(run(suspended), None);
        let mut settled = RunBatchEnvelope::text("out".into());
        settled.items = vec![
            cairn_common::read::RunItemStatus {
                exit_code: Some(0),
                ended: RunItemEnd::Exited,
                succeeded: true,
            },
            cairn_common::read::RunItemStatus::failed(RunItemEnd::TimedOut),
            cairn_common::read::RunItemStatus::failed(RunItemEnd::NotRun),
        ];
        assert_eq!(
            run(settled),
            Some((CallStatus::Partial, vec![Succeeded, Failed, NotStarted]))
        );
    }
}
