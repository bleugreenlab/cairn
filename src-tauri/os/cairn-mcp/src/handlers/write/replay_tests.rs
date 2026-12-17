use cairn_core::internal::callback::write_replay::testing::*;
use cairn_core::internal::callback::write_replay::*;

#[tokio::test]
async fn available_transcript_wins_once_and_logs_mismatch_with_one_ledger_row() {
    const REPLAY: &str = "cairn_core::callback::write_replay";
    cairn_core::log_capture::capture_log(REPLAY);
    let (orch, _dir) = identity_orch().await;
    let request = identity_request(Some("carried"));
    identity_event(&orch, &request, "transcript").await;
    scope_delivery(async {
        let first = invoking_write_call(&orch, &request).await.unwrap().unwrap();
        assert_eq!((first.run_id(), first.tool_use_id()), ("r", "transcript"));
        assert_eq!(
            record_report(&orch.db.local, &first, &report("saved")).await,
            LedgerClaim::Claimed
        );
        orch.db
            .local
            .execute("DELETE FROM events WHERE run_id='r'", ())
            .await
            .unwrap();
        let again = invoking_write_call(&orch, &request).await.unwrap().unwrap();
        assert_eq!(again.tool_use_id(), "transcript");
        crate::handlers::write::fit_report_to_delivery(&orch, &request, report("saved"), 1).await;
        assert!(stored(&orch.db.local, &key("r", "carried")).await.is_none());
    })
    .await;
    let mismatches = cairn_core::log_capture::captured_log(REPLAY)
        .into_iter()
        .filter(|line| {
            line.contains("write identity mismatch for run r")
                && line.contains("carried tool_use_id carried ")
                && line.contains("transcript")
        })
        .count();
    assert_eq!(mismatches, 1);
}

#[tokio::test]
async fn carried_identity_has_no_retry_wait_and_late_event_cannot_change_it() {
    let (orch, _dir) = identity_orch().await;
    let request = identity_request(Some("native-or-carried"));
    tokio::time::pause();
    scope_delivery(async {
        let start = tokio::time::Instant::now();
        scope_write(async {
            let call = invoking_write_call(&orch, &request).await.unwrap().unwrap();
            assert_eq!(call.tool_use_id(), "native-or-carried");
            assert_eq!(
                tokio::time::Instant::now() - start,
                std::time::Duration::ZERO
            );
            assert_eq!(
                record_report(&orch.db.local, &call, &report("saved")).await,
                LedgerClaim::Claimed
            );
        })
        .await;
        identity_event(&orch, &request, "late-transcript").await;
        assert_eq!(
            invoking_write_call(&orch, &request)
                .await
                .unwrap()
                .unwrap()
                .tool_use_id(),
            "native-or-carried"
        );
        crate::handlers::write::fit_report_to_delivery(&orch, &request, report("saved"), 1).await;
        assert!(stored(&orch.db.local, &key("r", "late-transcript"))
            .await
            .is_none());
        scope_write(async {
            scope_write(async {
                assert_eq!(
                    invoking_write_call(&orch, &request)
                        .await
                        .unwrap()
                        .unwrap()
                        .tool_use_id(),
                    "late-transcript"
                );
            })
            .await;
            assert_eq!(
                invoking_write_call(&orch, &request)
                    .await
                    .unwrap()
                    .unwrap()
                    .tool_use_id(),
                "native-or-carried"
            );
        })
        .await;
    })
    .await;
}

#[tokio::test]
async fn an_unreadable_answered_ids_read_never_adopts_an_earlier_calls_id() {
    let (orch, _dir) = identity_orch().await;
    let request = identity_request(Some("new-call"));
    identity_event(&orch, &request, "earlier").await;
    orch.db.local.execute(
        "INSERT INTO events (id,run_id,turn_id,event_type,data,timestamp,sequence,created_at) VALUES ('answer','r','turn','tool_result','{\"toolUseId\":\"earlier\"}',2,2,2)",
        (),
    ).await.unwrap();
    let resolved = scope_delivery(invoking_write_call(&orch, &request)).await;
    assert_eq!(resolved.unwrap().unwrap().tool_use_id(), "new-call");

    orch.db
        .local
        .execute(
            "ALTER TABLE agent_waits RENAME TO unavailable_agent_waits",
            (),
        )
        .await
        .unwrap();
    let unavailable = scope_delivery(invoking_write_call(&orch, &request))
        .await
        .expect_err("an unreadable answered-ids set must not resolve an identity");
    let answer = scope_delivery(crate::handlers::write::handle_write(&orch, &request)).await;
    assert_eq!(refusal_of(&answer), unavailable.message());
    for id in ["earlier", "new-call"] {
        assert!(stored(&orch.db.local, &key("r", id)).await.is_none());
    }
}

#[tokio::test]
async fn a_homeless_run_ignores_its_carried_id_and_records_no_row() {
    let (orch, _dir) = identity_orch().await;
    let request = identity_request(Some("carried"));
    let set_home = |agent: &'static str, segment: Option<&'static str>| {
        let db = orch.db.local.clone();
        async move {
            db.execute(
                "UPDATE jobs SET agent_config_id=?1, uri_segment=?2 WHERE id='j'",
                cairn_db::turso::params![agent, segment],
            )
            .await
            .unwrap();
        }
    };
    set_home("service", None).await;
    let resolved = scope_delivery(invoking_write_call(&orch, &request)).await;
    assert_eq!(
        resolved.map(|call| call.map(|call| call.tool_use_id().to_owned())),
        Ok(None),
        "a homeless run's carried id must be ignored, not refused"
    );
    scope_delivery(crate::handlers::write::fit_report_to_delivery(
        &orch,
        &request,
        report("saved"),
        1,
    ))
    .await;
    assert!(stored(&orch.db.local, &key("r", "carried")).await.is_none());

    set_home("thread", Some("thread")).await;
    let call = scope_delivery(invoking_write_call(&orch, &request))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(call.tool_use_id(), "carried");
    assert!(call.has_input_digest_for_test());
}

#[tokio::test]
async fn a_failed_home_read_refuses_retryably_before_any_row() {
    let (orch, _dir) = identity_orch().await;
    let request = identity_request(Some("carried"));
    let db = orch.db.local.clone();
    db.execute("ALTER TABLE threads RENAME TO unavailable_threads", ())
        .await
        .unwrap();
    let unavailable = scope_delivery(invoking_write_call(&orch, &request))
        .await
        .expect_err("an unreadable home must not resolve an identity");
    assert!(unavailable.to_string().contains("home"), "{unavailable:?}");
    let message = unavailable.message();
    assert!(!message.contains("different input"), "{message}");
    assert!(
        message.contains(
            "Nothing was applied by this delivery; sending the same write again is safe."
        ),
        "{message}"
    );
    let answer = scope_delivery(crate::handlers::write::handle_write(&orch, &request)).await;
    assert_eq!(refusal_of(&answer), message);
    assert!(stored(&orch.db.local, &key("r", "carried")).await.is_none());

    db.execute("ALTER TABLE unavailable_threads RENAME TO threads", ())
        .await
        .unwrap();
    let call = scope_delivery(invoking_write_call(&orch, &request))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(call.tool_use_id(), "carried");
    assert!(call.has_input_digest_for_test());
}
