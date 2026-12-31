use cairn_core::execution::jobs::replacement::ReplacementContinuation;
use cairn_core::messages::replacement::*;

#[test]
fn only_authored_text_is_replaced_and_structured_fields_survive() {
    let source = r#"{"text":"**typo** [reference](cairn://p/p/1)","generated":"![x](cairn://p/p/1/images/1)","attachmentUris":["cairn://p/p/1/images/1"]}"#;
    assert_eq!(
        editable_text(source).as_deref(),
        Some("**typo** [reference](cairn://p/p/1)")
    );
    let replaced: serde_json::Value =
        serde_json::from_str(&replacement_payload(source, "fixed").unwrap()).unwrap();
    assert_eq!(
        replaced,
        serde_json::json!({"text":"fixed","generated":"![x](cairn://p/p/1/images/1)","attachmentUris":["cairn://p/p/1/images/1"]})
    );
    for uneditable in [
        r#"{"body":"x"}"#,
        r#"{"text":3}"#,
        r#"{"text":"legacy"}"#,
        "plain",
    ] {
        assert!(editable_text(uneditable).is_none());
        assert!(replacement_payload(uneditable, "fixed").is_none());
    }
}

#[test]
fn a_rewind_whose_conversation_is_gone_replaces_cold_with_the_seed() {
    let decide = |prepared| native_or_cold(prepared, "thread-s", "SEED".into(), 7);
    let refused = |error: &str| Err(Failure::Code("native_preparation_failed", error.into()));

    assert!(matches!(
        decide(Ok("thread-s".into())),
        Ok(ReplacementContinuation::Native { conversation_id, fallback_seed, prepared_boot: 7 })
            if conversation_id == "thread-s" && fallback_seed == "SEED"
    ));
    for gone in [
        "thread not found: thread-s",
        "no rollout found for thread id thread-s",
    ] {
        let Ok(cold @ ReplacementContinuation::Cold { .. }) = decide(refused(gone)) else {
            panic!("{gone} must replace cold");
        };
        let (start, seed) = cold.launch_start("successor", true);
        assert!(matches!(start, cairn_core::SessionStart::New { .. }));
        assert_eq!(seed.as_deref(), Some("SEED"));
    }
    let elsewhere = cairn_models::session::codex::thread::apply_thread_revert(
        &cairn_models::codex::app_server::AppServerClient::for_test_scripted(
            vec![Err("the transport closed".into())],
            Default::default(),
        ),
        "thread-s",
        "turn-b",
        "/cairn/agent-start/empty",
    )
    .unwrap_err();
    assert!(matches!(
        decide(refused(&elsewhere)),
        Ok(ReplacementContinuation::Cold { reason, seed })
            if reason == RECORDED_IN_ANOTHER_FOLDER && seed == "SEED"
    ));
    for other in [
        "thread not found: another-thread",
        "the app-server did not answer",
    ] {
        assert!(
            matches!(
                decide(refused(other)),
                Err(Failure::Code("native_preparation_failed", _))
            ),
            "{other}"
        );
    }
}
