use cairn_core::internal::backends::CompletionOutcome;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::responses::test_completion::{self, complete};
use cairn_core::responses::*;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use serde_json::json;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

async fn test_orchestrator() -> Orchestrator {
    let temp = tempfile::tempdir().unwrap().keep();
    let local = LocalDb::open_migrated_for_test(temp.join("responses.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(temp.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        temp.join("config"),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    orch
}

fn definition() -> ResponseDefinition {
    parse_definition("---\nname: Test\ndescription: test response\nvariables:\n  - name: required\n    required: true\n  - name: optional\n    default: fallback\noutput: text\n---\n{{required}} / {{ optional }}").unwrap()
}

#[tokio::test]
async fn draft_completion_uses_declared_request_without_persisting_history() {
    let orch = test_orchestrator().await;
    let captured = Arc::new(Mutex::new(None));
    let captured_for_backend = captured.clone();
    let definition = parse_definition(
            "---\nname: Draft\ndescription: draft response\nmodels: [openrouter/test-model]\ntimeout: 7s\nvariables:\n  - name: subject\n    required: true\noutput:\n  type: object\n  required: [answer]\n  properties:\n    answer: { type: string }\n---\nDraft {{subject}}",
        )
        .unwrap();

    let attempt = complete(
        &orch,
        &definition,
        &json!({"subject": "reply"}),
        None,
        None,
        Arc::new(move |backend, request, _orch| {
            *captured_for_backend.lock().unwrap() = Some((backend, request));
            Ok(CompletionOutcome {
                text: r#"{"answer":"done"}"#.into(),
                reasoning: None,
                parsed: None,
                model: "test-model".into(),
                usage: Default::default(),
                latency_ms: 3,
                account_id: Some("acct-journal".into()),
                segment_stats: None,
            })
        }),
    )
    .await
    .unwrap();

    assert!(
        attempt.released.is_none(),
        "an answered caller detaches nothing"
    );
    let outcome = attempt.result.unwrap();
    assert_eq!(outcome.text, r#"{"answer":"done"}"#);
    assert_eq!(outcome.parsed, Some(json!({"answer": "done"})));
    let (backend, request) = captured.lock().unwrap().take().unwrap();
    assert_eq!(backend, "openrouter");
    assert_eq!(request.model, "test-model");
    assert_eq!(request.timeout, Duration::from_secs(7));
    assert_eq!(request.messages.last().unwrap().content, "Draft reply");
    assert_eq!(
        request.output_schema,
        Some(json!({
            "type": "object",
            "required": ["answer"],
            "properties": {"answer": {"type": "string"}}
        }))
    );

    assert!(cairn_core_base::storage::list_response_invocations(
        &orch.db.local,
        "workspace",
        "draft",
        10,
    )
    .await
    .unwrap()
    .is_empty());
    assert!(
        cairn_core_base::storage::list_route_firings(&orch.db.local, "workspace", "draft", 10,)
            .await
            .unwrap()
            .is_empty()
    );
}

fn pinned(timeout_secs: u64) -> ResponseDefinition {
    parse_definition(&format!(
            "---\nname: Pinned\ndescription: pinned response\nmodels: [openrouter/test-model]\ntimeout: {timeout_secs}s\n---\nAnswer"
        ))
        .unwrap()
}

#[tokio::test]
async fn an_interruption_ends_the_attempt_with_its_cause() {
    let orch = test_orchestrator().await;
    let bound = InvocationBound {
        limit: Duration::from_secs(600),
        cap: None,
    };
    let (interrupter, interrupt) = interruption();
    let (definition, args) = (pinned(300), json!({}));
    let (attempt, ()) = tokio::join!(
        complete(
            &orch,
            &definition,
            &args,
            Some(&bound),
            Some(&interrupt),
            Arc::new(|_, _, _| {
                std::thread::sleep(Duration::from_secs(2));
                Err(ResponseError::Timeout.into())
            }),
        ),
        async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            interrupter.interrupt(Interruption::Cancelled("stopped".into()));
            interrupter.interrupt(Interruption::Cancelled("second".into()));
        }
    );
    let attempt = attempt.unwrap();
    assert_eq!(
        attempt.result,
        Err(ResponseError::Cancelled("stopped".into()).into()),
        "the first interruption is the one journaled"
    );
    assert_eq!(attempt.released, Some("cancelled"));

    let (interrupter, interrupt) = interruption();
    interrupter.interrupt(Interruption::Capped {
        limit: Duration::from_secs(120),
        name: "host-item cap",
        why: "Why.",
    });
    let capped = complete(
        &orch,
        &pinned(300),
        &json!({}),
        Some(&bound),
        Some(&interrupt),
        Arc::new(|_, _, _| panic!("an interrupted call starts no request")),
    )
    .await
    .unwrap();
    assert!(
        capped.released.is_none(),
        "no request was started to detach"
    );
    capped.result.unwrap_err();
}

#[tokio::test]
async fn a_provider_timeout_is_attributed_to_whichever_bound_set_it() {
    let orch = test_orchestrator().await;
    let bound = InvocationBound {
        limit: Duration::from_secs(60),
        cap: None,
    };
    let timed_out: CompletionExecutor = Arc::new(|_, _, _| {
        Err(AttemptFailure {
            error: ResponseError::Timeout,
            account_id: Some("acct-timeout".into()),
        })
    });

    let shortened = complete(
        &orch,
        &pinned(300),
        &json!({}),
        Some(&bound),
        None,
        timed_out.clone(),
    )
    .await
    .unwrap();
    assert!(
        matches!(
            &shortened.result,
            Err(AttemptFailure {
                error: ResponseError::OutlivedBound { .. },
                account_id: Some(account),
            }) if account == "acct-timeout"
        ),
        "renamed for the bound, the timeout keeps the account it ran on: {:?}",
        shortened.result
    );

    let declared = complete(
        &orch,
        &pinned(15),
        &json!({}),
        Some(&bound),
        None,
        timed_out,
    )
    .await
    .unwrap();
    assert_eq!(
        declared.result,
        Err(AttemptFailure {
            error: ResponseError::Timeout,
            account_id: Some("acct-timeout".into()),
        })
    );
}

#[tokio::test]
async fn an_unselectable_allotment_is_a_journalable_refusal() {
    let orch = test_orchestrator().await;
    let mut definition = definition();
    definition.models = Some(vec![cairn_config::allotment::AllotmentEntry::parse(
        "ghost/sm",
    )
    .unwrap()]);
    let attempt = complete(
        &orch,
        &definition,
        &json!({"required": "value"}),
        None,
        None,
        Arc::new(|_, _, _| panic!("an unselected allotment must not reach a backend")),
    )
    .await
    .expect("a refusal is an attempt, so invoke journals it");
    assert_eq!(attempt.rendered, "value / fallback");
    assert_eq!(attempt.model.as_str(), "ghost/sm");
    assert_eq!(attempt.backend, "ghost");
}

#[tokio::test]
async fn a_failed_invocation_journals_the_account_it_ran_on() {
    const TERMS: &str = "API Error: 400 We've updated our Consumer Terms and Privacy Policy.";
    let orch = test_orchestrator().await;
    let responses = orch.config_dir.join("responses");
    std::fs::create_dir_all(&responses).unwrap();
    std::fs::write(
            responses.join("refused.md"),
            "---\nname: Refused\ndescription: refused\nmodels: [openrouter/test-model]\ntimeout: 30s\n---\nAnswer",
        )
        .unwrap();
    std::fs::write(
        responses.join("unserved.md"),
        "---\nname: Unserved\ndescription: unserved\nmodels: [ghost/sm]\ntimeout: 30s\n---\nAnswer",
    )
    .unwrap();
    test_completion::install(
        &orch.config_dir,
        Arc::new(|_, _, _| {
            Err(AttemptFailure {
                error: ResponseError::Upstream(TERMS.into()),
                account_id: Some("acct-journal".into()),
            })
        }),
    );
    let caller = || ResponseCaller::Internal {
        label: "test".into(),
    };
    let journaled = |id: &'static str| {
        let orch = orch.clone();
        async move {
            let mut rows = cairn_core_base::storage::list_response_invocations(
                &orch.db.local,
                "workspace",
                id,
                10,
            )
            .await
            .unwrap();
            assert_eq!(rows.len(), 1, "{id}");
            rows.remove(0)
        }
    };

    let refused = invoke(&orch, "refused", &json!({}), caller(), None, None).await;
    assert_eq!(refused, Err(ResponseError::Upstream(TERMS.into())));
    let row = journaled("refused").await;
    assert_eq!(row.status, "failed");
    assert_eq!(row.account_id.as_deref(), Some("acct-journal"));
    assert!(
        row.error
            .as_deref()
            .is_some_and(|error| error.contains(TERMS)),
        "{:?}",
        row.error
    );

    let unserved = invoke(&orch, "unserved", &json!({}), caller(), None, None).await;
    assert!(
        matches!(unserved, Err(ResponseError::BackendUnavailable(_))),
        "{unserved:?}"
    );
    let row = journaled("unserved").await;
    assert_eq!(row.status, "failed");
    assert_eq!(row.account_id, None, "no account was ever chosen");
}

#[tokio::test]
async fn a_retry_fails_on_the_account_it_ran_on() {
    let orch = test_orchestrator().await;
    let definition = parse_definition(
            "---\nname: Retry\ndescription: retry\nmodels: [openrouter/test-model]\ntimeout: 30s\noutput:\n  type: object\n  required: [answer]\n  properties:\n    answer: { type: string }\n---\nAnswer",
        )
        .unwrap();
    let off_contract = |account: &str| CompletionOutcome {
        text: "not json".into(),
        reasoning: None,
        parsed: None,
        model: "test-model".into(),
        usage: Default::default(),
        latency_ms: 1,
        account_id: Some(account.into()),
        segment_stats: None,
    };
    let args = json!({});
    let run = |second: Result<CompletionOutcome, AttemptFailure>| {
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let second = Mutex::new(Some(second));
        complete(
            &orch,
            &definition,
            &args,
            None,
            None,
            Arc::new(move |_, _, _| {
                match calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                    0 => Ok(off_contract("acct-first")),
                    _ => second.lock().unwrap().take().expect("two attempts at most"),
                }
            }),
        )
    };

    let refused = run(Err(AttemptFailure {
        error: ResponseError::Upstream("refused".into()),
        account_id: Some("acct-retry".into()),
    }))
    .await
    .unwrap();
    assert_eq!(
        refused.result,
        Err(AttemptFailure {
            error: ResponseError::Upstream("refused".into()),
            account_id: Some("acct-retry".into()),
        })
    );

    let violated = run(Ok(off_contract("acct-retry"))).await.unwrap();
    assert!(
        matches!(
            &violated.result,
            Err(AttemptFailure {
                error: ResponseError::ContractViolation(_),
                account_id: Some(account),
            }) if account == "acct-retry"
        ),
        "an off-contract answer is charged to the account that gave it: {:?}",
        violated.result
    );
}
