use cairn_core::internal::callback::types::{ChangePayload, McpCallbackRequest};
use cairn_core::internal::callback::write_replay::testing::*;
use cairn_core::internal::callback::write_replay::*;
use cairn_core::runs::tool_use_correlation::Claim;
use cairn_core_base::storage::{LocalDb, RowExt};
use serde_json::json;

#[tokio::test]
async fn missing_metadata_keeps_transcript_retry() {
    let (orch, _dir) = identity_orch().await;
    crate::common::unit_test_defaults(&orch);
    let request = identity_request(None);
    let insert = async {
        tokio::time::sleep(std::time::Duration::from_millis(75)).await;
        identity_event(&orch, &request, "fallback").await;
    };
    let resolve = scope_delivery(invoking_write_call(&orch, &request));
    let (call, ()) = tokio::join!(resolve, insert);
    assert_eq!(call.unwrap().unwrap().id(), "fallback");
}

#[tokio::test]
async fn sibling_writes_and_unidentified_deliveries_keep_separate_choices() {
    let (orch, _dir) = identity_orch().await;
    crate::common::unit_test_defaults(&orch);
    for id in ["first", "second"] {
        let request = identity_request(Some(id));
        scope_write(async {
            assert_eq!(
                invoking_write_call(&orch, &request)
                    .await
                    .unwrap()
                    .unwrap()
                    .id(),
                id
            );
        })
        .await;
    }
    tokio::time::pause();
    let request = identity_request(None);
    scope_delivery(async {
        scope_write(async {
            assert!(invoking_write_call(&orch, &request)
                .await
                .unwrap()
                .is_none());
        })
        .await;
        identity_event(&orch, &request, "too-late").await;
        assert!(invoking_write_call(&orch, &request)
            .await
            .unwrap()
            .is_none());
    })
    .await;
    scope_write(async {
        assert_eq!(
            invoking_write_call(&orch, &request)
                .await
                .unwrap()
                .unwrap()
                .id(),
            "too-late"
        );
    })
    .await;
}

fn file_edit() -> serde_json::Value {
    json!({
        "target": "file:src/lib.rs",
        "mode": "patch",
        "payload": { "old_string": "anchor", "new_string": "inserted\nanchor" }
    })
}

const HOME_URI: &str = "cairn://p/cairn/3264/1/builder";

#[test]
fn a_resolved_resource_target_does_not_change_a_batchs_identity() {
    let as_the_model_wrote_it = json!({
        "changes": [file_edit(), {
            "target": "cairn:~/todos",
            "mode": "patch",
            "payload": { "updates": [] }
        }],
        "commit_msg": "insert before the anchor"
    });
    let as_the_host_received_it = json!({
        "changes": [file_edit(), {
            "target": "cairn://p/cairn/3264/1/builder/todos",
            "mode": "patch",
            "payload": { "updates": [] }
        }],
        "commit_msg": "insert before the anchor"
    });
    assert_eq!(
        change_identity(&as_the_model_wrote_it, HOME_URI),
        change_identity(&as_the_host_received_it, HOME_URI)
    );
    assert!(change_identity(&as_the_model_wrote_it, HOME_URI).is_some());
    for (written, resolved) in [
        ("cairn:~?status=active", format!("{HOME_URI}?status=active")),
        (
            "cairn:@?status=active",
            "cairn://p/cairn?status=active".to_string(),
        ),
    ] {
        let mut model = as_the_model_wrote_it.clone();
        let mut host = as_the_host_received_it.clone();
        model["changes"][1]["target"] = json!(written);
        host["changes"][1]["target"] = json!(resolved);
        assert_eq!(
            change_identity(&model, HOME_URI),
            change_identity(&host, HOME_URI)
        );
    }
}

#[test]
fn batches_that_edit_differently_have_different_identities() {
    let base = json!({ "changes": [file_edit()], "commit_msg": "one" });
    let other_file = json!({
        "changes": [{
            "target": "file:src/other.rs",
            "mode": "patch",
            "payload": { "old_string": "anchor", "new_string": "inserted\nanchor" }
        }],
        "commit_msg": "one"
    });
    let other_message = json!({ "changes": [file_edit()], "commit_msg": "two" });

    assert_ne!(
        change_identity(&base, HOME_URI),
        change_identity(&other_file, HOME_URI)
    );
    assert_ne!(
        change_identity(&base, HOME_URI),
        change_identity(&other_message, HOME_URI)
    );
}

#[test]
fn resource_only_batches_have_distinct_identities() {
    let payload = json!({
        "changes": [{
            "target": "cairn://p/cairn/3264",
            "mode": "append",
            "payload": { "content": "a comment" }
        }]
    });
    let other = json!({
        "changes": [{
            "target": "cairn://p/cairn/3264",
            "mode": "append",
            "payload": { "content": "a different comment" }
        }]
    });
    assert!(change_identity(&payload, HOME_URI).is_some());
    assert_ne!(
        change_identity(&payload, HOME_URI),
        change_identity(&other, HOME_URI)
    );
}

#[test]
fn only_a_matching_write_invocation_is_this_deliverys_call() {
    let payload = json!({ "changes": [file_edit()], "commit_msg": "one" });
    let expected = change_identity(&payload, HOME_URI).unwrap();

    assert!(is_this_writes_call(
        "mcp__cairn__write",
        &payload,
        &expected,
        HOME_URI
    ));
    let mut agy_input = payload.clone();
    agy_input["toolSummary"] = json!("Apply the edit");
    let event = json!({"toolUses":[{
        "id":"agy-write", "name":"mcp__cairn__write", "input":agy_input
    }]})
    .to_string();
    assert_eq!(
        cairn_core::runs::tool_use_correlation::claim_from_events(
            &[event],
            &std::collections::HashSet::new(),
            |name, input| is_this_writes_call(name, input, &expected, HOME_URI),
        ),
        Claim::One("agy-write".into())
    );
    assert!(!is_this_writes_call("run", &payload, &expected, HOME_URI));
    assert!(!is_this_writes_call(
        "write",
        &json!({ "changes": [file_edit()], "commit_msg": "two" }),
        &expected,
        HOME_URI
    ));
}

#[test]
fn a_replayed_report_is_marked_and_otherwise_unchanged() {
    let recorded = json!({
        "applied": [{ "index": 0, "target": "file:src/lib.rs", "mode": "patch",
                      "kind": "file", "summary": "~file:src/lib.rs" }],
        "commit": { "status": "committed", "sha": "abc123", "pr_number": null, "message": null }
    })
    .to_string();

    let marked: serde_json::Value = serde_json::from_str(&mark_as_replay(&recorded)).unwrap();
    assert!(marked["replayed"].is_string());
    assert_eq!(marked["commit"]["sha"], "abc123");
    assert_eq!(marked["applied"].as_array().unwrap().len(), 1);
}

#[test]
fn an_unmarkable_report_is_returned_verbatim() {
    assert_eq!(mark_as_replay("not json"), "not json");
    assert_eq!(mark_as_replay("[1,2,3]"), "[1,2,3]");
}

async fn ledger_db(name: &str) -> (LocalDb, WriteCall) {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute(
        "INSERT INTO runs(id, status, created_at, updated_at) VALUES ('run-1', 'running', 1, 1)",
        (),
    )
    .await
    .unwrap();
    (db, delivered(IdentitySource::Carried, Some("digest-1")))
}

fn one_item() -> Vec<cairn_core::internal::callback::types::ChangeItem> {
    serde_json::from_value::<ChangePayload>(json!({"changes": [file_edit()], "commit_msg": "m"}))
        .unwrap()
        .changes
}

fn assert_refused(answer: &str, refusal: Refusal) {
    assert_eq!(refusal_of(answer), refusal.message());
}

const LEDGER_UNAVAILABLE: &str =
    "Not applied: the write-replay ledger could not be read or written";

async fn insert_legacy_row(db: &LocalDb, report: &str) {
    db.execute(
            "INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at) VALUES ('run-1', 'toolu-1', ?1, 1)",
            cairn_db::turso::params![report.to_string()],
        )
        .await
        .unwrap();
}

#[test]
fn input_digest_ignores_key_order_but_not_content() {
    let mut forward = serde_json::Map::new();
    forward.insert("a".into(), json!(1));
    forward.insert("b".into(), json!({"y": 2, "x": [ {"q": 1, "p": 2} ]}));
    let mut backward = serde_json::Map::new();
    backward.insert("b".into(), json!({"x": [ {"p": 2, "q": 1} ], "y": 2}));
    backward.insert("a".into(), json!(1));
    assert_eq!(
        input_digest(&serde_json::Value::Object(forward.clone())),
        input_digest(&serde_json::Value::Object(backward))
    );
    forward.insert("a".into(), json!(2));
    assert_ne!(
        input_digest(&serde_json::Value::Object(forward)),
        input_digest(&json!({"a": 1, "b": {"y": 2, "x": [{"q": 1, "p": 2}]}}))
    );
}

#[tokio::test]
async fn a_carried_id_replays_only_the_input_that_recorded_it() {
    let (db, call) = ledger_db("write-replay-digest.db").await;
    assert_eq!(replayable_report_checked(&db, &call).await, Ok(None));
    assert_eq!(
        record_report(&db, &call, &report("committed")).await,
        LedgerClaim::Claimed
    );
    assert_eq!(
        replayable_report_checked(&db, &call).await,
        Ok(Some(report("committed")))
    );
    let replayed = answer_file_replay(&db, &call, &one_item()).await;
    assert!(replayed.contains("delivered more than once"), "{replayed}");
    assert_eq!(status_of(&replayed), "committed");
    assert!(matches!(
        claim_resource_call_with_timeout(&db, &call, std::time::Duration::ZERO).await,
        ResourceClaim::Replayed(_)
    ));

    for (other, refusal) in [
        (
            delivered(IdentitySource::Carried, Some("digest-2")),
            Refusal::Differs,
        ),
        (
            delivered(IdentitySource::Carried, None),
            Refusal::Unverified,
        ),
    ] {
        assert_refused(
            &answer_file_replay(&db, &other, &one_item()).await,
            refusal.clone(),
        );
        assert!(matches!(
            claim_resource_call_with_timeout(&db, &other, std::time::Duration::ZERO).await,
            ResourceClaim::Refused(refused) if refused == refusal
        ));
        assert_eq!(
            replayable_report_checked(&db, &other).await,
            Err(refusal.message())
        );
        assert_eq!(
            record_report(&db, &other, &report("other")).await,
            LedgerClaim::NotClaimed
        );
    }
    assert_eq!(status_of(&stored(&db, &call).await.unwrap()), "committed");
}

#[tokio::test]
async fn a_legacy_row_is_refused_to_a_carried_id_and_replayed_to_the_transcript() {
    let (db, carried) = ledger_db("write-replay-legacy.db").await;
    insert_legacy_row(&db, &report("legacy")).await;
    let refusal = refusal_of(&answer_file_replay(&db, &carried, &one_item()).await);
    assert_eq!(refusal, INPUT_UNVERIFIED);
    assert!(!refusal.contains("different input"), "{refusal}");
    assert!(matches!(
        claim_resource_call_with_timeout(&db, &carried, std::time::Duration::ZERO).await,
        ResourceClaim::Refused(Refusal::Unverified)
    ));
    let transcript = delivered(IdentitySource::Transcript, Some("digest-1"));
    let replayed = answer_file_replay(&db, &transcript, &one_item()).await;
    assert_eq!(status_of(&replayed), "legacy");
    assert!(replayed.contains("delivered more than once"));
}

#[tokio::test]
async fn the_reader_shows_only_the_report_recorded_for_the_events_own_input() {
    let (orch, _dir) = identity_orch().await;
    crate::common::unit_test_defaults(&orch);
    let db = &orch.db.local;
    let request = identity_request(Some("X"));
    scope_delivery(async {
        let call = invoking_write_call(&orch, &request).await.unwrap().unwrap();
        assert_eq!(
            record_report(db, &call, &report("saved")).await,
            LedgerClaim::Claimed
        );
    })
    .await;
    assert_eq!(
        recorded_write_report(db, "r", "X", &request.payload).await,
        Some(report("saved"))
    );
    let mut other = request.payload.clone();
    other["changes"][0]["payload"]["todos"][0]["content"] = json!("other");
    assert_eq!(recorded_write_report(db, "r", "X", &other).await, None);
    db.execute(
            "INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at) VALUES ('r', 'legacy', ?1, 1)",
            cairn_db::turso::params![report("legacy")],
        )
        .await
        .unwrap();
    assert_eq!(
        recorded_write_report(db, "r", "legacy", &request.payload).await,
        None
    );
}

#[tokio::test]
async fn an_unavailable_ledger_refuses_a_redelivery_retryably() {
    let (db, call) = ledger_db("write-replay-unavailable.db").await;
    assert_eq!(
        record_report(&db, &call, &report("committed")).await,
        LedgerClaim::Claimed
    );
    db.execute(
        "ALTER TABLE write_replay_ledger RENAME TO unavailable_write_replay_ledger",
        (),
    )
    .await
    .unwrap();
    let claim =
        claim_resource_call_with_timeout(&db, &call, std::time::Duration::from_secs(1)).await;
    assert!(
        matches!(
            &claim,
            ResourceClaim::Refused(Refusal::LedgerUnavailable(_))
        ),
        "a failed claim insert must refuse"
    );
    assert!(matches!(
        await_settled_report(&db, &call, tokio::time::Instant::now()).await,
        Some(ResourceClaim::Refused(Refusal::LedgerUnavailable(_)))
    ));
    let refusal = refusal_of(&answer_file_replay(&db, &call, &one_item()).await);
    assert!(refusal.starts_with(LEDGER_UNAVAILABLE), "{refusal}");
    assert!(
        refusal.contains(
            "Nothing was applied by this delivery; sending the same write again is safe."
        ),
        "{refusal}"
    );
    assert!(matches!(
        await_file_replay_or_takeover(&db, &call).await,
        FileReplayClaim::Refused(Refusal::LedgerUnavailable(_))
    ));
}

#[tokio::test]
async fn a_present_row_that_cannot_be_read_refuses_the_claim() {
    let (db, _) = ledger_db("write-replay-read-failure.db").await;
    // WHY: The injected read failure is process-wide; a shared fixture key would fault sibling tests.
    db.execute(
            "INSERT INTO runs(id, status, created_at, updated_at) VALUES ('run-read-failure', 'running', 1, 1)",
            (),
        )
        .await
        .unwrap();
    let call = call_as("run-read-failure", "toolu-read-failure", "digest-1");
    assert!(matches!(
        claim_resource_call(&db, &call, None).await,
        ResourceClaim::Claimed
    ));
    finalize_report(&db, &call, &report("settled")).await;
    {
        let _failing = fail_ledger_reads(call.run_id(), call.id());
        assert!(matches!(
            claim_resource_call_with_timeout(&db, &call, std::time::Duration::from_secs(1)).await,
            ResourceClaim::Refused(Refusal::LedgerUnavailable(_))
        ));
        let refusal = refusal_of(&answer_file_replay(&db, &call, &one_item()).await);
        assert!(refusal.starts_with(LEDGER_UNAVAILABLE), "{refusal}");
    }
    assert!(matches!(
        claim_resource_call(&db, &call, None).await,
        ResourceClaim::Replayed(stored) if stored == report("settled")
    ));
}

#[tokio::test]
async fn a_legacy_pending_row_waits_only_on_the_transcript_path() {
    let (db, carried) = ledger_db("write-replay-legacy-pending.db").await;
    insert_legacy_row(&db, RESOURCE_PENDING).await;
    assert!(matches!(
        claim_resource_call_with_timeout(&db, &carried, std::time::Duration::from_secs(5)).await,
        ResourceClaim::Refused(Refusal::Unverified)
    ));
    let transcript = delivered(IdentitySource::Transcript, Some("digest-1"));
    assert!(matches!(
        claim_resource_call_with_timeout(&db, &transcript, std::time::Duration::ZERO).await,
        ResourceClaim::Stalled
    ));
}

#[tokio::test]
async fn a_transcript_identity_never_replays_a_row_known_to_be_another_inputs() {
    let (orch, _dir) = identity_orch().await;
    crate::common::unit_test_defaults(&orch);
    let first = identity_request(Some("A"));
    scope_delivery(async {
        let call = invoking_write_call(&orch, &first).await.unwrap().unwrap();
        assert_eq!(call.source(), IdentitySource::Carried);
        assert_eq!(
            record_report(&orch.db.local, &call, &report("input one")).await,
            LedgerClaim::Claimed
        );
    })
    .await;
    let mut second = identity_request(None);
    second.payload = json!({"changes":[{"target":"cairn:~/todos","mode":"append","payload":{"todos":[{"content":"other"}]}}]});
    identity_event(&orch, &second, "A").await;
    scope_delivery(async {
        let call = invoking_write_call(&orch, &second).await.unwrap().unwrap();
        assert_eq!(
            (call.id(), call.source()),
            ("A", IdentitySource::Transcript)
        );
        assert_refused(
            &answer_file_replay(&orch.db.local, &call, &one_item()).await,
            Refusal::Differs,
        );
        assert!(matches!(
            claim_resource_call_with_timeout(&orch.db.local, &call, std::time::Duration::ZERO)
                .await,
            ResourceClaim::Refused(Refusal::Differs)
        ));
    })
    .await;
    scope_delivery(async {
        let call = invoking_write_call(&orch, &first).await.unwrap().unwrap();
        assert_eq!(
            status_of(&answer_file_replay(&orch.db.local, &call, &one_item()).await),
            "input one"
        );
    })
    .await;
}

#[tokio::test]
async fn the_same_provider_id_is_independent_in_different_authenticated_runs() {
    let (db, _) = ledger_db("write-replay-run-scope.db").await;
    db.execute(
        "INSERT INTO runs(id, status, created_at, updated_at) VALUES ('run-2', 'running', 1, 1)",
        (),
    )
    .await
    .unwrap();
    for (run_id, digest, status) in [
        ("run-1", "digest-one", "first"),
        ("run-2", "digest-two", "second"),
    ] {
        let mut request = McpCallbackRequest {
            tool_use_id: Some("shared-provider-id".into()),
            ..Default::default()
        };
        cairn_core_base::callback_binding::bind_request_to_run(&mut request, run_id).unwrap();
        let call = call_as(
            &request.run_id.unwrap(),
            &request.tool_use_id.unwrap(),
            digest,
        );
        assert!(matches!(
            claim_resource_call(&db, &call, None).await,
            ResourceClaim::Claimed
        ));
        let own_report = report(status);
        finalize_report(&db, &call, &own_report).await;
        match claim_resource_call(&db, &call, None).await {
            ResourceClaim::Replayed(stored) => assert_eq!(stored, own_report),
            _ => panic!("each authenticated run must replay only its own report"),
        }
    }
    assert_eq!(
        db.query_one(
            "SELECT COUNT(*) FROM write_replay_ledger WHERE tool_use_id='shared-provider-id'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap(),
        2
    );
}

#[tokio::test]
async fn racing_resource_claims_for_different_inputs_admit_one() {
    let (db, _) = ledger_db("write-replay-digest-race.db").await;
    let db = std::sync::Arc::new(db);
    let claims = ["digest-a", "digest-b"].map(|digest| {
        let db = std::sync::Arc::clone(&db);
        let call = delivered(IdentitySource::Carried, Some(digest));
        cairn_common::task::spawn(async move {
            claim_resource_call_with_timeout(&db, &call, std::time::Duration::from_secs(5)).await
        })
    });
    let mut claimed = 0;
    let mut refused = 0;
    for claim in claims {
        match claim.await.unwrap() {
            ResourceClaim::Claimed => claimed += 1,
            ResourceClaim::Refused(Refusal::Differs) => refused += 1,
            _ => panic!("a different input must be claimed or refused"),
        }
    }
    assert_eq!((claimed, refused), (1, 1));
    assert!(is_pending(
        &stored(&db, &key("run-1", "toolu-1")).await.unwrap()
    ));
}

#[tokio::test]
async fn checked_write_replay_lookup_distinguishes_absent_published_and_unreadable() {
    let (db, call) = ledger_db("write-replay-checked.db").await;
    assert_eq!(recorded_report_checked(&db, &call).await.unwrap(), None);
    let saved = report("committed");
    assert_eq!(
        record_report(&db, &call, &saved).await,
        LedgerClaim::Claimed
    );
    assert_eq!(
        recorded_report_checked(&db, &call).await.unwrap(),
        Some(saved),
    );

    db.execute(
        "ALTER TABLE write_replay_ledger RENAME TO unavailable_write_replay_ledger",
        (),
    )
    .await
    .unwrap();
    recorded_report_checked(&db, &call).await.unwrap_err();
}

fn status_of(report: &str) -> String {
    serde_json::from_str::<serde_json::Value>(report).unwrap()["commit"]["status"]
        .as_str()
        .unwrap()
        .to_string()
}

async fn pending_report(
    db: &LocalDb,
    call: &WriteCall,
    report: &str,
    claimed_at: i64,
) -> ReplayOwner {
    let token = uuid::Uuid::new_v4().to_string();
    let owner = replay_owner(token.clone());
    db.execute(
            "INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at, owner_token, finalized, claimed_at, input_digest) VALUES (?1, ?2, ?3, ?4, ?5, 0, ?4, ?6)",
            cairn_db::turso::params![call.run_id().to_string(), call.id().to_string(), report.to_string(), claimed_at, token, call.input_digest().map(str::to_owned)],
        )
        .await
        .unwrap();
    owner
}

#[tokio::test]
async fn a_failed_publication_is_replayed_as_unpublished_not_as_committed() {
    let (db, call) = ledger_db("write-replay-finalize.db").await;

    assert_eq!(
        record_report(&db, &call, &report("committed")).await,
        LedgerClaim::Claimed
    );
    finalize_report(&db, &call, &report("sealed locally; unpublished")).await;

    let replayed = stored(&db, &call)
        .await
        .expect("a byte-identical redelivery finds the row");
    assert_eq!(status_of(&replayed), "sealed locally; unpublished");
}

#[tokio::test]
async fn a_resource_redelivery_waits_for_the_claimants_settled_report() {
    let (db, call) = ledger_db("write-resource-replay-wait.db").await;
    let db = std::sync::Arc::new(db);
    assert!(matches!(
        claim_resource_call_with_timeout(&db, &call, std::time::Duration::from_secs(1)).await,
        ResourceClaim::Claimed
    ));

    let competing_db = std::sync::Arc::clone(&db);
    let competing_call = call.clone();
    let competing = cairn_common::task::spawn(async move {
        claim_resource_call_with_timeout(
            &competing_db,
            &competing_call,
            std::time::Duration::from_secs(1),
        )
        .await
    });

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(
        !competing.is_finished(),
        "the redelivery must wait while the first delivery is pending"
    );
    let settled = json!({ "applied": [{ "index": 0 }] }).to_string();
    finalize_report(&db, &call, &settled).await;

    match competing.await.unwrap() {
        ResourceClaim::Replayed(report) => assert_eq!(report, settled),
        _ => panic!("the redelivery did not receive the settled report"),
    }
}

#[tokio::test]
async fn blocking_checkpoint_preserves_metadata_without_settling_a_resource_claim() {
    let (db, call) = ledger_db("blocking-checkpoint.db").await;
    assert!(matches!(
        claim_resource_call(&db, &call, None).await,
        ResourceClaim::Claimed
    ));
    let original = json!({
        "applied": [{"index": 0, "summary": "saved"}],
        "failures": [{"index": 1, "error": "refused"}],
        "commit": {"sha": "abc"}, "partial_success": true
    });
    let suffix = "\n<system-reminder>checks still pending</system-reminder>";
    let prior = format!("{original}{suffix}");
    checkpoint_blocking_report(&db, &call, LedgerClaim::NotClaimed, &prior)
        .await
        .unwrap();
    assert!(matches!(
        claim_resource_call_with_timeout(&db, &call, std::time::Duration::ZERO).await,
        ResourceClaim::Stalled
    ));
    let saved = stored(&db, &call).await.unwrap();
    assert_eq!(blocking_checkpoint_report(&saved), Some(prior.as_str()));
    let child = r#"{"applied":[],"blocking":{"text":"Delegated task 'inner' suspended; the parent run will resume from the real child result(s)."}} "#;
    let result = complete_blocking_report(&db, call.run_id(), call.id(), child.to_string().into())
        .await
        .unwrap();
    assert!(result.ends_with(suffix));
    let mut decoded: serde_json::Value = serde_json::Deserializer::from_str(&result)
        .into_iter()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(decoded["blocking"]["text"], child);
    decoded.as_object_mut().unwrap().remove("blocking");
    assert_eq!(decoded, original);
    finalize_report(&db, &call, &result).await;
    assert!(
        matches!(claim_resource_call(&db, &call, None).await, ResourceClaim::Replayed(report) if report == result)
    );
}

#[tokio::test]
async fn blocking_checkpoint_retains_file_claim_and_inserts_missing_ledger() {
    let (db, call) = ledger_db("blocking-file-checkpoint.db").await;
    let prior = report("committed");
    assert_eq!(
        record_report(&db, &call, &prior).await,
        LedgerClaim::Claimed
    );
    let updated =
        json!({"applied": [], "commit": {"sha": "abc"}, "partial_success": true}).to_string();
    checkpoint_blocking_report(&db, &call, LedgerClaim::Claimed, &updated)
        .await
        .unwrap();
    assert_eq!(stored(&db, &call).await.as_deref(), Some(updated.as_str()));
    let other = delivered(IdentitySource::Carried, Some("digest-other"));
    assert!(
        checkpoint_blocking_report(&db, &other, LedgerClaim::Claimed, &prior)
            .await
            .is_err()
    );
    assert_eq!(stored(&db, &call).await.as_deref(), Some(updated.as_str()));

    let (db, call) = ledger_db("blocking-missing-checkpoint.db").await;
    checkpoint_blocking_report(&db, &call, LedgerClaim::NotClaimed, &updated)
        .await
        .unwrap();
    let saved = stored(&db, &call).await.unwrap();
    assert_eq!(blocking_checkpoint_report(&saved), Some(updated.as_str()));
    assert_eq!(
        stored_digest(&db, &call).await.as_deref(),
        call.input_digest()
    );
    assert!(
        checkpoint_blocking_report(&db, &call, LedgerClaim::NotClaimed, &prior)
            .await
            .is_err()
    );
    assert_eq!(stored(&db, &call).await.as_deref(), Some(saved.as_str()));
}

#[test]
fn blocking_completion_keeps_child_data_opaque_without_a_prior_report() {
    let child = r#"{"applied":[],"blocking":{"text":"Prompt suspended"}}"#;
    let encoded = replace_blocking_payload(None, child.to_string().into()).unwrap();
    let report: serde_json::Value = serde_json::from_str(&encoded).unwrap();
    assert_eq!(report["blocking"]["text"], child);
    assert_eq!(report["applied"], json!([]));
    assert!(replace_blocking_payload(Some("not a report"), child.to_string().into()).is_err());
}

#[tokio::test]
async fn a_competing_delivery_neither_claims_nor_overwrites_the_first_record() {
    let (db, call) = ledger_db("write-replay-competing.db").await;

    assert_eq!(
        record_report(&db, &call, &report("committed")).await,
        LedgerClaim::Claimed
    );
    assert_eq!(
        record_report(&db, &call, &report("amended")).await,
        LedgerClaim::NotClaimed,
        "the second delivery must not claim a row it did not insert"
    );

    assert_eq!(status_of(&stored(&db, &call).await.unwrap()), "committed");
}

fn fallback(callback: &str, digest: &str) -> WriteCall {
    fallback_call(
        "run-1".to_string(),
        Some(digest.to_string()),
        callback_alias(Some(callback)),
    )
    .expect("a callback id and a digest make a fallback key")
}

#[tokio::test]
async fn rows_from_before_the_outcome_alias_still_replay() {
    let (db, call) = ledger_db("write-replay-pre-alias.db").await;
    db.execute(
            "INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at, input_digest)
             VALUES ('run-1', 'toolu-1', ?1, 1, 'digest-1'), ('run-1', 'toolu-pending', ?2, 1, 'digest-1')",
            cairn_db::turso::params![report("saved"), RESOURCE_PENDING],
        )
        .await
        .unwrap();
    assert!(matches!(
        claim_resource_call_with_timeout(&db, &call, std::time::Duration::ZERO).await,
        ResourceClaim::Replayed(stored) if status_of(&stored) == "saved"
    ));
    assert!(matches!(
        claim_resource_call_with_timeout(
            &db,
            &delivered(IdentitySource::Carried, Some("digest-2")),
            std::time::Duration::ZERO
        )
        .await,
        ResourceClaim::Refused(Refusal::Differs)
    ));
    assert!(is_pending(
        &stored(&db, &key("run-1", "toolu-pending")).await.unwrap()
    ));
}

async fn hold_writer(
    db: std::sync::Arc<LocalDb>,
    release: std::sync::Arc<tokio::sync::Notify>,
) -> tokio::task::JoinHandle<()> {
    let held = std::sync::Arc::new(tokio::sync::Notify::new());
    let task = {
        let held = held.clone();
        cairn_common::task::spawn(async move {
            db.exclusive(|_| {
                let (held, release) = (held.clone(), release.clone());
                Box::pin(async move {
                    held.notify_one();
                    release.notified().await;
                    Ok(())
                })
            })
            .await
            .unwrap();
        })
    };
    held.notified().await;
    task
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_expired_fallback_claim_is_unrecorded_and_names_no_record() {
    let (db, _) = ledger_db("write-fallback-expired.db").await;
    let db = std::sync::Arc::new(db);
    let call = fallback("cb-expired", "digest-1");
    assert_eq!(call.id(), "cb:cb-expired");
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let holder = hold_writer(db.clone(), release.clone()).await;

    let delivery = cairn_core::internal::callback::delivery::Delivery::new();
    let claim = cairn_core::internal::callback::delivery::serve_delivery(delivery.clone(), async {
        write_outcome_fallback_claim(&db, &call, Some(std::time::Duration::from_millis(50))).await
    })
    .await;
    assert!(
        matches!(&claim, ResourceClaim::Unrecorded { reason, .. } if reason.contains("50 ms")),
        "an insert held past its bound is unrecorded"
    );
    release.notify_one();
    holder.await.unwrap();

    let late = stored(&db, &call).await;
    assert!(late.as_deref().is_none_or(is_pending), "{late:?}");
    assert_eq!(delivery.snapshot().recorded_key, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unrecorded_seal_answers_inside_the_bound_and_settles_detached() {
    use std::time::Duration;
    let (db, _) = ledger_db("write-fallback-seal-bound.db").await;
    let db = std::sync::Arc::new(db);
    let call = fallback("cb-slow", "digest-1");
    assert!(matches!(
        write_outcome_fallback_claim(&db, &call, None).await,
        ResourceClaim::Claimed
    ));
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let holder = hold_writer(db.clone(), release.clone()).await;

    for left in [Duration::ZERO, Duration::from_millis(150)] {
        let started = tokio::time::Instant::now();
        let sealed = seal_unrecorded_within(
            &db,
            &call,
            i64::MAX,
            &report("sealed"),
            Some(started + left),
        )
        .await;
        assert!(!sealed, "nothing settled inline while the writer is held");
        assert!(
            started.elapsed() < left + Duration::from_millis(500),
            "{left:?}: {:?}",
            started.elapsed()
        );
    }

    release.notify_one();
    holder.await.unwrap();
    let settled = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if stored(&db, &call)
                .await
                .is_some_and(|row| !is_pending(&row))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(settled.is_ok(), "the detached seal settles the row");
    assert_eq!(status_of(&stored(&db, &call).await.unwrap()), "sealed");
}

#[tokio::test]
async fn a_fallback_retransmission_waits_no_longer_than_its_answer_time() {
    use std::time::Duration;
    let (db, _) = ledger_db("write-fallback-retx-bound.db").await;
    let call = fallback("cb-busy", "digest-1");
    assert!(matches!(
        write_outcome_fallback_claim(&db, &call, None).await,
        ResourceClaim::Claimed
    ));
    let started = tokio::time::Instant::now();
    let retry = write_outcome_fallback_claim(&db, &call, Some(Duration::from_millis(300))).await;
    assert!(matches!(retry, ResourceClaim::Stalled));
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(collision_wait(None), RESOURCE_CLAIM_WAIT);
    assert_eq!(
        collision_wait(Some(Duration::from_secs(90))),
        RESOURCE_CLAIM_WAIT
    );
    let error = call.stalled_error(Duration::from_millis(300));
    assert!(
        error.contains("within 300 ms") && error.contains("`cairn:~/calls?sent=cb-busy`"),
        "{error}"
    );
}

#[tokio::test]
async fn an_unrecorded_write_settles_only_the_row_its_own_claim_could_have_left() {
    use std::time::Duration;
    let (db, _) = ledger_db("write-fallback-orphan.db").await;
    let call = fallback("cb-orphan", "digest-1");
    assert!(matches!(
        write_outcome_fallback_claim(&db, &call, None).await,
        ResourceClaim::Claimed
    ));
    assert!(
        !seal_unrecorded_row(&db, &call, 0, &report("later")).await,
        "a row stamped after the claim's bound is a later delivery's"
    );
    assert!(stored(&db, &call).await.as_deref().is_some_and(is_pending));
    assert!(seal_unrecorded_row(&db, &call, i64::MAX, &report("sealed")).await);
    assert!(
        !seal_unrecorded_row(&db, &call, i64::MAX, &report("again")).await,
        "a settled row is final"
    );
    assert_eq!(status_of(&stored(&db, &call).await.unwrap()), "sealed");

    let started = tokio::time::Instant::now();
    let retry = write_outcome_fallback_claim(&db, &call, Some(Duration::from_secs(10))).await;
    assert!(matches!(&retry, ResourceClaim::Replayed(stored) if status_of(stored) == "sealed"));
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(
        !seal_unrecorded_row(&db, &fallback("cb-none", "digest-1"), i64::MAX, "{}").await,
        "no row, nothing settled"
    );
}

#[tokio::test]
async fn a_fallback_collision_is_answered_as_a_correlated_claims() {
    let (db, _) = ledger_db("write-fallback-collision.db").await;
    let call = fallback("cb-again", "digest-1");
    assert!(matches!(
        write_outcome_fallback_claim(&db, &call, None).await,
        ResourceClaim::Claimed
    ));
    finalize_report(&db, &call, &report("saved")).await;
    for retransmission in [
        write_outcome_fallback_claim(&db, &call, None).await,
        claim_resource_call_with_timeout(&db, &call, std::time::Duration::ZERO).await,
    ] {
        assert!(
            matches!(&retransmission, ResourceClaim::Replayed(stored) if status_of(stored) == "saved")
        );
    }
    let other = fallback("cb-again", "digest-2");
    for refused in [
        write_outcome_fallback_claim(&db, &other, None).await,
        claim_resource_call_with_timeout(&db, &other, std::time::Duration::ZERO).await,
    ] {
        assert!(matches!(refused, ResourceClaim::Refused(Refusal::Differs)));
    }
}

#[tokio::test]
async fn identical_calls_with_their_own_callback_ids_stay_distinct() {
    let (db, _) = ledger_db("write-fallback-distinct.db").await;
    let (first, second) = (fallback("cb-a", "digest-1"), fallback("cb-b", "digest-1"));
    assert_ne!(first.id(), second.id());
    for call in [&first, &second] {
        assert!(matches!(
            write_outcome_fallback_claim(&db, call, None).await,
            ResourceClaim::Claimed
        ));
    }
}

#[tokio::test]
async fn only_a_run_owned_call_with_a_callback_id_takes_a_fallback_key() {
    let alias = callback_alias;
    assert!(fallback_call("r".into(), Some("d".into()), alias(None)).is_none());
    assert!(fallback_call("r".into(), None, alias(Some("cb-1"))).is_none());

    let (orch, _dir) = identity_orch().await;
    crate::common::unit_test_defaults(&orch);
    let mut runless = identity_request(None);
    runless.callback_id = Some("cb-1".to_string());
    runless.run_id = None;
    assert_eq!(
        scope_delivery(invoking_write_call(&orch, &runless))
            .await
            .map(|call| call.map(|call| call.id().to_string())),
        Ok(None)
    );
    let mut owned = runless.clone();
    owned.run_id = Some("r".to_string());
    assert_eq!(
        scope_delivery(invoking_write_call(&orch, &owned))
            .await
            .map(|call| call.map(|call| call.id().to_string())),
        Ok(Some("cb:cb-1".to_string()))
    );
}

#[tokio::test]
async fn a_stale_file_claimant_cannot_overwrite_its_takeover() {
    let (db, call) = ledger_db("write-replay-owned-takeover.db").await;
    let stale = pending_report(&db, &call, &report("sealed"), 0).await;

    let (takeover, pending) = match await_file_replay_or_takeover_with_lease(
        &db,
        &call,
        std::time::Duration::from_millis(20),
        wall_clock_ms,
    )
    .await
    {
        FileReplayClaim::TakenOver { owner, report } => (owner, report),
        _ => panic!("stalled claim was not taken over"),
    };
    assert_eq!(status_of(&pending), "sealed");
    assert!(
        !finalize_owned_report(&db, &call, &stale, &report("stale-failure")).await,
        "the replaced token must not finalize"
    );
    assert!(finalize_owned_report(&db, &call, &takeover, &report("settled")).await);
    assert_eq!(status_of(&stored(&db, &call).await.unwrap()), "settled");
}
