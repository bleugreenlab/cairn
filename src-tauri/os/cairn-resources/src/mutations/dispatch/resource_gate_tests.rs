use super::wakes::{
    normalize_posts_filter, parse_schedule_create, parse_schedule_reference, parse_wake_filter,
};
use super::*;

fn item(target: &str, mode: ChangeMode, payload: Option<serde_json::Value>) -> ChangeItem {
    ChangeItem {
        target: target.to_string(),
        mode,
        payload,
    }
}

fn gate(item: &ChangeItem) -> ResourceMutationResult<&'static MutationSpec> {
    let resource = cairn_uri::parse_uri(&item.target).unwrap();
    gate_resource_change(0, item, &resource)
}

#[test]
fn gate_accepts_the_rebase_replay_action() {
    let it = item(
        "cairn://p/cairn/1/1/builder/rebase",
        ChangeMode::Patch,
        Some(serde_json::json!({
            "action": "replay",
            "resolution": "take-committed-tip"
        })),
    );
    let spec = gate(&it).expect("the replay mutation is gated in");
    assert!(std::ptr::eq(spec, rebase_patch_spec()));
}

#[test]
fn gate_accepts_the_batch_cancel_and_the_replay_that_cancels_the_holding_batch() {
    for target in [
        "cairn://p/cairn/1/1/builder/batches/req-1",
        "cairn://p/cairn/1/1/builder/task/verify/batches/req-1",
    ] {
        let it = item(
            target,
            ChangeMode::Patch,
            Some(serde_json::json!({"action": "cancel", "reason": "release queued work"})),
        );
        assert!(gate(&it).is_ok(), "{target}");
    }
    let it = item(
        "cairn://p/cairn/1/1/builder/rebase",
        ChangeMode::Patch,
        Some(serde_json::json!({"action": "replay", "cancel_holding_batch": true})),
    );
    assert!(gate(&it).is_ok());
}

#[test]
fn upstream_sync_patch_requires_coordinates_and_does_not_select_branches() {
    let target = "cairn://p/cairn/1/1/builder/upstream-sync";
    let payload = serde_json::json!({
        "coordinate": {"episodeId": "episode", "issueHead": "issue", "forkTip": "fork", "upstreamTip": "upstream"},
        "resolutions": {"conflict.txt": {"kind": "issueHead"}},
        "edits": {"caller.rs": {"decision": {"kind": "text", "content": "updated"}, "reason": "Use the renamed API"}}
    });
    assert!(gate(&item(target, ChangeMode::Patch, Some(payload.clone()))).is_ok());
    assert!(gate(&item(target, ChangeMode::Append, Some(payload.clone()))).is_err());
    assert!(gate(&item(
        target,
        ChangeMode::Patch,
        Some(serde_json::json!({}))
    ))
    .is_err());
    let mut wrong = payload;
    wrong["branch"] = serde_json::json!("other");
    assert!(gate(&item(target, ChangeMode::Patch, Some(wrong))).is_err());
}

fn rebase_patch_spec() -> &'static MutationSpec {
    cairn_common::contract::mutation_spec(ResourceKind::NodeRebase, ChangeMode::Patch)
        .expect("the node rebase contract declares patch")
}

#[test]
fn gate_rejects_unsupported_mode_and_lists_valid_ones() {
    let it = item("cairn://p/cairn/1", ChangeMode::Replace, None);
    gate(&it).unwrap_err();
}

#[test]
fn gate_rejects_the_unknown_key_that_caused_the_misdelivery() {
    let it = item(
        "cairn://p/cairn/1/1/builder/messages",
        ChangeMode::Append,
        Some(serde_json::json!({ "content": "hi", "to": "external" })),
    );
    gate(&it).unwrap_err();
}

#[test]
fn a_payload_refusal_teaches_the_full_contract() {
    let target = "cairn://p/cairn/1/1/builder/messages";
    let unknown = gate(&item(
        target,
        ChangeMode::Append,
        Some(serde_json::json!({ "content": "hi", "to": "external" })),
    ))
    .unwrap_err()
    .error;
    let missing = gate(&item(
        target,
        ChangeMode::Append,
        Some(serde_json::json!({ "escalate": true })),
    ))
    .unwrap_err()
    .error;
    let spec =
        cairn_common::contract::mutation_spec(ResourceKind::NodeMessages, ChangeMode::Append)
            .unwrap();
    let accepted = spec.accepted_keys_display().unwrap();
    for refusal in [&unknown, &missing] {
        assert!(
            refusal.contains(&format!("Accepted keys: {accepted}.")),
            "{refusal}"
        );
        assert!(
            refusal.contains(&format!("Example: {}", spec.example)),
            "{refusal}"
        );
        assert!(
            refusal.contains("Full contract: cairn://help?kind=node-messages."),
            "{refusal}"
        );
    }
    assert!(
        missing.starts_with("Missing required payload key(s)"),
        "{missing}"
    );
    assert!(unknown.contains("`to`"), "{unknown}");
}

#[test]
fn gate_accepts_node_message_content_and_escalate() {
    for payload in [
        serde_json::json!({ "content": "hi" }),
        serde_json::json!({ "content": "hi", "escalate": true }),
    ] {
        let it = item(
            "cairn://p/cairn/1/1/builder/messages",
            ChangeMode::Append,
            Some(payload.clone()),
        );
        assert!(gate(&it).is_ok(), "{payload} should gate in");
    }
}

#[test]
fn gate_leaves_schema_resolved_artifact_payloads_open() {
    let it = item(
        "cairn://p/cairn/1/1/builder/plan",
        ChangeMode::Create,
        Some(serde_json::json!({ "anyFieldTheSchemaDeclares": "x" })),
    );
    assert!(gate(&it).is_ok(), "artifact writes stay schema-resolved");
}

#[test]
fn gate_accepts_alias_for_required_key() {
    let it = item(
        "cairn://p/cairn/1/1/builder/tasks",
        ChangeMode::Append,
        Some(serde_json::json!({ "subagent_type": "Explore", "description": "map parser flow" })),
    );
    assert!(gate(&it).is_ok());
}

#[test]
fn gate_requires_task_description() {
    let it = item(
        "cairn://p/cairn/1/1/builder/tasks",
        ChangeMode::Append,
        Some(serde_json::json!({ "subagentType": "Explore", "prompt": "do the thing" })),
    );
    gate(&it).unwrap_err();
}

#[test]
fn the_gate_admits_both_feed_moves_and_refuses_a_position() {
    let feed = "cairn://p/cairn/1/1/builder/feed";
    for payload in [
        serde_json::json!({ "ack": "tok" }),
        serde_json::json!({ "skipToNow": true }),
    ] {
        assert!(
            gate(&item(feed, ChangeMode::Patch, Some(payload.clone()))).is_ok(),
            "{payload}"
        );
    }
    for payload in [
        serde_json::json!({ "position": 42 }),
        serde_json::json!({ "ack": "tok", "through": 42 }),
    ] {
        assert!(
            gate(&item(feed, ChangeMode::Patch, Some(payload.clone()))).is_err(),
            "{payload}"
        );
    }
}

#[test]
fn return_content_flag_parses_off_the_target_query() {
    assert!(wants_return_content("cairn:~/browser?return_content=true"));
    assert!(wants_return_content("cairn:~/browser?return_content=1"));
    assert!(wants_return_content("cairn:~/browser?return_content"));
    assert!(wants_return_content(
        "cairn:~/browser?format=markdown&return_content=true"
    ));
    assert!(!wants_return_content("cairn:~/browser"));
    assert!(!wants_return_content(
        "cairn:~/browser?return_content=false"
    ));
    assert!(!wants_return_content("cairn:~/browser?other=true"));
}

#[test]
fn parses_schedule_creation_payload() {
    let it = item(
        "cairn://p/cairn/1/1/builder/wakes",
        ChangeMode::Append,
        None,
    );
    let schedule = parse_schedule_create(
        0,
        &it,
        &serde_json::json!({ "every": "6h", "reason": "Review progress" }),
    )
    .unwrap();
    assert_eq!(schedule.every_ms, 21_600_000);
    assert_eq!(schedule.reason, "Review progress");
}

#[test]
fn schedule_lifecycle_is_intercepted_only_for_schedule_kind() {
    let it = item("cairn://p/cairn/1/1/builder/wakes", ChangeMode::Patch, None);
    assert_eq!(
        parse_schedule_reference(
            0,
            &it,
            &serde_json::json!({ "kind": "schedule", "ref": "schedule-id" }),
            "unmute",
        )
        .unwrap()
        .as_deref(),
        Some("schedule-id")
    );
    assert!(parse_schedule_reference(
        0,
        &it,
        &serde_json::json!({ "kind": "terminal", "ref": "dev" }),
        "unmute",
    )
    .unwrap()
    .is_none());
    assert!(
        parse_schedule_reference(0, &it, &serde_json::json!({ "kind": "schedule" }), "unmute",)
            .is_err()
    );
}

#[test]
fn parse_wake_filter_reads_terminal_output_on_and_phrase() {
    let it = item(
        "cairn://p/cairn/1/1/builder/wakes",
        ChangeMode::Append,
        None,
    );
    let value = serde_json::json!({
        "kind": "terminal",
        "ref": "cairn:~/terminal/dev",
        "on": "output",
        "phrase": "ready",
    });
    let filter = parse_wake_filter(0, &it, &value, "subscribe").unwrap();
    assert_eq!(filter.kind, "terminal");
    assert_eq!(filter.reference.as_deref(), Some("cairn:~/terminal/dev"));
    assert_eq!(filter.on.as_deref(), Some("output"));
    assert_eq!(filter.phrase.as_deref(), Some("ready"));
}

fn wake_filter_error(value: serde_json::Value, field: &str) -> String {
    let it = item(
        "cairn://p/cairn/1/1/builder/wakes",
        ChangeMode::Append,
        None,
    );
    parse_wake_filter(0, &it, &value, field)
        .map(|filter| panic!("{value} on {field} parsed to {filter:?}"))
        .unwrap_err()
        .error
}

#[test]
fn a_process_filter_with_a_phrase_is_read_as_a_terminal_output_watch() {
    let it = item(
        "cairn://p/cairn/1/1/builder/wakes",
        ChangeMode::Append,
        None,
    );
    let value = serde_json::json!({
        "kind": "process",
        "ref": "cairn://p/rs/t/host/terminal/relay50",
        "phrase": "listening",
    });
    for field in ["subscribe", "unsubscribe"] {
        let filter = parse_wake_filter(0, &it, &value, field).unwrap();
        assert_eq!(filter.kind, "terminal");
        assert_eq!(filter.on.as_deref(), Some("output"));
        assert_eq!(filter.phrase.as_deref(), Some("listening"));
        assert_eq!(filter.adjustments.len(), 1, "{field}");
    }
    let plain =
        serde_json::json!({ "kind": "process", "ref": "cairn://p/rs/t/host/terminal/relay50" });
    assert_eq!(
        parse_wake_filter(0, &it, &plain, "subscribe").unwrap().kind,
        "process"
    );
}

#[test]
fn a_wake_filter_refuses_every_key_its_kind_or_verb_would_ignore() {
    use serde_json::json;
    let terminal = "cairn:~/terminal/dev";
    for kind in ["posts", "checks", "requests", "rebuild", "issue"] {
        let error = wake_filter_error(json!({ "kind": kind, "phrase": "x" }), "subscribe");
        assert!(error.contains("phrase"), "{kind}: {error}");
    }
    let cases = [
        (
            json!({ "kind": "issue", "ref": "cairn://p/c/1", "on": "output" }),
            "subscribe",
            "on",
        ),
        (
            json!({ "kind": "issue", "ref": "cairn://p/c/1", "phrase": "x" }),
            "mute",
            "phrase",
        ),
        (
            json!({ "kind": "terminal", "ref": terminal, "phrase": "x" }),
            "unmute",
            "phrase",
        ),
        (
            json!({ "kind": "terminal", "ref": terminal, "on": "exit", "phrase": "x" }),
            "subscribe",
            "on:\"output\"",
        ),
        (
            json!({ "kind": "terminal", "ref": terminal, "on": "exit" }),
            "unsubscribe",
            "on",
        ),
        (
            json!({ "kind": "issue", "ref": "cairn://p/c/1", "contains": "abc" }),
            "subscribe",
            "contains",
        ),
        (
            json!({ "kind": "issue", "ref": "cairn://p/c/1", "suite": "lint" }),
            "subscribe",
            "suite",
        ),
        (
            json!({ "kind": "terminal", "ref": terminal, "factKinds": ["terminal_exit"] }),
            "subscribe",
            "factKinds",
        ),
        (
            json!({ "kind": "rebuild", "contains": "abc", "factKinds": ["x"] }),
            "subscribe",
            "factKinds",
        ),
        (
            json!({ "kind": "issue", "ref": "cairn://p/c/1", "factKinds": ["review"] }),
            "unsubscribe",
            "factKinds",
        ),
        (
            json!({ "kind": "issue", "ref": "cairn://p/c/1", "factKinds": ["review"] }),
            "until",
            "factKinds",
        ),
        (
            json!({ "kind": "terminal", "ref": terminal, "phrases": "x" }),
            "subscribe",
            "phrases",
        ),
    ];
    for (value, field, named) in cases {
        let error = wake_filter_error(value.clone(), field);
        assert!(error.contains(named), "{value} on {field}: {error}");
    }
    for (value, field, named) in [
        (
            json!({ "kind": "terminal", "ref": terminal, "on": "", "phrase": "x" }),
            "subscribe",
            "on",
        ),
        (json!({ "kind": "peer", "ref": 42 }), "subscribe", "ref"),
        (
            json!({ "kind": "peer", "ref": null, "sourceRef": "cairn://p/c/1/1/b" }),
            "unsubscribe",
            "ref, sourceRef",
        ),
        (
            json!({ "kind": "issue", "sourceKind": "peer" }),
            "subscribe",
            "kind, sourceKind",
        ),
        (
            json!({ "kind": "issue", "ref": "cairn://p/c/1", "factKinds": [], "kinds": ["review"] }),
            "mute",
            "factKinds, kinds",
        ),
        (json!({ "kind": "peer", "ref": " " }), "unsubscribe", "ref"),
        (
            json!({ "kind": "rebuild", "contains": "abc" }),
            "until",
            "until",
        ),
    ] {
        let error = wake_filter_error(value.clone(), field);
        assert!(error.contains(named), "{value} on {field}: {error}");
    }
    assert!(parse_schedule_reference(
        0,
        &item(
            "cairn://p/cairn/1/1/builder/wakes",
            ChangeMode::Delete,
            None
        ),
        &json!({ "kind": "schedule", "ref": "sched-1", "phrase": "x" }),
        "unsubscribe",
    )
    .unwrap_err()
    .error
    .contains("phrase"));
    let filter = parse_wake_filter(
        0,
        &item(
            "cairn://p/cairn/1/1/builder/wakes",
            ChangeMode::Append,
            None,
        ),
        &json!({ "kind": "terminal", "ref": terminal, "phrase": "x" }),
        "subscribe",
    )
    .unwrap();
    assert_eq!(
        filter.on.as_deref(),
        Some("output"),
        "a phrase implies output"
    );
    let filter = parse_wake_filter(
        0,
        &item(
            "cairn://p/cairn/1/1/builder/wakes",
            ChangeMode::Append,
            None,
        ),
        &json!({ "kind": "peer", "ref": null }),
        "subscribe",
    )
    .unwrap();
    assert!(filter.reference.is_none(), "a null ref is an omitted ref");
    let it = item(
        "cairn://p/cairn/1/1/builder/wakes",
        ChangeMode::Append,
        None,
    );
    for (value, field) in [
        (
            json!({ "kind": "issue", "ref": "cairn://p/c/1", "factKinds": ["review"] }),
            "mute",
        ),
        (
            json!({ "kind": "posts", "factKinds": ["post_created"] }),
            "unsubscribe",
        ),
        (
            json!({ "kind": "terminal", "ref": terminal, "on": "output", "phrase": "x" }),
            "unsubscribe",
        ),
        (json!({ "kind": "rebuild", "contains": "abc" }), "mute"),
    ] {
        assert!(
            parse_wake_filter(0, &it, &value, field).is_ok(),
            "{value} on {field}"
        );
    }
}

#[test]
fn posts_wake_filter_normalizes_the_agent_facing_alias() {
    let it = item(
        "cairn://p/cairn/1/1/builder/wakes",
        ChangeMode::Append,
        None,
    );
    for written in ["posts", "post"] {
        let value = serde_json::json!({ "kind": written });
        let filter = parse_wake_filter(0, &it, &value, "subscribe").unwrap();
        let filter = normalize_posts_filter(0, &it, filter).unwrap();
        assert_eq!(filter.kind, "fact");
        assert_eq!(
            filter.reference.as_deref(),
            Some(r#"{"fact":"post_created"}"#)
        );
        assert_eq!(filter.fact_kinds, Some(vec!["post_created".to_string()]));
    }
    let comments = serde_json::json!({ "kind": "posts", "factKinds": ["post_commented"] });
    let filter = parse_wake_filter(0, &it, &comments, "subscribe").unwrap();
    assert!(
        normalize_posts_filter(0, &it, filter).is_err(),
        "comments are not feed events"
    );
}

#[test]
fn a_posts_wake_filter_refuses_a_caller_supplied_ref() {
    let it = item(
        "cairn://p/cairn/1/1/builder/wakes",
        ChangeMode::Append,
        None,
    );
    let value = serde_json::json!({ "kind": "posts", "ref": "cairn://posts/7" });
    let filter = parse_wake_filter(0, &it, &value, "subscribe").unwrap();
    assert!(normalize_posts_filter(0, &it, filter).is_err());
}

#[test]
fn gate_allows_payloadless_mutations() {
    let it = item("cairn://p/cairn/1", ChangeMode::Patch, None);
    assert!(gate(&it).is_ok());
}

#[cfg(test)]
#[tokio::test]
async fn writer_requires_verified_operator_or_authenticated_run() {
    use super::thread_adoption_tests::{add_thread, request, thread_run};
    use cairn_common::protocol::DispatchOrigin;
    let env = cairn_core::internal::execution::gates::sweep::testing::env("writer-origin.db").await;
    add_thread(&env, "actor-thread", "actor").await;
    thread_run(&env, "actor-run", Some("actor-thread"), None).await;
    for run in [None, Some(""), Some("missing-run")] {
        assert!(writer(&env.orch, &request(run)).await.is_err());
    }
    let mut call = request(Some("actor-run"));
    call.origin = Some(DispatchOrigin::UnverifiedLocal);
    assert!(writer(&env.orch, &call).await.is_err());
    call.origin = None;
    assert_eq!(
        writer(&env.orch, &call).await.unwrap().principal(),
        "cairn://p/prj/t/actor"
    );
    call.payload = serde_json::json!({"_cairn_origin": "cli"});
    let attribution = resolution_attribution(&env.orch, &call).await.unwrap();
    assert_eq!(
        (
            attribution.actor_kind,
            attribution.actor_identity.as_deref()
        ),
        ("agent", Some("cairn://p/prj/t/actor"))
    );
    let mut forged = request(Some("missing-run"));
    forged.payload = call.payload.clone();
    assert!(resolution_attribution(&env.orch, &forged).await.is_none());
    call = request(None);
    call.payload = serde_json::json!({"_cairn_origin": "cli", "origin": "DesktopOperator"});
    assert!(writer(&env.orch, &call).await.is_err());
    assert!(resolution_attribution(&env.orch, &call).await.is_none());
    call.origin = Some(DispatchOrigin::DesktopOperator);
    assert!(matches!(
        writer(&env.orch, &call).await.unwrap(),
        Writer::Operator
    ));
    assert_eq!(
        resolution_attribution(&env.orch, &call).await,
        Some(cairn_core_base::merge_requests::resolution::PrResolutionAttribution::operator_ui())
    );
}

#[test]
fn a_post_comment_watch_uses_one_canonical_clause_for_its_lifecycle() {
    let it = item("cairn:~/wakes", ChangeMode::Append, None);
    let valid = serde_json::json!({"kind": "post", "ref": "cairn://posts/007"});
    for field in ["subscribe", "mute", "until", "unmute", "unsubscribe"] {
        let parsed = parse_wake_filter(0, &it, &valid, field).unwrap();
        let filter = normalize_posts_filter(0, &it, parsed).unwrap();
        assert_eq!(filter.kind, "fact");
        assert_eq!(
            filter.reference.as_deref(),
            Some(r#"{"fact":"post_commented","postUri":"cairn://posts/7"}"#)
        );
        assert_eq!(filter.fact_kinds, Some(vec!["post_commented".to_string()]));
    }
    for invalid in [
        serde_json::json!({"kind": "post", "ref": "not a URI"}),
        serde_json::json!({"kind": "post", "ref": "cairn://posts"}),
        serde_json::json!({"kind": "post", "ref": "cairn://posts/7/comments/1"}),
        serde_json::json!({
            "kind": "post", "ref": "cairn://posts/7", "factKinds": ["post_created"]
        }),
    ] {
        let parsed = parse_wake_filter(0, &it, &invalid, "subscribe").unwrap();
        let error = normalize_posts_filter(0, &it, parsed).unwrap_err();
        assert!(error
            .error
            .contains(r#"{subscribe:{kind:"post",ref:"cairn://posts/1"}}"#));
    }
}

#[test]
fn issue_artifact_refusals_keep_the_written_relative_contract_link() {
    for address in [
        "cairn://p/cairn/1/1/builder/result",
        "cairn://p/cairn/1/1/builder/task/probe/result",
    ] {
        let resource = cairn_uri::parse_uri(address).unwrap();
        let change = item("cairn:~/result", ChangeMode::Delete, None);
        let refusal = gate_resource_change(0, &change, &resource)
            .unwrap_err()
            .error;
        assert!(refusal.contains("See cairn://help for the full (resource, mode) mutation matrix."));
        let contract = contract_for(resource.kind()).unwrap();
        for spec in contract.mutations {
            assert!(refusal.contains(spec.example), "{refusal}");
        }
        assert_eq!(
            cairn_core::internal::resource_support::payload_keys::full_contract_ref(
                &resource,
                &change.target
            ),
            "cairn:~/result?affordance=full"
        );
    }
}
