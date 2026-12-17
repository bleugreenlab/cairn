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

/// The replay action is the only sanctioned way a branch's ancestry moves, so it
/// has to actually reach dispatch. A contract entry nothing routes to is a
/// documented action that silently does nothing.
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

/// The batch cancel and the one-step replay that uses it are documented
/// actions, so the gate admits them at every address a batch has.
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

/// The canonical rebase patch spec the gate must hand to dispatch.
fn rebase_patch_spec() -> &'static MutationSpec {
    cairn_common::contract::mutation_spec(ResourceKind::NodeRebase, ChangeMode::Patch)
        .expect("the node rebase contract declares patch")
}

#[test]
fn gate_rejects_unsupported_mode_and_lists_valid_ones() {
    // Issue supports patch/append/delete, not replace.
    let it = item("cairn://p/cairn/1", ChangeMode::Replace, None);
    gate(&it).unwrap_err();
}

/// The incident this gate exists for (CAIRN #4136): a thread following a broken
/// reply instruction wrote `{content, to:"external"}` to its own messages
/// resource. `to` was dropped, the append landed on the thread's own stream, and
/// the result read "Sent direct message" — a caller error turned into phantom
/// success, invisible until an unrelated wake echoed the misdelivery back.
#[test]
fn gate_rejects_the_unknown_key_that_caused_the_misdelivery() {
    let it = item(
        "cairn://p/cairn/1/1/builder/messages",
        ChangeMode::Append,
        Some(serde_json::json!({ "content": "hi", "to": "external" })),
    );
    gate(&it).unwrap_err();
}

/// A read shows key names and types only, so a refused write carries the
/// rest: every accepted key typed and with its note, the example, and where
/// the full contract reads.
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

/// The same append without the stray key still delivers, and the widened
/// `escalate` key rides along — closing the gate must not cost a real feature.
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

/// Artifact payloads are the addressed artifact's schema, resolved at write
/// time, so the contract cannot enumerate them. They must clear this gate and be
/// closed by the artifact handler against the real schema instead.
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
    // tasks append requires subagentType; the snake_case alias must satisfy it.
    let it = item(
        "cairn://p/cairn/1/1/builder/tasks",
        ChangeMode::Append,
        Some(serde_json::json!({ "subagent_type": "Explore", "description": "map parser flow" })),
    );
    assert!(gate(&it).is_ok());
}

#[test]
fn gate_requires_task_description() {
    // tasks append requires both subagentType and description.
    let it = item(
        "cairn://p/cairn/1/1/builder/tasks",
        ChangeMode::Append,
        Some(serde_json::json!({ "subagentType": "Explore", "prompt": "do the thing" })),
    );
    gate(&it).unwrap_err();
}

/// A feed patch has two declared shapes, an acknowledgement and a skip to now,
/// and the gate admits each while refusing a key that could name a position.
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
    // Absent, false, or a different key does not enable it.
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

/// A process watch with a phrase can only mean the terminal output watch, so
/// subscribe reads it as one (and says so) instead of storing an all-facts
/// process row that drops the phrase.
#[test]
fn a_process_filter_with_a_phrase_is_read_as_a_terminal_output_watch() {
    let it = item(
        "cairn://p/cairn/1/1/builder/wakes",
        ChangeMode::Append,
        None,
    );
    let value = serde_json::json!({
        "kind": "process",
        "ref": "cairn://p/rs/host/terminal/relay50",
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
        serde_json::json!({ "kind": "process", "ref": "cairn://p/rs/host/terminal/relay50" });
    assert_eq!(
        parse_wake_filter(0, &it, &plain, "subscribe").unwrap().kind,
        "process"
    );
}

/// Every key a kind or verb does not use is refused by name rather than
/// dropped, so a request either does what it says or does nothing.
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
    // The keys each kind does use still parse.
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

/// `kind:"posts"` is what an agent writes; a `{fact: post_created}` clause is
/// what the wake schema stores. Normalizing at the mutation boundary is what
/// keeps the two from becoming two vocabularies: the alias, the legacy
/// singular, and every verb land on the same row.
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

/// A Posts watch governs the whole corpus and decides its reach from the post's
/// scope at delivery. A caller-supplied `ref` would either silently do nothing
/// or look like a way to name a destination the subscription does not govern, so
/// it is refused rather than ignored.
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
    // Issue patch has no required keys, but the arm still wants a payload;
    // the gate itself must not reject the missing payload.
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
        "cairn://p/prj/actor"
    );
    // The CLI stamp on an authenticated run's call leaves it the agent's.
    call.payload = serde_json::json!({"_cairn_origin": "cli"});
    let attribution = resolution_attribution(&env.orch, &call).await.unwrap();
    assert_eq!(
        (
            attribution.actor_kind,
            attribution.actor_identity.as_deref()
        ),
        ("agent", Some("cairn://p/prj/actor"))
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
        Some(cairn_core::merge_requests::resolution::PrResolutionAttribution::operator_ui())
    );
}
