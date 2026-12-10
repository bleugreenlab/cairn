//! Pure feedback helpers, tested without a store. The tests that write labels
//! through the resource surface live in cairn-resources'
//! `tests/main/from_core/routes_feedback.rs`.

pub use super::testing::*;
use super::*;
use serde_json::json;

#[test]
fn an_event_is_cited_by_its_uri_or_by_name_never_by_a_longer_id() {
    assert!(cites_event("see cairn://p/cairn/events/12 for context", 12));
    assert!(cites_event("[#12](cairn://routes/events/12)", 12));
    assert!(cites_event("Picked up Event #12.", 12));
    assert!(cites_event("event 12 is mine", 12));
    assert!(!cites_event("cairn://p/cairn/events/120", 12));
    assert!(!cites_event("prevent 12 regressions", 12));
    assert!(!cites_event("12", 12));
}

/// One `post-relevance` message firing of post 1 to `sink`, journaling `history`.
fn post_firing(
    history: &str,
    status: &str,
    drop_reason: Option<&str>,
    sink: &str,
) -> RouteFiringRecord {
    RouteFiringRecord {
        id: sink.into(),
        route_id: "post-relevance".into(),
        scope_key: "workspace".into(),
        seq: 1,
        project_id: Some("p".into()),
        trigger_source: "post_created".into(),
        fact_identity: "cairn://posts/1".into(),
        fact_summary: None,
        status: status.into(),
        drop_reason: drop_reason.map(str::to_owned),
        transforms_json: Some(history.into()),
        sink_kind: "message".into(),
        sink_ref: Some(sink.into()),
        payload_text: None,
        error: None,
        created_at: 1,
        fact_log_id: Some(1),
    }
}

/// A post's attribution cites only picks whose message actually fired: the
/// pick dropped as the fact's actor, and a failed delivery, cite nothing.
#[test]
fn a_delivered_decision_cites_only_the_picks_whose_message_fired() {
    let history = json!([{
        "decision": "relevance",
        "asked": {"questions": [{"name": "route", "source": "chartered_threads"}]},
        "answers": {"route": {
            "outcome": "admitted",
            "pick": "devops",
            "picks": ["devops", "docs", "ui"],
            "addresses": [DEVOPS, DOCS, "cairn://p/cairn/ui"],
            "citations": ["devops (0.48, native, rev a)", "docs (0.47, native, rev b)", "ui (0.45, native, rev c)"],
        }},
    }])
    .to_string();
    let firing = |status: &str, drop_reason: Option<&str>, sink: &str| {
        post_firing(&history, status, drop_reason, sink)
    };
    assert_eq!(
        delivered_decisions(&[
            firing("dropped", Some("actor"), DEVOPS),
            firing("fired", None, DOCS),
            firing("failed", None, "cairn://p/cairn/ui"),
        ]),
        [DeliveredDecision {
            route_id: "post-relevance".into(),
            citations: vec!["docs (0.47, native, rev b)".into()],
        }]
    );
    assert!(delivered_decisions(&[firing("dropped", Some("actor"), DEVOPS)]).is_empty());
}

/// `addresses` keeps only the picks that have one, so a literal-option pick
/// naming no thread must not shift the thread pick onto its citation.
#[test]
fn a_pick_without_an_address_does_not_lend_its_citation_to_the_next() {
    let history = json!([{
        "decision": "relevance",
        "asked": {"questions": [{"name": "route", "options": [
            {"value": "later"},
            {"value": "docs", "address": DOCS},
        ]}]},
        "answers": {"route": {
            "outcome": "admitted",
            "pick": "later",
            "picks": ["later", "docs"],
            "addresses": [DOCS],
            "citations": ["later (0.5, native)", "docs (0.45, native, rev b)"],
        }},
    }])
    .to_string();
    assert_eq!(
        delivered_decisions(&[post_firing(&history, "fired", None, DOCS)]),
        [DeliveredDecision {
            route_id: "post-relevance".into(),
            citations: vec!["docs (0.45, native, rev b)".into()],
        }]
    );
}

#[test]
fn a_citation_carries_its_revision() {
    assert_eq!(
        citation_revision("devops (0.9, native, rev abc123)").as_deref(),
        Some("abc123")
    );
    assert_eq!(citation_revision("devops (native)"), None);
}

/// A route's options, sinks and deliveries name a child thread by its own
/// address (`cairn://p/P/parent/child`, what `chartered_options` builds from
/// the child's home), and each counts as a thread, as its parent does.
#[test]
fn a_child_threads_address_is_a_thread_to_route_to() {
    const PARENT: &str = "cairn://p/cairn/execution";
    const CHILD: &str = "cairn://p/cairn/execution/latency";
    for thread in [PARENT, CHILD] {
        assert!(names_thread(thread), "{thread}");
        assert!(
            crate::routes::decision::is_message_target(thread),
            "{thread}"
        );
        assert!(
            routing_question(&json!({"options": [{"address": thread}]})),
            "{thread}"
        );
    }
    for beneath in [
        "cairn://p/cairn/execution/latency/task/probe",
        "cairn://p/cairn/execution/chat",
    ] {
        assert!(!names_thread(beneath), "{beneath}");
        assert!(
            !crate::routes::decision::is_message_target(beneath),
            "{beneath}"
        );
    }
    let fired = [
        post_firing("[]", "fired", None, CHILD),
        post_firing("[]", "fired", None, PARENT),
    ];
    assert_eq!(delivered_threads(&fired), vec![CHILD, PARENT]);
}
