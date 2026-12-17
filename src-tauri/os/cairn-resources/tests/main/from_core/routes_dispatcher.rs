//! Moved from cairn-core `routes/dispatcher.rs`.

use cairn_core::routes::dispatcher::testing::*;
use cairn_core::routes::Presence;

/// Fixture B (4896's shape): two chartered threads admitted by top-k, so
/// the deliver sink fans out to both thread URIs while the bound
/// acknowledgement goes to its conversation exactly once.
#[tokio::test(flavor = "multi_thread")]
async fn fixture_b_fans_out_to_each_admitted_thread_and_acknowledges_once() {
    let (orch, server) = deciding_workspace(
        vec![choice_reply(
            "thread",
            "devops",
            &[("devops", 0.5), ("docs", 0.4), ("ui", 0.1)],
        )],
        &[("ambient", FIXTURE_B)],
    )
    .await;
    orch.db
        .local
        .execute_batch(
            "INSERT INTO threads(id, project_id, name, jurisdiction, status, attention, created_at, updated_at) VALUES
               ('t-devops', 'p', 'devops', 'How the project builds and ships.', 'active', 'none', 1, 1),
               ('t-docs', 'p', 'docs', 'The documentation.', 'active', 'none', 1, 1),
               ('t-ui', 'p', 'ui', 'The interface.', 'active', 'none', 1, 1),
               ('t-closed', 'p', 'old', 'Retired.', 'closed', 'none', 1, 1);",
        )
        .await
        .unwrap();
    // Merged into the settings the provider was saved in, not written
    // over them, so the decision offer survives.
    let mut settings = cairn_core::config::settings::load_settings(&orch.config_dir);
    settings.channels.discord.enabled = true;
    cairn_core::config::settings::save_settings(&orch.config_dir, &settings).unwrap();
    assert!(cairn_core::channels::ledger::bind_target(
        &orch.db.local,
        "discord",
        "discord:1/2",
        "cairn://p/cairn",
        cairn_core::channels::bindings::BindingKind::Ambient,
        cairn_core::channels::bindings::MESSAGE_CLASS_AGENT_TEXT,
        1,
    )
    .await
    .unwrap());

    let submissions = dispatch(
        &orch,
        channel_fact("who owns the release?"),
        Presence::Away,
        in_project(),
    )
    .await
    .unwrap();
    assert_eq!(server.calls(), 1);
    let destinations: Vec<String> = submissions
        .iter()
        .map(|submission| {
            submission
                .destination
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default()
        })
        .collect();
    assert_eq!(
        destinations,
        ["discord:1/2"],
        "exactly one acknowledgement, to the bound conversation"
    );
    let firings = cairn_core::internal::storage::list_route_firings(
        &orch.db.local,
        "workspace",
        "ambient",
        20,
    )
    .await
    .unwrap();
    let mut delivered: Vec<(&str, &str)> = firings
        .iter()
        .filter(|firing| firing.sink_kind == "message")
        .map(|firing| {
            (
                firing.status.as_str(),
                firing.sink_ref.as_deref().unwrap_or_default(),
            )
        })
        .collect();
    delivered.sort();
    assert_eq!(
        delivered,
        [
            ("fired", "cairn://p/cairn/devops"),
            ("fired", "cairn://p/cairn/docs")
        ],
        "{firings:?}"
    );
    for firing in firings
        .iter()
        .filter(|firing| firing.sink_kind == "message")
    {
        let record = firing.transforms_json.as_deref().unwrap();
        assert!(
            record.contains(&format!(
                "\"revision\":\"{}\"",
                cairn_core::routes::decision::revision("How the project builds and ships.")
            )),
            "each delivery journals the options' revisions: {record}"
        );
    }
    let thread_messages = orch
        .db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM messages WHERE channel_type = 'thread' AND sender_name = 'route:ambient'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(thread_messages, Some(2));
}

/// A top-k fan-out delivers one body to each admitted thread, and every
/// copy names the same row: the event is the correlation key, not the
/// per-address firing.
#[tokio::test(flavor = "multi_thread")]
async fn a_fan_out_carries_one_event_to_every_address() {
    let route = FIXTURE_B.replace(
        "target: { field: answers.thread.addresses } }",
        "target: { field: answers.thread.addresses }, body: 'Re {{event}}' }",
    );
    assert_ne!(route, FIXTURE_B);
    let (orch, _) = deciding_workspace(
        vec![choice_reply(
            "thread",
            "devops",
            &[("devops", 0.5), ("docs", 0.4), ("ui", 0.1)],
        )],
        &[("ambient", &route)],
    )
    .await;
    orch.db
        .local
        .execute_batch(
            "INSERT INTO threads(id, project_id, name, jurisdiction, status, attention, created_at, updated_at) VALUES
               ('t-devops', 'p', 'devops', 'How the project builds and ships.', 'active', 'none', 1, 1),
               ('t-docs', 'p', 'docs', 'The documentation.', 'active', 'none', 1, 1),
               ('t-ui', 'p', 'ui', 'The interface.', 'active', 'none', 1, 1);",
        )
        .await
        .unwrap();
    let fact = channel_fact("who owns the release?");
    let (id, uri) = logged(&orch, &fact, Some("p")).await;

    dispatch(&orch, fact, Presence::Away, at_event(Some("p"), id, &uri))
        .await
        .unwrap();

    let delivered = orch
        .db
        .local
        .query_all(
            "SELECT content FROM messages WHERE channel_type = 'thread' AND sender_name = 'route:ambient'",
            (),
            |row| cairn_core::internal::storage::RowExt::text(row, 0),
        )
        .await
        .unwrap();
    assert_eq!(delivered, vec![format!("Re {uri}"); 2]);
    let firings: Vec<_> = cairn_core::internal::storage::list_firings_for_fact(&orch.db.local, id)
        .await
        .unwrap()
        .into_iter()
        .filter(|firing| firing.sink_kind == "message")
        .collect();
    let mut addresses: Vec<_> = firings
        .iter()
        .map(|firing| {
            assert_eq!(firing.status, "fired");
            assert_eq!(
                firing.payload_text.as_deref(),
                Some(format!("Re {uri}").as_str())
            );
            firing.sink_ref.clone().unwrap_or_default()
        })
        .collect();
    addresses.sort();
    assert_eq!(
        addresses,
        ["cairn://p/cairn/devops", "cairn://p/cairn/docs"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bound_conversation_that_is_not_configured_is_dropped_as_undeliverable() {
    let route = "name: ack\ndescription: acknowledge in the conversation\nnodes:\n  - { id: inbound, type: trigger, when: { fact: channel_message } }\n  - { id: ack, type: sink, sink: { kind: channel, destination: { field: conversation } } }\nedges:\n  - { from: inbound, to: ack }\n";
    let (orch, _) = deciding_workspace(vec![], &[("ack", route)]).await;
    let submissions = dispatch(&orch, channel_fact("hi"), Presence::Away, in_project())
        .await
        .unwrap();
    assert!(submissions.is_empty());
    let firings =
        cairn_core::internal::storage::list_route_firings(&orch.db.local, "workspace", "ack", 5)
            .await
            .unwrap();
    let [row] = firings.as_slice() else {
        panic!("one row: {firings:?}");
    };
    assert_eq!(
        (
            row.status.as_str(),
            row.drop_reason.as_deref(),
            row.sink_ref.as_deref()
        ),
        ("dropped", Some("undeliverable"), Some("discord:1/2"))
    );
    assert!(row
        .error
        .as_deref()
        .unwrap()
        .contains("not a configured conversation"));
}
