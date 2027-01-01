use cairn_core::routes::log::{
    operator_presence, presence_str, stored_fields, MAX_STORED_CHARS, MAX_STORED_LIST,
};
use cairn_core::routes::{FactRegistry, Presence};
use serde_json::Value;
use std::collections::BTreeMap;

#[tokio::test]
#[serial_test::serial(operator_presence)]
async fn routes_see_the_blended_presence() {
    use cairn_core::channels::{report_external_presence, ExternalPresence};
    for (state, presence) in [
        (ExternalPresence::Present, Presence::Active),
        (ExternalPresence::Away, Presence::Away),
        (ExternalPresence::Present, Presence::Active),
        (ExternalPresence::Unknown, Presence::Away),
    ] {
        report_external_presence("home-assistant", state, None).unwrap();
        assert_eq!(
            presence_str(operator_presence().await),
            presence_str(presence)
        );
    }
}

#[test]
fn stored_fields_drop_hydrated_and_unregistered_fields_and_bound_the_rest() {
    let registry = FactRegistry::default();
    let spec = registry.source("channel_message").unwrap();
    let fields = BTreeMap::from([
        (
            "text".to_string(),
            Value::String("the whole message".into()),
        ),
        ("mystery".to_string(), Value::Bool(true)),
        (
            "conversationLabel".to_string(),
            Value::String("x".repeat(MAX_STORED_CHARS + 5)),
        ),
    ]);
    let stored = stored_fields(spec, fields);
    assert_eq!(stored.keys().collect::<Vec<_>>(), vec!["conversationLabel"]);
    assert_eq!(
        stored["conversationLabel"]
            .as_str()
            .unwrap()
            .chars()
            .count(),
        MAX_STORED_CHARS + 1
    );

    let attention = registry.source("attention").unwrap();
    let labels = Value::Array((0..100).map(|n| Value::String(n.to_string())).collect());
    let stored = stored_fields(
        attention,
        BTreeMap::from([("label".to_string(), labels.clone())]),
    );
    assert_eq!(stored["label"].as_array().unwrap().len(), MAX_STORED_LIST);

    for source in ["post_created", "post_commented"] {
        let spec = registry.source(source).unwrap();
        let stored = stored_fields(
            spec,
            BTreeMap::from([("mentions".to_string(), labels.clone())]),
        );
        assert_eq!(
            stored["mentions"].as_array().unwrap().len(),
            100,
            "{source}"
        );
    }
}
