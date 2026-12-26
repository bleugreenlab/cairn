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
