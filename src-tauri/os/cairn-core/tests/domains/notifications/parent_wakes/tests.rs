use cairn_core::notifications::parent_wakes::{failure_content, first_question};

#[test]
fn a_failure_message_names_the_child_and_what_happened() {
    let message = failure_content(
        "cairn://p/cairn/t/execution/latency",
        r#"{"ending":"launch_refused","reason":"no model"}"#,
    );
    assert!(message.starts_with(
        "Child thread cairn://p/cairn/t/execution/latency: could not launch: no model."
    ));
    assert!(message.contains("the operator was not notified"));
    assert_eq!(
        first_question(r#"[{"question":"Ship  it?\n now"}]"#),
        "Ship it? now"
    );
}
