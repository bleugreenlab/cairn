use cairn_common::contract::contract_for;
use cairn_core::system_prompt::*;

#[test]
fn authoring_prompt_carries_each_contract_once() {
    let authoring = cairn_system_prompt(PromptProfile::Authoring);
    assert!(!authoring.contains("<!--"));
    assert_eq!(authoring.matches("## Version Control").count(), 1);
    assert_eq!(authoring.matches("## Placing What You Learn").count(), 1);
    for (phrase, count) in [
        ("the message you pass *is* the commit", 1),
        ("Relative `file:` targets", 1),
        ("do not call `sleep`", 1),
        ("cairn:~/checks", 0),
        ("last action", 0),
        ("A read's budget", 0),
    ] {
        assert_eq!(authoring.matches(phrase).count(), count, "{phrase}");
    }
    assert!(HELP_GRAMMAR.contains("the previous commit's description"));
    for surface in [authoring.as_str(), HELP_GRAMMAR] {
        assert!(!surface.contains("amend"), "{surface}");
    }
    assert!(!cairn_help().contains("symlink[]"));
    assert!(authoring.ends_with("land.\n"), "one trailing newline");
    assert_no_substrate_vocabulary("authoring system prompt", &authoring);
}

#[test]
fn the_verb_model_offers_the_run_request_before_questions() {
    let prompt = cairn_system_prompt(PromptProfile::Reading);
    let request = prompt
        .find("kind:\"fenced_command\"")
        .expect("the run request's filing");
    let question = prompt
        .find("`cairn:~/questions` append")
        .expect("the question");
    let direct = prompt
        .find("if your own `run` would run the command, Cairn runs it directly")
        .expect("requests that need no approval run directly");
    assert!(
        request < direct && direct < question,
        "a run request is the first move"
    );
    assert!(prompt.contains("Never write the operator a list of shell commands"));
}

#[test]
fn every_address_the_message_instruction_names_accepts_a_content_append() {
    use cairn_common::contract::ChangeMode;
    use cairn_uri::ResourceKind as K;
    let prompt = cairn_system_prompt(PromptProfile::Reading);
    assert!(prompt
        .contains("Send a message by appending `content` to a messages, issue, node, or task URI"));
    for kind in [
        K::ProjectMessages,
        K::IssueMessages,
        K::NodeMessages,
        K::TaskMessages,
        K::Issue,
        K::Node,
        K::Task,
    ] {
        let append = contract_for(kind)
            .and_then(|contract| contract.mutation(ChangeMode::Append))
            .unwrap_or_else(|| panic!("{kind:?} declares no append"));
        assert!(
            append.required.iter().any(|key| key.key == "content"),
            "{kind:?}'s append does not take content"
        );
    }
}

#[test]
fn reading_prompt_is_the_shared_prefix_without_authoring_sections() {
    let reading = cairn_system_prompt(PromptProfile::Reading);
    let authoring = cairn_system_prompt(PromptProfile::Authoring);
    assert!(!reading.contains("<!--"));
    for section in [
        "## Version Control",
        "## Placing What You Learn",
        "commit_msg",
    ] {
        assert!(!reading.contains(section), "{section}");
    }
    assert!(authoring.starts_with(&reading));
    assert!(reading.ends_with("you hit.\n"), "one trailing newline");
    assert_no_substrate_vocabulary("reading system prompt", &reading);
}
