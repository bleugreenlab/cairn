use cairn_core::internal::backends::codex::thread_params::*;
use cairn_models::interface::session::InputAuthor;

#[test]
fn resume_fallback_prompt_includes_prior_context_and_latest_reply() {
    let transcript = "User: earlier question\nAssistant: earlier answer";
    let prompt = format_resume_fallback_prompt(transcript, "the new reply", InputAuthor::Operator);
    assert!(prompt.contains(">\nthe new reply\n</operator-message"));
    assert!(
        !format_resume_fallback_prompt(transcript, "a notice", InputAuthor::Cairn)
            .contains("<operator-message")
    );
    assert!(prompt.contains("earlier question"));
    assert!(prompt.contains("earlier answer"));
    assert!(prompt.contains("the new reply"));
    assert!(prompt.find("earlier answer").unwrap() < prompt.find("the new reply").unwrap());
}

#[test]
fn trim_resume_transcript_keeps_tail_when_over_limit() {
    let trimmed = trim_resume_transcript("AAAABBBBCCCC", 4);
    assert!(trimmed.contains("CCCC"));
    assert!(!trimmed.contains("AAAA"));
}

#[test]
fn trim_resume_transcript_untouched_within_limit() {
    assert_eq!(trim_resume_transcript("short", 100), "short");
}
