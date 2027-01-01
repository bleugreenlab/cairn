use cairn_core::artifacts::contract::{
    addressed_confirm_policy as policy, classify_addressed as classify, AddressedArtifact::*,
};
use cairn_core::models::ConfirmPolicy;

#[test]
fn classify_addressed_tells_declared_names_from_unknown_ones() {
    let cases = [
        (
            Some("plan"),
            None,
            false,
            false,
            Undeclared,
            "unnamed, no schema",
        ),
        (
            Some("scratch"),
            Some("plan"),
            true,
            true,
            ContextSelf,
            "ctx-self",
        ),
    ];
    for (name, terminal, has_schema, ctx_self, expected, label) in cases {
        assert_eq!(
            classify(name, terminal, has_schema, ctx_self),
            expected,
            "{label}"
        );
    }
}

#[test]
fn the_terminal_and_a_living_doc_each_take_their_own_policy() {
    use ConfirmPolicy::{Auto, User};
    let cases = [
        (
            classify(Some("plan"), Some("plan"), true, false),
            User,
            None,
            User,
        ),
        (classify(None, Some("plan"), true, false), User, None, User),
        (classify(Some("plan"), None, true, false), User, None, User),
        (
            classify(Some("notes"), Some("plan"), true, false),
            User,
            None,
            Auto,
        ),
        (
            classify(Some("notes"), Some("plan"), true, false),
            Auto,
            None,
            Auto,
        ),
        (
            classify(Some("scratch"), Some("plan"), true, true),
            User,
            Some(Auto),
            Auto,
        ),
        (
            classify(Some("proposal"), Some("plan"), true, true),
            Auto,
            Some(User),
            User,
        ),
    ];
    for (addressed, terminal, own, expected) in cases {
        assert_eq!(policy(addressed, terminal, own), expected, "{addressed:?}");
    }
}
