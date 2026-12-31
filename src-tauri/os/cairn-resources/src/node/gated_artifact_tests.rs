use super::artifacts::with_review_line;
use cairn_core::internal::execution::approvals::{ClearedDeferral, ReviewState};

#[test]
fn the_review_line_sits_below_the_title_and_says_where_the_review_stands() {
    let deferred = ReviewState::Deferred {
        by: Some("cairn://p/cairn/t/harness".into()),
        until: "issue cairn://p/cairn/8027 merged".into(),
        since: 1_786_000_000,
        version: 13,
    };
    let output = with_review_line("# Plan\n\nBody.", &deferred.line());
    let (title, rest) = output.split_once("\n\n").unwrap();
    assert_eq!(title, "# Plan");
    assert!(
        rest.starts_with(
            "Review: deferred by cairn://p/cairn/t/harness until issue cairn://p/cairn/8027 merged (since "
        ) && rest.contains("; v13). Already handled: no verdict is owed until then.\n\nBody."),
        "{output}"
    );
    assert!(with_review_line("Body.", "Review: x").starts_with("Review: x\n\nBody."));

    let confirmed = ReviewState::Confirmed {
        version: 13,
        at: 1_786_000_000,
    }
    .line();
    assert!(
        confirmed.starts_with("Review: confirmed at "),
        "{confirmed}"
    );
    assert!(
        confirmed.ends_with("(v13). Already handled: no verdict is owed."),
        "{confirmed}"
    );

    let superseding = ReviewState::Awaiting {
        approver: "cairn://p/cairn/t/harness".into(),
        version: 14,
        since: 1_786_000_000,
        cleared: Some(ClearedDeferral {
            version: 13,
            until: "issue cairn://p/cairn/8027 merged".into(),
        }),
    }
    .line();
    assert!(superseding.starts_with("Review: awaiting cairn://p/cairn/t/harness (v14, published "));
    assert!(superseding.ends_with(
        "; the deferral on v13 (until issue cairn://p/cairn/8027 merged) was cleared when a newer version was published"
    ));
}
