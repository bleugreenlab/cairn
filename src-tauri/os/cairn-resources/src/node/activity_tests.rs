use super::standing::activity_preview;

#[test]
fn activity_preview_takes_first_nonempty_line() {
    assert_eq!(
        activity_preview("\n  \nFirst real line\nsecond line"),
        "First real line"
    );
}
