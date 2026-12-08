use super::*;

/// A missing preview is not a dead end: the reader is told the exact write
/// that starts one, at the address they read.
#[test]
fn a_missing_preview_names_the_write_that_starts_it() {
    let text = preview_error_text(
        PreviewError::NotFound {
            branch: "agent/cairn-1-builder-0".into(),
        },
        "cairn://p/cairn/1/preview",
    );
    assert!(
        text.contains("`agent/cairn-1-builder-0` has no preview yet"),
        "{text}"
    );
    assert!(
        text.contains(r#"write({changes:[{target:"cairn://p/cairn/1/preview",mode:"create"}]})"#),
        "{text}"
    );
    assert_eq!(
        preview_error_text(PreviewError::Refused("Desktop only".into()), "u"),
        "Desktop only",
        "a refusal reaches the reader verbatim"
    );
}
