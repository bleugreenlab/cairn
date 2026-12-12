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

/// The seed line carries its age and, while the installed runner owes a
/// refresh, why it has not run.
#[test]
fn the_seed_line_shows_its_age_and_a_postponed_refresh() {
    use cairn_core::previews::refresh::OwedBecause;
    let day = 24 * 60 * 60 * 1000;
    let built = 1_797_000_000_000;
    let now = built + 2 * day + 3 * 60 * 60 * 1000;
    let status = SeedRefreshStatus {
        owed_because: Some(OwedBecause::OtherBuild),
        owed_since_unix_ms: Some(built + day),
        postponed: Some("free space 58.9 GiB below the 60 GiB floor".into()),
        check_every_secs: 300,
        ..Default::default()
    };
    let line = seed_line(Some(built), Some(&status), now).unwrap();
    assert!(line.contains("(age 2d 3h)"), "{line}");
    assert!(line.contains("refresh owed since"), "{line}");
    assert!(line.contains("(other build)"), "{line}");
    assert!(
        line.contains("postponed: free space 58.9 GiB below the 60 GiB floor; checked every 5 min"),
        "{line}"
    );
    // Nothing owed: only the age.
    let line = seed_line(Some(built), Some(&SeedRefreshStatus::default()), now).unwrap();
    assert!(!line.contains("refresh"), "{line}");
    assert_eq!(seed_line(None, None, now), None);
}
