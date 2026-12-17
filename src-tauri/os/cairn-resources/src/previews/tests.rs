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

#[test]
fn a_failed_preview_renders_the_stored_label_and_diagnostic() {
    let diagnostic = "Cairn: the sandbox denied a read of /build/cache/bin/cairn-rust-cache.";
    let mut view = PreviewView {
        id: "preview".into(),
        project_id: "project".into(),
        branch: "feature".into(),
        issue_id: None,
        state: "failed".into(),
        failure_attribution: Some("cairn".into()),
        failure: Some(cairn_core::previews::lifecycle::PreviewFailure {
            summary: diagnostic.into(),
            sections: vec![cairn_core::previews::lifecycle::FailureSection {
                header: "preview command".into(),
                body: "compiler output\nlast line".into(),
            }],
        }),
        runner_kind: "branch".into(),
        runner_commit: None,
        commit_id: None,
        url: None,
        routes: vec![],
        seed_built_at: None,
        seed_refresh: None,
        started_at: 0,
        ready_at: None,
        stopped_at: None,
        stop_reason: None,
        idle_deadline_unix_ms: None,
        timings: Default::default(),
        log_tail: vec![],
    };
    let rendered = render_preview(&view);
    assert!(rendered.contains("**State:** failed, in Cairn (not the branch's fault)"));
    assert!(rendered.contains(&format!("## Failure\n\n{diagnostic}")));
    assert!(rendered.contains("### preview command\n\n```text\ncompiler output\nlast line\n```"));
    assert!(!rendered.contains("\"header\":"));

    view.failure_attribution = Some("branch".into());
    let rendered = render_preview(&view);
    assert!(rendered.contains("**State:** failed, in the branch's own code"));
    assert!(
        rendered.contains(diagnostic),
        "the message does not determine the label"
    );
}
