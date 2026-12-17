use super::testsupport::assistant_write;
use super::*;

/// The barrier line follows the command output, which can quote the marker
/// itself; the last occurrence wins and a non-sha is never taken for one.
#[test]
fn run_commit_sha_takes_the_last_barrier_line_and_only_a_hex_sha() {
    let quoted = "grep: \u{2713} Committed changes (abc1234)\n\n\u{2713} Committed changes (0123abcd4567) +1 -0";
    assert_eq!(run_commit_sha(quoted).as_deref(), Some("0123abcd4567"));
    // A failed batch's commit carries the warning mark; an earlier success
    // mark quoted in its output does not outrank it.
    let failed = "grep: \u{2713} Committed changes (abc1234)\n\n\u{26a0}\u{fe0f} Committed changes (89abcdef0123) +2/-1 — despite item failure";
    assert_eq!(run_commit_sha(failed).as_deref(), Some("89abcdef0123"));
    let quoted_warning = "grep: \u{26a0}\u{fe0f} Committed changes (abc1234)\n\n\u{2713} Committed changes (0123abcd4567)";
    assert_eq!(
        run_commit_sha(quoted_warning).as_deref(),
        Some("0123abcd4567")
    );
    assert_eq!(run_commit_sha("\u{2713} Committed changes (<sha>)"), None);
    assert_eq!(
        run_commit_sha("Committed changes (abc1234)"),
        None,
        "no barrier mark"
    );
}

/// Project checks append their verdicts after a write's JSON change report, so
/// the sha comes from the leading JSON value, not from the whole result.
#[test]
fn parse_change_report_reads_reports_with_appended_check_verdicts() {
    let sha = |result: &str| parse_change_report(result).map(|report| report.sha);
    let report = r#"{"applied":[],"commit":{"status":"committed","sha":"8c17e7a3"}}"#;
    let with_checks =
        format!("{report}\n\nChecks: \u{2717} rust-fmt (exit 1)\n\n```\nstderr:\n```");
    assert_eq!(sha(&with_checks).as_deref(), Some("8c17e7a3"));
    assert_eq!(sha("Checks: \u{2713} lint"), None);
}

/// The heavy bytes live on the *assistant* event's `toolUses[].input` (real
/// events shape — the paired tool_result carries no `toolInput`). Stripping
/// drops every change payload while keeping the call skeleton.
#[test]
fn strip_change_payloads_drops_payload_keeps_skeleton() {
    let (stripped, count) = strip_change_payloads(&assistant_write("w1"), |_, _, _| true);
    assert_eq!(count, 2, "both change payloads counted");
    assert!(
        !stripped.contains("HEAVYPAYLOAD"),
        "heavy payloads stripped"
    );
    let value: Value = serde_json::from_str(&stripped).unwrap();
    let input = &value["toolUses"][0]["input"];
    assert_eq!(input["changes"][0]["target"], "file:a.txt");
    assert_eq!(input["changes"][0]["mode"], "patch");
    assert!(
        input["changes"][0].get("payload").is_none(),
        "payload dropped"
    );
    assert!(
        input["changes"][1].get("payload").is_none(),
        "payload dropped"
    );
    assert_eq!(input["commit_msg"], "w", "call skeleton kept");
}
