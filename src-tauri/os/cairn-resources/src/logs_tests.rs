use super::*;
use cairn_common::security::{SecretCategory, SecretId, SecretMaterial, SecretRegistry};
use cairn_core::internal::mcp::handlers::search::grep_materialized_body;

fn params(query: &str) -> Vec<QueryParam> {
    query
        .split('&')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let (key, value) = part.split_once('=').unwrap_or((part, ""));
            QueryParam {
                key: key.to_string(),
                value: value.to_string(),
            }
        })
        .collect()
}

fn log_line(timestamp: &str, level: &str, target: &str, message: &str) -> String {
    format!(
        r#"{{"timestamp":"{timestamp}","level":"{level}","target":"{target}","fields":{{"message":"{message}"}}}}"#
    )
}

fn write_log_file(dir: &Path, name: &str, lines: &[String]) {
    let mut body = lines.join("\n");
    body.push('\n');
    std::fs::write(dir.join(name), body).unwrap();
}

fn no_secrets() -> Arc<RegistrySnapshot> {
    SecretRegistry::new().snapshot()
}

fn paged() -> ScanLimits {
    ScanLimits::for_read(ReadLimits::Paged)
}

fn body(
    dir: &Path,
    query: &str,
    scan: ScanLimits,
    scrub: &Arc<RegistrySnapshot>,
) -> Result<String, String> {
    let params = params(query);
    let parsed = LogsQuery::parse(&params)?;
    logs_body(dir, &parsed, &params, scan, scrub)
}

fn grep(
    dir: &Path,
    query: &str,
    payload: serde_json::Value,
    scan: ScanLimits,
    scrub: &Arc<RegistrySnapshot>,
) -> Result<GrepWindow, String> {
    let params = params(query);
    let parsed = LogsQuery::parse(&params)?;
    let payload: GrepPayload = serde_json::from_value(payload).unwrap();
    grep_logs_window(dir, &parsed, &params, &payload, scan, scrub)
}

/// A day of synthetic entries one second apart from `day`'s midnight, where
/// every seventh line is stamped 0.9 s before the line ahead of it, the way
/// concurrent writers interleave. Returns each entry's stamp and message.
fn synthetic_day(
    dir: &Path,
    prefix: &str,
    day: &str,
    count: usize,
) -> Vec<(DateTime<Utc>, String)> {
    let midnight = NaiveDate::parse_from_str(day, "%Y-%m-%d")
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc();
    let entries: Vec<(DateTime<Utc>, String)> = (0..count)
        .map(|i| {
            let mut at = midnight + TimeDelta::seconds(i as i64);
            if i % 7 == 6 {
                at -= TimeDelta::milliseconds(1_900);
            }
            // Padding gives the file enough bytes that the seek bisects.
            (at, format!("{day} entry {i:05} {}", "x".repeat(120)))
        })
        .collect();
    let lines: Vec<String> = entries
        .iter()
        .map(|(at, message)| {
            log_line(
                &at.to_rfc3339_opts(SecondsFormat::Micros, true),
                "INFO",
                "t",
                message,
            )
        })
        .collect();
    write_log_file(dir, &format!("{prefix}.{day}.jsonl"), &lines);
    entries
}

fn messages(body: &str) -> Vec<String> {
    body.lines()
        .filter_map(|line| {
            line.split_once(" t: ")
                .map(|(_, message)| message.to_string())
        })
        .collect()
}

fn continuation(body: &str) -> Option<String> {
    body.lines()
        .find_map(|line| line.strip_prefix("continue: cairn://logs?"))
        .map(str::to_string)
}

#[test]
fn render_log_entry_appends_extra_fields_sorted_and_escapes_newlines() {
    let line = r#"{"timestamp":"t","level":"INFO","target":"x","fields":{"message":"line1\nline2","zeta":"z","alpha":1}}"#;
    let rendered = render_log_entry(line).unwrap();
    assert_eq!(rendered.lines().count(), 1);
    assert!(
        rendered.ends_with("line1\\nline2 alpha=1 zeta=z"),
        "{rendered}"
    );
    assert!(render_log_entry("not json").is_none());
}

/// Span fields are part of the line, so grep finds a run id or a duration
/// that lives on a span rather than on the event.
#[test]
fn render_log_entry_shows_the_span_chain_outermost_first() {
    let line = r#"{"timestamp":"t","level":"INFO","target":"x","fields":{"message":"m"},"span":{"name":"turn","ms":12},"spans":[{"name":"run","run_id":"r-7"},{"name":"turn","ms":12}]}"#;
    let rendered = render_log_entry(line).unwrap();
    assert!(
        rendered.ends_with("x: m in run{run_id=r-7}:turn{ms=12}"),
        "{rendered}"
    );
    // A line with only its current span still shows it.
    let line = r#"{"timestamp":"t","level":"INFO","target":"x","fields":{"message":"m"},"span":{"name":"turn"}}"#;
    assert!(render_log_entry(line).unwrap().ends_with("x: m in turn{}"));
}

#[test]
fn tail_read_renders_recent_entries_most_recent_last() {
    let dir = tempfile::tempdir().unwrap();
    write_log_file(
        dir.path(),
        "cairn-app.2026-06-13.jsonl",
        &[
            log_line("2026-06-13T01:00:00Z", "INFO", "x", "first"),
            log_line("2026-06-13T02:00:00Z", "ERROR", "x", "second"),
        ],
    );
    let rendered = body(dir.path(), "", paged(), &no_secrets()).unwrap();
    let lines: Vec<&str> = rendered.lines().collect();
    assert_eq!(lines.len(), 2);
    assert!(lines[0].contains("first") && lines[1].contains("second"));

    // A model's read takes the file's tail and says that its start is not
    // shown; a read from code takes the whole file.
    let long: Vec<String> = (0..=LOGS_MAX_ENTRIES)
        .map(|i| log_line("t", "INFO", "x", &format!("entry {i}")))
        .collect();
    write_log_file(dir.path(), "cairn-app.2026-06-13.jsonl", &long);
    let rendered = body(dir.path(), "", paged(), &no_secrets()).unwrap();
    let lines: Vec<&str> = rendered.lines().collect();
    assert_eq!(lines.len(), LOGS_MAX_ENTRIES + 1);
    assert!(lines[0].starts_with("(earlier entries of "), "{}", lines[0]);
    assert!(lines[1].ends_with("entry 1"), "{}", lines[1]);
    let whole = body(
        dir.path(),
        "",
        ScanLimits::for_read(ReadLimits::Whole),
        &no_secrets(),
    )
    .unwrap();
    assert_eq!(whole.lines().count(), LOGS_MAX_ENTRIES + 1);
    assert!(whole.lines().next().unwrap().ends_with("entry 0"));
}

#[test]
fn process_selects_its_file_family_and_date_pins_a_day() {
    let dir = tempfile::tempdir().unwrap();
    for (name, message) in [
        ("cairn-app.2026-06-13.jsonl", "app-entry"),
        ("cairn-cmd.2026-06-13.jsonl", "mcp-entry"),
        ("cairn-mcp.2026-06-13.jsonl", "old-mcp-entry"),
        ("cairn-orch.2026-06-13.jsonl", "orch-entry"),
        ("cairn-orch.2026-06-12.jsonl", "orch-older"),
        ("cairn-orch-sample.2026-06-13.jsonl", "sample-entry"),
        ("cairn-exec.2026-06-13.jsonl", "exec-entry"),
    ] {
        write_log_file(dir.path(), name, &[log_line("t", "INFO", "x", message)]);
    }
    let read = |query: &str| body(dir.path(), query, paged(), &no_secrets()).unwrap();

    let app = read("process=app");
    assert!(app.contains("app-entry") && !app.contains("mcp-entry"));
    let mcp = read("process=mcp");
    assert!(mcp.contains("mcp-entry") && mcp.contains("old-mcp-entry"));
    let orch = read("process=orch");
    assert!(orch.contains("orch-entry"), "{orch}");
    assert!(!orch.contains("sample-entry") && !orch.contains("orch-older"));
    assert!(read("process=orch&date=2026-06-12").contains("orch-older"));
    assert!(read("process=exec").contains("exec-entry"));

    let refused = body(dir.path(), "process=codex", paged(), &no_secrets()).unwrap_err();
    assert!(
        refused.contains("expected app, mcp, server, orch, or exec"),
        "{refused}"
    );
}

// The explicit cfg(test) keeps the channels door's origin scan, which reads
// this file apart from its declaring module, from counting this fixture's
// desktop-operator origin as a production construction.
#[cfg(test)]
#[test]
fn owner_rule_serves_only_readers_acting_for_the_install_owner() {
    assert_eq!(owner_rule(LogReader::DesktopOperator, None), Ok(()));
    assert_eq!(owner_rule(LogReader::JobRun, Some("default")), Ok(()));

    // A team-workspace run stands in for a run acting for a second person
    // until runs carry who they act for.
    let team = owner_rule(LogReader::JobRun, Some("ws-team")).unwrap_err();
    assert!(
        team.contains("cross-project record") && team.contains("team workspace"),
        "{team}"
    );
    let client = owner_rule(LogReader::ApiClient, None).unwrap_err();
    assert!(client.contains("API client"), "{client}");
    let local = owner_rule(LogReader::UnverifiedLocal, None).unwrap_err();
    assert!(local.contains("speaks for no run"), "{local}");
    let run_less = owner_rule(LogReader::RunLess, None).unwrap_err();
    assert!(run_less.contains("no verified run"), "{run_less}");

    let request = |run_id: Option<&str>, origin| McpCallbackRequest {
        run_id: run_id.map(str::to_string),
        origin,
        ..Default::default()
    };
    use cairn_common::protocol::DispatchOrigin;
    assert_eq!(
        classify_log_reader(&request(Some("run-1"), None)),
        LogReader::JobRun
    );
    assert_eq!(
        classify_log_reader(&request(None, None)),
        LogReader::RunLess
    );
    assert_eq!(
        classify_log_reader(&request(Some(""), None)),
        LogReader::RunLess
    );
    assert_eq!(
        classify_log_reader(&request(
            Some("run-1"),
            Some(DispatchOrigin::UnverifiedLocal)
        )),
        LogReader::UnverifiedLocal
    );
    assert_eq!(
        classify_log_reader(&request(None, Some(DispatchOrigin::DesktopOperator))),
        LogReader::DesktopOperator
    );
}

#[test]
fn window_seeks_to_exactly_the_entries_inside_it_despite_out_of_order_lines() {
    let dir = tempfile::tempdir().unwrap();
    let entries = synthetic_day(dir.path(), "cairn-orch", "2026-12-11", 6_000);
    let since: DateTime<Utc> = "2026-12-11T01:00:00Z".parse().unwrap();
    let until: DateTime<Utc> = "2026-12-11T01:05:00Z".parse().unwrap();
    let expected: Vec<String> = entries
        .iter()
        .filter(|(at, _)| *at >= since && *at <= until)
        .map(|(_, message)| message.clone())
        .collect();
    assert!(expected.len() > 250);

    let rendered = body(
        dir.path(),
        "process=orch&date=2026-12-11&since=01:00&until=01:05",
        paged(),
        &no_secrets(),
    )
    .unwrap();
    assert_eq!(messages(&rendered), expected);
    assert!(continuation(&rendered).is_none(), "{rendered}");

    // The same window written as instants, with no date.
    let rendered = body(
        dir.path(),
        "process=orch&since=2026-12-11T01:00:00Z&until=2026-12-11T01:05:00Z",
        paged(),
        &no_secrets(),
    )
    .unwrap();
    assert_eq!(messages(&rendered), expected);
}

#[test]
fn a_window_across_utc_midnight_reads_both_daily_files_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let first = synthetic_day(dir.path(), "cairn-exec", "2026-12-10", 86_400 / 60);
    // Only the first minutes of the second day are needed.
    let second = synthetic_day(dir.path(), "cairn-exec", "2026-12-11", 120);
    // Push the first day's entries to its last minutes so the window spans the
    // boundary: rewrite it with stamps near 23:59.
    let late: Vec<String> = first
        .iter()
        .enumerate()
        .map(|(i, _)| {
            let at = "2026-12-10T23:58:00Z".parse::<DateTime<Utc>>().unwrap()
                + TimeDelta::milliseconds(i as i64 * 80);
            log_line(
                &at.to_rfc3339_opts(SecondsFormat::Micros, true),
                "INFO",
                "t",
                &format!("late {i}"),
            )
        })
        .collect();
    write_log_file(dir.path(), "cairn-exec.2026-12-10.jsonl", &late);

    let rendered = body(
        dir.path(),
        "process=exec&since=2026-12-10T23:59:50Z&until=2026-12-11T00:00:30Z",
        paged(),
        &no_secrets(),
    )
    .unwrap();
    let shown = messages(&rendered);
    let first_of_second = shown
        .iter()
        .position(|message| message.starts_with("2026-12-11"))
        .expect("the second day is read");
    assert!(first_of_second > 0, "the first day comes first");
    assert!(shown[..first_of_second]
        .iter()
        .all(|m| m.starts_with("late ")));
    let since: DateTime<Utc> = "2026-12-11T00:00:00Z".parse().unwrap();
    let until: DateTime<Utc> = "2026-12-11T00:00:30Z".parse().unwrap();
    let expected_second: Vec<&String> = second
        .iter()
        .filter(|(at, _)| *at >= since && *at <= until)
        .map(|(_, message)| message)
        .collect();
    assert_eq!(
        shown[first_of_second..].iter().collect::<Vec<_>>(),
        expected_second
    );
}

#[test]
fn streamed_grep_matches_the_materialized_grep_over_the_same_window() {
    let dir = tempfile::tempdir().unwrap();
    synthetic_day(dir.path(), "cairn-orch", "2026-12-11", 3_000);
    let query = "process=orch&date=2026-12-11&since=00:10&until=00:30";
    let rendered = body(
        dir.path(),
        query,
        ScanLimits::for_read(ReadLimits::Whole),
        &no_secrets(),
    )
    .unwrap();
    for payload in [
        serde_json::json!({"pattern": "entry 0(07|08)\\d", "-C": 2, "head_limit": 5, "output_mode": "content"}),
        serde_json::json!({"pattern": "entry 01", "head_limit": 3, "offset": 4, "output_mode": "content"}),
        serde_json::json!({"pattern": "ENTRY 009", "-i": true, "output_mode": "count"}),
    ] {
        let parsed: GrepPayload = serde_json::from_value(payload.clone()).unwrap();
        let expected = grep_materialized_body(&rendered, &parsed).unwrap();
        let streamed = grep(
            dir.path(),
            query,
            payload,
            ScanLimits::grep(),
            &no_secrets(),
        )
        .unwrap();
        assert_eq!(streamed, expected);
    }
}

/// Page through a window until it stops offering `continue:`, returning every
/// page's entries in order.
fn read_all_pages(dir: &Path, first: &str, scan: ScanLimits) -> (Vec<String>, usize) {
    let mut query = first.to_string();
    let mut shown = Vec::new();
    let mut pages = 0;
    loop {
        pages += 1;
        assert!(pages < 200, "paging did not finish");
        let rendered = body(dir, &query, scan, &no_secrets()).unwrap();
        shown.extend(messages(&rendered));
        match continuation(&rendered) {
            Some(next) => {
                assert!(rendered.contains("(searched "), "{rendered}");
                query = next;
            }
            None => return (shown, pages),
        }
    }
}

/// A page cut between two entries less than a microsecond apart resumes at
/// the second, never at a rounded instant before the first.
#[test]
fn a_cut_inside_one_microsecond_continues_without_repeating_or_stalling() {
    let dir = tempfile::tempdir().unwrap();
    write_log_file(
        dir.path(),
        "cairn-orch.2026-12-11.jsonl",
        &[
            log_line("2026-12-11T10:00:00.000000100Z", "INFO", "t", "first"),
            log_line("2026-12-11T10:00:00.000000900Z", "INFO", "t", "second"),
            log_line("2026-12-11T10:00:01Z", "INFO", "t", "third"),
        ],
    );
    let (shown, pages) = read_all_pages(
        dir.path(),
        "process=orch&since=2026-12-11T10:00:00Z&until=2026-12-11T10:00:05Z",
        ScanLimits {
            bytes: LOGS_SCAN_BUDGET_BYTES,
            entries: Some(1),
        },
    );
    assert_eq!(shown, ["first", "second", "third"]);
    assert_eq!(pages, 3);
}

#[test]
fn an_exhausted_budget_names_its_span_and_continues_with_no_gap_or_duplicate() {
    let dir = tempfile::tempdir().unwrap();
    let entries = synthetic_day(dir.path(), "cairn-orch", "2026-12-11", 4_000);
    let since: DateTime<Utc> = "2026-12-11T00:05:00Z".parse().unwrap();
    let until: DateTime<Utc> = "2026-12-11T00:55:00Z".parse().unwrap();
    let mut expected: Vec<String> = entries
        .iter()
        .filter(|(at, _)| *at >= since && *at <= until)
        .map(|(_, message)| message.clone())
        .collect();
    expected.sort();

    for scan in [
        ScanLimits {
            bytes: 40 * 1024,
            entries: None,
        },
        ScanLimits {
            bytes: LOGS_SCAN_BUDGET_BYTES,
            entries: Some(97),
        },
    ] {
        let (mut shown, pages) = read_all_pages(
            dir.path(),
            "process=orch&since=2026-12-11T00:05:00Z&until=2026-12-11T00:55:00Z",
            scan,
        );
        assert!(pages > 3, "the limit cut the window into pages");
        let read = shown.len();
        shown.sort();
        shown.dedup();
        assert_eq!(shown.len(), read, "no entry is shown twice");
        assert_eq!(shown, expected, "every entry is shown once");
    }

    // A grep over a cut window says which span its counts cover.
    let window = grep(
        dir.path(),
        "process=orch&date=2026-12-11&grep=entry",
        serde_json::json!({"pattern": "entry", "output_mode": "count"}),
        ScanLimits {
            bytes: 64 * 1024,
            entries: None,
        },
        &no_secrets(),
    )
    .unwrap();
    assert!(
        window.body.contains("the counts above cover that span"),
        "{}",
        window.body
    );
    let next = continuation(&window.body).unwrap();
    assert!(
        next.contains("date=2026-12-11") && next.contains("grep=entry"),
        "{next}"
    );
}

#[test]
fn entries_are_scrubbed_at_read_and_grep_never_sees_the_raw_value() {
    let dir = tempfile::tempdir().unwrap();
    let secret = "sk-test-9f8e7d6c5b4a3f2e1d0c9b8a";
    write_log_file(
        dir.path(),
        "cairn-orch.2026-12-11.jsonl",
        &[
            log_line("2026-12-11T01:00:00Z", "INFO", "x", "ordinary"),
            log_line(
                "2026-12-11T01:00:01Z",
                "INFO",
                "x",
                &format!("token={secret} used"),
            ),
        ],
    );
    // Registered after the file was written.
    let registry = SecretRegistry::new();
    let _guard = registry
        .register(
            SecretId::new("test"),
            SecretCategory::ConfiguredMcp,
            "test",
            SecretMaterial::from_string(secret.to_string()),
        )
        .unwrap();
    let scrub = registry.snapshot();

    let tail = body(dir.path(), "process=orch", paged(), &scrub).unwrap();
    assert!(
        !tail.contains(secret) && tail.contains("token=[REDACTED] used"),
        "{tail}"
    );
    let window = body(dir.path(), "process=orch&since=01:00", paged(), &scrub).unwrap();
    assert!(
        !window.contains(secret) && window.contains("[REDACTED]"),
        "{window}"
    );

    let guessed = grep(
        dir.path(),
        "process=orch&date=2026-12-11",
        serde_json::json!({"pattern": secret, "output_mode": "count"}),
        ScanLimits::grep(),
        &scrub,
    )
    .unwrap();
    assert_eq!(guessed.match_count, Some(0));
    let marker = grep(
        dir.path(),
        "process=orch&date=2026-12-11",
        serde_json::json!({"pattern": "\\[REDACTED\\]", "output_mode": "content"}),
        ScanLimits::grep(),
        &scrub,
    )
    .unwrap();
    assert_eq!(marker.match_count, Some(1));
    assert!(
        marker.body.contains("token=[REDACTED] used"),
        "{}",
        marker.body
    );
}

#[test]
fn malformed_windows_are_refused_naming_the_accepted_forms() {
    let dir = tempfile::tempdir().unwrap();
    synthetic_day(dir.path(), "cairn-orch", "2026-12-11", 10);
    let refuse = |query: &str| body(dir.path(), query, paged(), &no_secrets()).unwrap_err();

    let bad = refuse("process=orch&since=yesterday");
    assert!(bad.contains("RFC 3339") && bad.contains("HH:MM"), "{bad}");
    let backwards = refuse("process=orch&date=2026-12-11&since=02:00&until=01:00");
    assert!(backwards.contains("is after until="), "{backwards}");
    let disagrees = refuse("process=orch&date=2026-12-11&since=2026-12-10T23:00:00Z");
    assert!(
        disagrees.contains("is not on date=2026-12-11"),
        "{disagrees}"
    );
    let too_long = refuse("process=orch&since=2026-12-01T00:00:00Z&until=2026-12-11T00:00:00Z");
    assert!(too_long.contains("at most 7"), "{too_long}");
    let bad_date = refuse("process=orch&date=12/11");
    assert!(bad_date.contains("YYYY-MM-DD"), "{bad_date}");
    let unknown = refuse("process=orch&level=ERROR");
    assert!(
        unknown.contains("Unsupported query parameter 'level'"),
        "{unknown}"
    );
}
