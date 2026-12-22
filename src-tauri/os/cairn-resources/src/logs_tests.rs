use super::*;
use cairn_common::security::{SecretCategory, SecretId, SecretMaterial, SecretRegistry};
use cairn_mcp::handlers::search::grep_materialized_body;

fn params(query: &str) -> Vec<QueryParam> {
    if query.is_empty() {
        return Vec::new();
    }
    cairn_common::query::parse_query_params(query).unwrap()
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

fn running() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(false))
}

fn out_of_time() -> ScanLimits {
    ScanLimits {
        time: Duration::ZERO,
        ..ScanLimits::grep()
    }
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
    logs_body(dir, &parsed, &params, scan, scrub, &running())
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
    grep_logs_window(dir, &parsed, &params, &payload, scan, scrub, &running())
}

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
            (
                at,
                format!("{day} entry {i:05} {prefix} {}", "x".repeat(120)),
            )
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

#[test]
fn render_log_entry_shows_the_span_chain_outermost_first() {
    let line = r#"{"timestamp":"t","level":"INFO","target":"x","fields":{"message":"m"},"span":{"name":"turn","ms":12},"spans":[{"name":"run","run_id":"r-7"},{"name":"turn","ms":12}]}"#;
    let rendered = render_log_entry(line).unwrap();
    assert!(
        rendered.ends_with("x: m in run{run_id=r-7}:turn{ms=12}"),
        "{rendered}"
    );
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

    for bad in ["process=codex", "process=orch,codex", "process=orch,"] {
        let refused = body(dir.path(), bad, paged(), &no_secrets()).unwrap_err();
        assert!(
            refused.contains("expected app, mcp, server, orch, exec, a comma list of them, or all"),
            "{bad}: {refused}"
        );
    }

    let all = LogsQuery::parse(&params("process=all")).unwrap();
    assert_eq!(all.processes, LogProcess::ALL);
    let every = read("process=all");
    for message in ["app-entry", "mcp-entry", "orch-entry", "exec-entry"] {
        assert!(every.contains(message), "{every}");
    }
    let repeated = LogsQuery::parse(&params("process=orch, orch")).unwrap();
    assert_eq!(repeated.processes, [LogProcess::Orch]);
    assert!(!repeated.tagged());
    assert!(read("process=orch,orch").starts_with("t INFO"));
    assert_eq!(
        read("process=server,exec&date=2026-06-01"),
        format!(
            "No server, exec log file for 2026-06-01 in {}",
            dir.path().display()
        )
    );
}

#[test]
fn a_merged_read_is_the_owners_when_any_family_is() {
    let owner_only = |query: &str| LogsQuery::parse(&params(query)).unwrap().owner_only();
    for query in ["process=orch,exec", "process=app,exec", "process=all"] {
        assert!(owner_only(query), "{query}");
    }
    assert!(!owner_only("process=app,mcp"));
    assert!(!owner_only(""));
}

#[test]
fn several_processes_merge_by_timestamp_and_tag_each_line() {
    let dir = tempfile::tempdir().unwrap();
    let at = |time: &str| format!("2026-12-11T{time}Z");
    write_log_file(
        dir.path(),
        "cairn-orch.2026-12-11.jsonl",
        &[
            log_line(&at("01:00:00"), "INFO", "t", "o1"),
            log_line(&at("01:00:02"), "INFO", "t", "o2"),
            log_line(&at("01:00:04"), "INFO", "t", "o3"),
        ],
    );
    write_log_file(
        dir.path(),
        "cairn-exec.2026-12-11.jsonl",
        &[
            log_line(&at("01:00:01"), "INFO", "t", "e1"),
            log_line(&at("01:00:02"), "INFO", "t", "e2"),
            log_line(&at("01:00:05"), "INFO", "t", "e3"),
        ],
    );
    let window = "&since=2026-12-11T01:00:00Z&until=2026-12-11T01:00:10Z";
    let read = |query: &str| body(dir.path(), query, paged(), &no_secrets()).unwrap();
    let tags = |rendered: &str| -> Vec<String> {
        rendered
            .lines()
            .map(|line| line.split_once(' ').unwrap().0.to_string())
            .collect()
    };

    for rendered in [
        read(&format!("process=orch,exec{window}")),
        read("process=orch,exec"),
    ] {
        assert_eq!(messages(&rendered), ["o1", "e1", "o2", "e2", "o3", "e3"]);
        assert_eq!(
            tags(&rendered),
            ["[orch]", "[exec]", "[orch]", "[exec]", "[orch]", "[exec]"]
        );
    }
    let reversed = read(&format!("process=exec,orch{window}"));
    assert_eq!(messages(&reversed), ["o1", "e1", "e2", "o2", "o3", "e3"]);

    let single = read(&format!("process=orch{window}"));
    assert_eq!(
        single,
        ["o1", "o2", "o3"]
            .iter()
            .zip(["01:00:00", "01:00:02", "01:00:04"])
            .map(|(message, time)| format!("{} INFO  t: {message}", at(time)))
            .collect::<Vec<_>>()
            .join("\n")
    );

    let found = grep(
        dir.path(),
        &format!("process=orch,exec{window}"),
        serde_json::json!({"pattern": "t: ", "exclude": "\\[exec\\].*e2", "output_mode": "content"}),
        ScanLimits::grep(),
        &no_secrets(),
    )
    .unwrap();
    assert_eq!(found.match_count, Some(5), "{}", found.body);
    assert!(
        found.body.contains("[exec]") && !found.body.contains("e2"),
        "{}",
        found.body
    );
}

#[test]
fn a_merge_orders_a_familys_skewed_lines_in_time() {
    let dir = tempfile::tempdir().unwrap();
    write_log_file(
        dir.path(),
        "cairn-orch.2026-12-11.jsonl",
        &[
            log_line("2026-12-11T01:00:10Z", "INFO", "t", "o10"),
            log_line("2026-12-11T01:00:08.500Z", "INFO", "t", "o08"),
        ],
    );
    write_log_file(
        dir.path(),
        "cairn-exec.2026-12-11.jsonl",
        &[log_line("2026-12-11T01:00:09Z", "INFO", "t", "e09")],
    );
    let read = |query: &str| body(dir.path(), query, paged(), &no_secrets()).unwrap();
    for query in [
        "process=orch,exec&since=2026-12-11T01:00:00Z&until=2026-12-11T01:00:20Z",
        "process=orch,exec",
    ] {
        assert_eq!(messages(&read(query)), ["o08", "e09", "o10"], "{query}");
    }
    assert_eq!(
        messages(&read(
            "process=orch&since=2026-12-11T01:00:00Z&until=2026-12-11T01:00:20Z"
        )),
        ["o10", "o08"]
    );
}

#[test]
fn a_merged_tail_keeps_the_last_entries_across_its_processes() {
    let dir = tempfile::tempdir().unwrap();
    let lines = |family: &str, offset: usize| -> Vec<String> {
        (0..LOGS_MAX_ENTRIES)
            .map(|i| {
                let at = "2026-12-11T00:00:00Z".parse::<DateTime<Utc>>().unwrap()
                    + TimeDelta::seconds((2 * i + offset) as i64);
                log_line(
                    &at.to_rfc3339_opts(SecondsFormat::Secs, true),
                    "INFO",
                    "t",
                    &format!("{family} {i}"),
                )
            })
            .collect()
    };
    write_log_file(dir.path(), "cairn-orch.2026-12-11.jsonl", &lines("orch", 0));
    write_log_file(dir.path(), "cairn-exec.2026-12-11.jsonl", &lines("exec", 1));
    let rendered = body(dir.path(), "process=orch,exec", paged(), &no_secrets()).unwrap();
    let shown = messages(&rendered);
    assert_eq!(shown.len(), LOGS_MAX_ENTRIES);
    assert_eq!(
        shown.first().unwrap(),
        &format!("orch {}", LOGS_MAX_ENTRIES / 2)
    );
    assert_eq!(
        shown.last().unwrap(),
        &format!("exec {}", LOGS_MAX_ENTRIES - 1)
    );
    assert!(
        rendered.starts_with("(earlier merged entries are not shown"),
        "{}",
        rendered.lines().next().unwrap()
    );
}

#[test]
fn a_merged_window_continues_with_no_gap_or_duplicate() {
    let dir = tempfile::tempdir().unwrap();
    let since: DateTime<Utc> = "2026-12-11T00:05:00Z".parse().unwrap();
    let until: DateTime<Utc> = "2026-12-11T00:35:00Z".parse().unwrap();
    let mut expected: Vec<String> = ["cairn-orch", "cairn-exec"]
        .into_iter()
        .flat_map(|prefix| synthetic_day(dir.path(), prefix, "2026-12-11", 2_400))
        .filter(|(at, _)| *at >= since && *at <= until)
        .map(|(_, message)| message)
        .collect();
    expected.sort();

    for scan in [
        ScanLimits {
            bytes: 40 * 1024,
            entries: None,
            ..ScanLimits::grep()
        },
        ScanLimits {
            bytes: LOGS_SCAN_BUDGET_BYTES,
            entries: Some(97),
            ..ScanLimits::grep()
        },
    ] {
        let (mut shown, pages) = read_all_pages(
            dir.path(),
            "process=orch,exec&since=2026-12-11T00:05:00Z&until=2026-12-11T00:35:00Z",
            scan,
        );
        assert!(pages > 3, "the limit cut the window into pages");
        let read = shown.len();
        shown.sort();
        shown.dedup();
        assert_eq!(shown.len(), read, "no entry is shown twice");
        assert_eq!(shown, expected, "every entry is shown once");
    }
}

// WHY: the explicit cfg(test) keeps the channels door's origin scan, which reads
// this file apart from its module, from counting this fixture as a production origin.
#[cfg(test)]
#[test]
fn owner_rule_serves_only_readers_acting_for_the_install_owner() {
    assert_eq!(owner_rule(LogReader::DesktopOperator, None), Ok(()));
    assert_eq!(owner_rule(LogReader::JobRun, Some("default")), Ok(()));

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
    let second = synthetic_day(dir.path(), "cairn-exec", "2026-12-11", 120);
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
        serde_json::json!({"pattern": "entry 01", "exclude": "entry 01[2-5]", "head_limit": 4, "offset": 3, "output_mode": "content"}),
        serde_json::json!({"pattern": "ENTRY 00", "exclude": "ENTRY 00[0-8]", "-i": true, "output_mode": "count"}),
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
            ..ScanLimits::grep()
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
            ..ScanLimits::grep()
        },
        ScanLimits {
            bytes: LOGS_SCAN_BUDGET_BYTES,
            entries: Some(97),
            ..ScanLimits::grep()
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

    let window = grep(
        dir.path(),
        "process=orch&date=2026-12-11&grep=entry",
        serde_json::json!({"pattern": "entry", "output_mode": "count"}),
        ScanLimits {
            bytes: 64 * 1024,
            entries: None,
            ..ScanLimits::grep()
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

    let window = grep(
        dir.path(),
        "process=orch&date=2026-12-11&grep=ENTRY&exclude=ENTRY 000&-i",
        serde_json::json!({"pattern": "ENTRY", "exclude": "ENTRY 000", "-i": true, "output_mode": "count"}),
        ScanLimits {
            bytes: 64 * 1024,
            entries: None,
            ..ScanLimits::grep()
        },
        &no_secrets(),
    )
    .unwrap();
    let next = continuation(&window.body).unwrap();
    assert!(
        next.contains("exclude=ENTRY 000") && next.contains("-i"),
        "{next}"
    );

    let query = "process=orch&date=2026-12-11&grep=entry&exclude=noise%26until=01:02";
    let first = params(query);
    assert_eq!(
        first.iter().find(|p| p.key == "exclude").unwrap().value,
        "noise&until=01:02"
    );
    let window = grep(
        dir.path(),
        query,
        serde_json::json!({"pattern": "entry", "exclude": "noise&until=01:02", "output_mode": "count"}),
        ScanLimits {
            bytes: 64 * 1024,
            entries: None,
            ..ScanLimits::grep()
        },
        &no_secrets(),
    )
    .unwrap();
    let next = params(&continuation(&window.body).unwrap());
    assert_eq!(
        next.iter().find(|p| p.key == "exclude").unwrap().value,
        "noise&until=01:02"
    );
    assert!(!next.iter().any(|p| p.key == "until"), "{next:?}");
}

#[test]
fn a_spent_time_bound_continues_with_no_gap_or_duplicate() {
    let dir = tempfile::tempdir().unwrap();
    let entries = synthetic_day(dir.path(), "cairn-orch", "2026-12-11", 60);
    let mut expected: Vec<String> = entries.into_iter().map(|(_, message)| message).collect();
    expected.sort();
    let query = "process=orch&date=2026-12-11&since=00:00";
    let first = body(dir.path(), query, out_of_time(), &no_secrets()).unwrap();
    assert!(first.contains("time bound"), "{first}");
    let (mut shown, pages) = read_all_pages(dir.path(), query, out_of_time());
    assert!(pages > 10, "{pages}");
    shown.sort();
    assert_eq!(shown, expected);
}

#[test]
fn a_spent_bound_moves_past_lines_that_yield_no_entry() {
    let dir = tempfile::tempdir().unwrap();
    let broken =
        |second: usize| format!(r#"{{"timestamp":"2026-12-11T10:00:{second:02}Z","level""#);
    let mut lines = vec![log_line("2026-12-11T09:59:59Z", "INFO", "t", "before")];
    lines.extend((0..50).map(|index| format!("torn line {index}")));
    lines.extend((0..20).map(broken));
    lines.push(log_line("2026-12-11T10:00:30Z", "INFO", "t", "found"));
    lines.push("torn tail".to_string());
    write_log_file(dir.path(), "cairn-orch.2026-12-11.jsonl", &lines);

    let no_bytes = ScanLimits {
        bytes: 0,
        ..ScanLimits::grep()
    };
    for scan in [out_of_time(), no_bytes] {
        let query = "process=orch&date=2026-12-11&since=09:59:59.5";
        let first = body(dir.path(), query, scan, &no_secrets()).unwrap();
        assert_eq!(messages(&first), Vec::<String>::new());
        assert!(
            first.contains("50 lines without a timestamp were not searched"),
            "{first}"
        );
        assert!(
            continuation(&first)
                .unwrap()
                .contains("since=2026-12-11T10:00:00Z"),
            "{first}"
        );
        let (shown, _) = read_all_pages(dir.path(), query, scan);
        assert_eq!(shown, ["found"]);
    }
}

#[test]
fn a_cancelled_scan_reads_no_further() {
    let dir = tempfile::tempdir().unwrap();
    synthetic_day(dir.path(), "cairn-orch", "2026-12-11", 100);
    let query = LogsQuery::parse(&params("process=orch&date=2026-12-11&since=00:00")).unwrap();
    let plan = plan_window(dir.path(), &query).unwrap();
    let cancelled = running();
    let mut stream = WindowStream::new(
        &plan,
        ScanLimits::grep(),
        no_secrets(),
        Arc::clone(&cancelled),
    );
    assert!(stream.next_entry().unwrap().is_some());
    let scanned = stream.scanned;
    cancelled.store(true, Ordering::Relaxed);
    let error = loop {
        match stream.next_entry() {
            Ok(entry) => assert!(entry.is_some(), "the scan ran to its end"),
            Err(error) => break error,
        }
    };
    assert!(error.to_string().contains("cancelled"), "{error}");
    assert_eq!(stream.scanned, scanned);
}

#[tokio::test]
async fn dropping_the_read_tells_its_scan_to_stop() {
    let (started, running) = tokio::sync::oneshot::channel();
    let (stopped, ended) = tokio::sync::oneshot::channel();
    let read = tokio::spawn(cancellable_scan(move |cancelled| {
        started.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while check_cancelled(cancelled).is_ok() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        let _ = stopped.send(check_cancelled(cancelled).is_err());
    }));
    running.await.unwrap();
    read.abort();
    assert!(ended.await.unwrap(), "the scan outlived its read");
}

#[test]
fn grep_cost_does_not_follow_the_number_of_registered_secrets() {
    let dir = tempfile::tempdir().unwrap();
    let count = 10_000;
    synthetic_day(dir.path(), "cairn-orch", "2026-12-11", count);
    let token = |index: usize| {
        let mixed = (index as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        format!("{mixed:016x}{:016x}", mixed.rotate_left(29) ^ 0x5bd1_e995)
    };
    let timed = |secrets: usize| {
        let registry = SecretRegistry::new();
        for index in 0..secrets {
            registry
                .register(
                    SecretId::new(format!("bearer-{index}")),
                    SecretCategory::CallbackCredential,
                    "test",
                    SecretMaterial::from_string(token(index)),
                )
                .unwrap()
                .retain_for_process();
        }
        let scrub = registry.snapshot();
        let started = Instant::now();
        let window = grep(
            dir.path(),
            "process=orch&date=2026-12-11",
            serde_json::json!({"pattern": "entry", "output_mode": "count"}),
            ScanLimits::grep(),
            &scrub,
        )
        .unwrap();
        assert_eq!(window.match_count, Some(count));
        started.elapsed()
    };
    let few = timed(1);
    let many = timed(1_000);
    assert!(
        many < few * 4 + Duration::from_millis(500),
        "1 secret: {few:?}, 1000 secrets: {many:?}"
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

    let excluded = |exclude: &str| {
        grep(
            dir.path(),
            "process=orch&date=2026-12-11",
            serde_json::json!({"pattern": "token", "exclude": exclude, "output_mode": "count"}),
            ScanLimits::grep(),
            &scrub,
        )
        .unwrap()
        .match_count
    };
    assert_eq!(excluded(secret), Some(1));
    assert_eq!(excluded("\\[REDACTED\\]"), Some(0));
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
    let unknown = LogsQuery::parse(&[QueryParam {
        key: "level".into(),
        value: "ERROR".into(),
    }])
    .unwrap_err();
    assert!(
        unknown.contains("Unsupported query parameter 'level'"),
        "{unknown}"
    );
}
