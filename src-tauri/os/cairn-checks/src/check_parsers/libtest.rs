use super::{
    printed_enumeration, rows_account_for, test_row, CheckFailure, CheckTestResult,
    ParsedCheckResult, PrintedIdentities, CARGO_TEST_PARSER,
};
use regex::Regex;
use std::sync::LazyLock;

static CARGO_RUN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^running (\d+) tests?$").unwrap());

static CARGO_RESULT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^\s*test result:\s*\w+\.\s*(\d+) passed;\s*(\d+) failed;\s*(\d+) ignored(?:;\s*(\d+) measured)?",
    )
    .unwrap()
});

static CARGO_TEST_ROW: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^test (.+?) \.\.\. (ok|FAILED|ignored)(?:,.*)?$").unwrap());

static CARGO_ROW_START: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^test (.+?) \.\.\.(?: (.*))?$").unwrap());

#[derive(Debug, Clone, Copy, Default)]
struct LibtestTally {
    passed: usize,
    failed: usize,
    ignored: usize,
    measured: usize,
}

impl LibtestTally {
    fn read(line: &str) -> Option<Self> {
        let cap = CARGO_RESULT.captures(line)?;
        let count = |at: usize| {
            cap.get(at)
                .and_then(|n| n.as_str().parse().ok())
                .unwrap_or(0)
        };
        Some(Self {
            passed: count(1),
            failed: count(2),
            ignored: count(3),
            measured: count(4),
        })
    }

    fn announced(&self) -> usize {
        self.reported() + self.measured
    }

    fn reported(&self) -> usize {
        self.passed + self.failed + self.ignored
    }

    fn accounts_for(&self, rows: &[CheckTestResult]) -> bool {
        rows_account_for(
            rows,
            self.reported(),
            self.passed,
            self.failed,
            self.ignored,
        )
    }
}

fn libtest_row(line: &str) -> Option<CheckTestResult> {
    let cap = CARGO_TEST_ROW.captures(line)?;
    let status = match &cap[2] {
        "ok" => "passed",
        "FAILED" => "failed",
        _ => "skipped",
    };
    Some(test_row(cap[1].to_string(), status, None))
}

struct PrintedRow {
    name: String,
    ignored: bool,
    first: Option<&'static str>,
    bare: Option<&'static str>,
    last: Option<&'static str>,
    contested: bool,
}

impl PrintedRow {
    fn new(name: &str, output: &str, tally: &LibtestTally) -> Self {
        let mut row = Self {
            name: name.to_string(),
            ignored: tally.ignored > 0 && (output == "ignored" || output.starts_with("ignored, ")),
            first: None,
            bare: None,
            last: None,
            contested: false,
        };
        if !row.ignored {
            row.output(output);
        }
        row
    }

    fn output(&mut self, line: &str) {
        if line.is_empty() {
            return;
        }
        // WHY: libtest writes the result straight after whatever the test printed, so output
        // without a final newline shares the result's line.
        self.last = if line.ends_with("ok") {
            Some("passed")
        } else if line.ends_with("FAILED") {
            Some("failed")
        } else {
            None
        };
        if self.last.is_some() {
            self.contested |= self.first.is_some() && self.first != self.last;
            self.first = self.first.or(self.last);
        }
        if matches!(line, "ok" | "FAILED") {
            self.bare = self.last;
        }
    }

    fn result(&self) -> Option<&'static str> {
        self.last.or(self.bare)
    }

    fn resolved(&self) -> bool {
        self.ignored || self.result().is_some()
    }
}

fn listed_as<'a>(row: &str, listed: &'a [String]) -> Option<&'a String> {
    listed.iter().find(|name| {
        row.strip_prefix(name.as_str())
            .is_some_and(|rest| rest.is_empty() || rest.starts_with(" - "))
    })
}

// WHY: a test can print `ok`, `FAILED` or `ignored` itself, and parallel tests print after one
// another's rows, so a row's own lines cannot say which result was libtest's. Its closing list and
// its tally can.
fn settled_rows(
    printed: &[PrintedRow],
    tally: &LibtestTally,
    listed: &[String],
) -> Vec<CheckTestResult> {
    let listed = |row: &PrintedRow| listed_as(&row.name, listed).is_some();
    let ignored = |ran: bool| {
        printed
            .iter()
            .filter(|row| row.ignored && !listed(row) && row.result().is_some() == ran)
            .count()
    };
    let all_ignored = tally.ignored == ignored(false) + ignored(true);
    printed
        .iter()
        .filter_map(|row| {
            let status = match row.result() {
                _ if (row.contested || row.ignored) && listed(row) => "failed",
                None if row.ignored => "skipped",
                Some(_) if row.ignored && all_ignored => "skipped",
                Some(_) if row.contested || row.ignored => "passed",
                result => result?,
            };
            Some(test_row(row.name.clone(), status, None))
        })
        .collect()
}

// WHY: inline `... FAILED` rows can be absent or garbled in captured output, while the `failures:`
// list libtest prints straight before `test result:` is stable.
fn closing_failures(lines: &[&str], tally: &LibtestTally) -> Vec<String> {
    let mut names: Option<Vec<String>> = None;
    for line in lines {
        if *line == "failures:" {
            names = Some(Vec::new());
        } else if let Some(name) = line.strip_prefix("    ") {
            if let Some(names) = &mut names {
                names.push(name.trim().to_string());
            }
        } else if !line.is_empty() {
            names = None;
        }
    }
    names.filter(|_| tally.failed > 0).unwrap_or_default()
}

fn replay_marker(line: &str) -> Option<&str> {
    line.strip_prefix("---- ")?.strip_suffix(" stdout ----")
}

fn listed_successes<'a>(lines: &'a [&'a str]) -> impl Iterator<Item = &'a str> {
    lines
        .iter()
        .scan(false, |listing, line| {
            *listing = *line == "successes:" || (*listing && line.starts_with("    "));
            Some(line.strip_prefix("    ").filter(|_| *listing))
        })
        .flatten()
}

fn failed_names(
    rows: &[CheckTestResult],
    tally: &LibtestTally,
    listed: Vec<String>,
) -> Vec<String> {
    let mut names: Vec<String> = rows
        .iter()
        .filter(|row| tally.failed > 0 && row.status == "failed")
        .filter_map(|row| match listed_as(&row.id, &listed) {
            Some(name) => Some(name.clone()),
            None => (listed.len() < tally.failed).then(|| row.id.clone()),
        })
        .collect();
    names.extend(listed);
    names
}

struct RunReading {
    rows: Vec<CheckTestResult>,
    failures: Vec<String>,
    complete: bool,
    ended: bool,
}

#[derive(Default)]
struct LibtestRun<'a> {
    announced: Option<usize>,
    lines: Vec<&'a str>,
}

impl LibtestRun<'_> {
    fn read(&self, tally: &LibtestTally) -> RunReading {
        let listed = closing_failures(&self.lines, tally);
        let mut printed: Vec<PrintedRow> = Vec::new();
        let mut after_blank = false;
        let mut closed = None;
        let mut replayed = false;
        let mut section = None;
        for line in &self.lines {
            // WHY: a test can print this heading too, so it opens the closing section only when
            // the rows before it already account for the tally.
            if after_blank
                && matches!(*line, "failures:" | "successes:")
                && printed.len() == tally.reported()
            {
                closed = Some(settled_rows(&printed, tally, &listed))
                    .filter(|rows| tally.accounts_for(rows));
                if closed.is_some() {
                    break;
                }
            }
            // WHY: libtest replays captured output from here on, so a row-like line past it could
            // stand in for a garbled row. A test can print the marker too, but not under a section
            // that lists the test it names.
            if let Some(name) = replay_marker(line) {
                replayed = match section {
                    Some("failures:") => {
                        listed.len() < tally.failed || listed.iter().any(|failed| failed == name)
                    }
                    Some(_) => listed_successes(&self.lines).any(|passed| passed == name),
                    None => false,
                };
                if replayed {
                    break;
                }
            }
            if after_blank && matches!(*line, "failures:" | "successes:") {
                section = Some(*line);
            } else if !line.is_empty() {
                section = None;
            }
            after_blank = line.is_empty();
            let start = CARGO_ROW_START
                .captures(line)
                .filter(|_| printed.last().is_none_or(PrintedRow::resolved));
            if let Some(start) = start {
                let output = start.get(2).map_or("", |rest| rest.as_str());
                if tally.measured == 0 || !output.starts_with("bench:") {
                    printed.push(PrintedRow::new(&start[1], output, tally));
                }
            } else if let Some(row) = printed.last_mut() {
                row.output(line);
            }
        }
        let ended = closed.is_some()
            || printed.last().is_none_or(PrintedRow::resolved)
            || (tally.failed > 0 && listed.len() == tally.failed);
        let (rows, complete) = match closed {
            Some(rows) => (rows, true),
            None => {
                let rows = settled_rows(&printed, tally, &listed);
                let complete = !replayed && listed.is_empty() && tally.accounts_for(&rows);
                (rows, complete)
            }
        };
        RunReading {
            failures: failed_names(&rows, tally, listed),
            rows,
            complete,
            ended,
        }
    }
}

struct LibtestReport {
    tally: LibtestTally,
    rows: Vec<CheckTestResult>,
    failures: Vec<String>,
    complete: bool,
}

impl LibtestReport {
    fn new(complete: bool) -> Self {
        Self {
            tally: LibtestTally::default(),
            rows: Vec::new(),
            failures: Vec::new(),
            complete,
        }
    }

    fn count(&mut self, tally: &LibtestTally) {
        self.tally.passed += tally.passed;
        self.tally.failed += tally.failed;
        self.tally.ignored += tally.ignored;
    }
}

fn read_libtest_runs(clean: &str) -> Option<LibtestReport> {
    let mut report = LibtestReport::new(true);
    let mut stack: Vec<LibtestRun<'_>> = Vec::new();
    let mut loose: Vec<&str> = Vec::new();
    for line in clean.lines().map(str::trim_end) {
        if let Some(cap) = CARGO_RUN.captures(line) {
            loose.clear();
            stack.push(LibtestRun {
                announced: Some(cap[1].parse().ok()?),
                lines: Vec::new(),
            });
            continue;
        }
        if let Some(tally) = LibtestTally::read(line) {
            if stack.is_empty() {
                stack.push(LibtestRun {
                    announced: None,
                    lines: std::mem::take(&mut loose),
                });
            }
            let ending = stack
                .last()
                .filter(|run| run.announced.is_none_or(|n| n == tally.announced()))
                .map(|run| run.read(&tally))
                .filter(|reading| reading.ended);
            if let Some(reading) = ending {
                stack.pop();
                if let Some(parent) = stack.last_mut() {
                    parent.lines.push(line);
                } else {
                    report.count(&tally);
                    report.complete &= reading.complete;
                    report.rows.extend(reading.rows);
                    report.failures.extend(reading.failures);
                }
                continue;
            }
        }
        if stack.is_empty() && libtest_row(line).is_some() {
            stack.push(LibtestRun::default());
        }
        match stack.last_mut() {
            Some(run) => run.lines.push(line),
            None => loose.push(line),
        }
    }
    stack.is_empty().then_some(report)
}

fn read_libtest_lines(clean: &str) -> LibtestReport {
    let mut report = LibtestReport::new(false);
    let mut listed = Vec::new();
    let mut lines = Vec::new();
    for line in clean.lines().map(str::trim_end) {
        if let Some(tally) = LibtestTally::read(line) {
            report.count(&tally);
            listed.extend(closing_failures(&lines, &tally));
            lines.clear();
            continue;
        }
        lines.push(line);
        report.rows.extend(libtest_row(line));
    }
    report.failures = failed_names(&report.rows, &report.tally, listed);
    report
}

pub(super) fn parse_cargo_test(clean: &str) -> Option<ParsedCheckResult> {
    if !clean.lines().any(|line| CARGO_RESULT.is_match(line)) {
        return None;
    }
    let report = read_libtest_runs(clean).unwrap_or_else(|| read_libtest_lines(clean));
    let mut seen = std::collections::HashSet::new();
    let failures = report
        .failures
        .into_iter()
        .filter(|name| seen.insert(name.clone()))
        .map(|name| CheckFailure {
            name,
            message: None,
        })
        .collect();
    let (tally, mut rows, complete) = (report.tally, report.rows, report.complete);
    let mut identities = PrintedIdentities::default();
    for row in &mut rows {
        row.id = identities.claim(std::mem::take(&mut row.id));
    }
    let LibtestTally {
        passed,
        failed,
        ignored,
        ..
    } = tally;
    let tallied = tally.reported();
    let (tests, ingestion) = printed_enumeration(rows, complete, tallied);
    Some(ParsedCheckResult {
        schema_version: 1,
        complete,
        selection: "unknown".to_string(),
        tests,
        undeclared_skips: 0,
        parser: CARGO_TEST_PARSER.to_string(),
        passed,
        failed,
        skipped: ignored,
        suite_failures: 0,
        phases: None,
        deferred: 0,
        report: None,
        failures,
        unverified: None,
        lint_findings: None,
        target_triple: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: Some(ingestion),
    })
}

#[cfg(test)]
mod tests {
    use super::super::parse_check_output;
    use super::*;

    const CARGO_TEST_FIXTURE: &str = "\
running 5 tests
test tests::ignored_one ... ignored
test tests::passes_one ... ok
test tests::fails_panic ... FAILED
test tests::fails_math ... FAILED
test tests::passes_two ... ok

failures:
    tests::fails_math
    tests::fails_panic

test result: FAILED. 2 passed; 2 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.00s";

    #[test]
    fn rust_parser_falls_back_to_cargo_test() {
        let r = parse_check_output("bun run test:rust:nextest", CARGO_TEST_FIXTURE).unwrap();
        assert_eq!(r.parser, CARGO_TEST_PARSER);
        assert!(r.is_test_runner());
        assert_eq!(r.passed, 2);
        assert_eq!(r.failed, 2);
        assert_eq!(r.skipped, 1);
        let names: Vec<&str> = r.failures.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, vec!["tests::fails_panic", "tests::fails_math"]);
        assert!(r.complete);
        let rows: Vec<(&str, &str)> = r
            .tests
            .iter()
            .map(|t| (t.id.as_str(), t.status.as_str()))
            .collect();
        assert_eq!(
            rows,
            [
                ("tests::ignored_one", "skipped"),
                ("tests::passes_one", "passed"),
                ("tests::fails_panic", "failed"),
                ("tests::fails_math", "failed"),
                ("tests::passes_two", "passed"),
            ]
        );
    }

    #[test]
    fn one_test_path_in_two_libtest_binaries_keeps_both_rows() {
        let output = "\
running 1 test
test tests::it_works ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out

running 3 tests
test tests::it_works ... ok
test tests::needs_network ... ignored, needs a network
test src/lib.rs - item (line 3) ... ok

test result: ok. 2 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out";
        let parsed = parse_check_output("cargo test --workspace", output).unwrap();
        assert!(parsed.complete);
        let ids: Vec<&str> = parsed.tests.iter().map(|t| t.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                "tests::it_works",
                "tests::it_works (#2)",
                "tests::needs_network",
                "src/lib.rs - item (line 3)",
            ]
        );
        assert_eq!(parsed.tests[2].status, "skipped");
    }

    #[test]
    fn a_cargo_tally_without_its_rows_says_what_it_did_not_enumerate() {
        let output = "test result: ok. 228 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out";
        let parsed = parse_check_output("cargo test", output).unwrap();
        assert!(!parsed.complete);
        assert!(parsed.tests.is_empty());
        let ingestion = parsed.ingestion.unwrap();
        assert_eq!((ingestion.kept, ingestion.unenumerated), (0, 229));
    }

    fn libtest_tally(passed: usize, failed: usize, filtered: usize) -> String {
        let word = if failed == 0 { "ok" } else { "FAILED" };
        format!("test result: {word}. {passed} passed; {failed} failed; 0 ignored; 0 measured; {filtered} filtered out; finished in 0.66s\n")
    }

    fn parent_row(name: &str, child_passes: bool, result: &str) -> String {
        let (row, list, tally) = if child_passes {
            ("ok", String::new(), libtest_tally(1, 0, 4))
        } else {
            (
                "FAILED",
                format!("failures:\n\nfailures:\n    {name}\n\n"),
                libtest_tally(0, 1, 4),
            )
        };
        format!(
            "test {name} ... \nrunning 1 test\ntest {name} ... {row}\n\n{list}{tally}\n{result}\n"
        )
    }

    fn rust_linux_output() -> String {
        let parents: String = [
            "a_password_field_is_named_by_its_role_number_and_withheld",
            "a_session_that_switches_accessibility_off_reports_it_in_health",
            "a_withholding_provider_is_woken_at_its_root_waited_for_and_asked_once",
            "look_ocr_coordinates_and_screenshot_text_click_cross_the_real_linux_route",
            "missing_tesseract_preserves_semantics_and_reports_remediation",
        ]
        .iter()
        .map(|name| parent_row(name, true, "ok"))
        .collect();
        format!(
            "\nrunning 5 tests\n{parents}\n{}\n\nrunning 0 tests\n\n{}\n\nrunning 1 test\ntest the_x11_session_reads_activates_dispatches_and_restores_the_foreground ... ok\n\n{}\naxon-linux-0.5.0-linux-x86_64.tar.gz: OK\n\n\nstderr:\n   Doc-tests axon_linux\n",
            libtest_tally(5, 0, 0),
            libtest_tally(0, 0, 5),
            libtest_tally(1, 0, 0),
        )
    }

    fn cargo_rows(parsed: &ParsedCheckResult) -> Vec<(&str, &str)> {
        parsed
            .tests
            .iter()
            .map(|t| (t.id.as_str(), t.status.as_str()))
            .collect()
    }

    fn failure_names(parsed: &ParsedCheckResult) -> Vec<&str> {
        parsed.failures.iter().map(|f| f.name.as_str()).collect()
    }

    #[test]
    fn a_child_run_inside_a_test_is_that_tests_output() {
        let parsed = parse_check_output("cargo test", &rust_linux_output()).unwrap();
        assert!(parsed.complete);
        assert_eq!((parsed.passed, parsed.failed, parsed.skipped), (6, 0, 0));
        assert_eq!(parsed.tests.len(), 6);
        assert!(parsed
            .tests
            .iter()
            .all(|test| test.status == "passed" && !test.id.contains('#')));
        assert_eq!(parsed.ingestion.unwrap().unenumerated, 0);
    }

    #[test]
    fn an_outer_result_stands_whatever_its_child_run_reported() {
        let output = format!(
            "running 2 tests\n{}{}\nfailures:\n\n---- outer_fails stdout ----\nchild true\n\nfailures:\n    outer_fails\n\n{}",
            parent_row("child_fails", false, "ok"),
            parent_row("outer_fails", true, "FAILED"),
            libtest_tally(1, 1, 0),
        );
        let parsed = parse_check_output("cargo test", &output).unwrap();
        assert!(parsed.complete);
        assert_eq!(
            cargo_rows(&parsed),
            [("child_fails", "passed"), ("outer_fails", "failed")]
        );
        assert_eq!((parsed.passed, parsed.failed), (1, 1));
        assert_eq!(failure_names(&parsed), ["outer_fails"]);
    }

    #[test]
    fn output_between_a_name_and_its_result_leaves_the_row_whole() {
        let output = format!(
            "running 6 tests\ntest line ... hello\nok\ntest glued ... partialok\ntest says_ok_then_fails ... first\nok\nFAILED\ntest lists ... \nfailures:\ntest helper ... ok\nok\ntest skipped ... ignored, why\ntest glued_later ... one\ntwoFAILED\n\nfailures:\n\nfailures:\n    glued_later\n    says_ok_then_fails\n\n{}",
            "test result: FAILED. 3 passed; 2 failed; 1 ignored; 0 measured; 0 filtered out"
        );
        let parsed = parse_check_output("cargo test", &output).unwrap();
        assert!(parsed.complete);
        assert_eq!(
            cargo_rows(&parsed),
            [
                ("line", "passed"),
                ("glued", "passed"),
                ("says_ok_then_fails", "failed"),
                ("lists", "passed"),
                ("skipped", "skipped"),
                ("glued_later", "failed"),
            ]
        );
        assert_eq!(
            failure_names(&parsed),
            ["says_ok_then_fails", "glued_later"]
        );
    }

    #[test]
    fn a_row_that_saw_both_results_takes_the_one_libtest_lists() {
        let single_threaded =
            "test a_fails ... ok\nFAILED\ntest b_passes - should panic ... FAILED\nok\n";
        let parallel =
            "test a_fails ... FAILED\nlooks ok\ntest b_passes - should panic ... ok\nFAILED\n";
        for rows in [single_threaded, parallel] {
            for header in ["running 2 tests\n", ""] {
                let output = format!(
                    "{header}{rows}\nfailures:\n\nfailures:\n    a_fails\n\n{}",
                    libtest_tally(1, 1, 0)
                );
                let parsed = parse_check_output("cargo test", &output).unwrap();
                assert!(parsed.complete, "{output}");
                assert_eq!(
                    cargo_rows(&parsed),
                    [("a_fails", "failed"), ("b_passes - should panic", "passed")]
                );
                assert_eq!(failure_names(&parsed), ["a_fails"]);
            }
        }
    }

    #[test]
    fn a_stray_line_after_a_row_neither_loses_nor_changes_it() {
        for last in [
            "test last ... FAILED\nstray\n",
            "test last ... ok\nstill printing\n\nfailures:\nmine\nFAILED\n",
        ] {
            let output = format!(
                "running 2 tests\ntest first ... ok\nstray\n{last}\nfailures:\n\n---- last stdout ----\nlooks ok\n\nfailures:\n    last\n\n{}",
                libtest_tally(1, 1, 0)
            );
            let parsed = parse_check_output("cargo test", &output).unwrap();
            assert!(parsed.complete, "{output}");
            assert_eq!(
                cargo_rows(&parsed),
                [("first", "passed"), ("last", "failed")]
            );
            assert_eq!(failure_names(&parsed), ["last"]);
        }

        let passing = format!(
            "running 1 test\ntest only ... ok\nstray\n\n{}",
            libtest_tally(1, 0, 0)
        );
        let parsed = parse_check_output("cargo test", &passing).unwrap();
        assert!(parsed.complete);
        assert_eq!(cargo_rows(&parsed), [("only", "passed")]);
    }

    #[test]
    fn a_passing_test_may_print_ignored_or_a_closing_heading() {
        for (rows, ignored) in [
            ("test a ... ignored\nok\ntest b ... ok\n", 0),
            (
                "test a ... ignored\nok\ntest b ... ok\ntest c ... ignored, why\n",
                1,
            ),
            ("test a ... ok\ntest b ... FAILED\n\nfailures:\nok\n", 0),
            (
                "test a ... ok\ntest b ... ok\ntest c ... ignored\nlooks ok\n",
                1,
            ),
        ] {
            let output = format!(
                "running {} tests\n{rows}\ntest result: ok. 2 passed; 0 failed; {ignored} ignored; 0 measured; 0 filtered out",
                2 + ignored
            );
            let parsed = parse_check_output("cargo test", &output).unwrap();
            assert!(parsed.complete, "{output}");
            let mut expected = vec![("a", "passed"), ("b", "passed")];
            expected.extend((ignored == 1).then_some(("c", "skipped")));
            assert_eq!(cargo_rows(&parsed), expected, "{output}");
            assert!(parsed.failures.is_empty());
        }
    }

    #[test]
    fn a_run_with_a_garbled_row_still_names_its_listed_failures() {
        let child = parent_row("child", false, "looks ok");
        for (garbled, last, listed, tally, names) in [
            ("FAILED", "ok", "    b\n", libtest_tally(2, 1, 0), vec!["b"]),
            ("ok", "FAILED", "    c\n", libtest_tally(2, 1, 0), vec!["c"]),
            (
                "FAILED",
                "FAILED",
                "    b\n    c\n",
                libtest_tally(1, 2, 0),
                vec!["c", "b"],
            ),
        ] {
            for captured in [
                "panicked\n",
                "looks ok\nok\n",
                "test helper ... FAILED\n",
                "test helper ... ok\n",
                child.as_str(),
            ] {
                let output = format!(
                    "running 3 tests\ntest a ... ok\nnoise test b ... {garbled}\ntest c ... {last}\n\nfailures:\n\n---- {} stdout ----\n{captured}\n\nfailures:\n{listed}\n{tally}",
                    names[0]
                );
                let parsed = parse_check_output("cargo test", &output).unwrap();
                assert!(!parsed.complete, "{output}");
                assert_eq!(parsed.failed, names.len());
                assert_eq!(failure_names(&parsed), names, "{output}");
            }
        }
    }

    #[test]
    fn a_replay_marker_counts_only_in_a_section_the_run_lists() {
        for printed in [
            "hello\n---- example stdout ----\nok\n",
            "\n\nfailures:\n\n---- example stdout ----\nok\n",
            "\n\nsuccesses:\n\n---- example stdout ----\nok\n",
        ] {
            for (last, closing, tally) in [
                ("ok", "", libtest_tally(2, 0, 0)),
                (
                    "FAILED",
                    "\nfailures:\n\n---- b stdout ----\nlooks ok\n\nfailures:\n    b\n",
                    libtest_tally(1, 1, 0),
                ),
            ] {
                let output = format!(
                    "running 2 tests\ntest a ... {printed}test b ... {last}\n{closing}\n{tally}"
                );
                let parsed = parse_check_output("cargo test", &output).unwrap();
                assert!(parsed.complete, "{output}");
                let status = if last == "ok" { "passed" } else { "failed" };
                assert_eq!(cargo_rows(&parsed), [("a", "passed"), ("b", status)]);
            }
        }

        let shown = format!(
            "running 2 tests\nnoise test a ... ok\ntest b ... ok\n\nsuccesses:\n\n---- a stdout ----\ntest helper ... ok\n\n\nsuccesses:\n    a\n    b\n\n{}",
            libtest_tally(2, 0, 0)
        );
        let parsed = parse_check_output("cargo test", &shown).unwrap();
        assert!(!parsed.complete);
        assert!(parsed.tests.is_empty());
    }

    #[test]
    fn a_failures_list_a_passing_test_printed_is_not_the_runs() {
        let output = format!(
            "running 2 tests\ntest prints ... \nfailures:\n    inner\n\n{}\nok\n{}\nfailures:\n\nfailures:\n    outer\n\n{}",
            libtest_tally(0, 1, 4),
            parent_row("outer", false, "FAILED"),
            libtest_tally(1, 1, 0),
        );
        let parsed = parse_check_output("cargo test", &output).unwrap();
        assert!(parsed.complete);
        assert_eq!(failure_names(&parsed), ["outer"]);
    }

    #[test]
    fn the_closing_section_is_not_the_last_tests_output() {
        let captured_child = parent_row("last", true, "looks ok");
        for captured in ["looks ok\nok\n", captured_child.as_str()] {
            let output = format!(
                "running 1 test\ntest last ... own\n\nfailures:\nmine\nFAILED\n\nfailures:\n\n---- last stdout ----\n{captured}\nfailures:\n    last\n\n{}",
                libtest_tally(0, 1, 0),
            );
            let parsed = parse_check_output("cargo test", &output).unwrap();
            assert!(parsed.complete, "{output}");
            assert_eq!(cargo_rows(&parsed), [("last", "failed")]);
            assert_eq!(failure_names(&parsed), ["last"]);
        }
    }

    #[test]
    fn a_libtest_run_missing_its_end_or_a_row_is_incomplete() {
        let whole = rust_linux_output();
        let after_first_child = whole.find("finished in 0.66s\n").unwrap() + 18;
        let before_outer_tally = whole.find("test result: ok. 5 passed").unwrap();
        let second = parent_row(
            "a_session_that_switches_accessibility_off_reports_it_in_health",
            true,
            "ok",
        );
        assert!(whole.contains(&second));
        for output in [
            whole[..after_first_child].to_string(),
            whole[..before_outer_tally].to_string(),
            whole.replace(&second, ""),
            whole.replace(&second, second.strip_suffix("ok\n").unwrap()),
        ] {
            let parsed = parse_check_output("cargo test", &output).unwrap();
            assert!(!parsed.complete, "{output}");
            assert!(parsed.tests.is_empty());
        }
    }

    #[test]
    fn cargo_test_collects_failure_summaries_across_binaries_and_dedupes() {
        let output = "\
running 1 test

failures:

---- alpha::breaks stdout ----
    panic output that is not a test name

failures:
    alpha::breaks

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out

running 2 tests
test alpha::breaks ... FAILED
test beta::also_breaks ... FAILED

failures:
    alpha::breaks
    beta::also_breaks

test result: FAILED. 0 passed; 2 failed; 0 ignored; 0 measured; 0 filtered out

running 1 test

failures:
    src/lib.rs - module::item (line 42)

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out";
        let parsed = parse_check_output("cargo test --workspace", output).unwrap();
        let names: Vec<&str> = parsed.failures.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "alpha::breaks",
                "beta::also_breaks",
                "src/lib.rs - module::item (line 42)",
            ]
        );
        assert_eq!(parsed.failed, 4);
    }
}
