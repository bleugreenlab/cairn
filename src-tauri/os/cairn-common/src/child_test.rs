//! Reporting a test that ran again in a child process.
//!
//! A test that needs a private process (its own environment, resource limits,
//! or panic hook) runs itself, or another test, again through this same test
//! binary and fails when the child does. The child is a libtest run like the
//! parent, so its output holds `running 1 test` and `test <name> ... FAILED`
//! lines. nextest's libtest-json reporter keeps a failed test's output only up
//! to the line `test <name> ... FAILED` (`strip_human_stdout_or_combined`), so a
//! parent that panics with the child's output dumped as-is has its recorded
//! failure end at the child's header, before the child's own panic.
//!
//! [`report`] is the one shape such a failure takes: the cause leads, with no
//! blank line before it, and every line of the dump is indented so none can
//! match the reporter's end marker. [`assert_passed`] is the check every
//! re-running test makes with it.

use std::process::Output;

/// How many panics, and how many lines of each, lead a child's report.
const LEAD_PANICS: usize = 4;
const LEAD_PANIC_LINES: usize = 12;

/// A child test run's failure as the parent panics with it: `headline` (which
/// may span lines), then the child's own panics and any libtest slow-test
/// notice, then its whole output, stdout then stderr, each line prefixed
/// `  | `. `name` is the libtest name the child ran.
pub fn report(headline: &str, name: &str, stdout: &str, stderr: &str) -> String {
    let output = format!("{stdout}\n{stderr}");
    let lines: Vec<&str> = output.lines().collect();
    let mut report = vec![headline.to_owned()];
    let mut panics = 0;
    let mut at = 0;
    while at < lines.len() {
        let line = lines[at];
        at += 1;
        if line.contains("has been running for over") {
            report.push(format!("  {line}"));
        } else if line.contains(" panicked at ") && panics < LEAD_PANICS {
            panics += 1;
            report.push(format!("  {line}"));
            let message = lines[at..]
                .iter()
                .take_while(|line| {
                    !line.trim().is_empty()
                        && !line.starts_with("note: run with `RUST_BACKTRACE")
                        && !line.starts_with("stack backtrace:")
                })
                .take(LEAD_PANIC_LINES);
            report.extend(message.map(|line| format!("  {line}")));
        }
    }
    if panics == 0 {
        report.push(format!("  (the child of {name} printed no panic)"));
    }
    report.push("the child's whole output, stdout then stderr:".to_owned());
    report.extend(lines.iter().map(|line| format!("  | {line}")));
    report.join("\n")
}

/// Panics with a [`report`] unless the child that ran the libtest test `name`
/// exited successfully and ran it: a child whose filter matched nothing also
/// exits successfully. `context` names the fixture, as the headline's lead.
pub fn assert_passed(output: &Output, name: &str, context: &str) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() {
        panic!(
            "{}",
            report(
                &format!("{context}: {name} failed in its child ({})", output.status),
                name,
                &stdout,
                &stderr
            )
        );
    }
    if !stdout.contains(" 1 passed") {
        panic!(
            "{}",
            report(
                &format!("{context}: the child did not run {name}"),
                name,
                &stdout,
                &stderr
            )
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A child's failure survives nextest's libtest-json reporter, which keeps
    /// a failed test's output from its first `running 1 test` up to the line
    /// `test <name> ... FAILED`: the child's panic leads, and no dump line ends
    /// the capture.
    #[test]
    fn a_childs_failure_leads_its_report() {
        let name = "m::t";
        let stdout = "\nrunning 1 test\ntest m::t ... FAILED\n\nfailures:\n    m::t\n";
        let stderr = "\nthread 'm::t' panicked at a.rs:1:2:\nthe item ended\nwith no env\nstack backtrace:\n   0: frame\n\nnote: run with `RUST_BACKTRACE=1`\n";
        let report = report("m::t failed (exit status: 101)", name, stdout, stderr);
        let outer = format!("\nrunning 1 test\n{report}\ntest m::t ... FAILED\n");
        let recorded: Vec<&str> = outer
            .lines()
            .skip_while(|line| *line != "running 1 test")
            .skip(1)
            .take_while(|line| *line != "test m::t ... FAILED")
            .collect();
        assert_eq!(
            recorded[..5],
            [
                "m::t failed (exit status: 101)",
                "  thread 'm::t' panicked at a.rs:1:2:",
                "  the item ended",
                "  with no env",
                "the child's whole output, stdout then stderr:",
            ]
        );
        assert_eq!(
            recorded.last(),
            Some(&"  | note: run with `RUST_BACKTRACE=1`"),
            "the whole dump is recorded: {recorded:?}"
        );
    }

    /// A child that printed no panic says so where its panic would lead.
    #[test]
    fn a_child_without_a_panic_says_so() {
        let report = report("m::t failed", "m::t", "running 1 test\n", "");
        assert_eq!(
            report.lines().nth(1),
            Some("  (the child of m::t printed no panic)")
        );
    }
}
