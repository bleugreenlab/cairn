use std::process::Output;

const LEAD_PANICS: usize = 4;
const LEAD_PANIC_LINES: usize = 12;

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

    #[test]
    fn a_child_without_a_panic_says_so() {
        let report = report("m::t failed", "m::t", "running 1 test\n", "");
        assert_eq!(
            report.lines().nth(1),
            Some("  (the child of m::t printed no panic)")
        );
    }
}
