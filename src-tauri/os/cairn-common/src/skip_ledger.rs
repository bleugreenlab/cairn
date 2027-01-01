use std::path::Path;

pub const SKIP_LOG_ENV: &str = "CAIRN_SKIP_LOG";

pub const OBSERVATION_MARKER: &str = "#observation";

pub fn skip_without_bun() -> bool {
    if crate::spawn::command("bun")
        .arg("--version")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        return false;
    }
    let test = current_test_name();
    record_skip(&test, "bun-unavailable");
    true
}

pub fn skip_without_python() -> bool {
    match crate::spawn::command("python3").arg("--version").output() {
        Ok(output) => {
            assert!(output.status.success(), "python3 --version failed");
            return false;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("could not probe python3: {error}"),
    }
    let test = current_test_name();
    record_skip(&test, "python-unavailable");
    true
}

pub fn skip_without_clones(folder: &Path) -> bool {
    let support = crate::cow::probe(folder);
    let Some(reason) = support.ineligible_reason() else {
        return false;
    };
    let test = current_test_name();
    eprintln!("skipping {test}: {reason}");
    record_skip(&test, "volume-cannot-clone");
    true
}

pub fn record_skip(test: &str, reason: &str) {
    if let Some(log) = std::env::var_os(SKIP_LOG_ENV) {
        record_skip_to(Path::new(&log), test, reason);
    }
}

pub fn record_skip_to(log: &Path, test: &str, reason: &str) {
    append_line(log, &format!("{test}\t{reason}\n"));
}

pub fn record_observation(kind: &str, detail: &str) {
    if let Some(log) = std::env::var_os(SKIP_LOG_ENV) {
        append_line(Path::new(&log), &observation_line(kind, detail));
    }
}

fn observation_line(kind: &str, detail: &str) -> String {
    let detail = detail
        .chars()
        .map(|c| {
            if c == '\t' || c == '\n' || c == '\r' {
                ' '
            } else {
                c
            }
        })
        .collect::<String>();
    format!("{OBSERVATION_MARKER}\t{kind}\t{detail}\n")
}

fn append_line(log: &Path, line: &str) {
    use std::io::Write as _;
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log)
    {
        // WHY: one write_all keeps the append atomic when parallel test threads
        // skip at once.
        let _ = file.write_all(line.as_bytes());
    }
}

// WHY: libtest runs each test on a thread named after its full path, under both
// cargo test and nextest.
pub fn current_test_name() -> String {
    let thread = std::thread::current();
    match thread.name() {
        Some(name) => bare_test_name(name).to_string(),
        None => "unnamed-thread".to_string(),
    }
}

fn bare_test_name(path: &str) -> &str {
    path.rsplit("::").next().unwrap_or(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_test_helper_learns_which_test_called_it_from_the_libtest_thread() {
        assert_eq!(
            current_test_name(),
            "a_test_helper_learns_which_test_called_it_from_the_libtest_thread"
        );
    }

    #[test]
    fn each_skip_appends_one_tab_separated_record() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("skips.log");
        append_line(&log, "first\tworktree-fence\n");
        append_line(&log, "second\tjj-unavailable\n");
        assert_eq!(
            std::fs::read_to_string(&log).unwrap(),
            "first\tworktree-fence\nsecond\tjj-unavailable\n"
        );
    }

    #[test]
    fn an_observation_is_one_marked_line_whatever_its_detail_holds() {
        assert_eq!(
            observation_line(
                "nested-sandbox-cross-check-disagreed",
                "in-process\tAVAILABLE\nrecord UNAVAILABLE"
            ),
            "#observation\tnested-sandbox-cross-check-disagreed\tin-process AVAILABLE record UNAVAILABLE\n"
        );
    }
}
