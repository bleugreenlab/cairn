//! Whether a command sets cargo's build parallelism where nothing can hold it
//! to a price, and so runs alone ([`AloneReason::CommandSetsJobs`]).
//!
//! A pure function of the command text. The executor reads it as a command
//! spawns, and the orchestrator reads it when a run request is filed, so the
//! filer and the operator hear the same verdict the machine will act on.

use super::AloneReason;

/// Whether shell text runs alone on a machine whose compile slot is
/// `slot_width` jobs wide (`None` where the caller does not know the machine).
/// The one entry for the question: callers ask this, never the text test
/// beneath it, so a rule that reads the width changes here alone.
pub fn runs_alone(command: &str, slot_width: Option<u32>) -> Option<AloneReason> {
    let _ = slot_width;
    shell_sets_cargo_jobs(command).then_some(AloneReason::CommandSetsJobs)
}

/// Whether `token`, as an argument of cargo, is its build-jobs flag: `-j`,
/// `-jN`, `--jobs` or `--jobs=N`.
pub fn is_jobs_flag(token: &str) -> bool {
    token == "-j"
        || token == "--jobs"
        || token.starts_with("--jobs=")
        || token
            .strip_prefix("-j")
            .is_some_and(|rest| !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit()))
}

/// Whether `program` is cargo (by its file name, so `/usr/bin/cargo` is).
pub fn is_cargo(program: &str) -> bool {
    std::path::Path::new(program)
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name == "cargo" || name == "cargo.exe")
}

/// Whether cargo's own arguments (those before `--`, after which they belong
/// to the binary it runs) set its build jobs.
pub fn cargo_sets_jobs<'a>(args: impl IntoIterator<Item = &'a str>) -> bool {
    args.into_iter()
        .take_while(|arg| *arg != "--")
        .any(is_jobs_flag)
}

/// Whether shell text may set cargo's build parallelism. The burden is on
/// the text to show it does not: anything that mentions cargo and a
/// parallelism control the parse cannot place outside cargo reads as setting
/// it, and the command runs alone (and teaches no width).
///
/// Words are read as the shell would split them for this question:
/// whitespace and its separators split them, and quotes and escapes are
/// removed, so `"cargo"`, `c\argo` and `-j20;` are recognized. Then:
/// - text without the word cargo, or without any jobs-like word and any
///   `CARGO_BUILD_JOBS`, does not;
/// - `CARGO_BUILD_JOBS` anywhere beside cargo does (an assignment, `export`
///   or `env VAR=` overrides what the executor sets, and its scope is not
///   followed);
/// - quoting, substitution, escapes or grouping beside cargo and a jobs-like
///   word does, rather than being guessed at;
/// - otherwise each simple command (split on `&&`, `||`, `;`, `|` and
///   newlines) that contains cargo, as its program or behind any wrapper
///   (`env`, `command`, `nice`, `xargs` ...), does when a jobs-like word
///   comes after cargo and before cargo's `--`, or anywhere ahead of cargo
///   (a wrapper's flag the parse cannot tell from cargo's).
///
/// A command that does not contain cargo keeps its own flags: `tar -xjf`,
/// `make -j8` and `rg -j 4` are other programs'.
pub fn shell_sets_cargo_jobs(text: &str) -> bool {
    let words_of = |text: &str| {
        text.split(|c: char| c.is_whitespace() || ";|&()<>{}`".contains(c))
            .map(|word| word.replace(['\'', '"', '\\'], ""))
            .filter(|word| !word.is_empty())
            .collect::<Vec<_>>()
    };
    let words = words_of(text);
    if !words.iter().any(|word| is_cargo(word)) {
        return false;
    }
    if words.iter().any(|word| word.contains("CARGO_BUILD_JOBS")) {
        return true;
    }
    if !words.iter().any(|word| is_jobs_flag(word)) {
        return false;
    }
    if text.contains(['\'', '"', '`', '\\', '$', '(', ')', '{', '}', '<', '>']) {
        return true;
    }
    text.split(['\n', ';', '|', '&']).any(|command| {
        let words = words_of(command);
        let Some(at) = words.iter().position(|word| is_cargo(word)) else {
            return false;
        };
        words[..at].iter().any(|word| is_jobs_flag(word))
            || cargo_sets_jobs(words[at + 1..].iter().map(String::as_str))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shell_text_runs_alone_only_when_it_sets_cargos_own_jobs() {
        for text in [
            "make -j8",
            "tar -xjf a.tar.bz2 && cargo test -p x",
            "tar -j -x -f a.tar.bz2 && cargo test -p x",
            "cargo test -- --test-threads 8 -j",
            "cargo build --release",
            "env cargo test -p x",
            "date; ls; tail -n 5 log",
        ] {
            assert_eq!(runs_alone(text, None), None, "{text}");
            assert_eq!(runs_alone(text, Some(8)), None, "{text}");
        }
        for text in [
            "cargo test -j 8 -p x",
            "cd crate && CARGO_TERM_COLOR=never cargo test --jobs 2",
            "\"cargo\" test -j20",
            "'cargo' test -j20",
            "c\\argo test -j20",
            "cargo test -j20;",
            "cargo test -j20&& echo done",
            "(cargo test --jobs=8)",
            "env cargo test -j20",
            "CARGO_BUILD_JOBS=20 cargo test",
            "CARGO_BUILD_JOBS=6 nice -n 10 cargo build --release",
            "env CARGO_BUILD_JOBS=20 cargo test",
        ] {
            assert_eq!(
                runs_alone(text, None),
                Some(AloneReason::CommandSetsJobs),
                "{text}"
            );
        }
    }

    #[test]
    fn only_cargos_own_arguments_before_its_separator_are_its_jobs() {
        assert!(is_cargo("/usr/local/bin/cargo"));
        assert!(is_cargo("cargo.exe"));
        assert!(!is_cargo("cargo-nextest"));
        for flag in ["-j", "-j8", "--jobs", "--jobs=4"] {
            assert!(is_jobs_flag(flag), "{flag}");
        }
        for other in ["-xjf", "-jx", "--jobsx"] {
            assert!(!is_jobs_flag(other), "{other}");
        }
        assert!(cargo_sets_jobs(["test", "-j", "8"]));
        assert!(!cargo_sets_jobs(["test", "--", "-j", "8"]));
    }
}
