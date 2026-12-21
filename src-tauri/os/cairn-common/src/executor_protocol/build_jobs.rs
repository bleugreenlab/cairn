//! Whether a command sets cargo's build parallelism where nothing can hold it
//! to a price, and so runs alone ([`AloneReason::CommandSetsJobs`]).
//!
//! A pure function of the command text and a compile width. The executor
//! reads it as a command spawns, against the width it launches the command
//! at, and the orchestrator reads it when a run request is filed, against the
//! width the named machine last announced, so the filer and the operator hear
//! the verdict the machine will act on.

use super::AloneReason;

/// How shell text sets cargo's build jobs, as far as its words show. The one
/// entry for whether a command runs alone: callers read the text with
/// [`Self::of`] and ask [`Self::runs_alone`] at a width, never the text tests
/// beneath them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShellJobs {
    /// Nothing visible sets them: the `CARGO_BUILD_JOBS` the executor writes
    /// stands.
    Unset,
    /// Every control is a literal count on cargo itself, in commands that run
    /// one after another; the largest of them. At most that many jobs run at
    /// once, so where it is within the width the command was priced at, the
    /// command shares the machine like any compile.
    AtMost(u32),
    /// A control whose count the parse cannot bound: a missing, zero or
    /// non-literal value, a scope it does not follow (`export`, `env` with options,
    /// an unknown wrapper), or quoting, expansion, grouping,
    /// redirection or concurrency (`|`, `&`) beside it.
    Unbounded,
}

impl ShellJobs {
    /// Read `text`. Text the conservative test finds no control in is
    /// [`Self::Unset`]; text it does is [`Self::AtMost`] only where the
    /// literal proof below places every control, and otherwise
    /// [`Self::Unbounded`].
    pub fn of(text: &str) -> Self {
        if !shell_sets_cargo_jobs(text) {
            return Self::Unset;
        }
        literal_bound(text).map_or(Self::Unbounded, Self::AtMost)
    }

    /// Whether a command whose text reads as this runs alone at a compile
    /// width of `width` jobs. A literal count fits only a known width at
    /// least as large.
    pub fn runs_alone(self, width: Option<u32>) -> Option<AloneReason> {
        match self {
            Self::Unset => None,
            Self::AtMost(jobs) if width.is_some_and(|width| jobs <= width) => None,
            Self::AtMost(_) | Self::Unbounded => Some(AloneReason::CommandSetsJobs),
        }
    }
}

/// The largest literal build-jobs count in `text`, where every control in it
/// is one the parse places on cargo and its commands run one after another.
/// `None` where any is not, or where none was found.
///
/// Commands split on `&&`, `||`, `;` and newlines, which run in turn, so the
/// largest count bounds the run. A pipeline or a background `&` runs commands
/// at once, which no single count bounds, and any character that quotes,
/// escapes, expands, groups, redirects or comments is refused rather than
/// interpreted. In each command, leading `NAME=value` assignments are read
/// (`CARGO_BUILD_JOBS` must be a literal), then the program, which is cargo
/// itself or cargo behind `nice` (`nice`, `nice -n N`, `nice -nN`); cargo's
/// `-j N`, `-jN`, `--jobs N` and `--jobs=N` before its `--` must be literal.
/// A command whose program is anything else is another program's, unless
/// cargo or `CARGO_BUILD_JOBS` appears in it, which is refused: its meaning
/// there is that program's to decide.
fn literal_bound(text: &str) -> Option<u32> {
    const UNFOLLOWED: [char; 17] = [
        '\'', '"', '`', '\\', '$', '(', ')', '{', '}', '<', '>', '#', '*', '?', '[', ']', '~',
    ];
    if text.contains(UNFOLLOWED) {
        return None;
    }
    let in_turn = text.replace("&&", ";").replace("||", ";");
    if in_turn.contains(['&', '|']) {
        return None;
    }
    let mut widest = None;
    for command in in_turn.split([';', '\n']) {
        let words: Vec<&str> = command.split_whitespace().collect();
        widest = widest.max(command_bound(&words)?);
    }
    widest
}

/// The largest literal count one simple command gives cargo: `Some(None)`
/// where it gives none, and `None` where it gives one the parse cannot bound.
fn command_bound(words: &[&str]) -> Option<Option<u32>> {
    let mut widest = None;
    let mut at = 0;
    while let Some((name, value)) = words.get(at).and_then(|word| assignment(word)) {
        if name == "CARGO_BUILD_JOBS" {
            widest = widest.max(Some(literal_jobs(value)?));
        } else if words[at].contains("CARGO_BUILD_JOBS") {
            return None;
        }
        at += 1;
    }
    if words.get(at) == Some(&"env") {
        at += 1;
        while let Some((name, value)) = words.get(at).and_then(|word| assignment(word)) {
            if name == "CARGO_BUILD_JOBS" {
                widest = widest.max(Some(literal_jobs(value)?));
            } else if words[at].contains("CARGO_BUILD_JOBS") {
                return None;
            }
            at += 1;
        }
    }
    let rest = &words[at..];
    let Some(program) = cargo_after_wrapper(rest) else {
        // Another program's command. An assignment of the jobs to it, or a
        // bare one that sets a shell variable, reaches cargo by a scope the
        // parse does not follow; so does cargo named among its words.
        let foreign = rest
            .iter()
            .any(|word| is_cargo(word) || word.contains("CARGO_BUILD_JOBS"));
        return (widest.is_none() && !foreign).then_some(None);
    };
    let mut args = rest[program + 1..].iter();
    while let Some(arg) = args.next() {
        if arg.contains("CARGO_BUILD_JOBS") {
            return None;
        }
        if *arg == "--" {
            break;
        }
        let jobs = if *arg == "-j" || *arg == "--jobs" {
            literal_jobs(args.next()?)?
        } else if let Some(value) = arg.strip_prefix("--jobs=") {
            literal_jobs(value)?
        } else if is_jobs_flag(arg) {
            literal_jobs(&arg[2..])?
        } else if may_set_jobs(arg) {
            return None;
        } else {
            continue;
        };
        widest = widest.max(Some(jobs));
    }
    if args.any(|arg| arg.contains("CARGO_BUILD_JOBS")) {
        return None;
    }
    Some(widest)
}

/// Whether a cargo argument the proof does not read could still set its jobs:
/// a short-flag cluster holding `j` (`-qj20`), `-j` with a value that is not
/// a decimal count (`-j-1`, which cargo reads as cores less one), `--config`
/// (which outranks `CARGO_BUILD_JOBS`, inline as `build.jobs=N` or through a
/// file), or any word naming jobs. Each is refused rather than skipped: beside
/// a small literal it would otherwise pass for that literal's bound.
fn may_set_jobs(arg: &str) -> bool {
    let short_cluster = arg.starts_with('-') && !arg.starts_with("--") && arg.contains('j');
    short_cluster || arg.starts_with("--config") || arg.contains("jobs")
}

/// `word` as a shell assignment, `NAME=value` with a valid name.
fn assignment(word: &str) -> Option<(&str, &str)> {
    let (name, value) = word.split_once('=')?;
    let mut chars = name.chars();
    let first = chars.next()?;
    ((first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_'))
    .then_some((name, value))
}

/// Where cargo stands in `words`: first, or behind `nice` with at most its
/// niceness. `None` where the program is anything else.
fn cargo_after_wrapper(words: &[&str]) -> Option<usize> {
    let niceness = |value: &str| {
        let digits = value.strip_prefix('-').unwrap_or(value);
        !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
    };
    let at = match words {
        [program, ..] if is_cargo(program) => 0,
        ["nice", program, ..] if is_cargo(program) => 1,
        ["nice", flag, program, ..]
            if flag.strip_prefix("-n").is_some_and(niceness) && is_cargo(program) =>
        {
            2
        }
        ["nice", "-n", value, program, ..] if niceness(value) && is_cargo(program) => 3,
        _ => return None,
    };
    Some(at)
}

/// A literal build-jobs count: a positive ASCII decimal integer that fits.
fn literal_jobs(value: &str) -> Option<u32> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse::<u32>().ok().filter(|jobs| *jobs > 0)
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
fn shell_sets_cargo_jobs(text: &str) -> bool {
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

    fn runs_alone(command: &str, slot_width: Option<u32>) -> Option<AloneReason> {
        ShellJobs::of(command).runs_alone(slot_width)
    }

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

    /// A literal count proven on cargo shares the machine at any width it
    /// fits; the same text at a narrower width, or at a width nobody knows,
    /// runs alone.
    #[test]
    fn a_literal_count_within_the_width_shares_the_machine() {
        let shares = |text: &str, width: u32| runs_alone(text, Some(width)).is_none();
        let specimen = "CARGO_BUILD_JOBS=6 nice -n 10 cargo build --release";
        assert_eq!(ShellJobs::of(specimen), ShellJobs::AtMost(6));
        assert!(shares(specimen, 14));
        assert!(shares(specimen, 6), "equal to the width fits");
        assert!(!shares(specimen, 5));
        assert!(!shares(specimen, 4));
        assert_eq!(
            runs_alone(specimen, None),
            Some(AloneReason::CommandSetsJobs),
            "an unknown width proves no fit"
        );
        assert!(!shares("CARGO_BUILD_JOBS=20 cargo build", 14));
        assert!(shares("cargo build -j 4", 8));
        for (text, jobs) in [
            ("cargo build -j4", 4),
            ("env CARGO_BUILD_JOBS=4 cargo build", 4),
            ("env cargo test -j2", 2),
            ("cargo build --jobs 3", 3),
            ("cargo build --jobs=2 -p x", 2),
            ("nice cargo build -j 5", 5),
            ("nice -n5 cargo build -j 5", 5),
            ("nice -n -5 cargo build -j 5", 5),
            ("/usr/local/bin/cargo build -j 7", 7),
            ("cd crate && CARGO_TERM_COLOR=never cargo test --jobs 2", 2),
            ("cargo test -j20&& echo done", 20),
            // Every control counts, not the one cargo would honour.
            ("CARGO_BUILD_JOBS=9 cargo build -j 2", 9),
            ("cargo build -j 2 -j 11", 11),
            // Commands in turn: the largest bounds the run.
            ("CARGO_BUILD_JOBS=4 cargo build && cargo test -j 16", 16),
            (
                "cargo build -j 3 || cargo build -j 1; date\ncargo test -j 2",
                3,
            ),
            // Another program's flags, and what follows cargo's `--`, are not
            // cargo's jobs.
            ("make -j64 && cargo build -j 2", 2),
            ("cargo test -j 2 -- --test-threads 99 -j 99", 2),
            ("cargo build -j 06", 6),
        ] {
            assert_eq!(ShellJobs::of(text), ShellJobs::AtMost(jobs), "{text}");
        }
        let mixed = "CARGO_BUILD_JOBS=4 cargo build && cargo test -j 16";
        assert!(!shares(mixed, 14));
        assert!(shares(mixed, 16));
    }

    /// What the literal proof cannot place stays on the conservative reading:
    /// it runs alone at any width.
    #[test]
    fn a_control_the_parse_cannot_bound_runs_alone_at_any_width() {
        for text in [
            // Missing, zero, negative, non-decimal or overflowing counts.
            "cargo build -j",
            "cargo build --jobs",
            "cargo build -j --release",
            "cargo build -j 0",
            "cargo build -j0",
            "cargo build --jobs=0",
            "cargo build --jobs=-1",
            "cargo build -j -1",
            "cargo build --jobs=default",
            "cargo build -j 4294967296",
            "CARGO_BUILD_JOBS=0 cargo build",
            "CARGO_BUILD_JOBS= cargo build",
            "CARGO_BUILD_JOBS=4x cargo build",
            // Indirect values and scopes the parse does not follow.
            "cargo build -j $N",
            "CARGO_BUILD_JOBS=$N cargo build",
            "cargo build -j `nproc`",
            "export CARGO_BUILD_JOBS=4; cargo build",
            "CARGO_BUILD_JOBS=4; cargo build",
            "env -i CARGO_BUILD_JOBS=4 cargo build",
            "CARGO_BUILD_JOBS=4 make release && cargo build",
            "env -- cargo test -j2",
            "time cargo build -j 2",
            "xargs cargo build -j 2",
            "nice -j2 cargo build",
            "nice -n x cargo build -j 2",
            "rg -j 4 cargo",
            // A small recognized literal beside a form the proof does not
            // read would pass for the bound, while cargo runs the other.
            "CARGO_BUILD_JOBS=2 cargo build -qj20",
            "CARGO_BUILD_JOBS=2 cargo build -vj 20",
            "CARGO_BUILD_JOBS=2 cargo build -j-1",
            "cargo build -j 2 -j-1",
            "CARGO_BUILD_JOBS=2 cargo build --config build.jobs=20",
            "CARGO_BUILD_JOBS=2 cargo build --config=fast.toml",
            "cargo build -j 2 --config profile.toml",
            "cargo build --config build.jobs=2 CARGO_BUILD_JOBS=2",
            // Quoting, escapes, grouping, redirection and comments.
            "\"cargo\" test -j20",
            "'cargo' test -j2",
            "cargo test -j \"2\"",
            "c\\argo test -j2",
            "(cargo test --jobs=2)",
            "{ cargo test -j 2; }",
            "cargo build -j 2 > log",
            "cargo build -j 2 # quick",
            "cargo build -j 2 -p 'x'",
            // Concurrent commands are not bounded by one count.
            "cargo build -j 2 | tee log",
            "cargo build -j 2 & cargo test -j 2",
            "cargo build -j 2 &",
        ] {
            assert_eq!(ShellJobs::of(text), ShellJobs::Unbounded, "{text}");
            assert_eq!(
                runs_alone(text, Some(u32::MAX)),
                Some(AloneReason::CommandSetsJobs),
                "{text}"
            );
        }
        // Anything without a visible control keeps no reading at all.
        for text in [
            "make -j8",
            "rg -j 4 pattern && cargo build",
            "cargo test -- -j 8",
            "cargo build --release | tee log",
            "date; ls; tail -n 5 log",
        ] {
            assert_eq!(ShellJobs::of(text), ShellJobs::Unset, "{text}");
        }
    }

    #[test]
    fn a_jobs_hold_names_the_work_it_holds() {
        assert_eq!(
            super::super::AloneHold {
                request_id: "r1".into(),
                reason: AloneReason::CommandSetsJobs,
                group: None,
            }
            .describe(),
            "request r1 runs alone: it sets its own build jobs, which nothing priced; \
             outside compiles, exclusive work, and background unclassified work wait; \
             interactive non-compile work can run when memory fits"
        );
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
