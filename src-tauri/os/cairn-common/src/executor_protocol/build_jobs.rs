use super::AloneReason;

pub fn cargo_memory_capacity(budget: Option<u64>, bound: Option<u64>) -> Option<u64> {
    [budget, bound].into_iter().flatten().min()
}

pub fn memory_limited_cargo_jobs(
    cpu_width: u32,
    memory_budget_bytes: Option<u64>,
    memory_bound_bytes: Option<u64>,
    worker_demand_bytes: Option<u64>,
) -> u32 {
    let cpu_width = cpu_width.max(1);
    let capacity = cargo_memory_capacity(memory_budget_bytes, memory_bound_bytes);
    match (capacity, worker_demand_bytes.filter(|demand| *demand > 0)) {
        (Some(capacity), Some(demand)) => (capacity / demand).clamp(1, u64::from(cpu_width)) as u32,
        _ => cpu_width,
    }
}

#[cfg(test)]
#[test]
fn cargo_jobs_fit_the_tighter_memory_ceiling() {
    use super::with_measured_headroom;

    const GIB: u64 = 1 << 30;
    let demand = Some(with_measured_headroom(851 * GIB / 100));
    assert_eq!(
        memory_limited_cargo_jobs(8, Some(64 * GIB), Some(43 * GIB / 4), demand),
        1
    );
    assert_eq!(
        memory_limited_cargo_jobs(4, Some(64 * GIB), None, demand),
        4
    );
    assert_eq!(
        memory_limited_cargo_jobs(8, Some(128 * GIB), None, demand),
        8
    );
    assert_eq!(
        memory_limited_cargo_jobs(8, Some(15 * GIB), None, Some(7 * GIB)),
        2
    );
    assert_eq!(memory_limited_cargo_jobs(8, Some(GIB), None, None), 8);
    assert_eq!(memory_limited_cargo_jobs(0, None, None, demand), 1);
}

#[cfg(test)]
#[test]
fn cargo_memory_policy_is_opt_in_on_both_wire_messages() {
    use super::{ExecutorCapabilities, ResourceReservation};

    let legacy_caps = serde_json::json!({"os":"linux","arch":"x86_64","logicalCores":8});
    let capabilities: ExecutorCapabilities = serde_json::from_value(legacy_caps).unwrap();
    assert!(!capabilities.memory_limited_cargo_jobs);
    assert!(serde_json::to_value(&capabilities)
        .unwrap()
        .get("memoryLimitedCargoJobs")
        .is_none());

    let legacy_reservation = serde_json::json!({"memoryBytes":1,"diskGrowthBytes":0});
    let mut reservation: ResourceReservation = serde_json::from_value(legacy_reservation).unwrap();
    assert!(reservation.cargo_worker_demand_bytes.is_none());
    assert!(serde_json::to_value(&reservation)
        .unwrap()
        .get("cargoWorkerDemandBytes")
        .is_none());

    reservation.cargo_worker_demand_bytes = Some(42);
    let sent = serde_json::to_value(&reservation).unwrap();
    assert_eq!(sent["cargoWorkerDemandBytes"], 42);
    assert_eq!(
        serde_json::from_value::<ResourceReservation>(sent).unwrap(),
        reservation
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShellJobs {
    Unset,
    AtMost(u32),
    Unbounded,
}

impl ShellJobs {
    pub fn of(text: &str) -> Self {
        if !shell_sets_cargo_jobs(text) {
            return Self::Unset;
        }
        literal_bound(text).map_or(Self::Unbounded, Self::AtMost)
    }

    pub fn runs_alone(self, width: Option<u32>) -> Option<AloneReason> {
        match self {
            Self::Unset => None,
            Self::AtMost(jobs) if width.is_some_and(|width| jobs <= width) => None,
            Self::AtMost(_) | Self::Unbounded => Some(AloneReason::CommandSetsJobs),
        }
    }
}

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

// WHY: cargo reads `-j-1` as cores less one, and `--config` (`build.jobs`)
// outranks `CARGO_BUILD_JOBS`.
fn may_set_jobs(arg: &str) -> bool {
    let short_cluster = arg.starts_with('-') && !arg.starts_with("--") && arg.contains('j');
    short_cluster || arg.starts_with("--config") || arg.contains("jobs")
}

fn assignment(word: &str) -> Option<(&str, &str)> {
    let (name, value) = word.split_once('=')?;
    let mut chars = name.chars();
    let first = chars.next()?;
    ((first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_'))
    .then_some((name, value))
}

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

fn literal_jobs(value: &str) -> Option<u32> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse::<u32>().ok().filter(|jobs| *jobs > 0)
}

pub fn is_jobs_flag(token: &str) -> bool {
    token == "-j"
        || token == "--jobs"
        || token.starts_with("--jobs=")
        || token
            .strip_prefix("-j")
            .is_some_and(|rest| !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit()))
}

pub fn is_cargo(program: &str) -> bool {
    std::path::Path::new(program)
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name == "cargo" || name == "cargo.exe")
}

pub fn cargo_sets_jobs<'a>(args: impl IntoIterator<Item = &'a str>) -> bool {
    args.into_iter()
        .take_while(|arg| *arg != "--")
        .any(is_jobs_flag)
}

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
            ("CARGO_BUILD_JOBS=9 cargo build -j 2", 9),
            ("cargo build -j 2 -j 11", 11),
            ("CARGO_BUILD_JOBS=4 cargo build && cargo test -j 16", 16),
            (
                "cargo build -j 3 || cargo build -j 1; date\ncargo test -j 2",
                3,
            ),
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

    #[test]
    fn a_control_the_parse_cannot_bound_runs_alone_at_any_width() {
        for text in [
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
            "CARGO_BUILD_JOBS=2 cargo build -qj20",
            "CARGO_BUILD_JOBS=2 cargo build -vj 20",
            "CARGO_BUILD_JOBS=2 cargo build -j-1",
            "cargo build -j 2 -j-1",
            "CARGO_BUILD_JOBS=2 cargo build --config build.jobs=20",
            "CARGO_BUILD_JOBS=2 cargo build --config=fast.toml",
            "cargo build -j 2 --config profile.toml",
            "cargo build --config build.jobs=2 CARGO_BUILD_JOBS=2",
            "\"cargo\" test -j20",
            "'cargo' test -j2",
            "cargo test -j \"2\"",
            "c\\argo test -j2",
            "(cargo test --jobs=2)",
            "{ cargo test -j 2; }",
            "cargo build -j 2 > log",
            "cargo build -j 2 # quick",
            "cargo build -j 2 -p 'x'",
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
