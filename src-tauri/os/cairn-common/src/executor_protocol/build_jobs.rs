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
        let stages = shell_tokens(text).and_then(shell_stages);
        let controls_jobs = stages
            .as_deref()
            .map_or_else(|| opaque_jobs_control(text), shell_controls_jobs);
        if !controls_jobs {
            return Self::Unset;
        }
        stages
            .as_deref()
            .and_then(literal_bound)
            .map_or(Self::Unbounded, Self::AtMost)
    }

    pub fn runs_alone(self, width: Option<u32>) -> Option<AloneReason> {
        match self {
            Self::Unset => None,
            Self::AtMost(jobs) if width.is_some_and(|width| jobs <= width) => None,
            Self::AtMost(_) | Self::Unbounded => Some(AloneReason::CommandSetsJobs),
        }
    }
}

const JOBS_ENV: &str = "CARGO_BUILD_JOBS";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Separator {
    Then,
    And,
    Or,
    Pipe,
}

#[derive(Default)]
struct Stage {
    words: Vec<String>,
    redirected: bool,
}

enum Token {
    Word(String, bool),
    Redirect,
    Separator(Separator),
}

fn shell_tokens(text: &str) -> Option<Vec<Token>> {
    let mut chars = text.chars().peekable();
    let mut tokens = Vec::new();
    while let Some(c) = chars.next() {
        let separator = match c {
            ' ' | '\t' => continue,
            '\n' | ';' => Some(Separator::Then),
            '&' if chars.next_if_eq(&'&').is_some() => Some(Separator::And),
            '|' if chars.next_if_eq(&'|').is_some() => Some(Separator::Or),
            '|' => Some(Separator::Pipe),
            '>' => {
                if chars.next_if_eq(&'&').is_some() {
                    chars.next_if(|c| matches!(c, '0' | '1' | '2'))?;
                    if chars.peek().is_some_and(|c| !" \t\n;|&".contains(*c)) {
                        return None;
                    }
                } else {
                    chars.next_if_eq(&'>');
                    tokens.push(Token::Redirect);
                    continue;
                }
                tokens.push(Token::Redirect);
                tokens.push(Token::Word(String::new(), false));
                continue;
            }
            _ => None,
        };
        if let Some(separator) = separator {
            tokens.push(Token::Separator(separator));
            continue;
        }
        let mut word = String::new();
        let mut quoted = false;
        let mut c = c;
        loop {
            match c {
                '\'' | '"' => {
                    quoted |= !word.contains('=');
                    loop {
                        let inner = chars.next()?;
                        if inner == c {
                            break;
                        }
                        if c == '"' && matches!(inner, '$' | '\x60' | '\\' | '!') {
                            return None;
                        }
                        word.push(inner);
                    }
                }
                '$' | '\x60' | '\\' | '(' | ')' | '{' | '}' | '<' | '#' | '*' | '?' | '[' | ']'
                | '~' | '!' | '\r' | '\0' | '&' => return None,
                _ => word.push(c),
            }
            if chars.peek().is_none_or(|c| " \t\n;|&>".contains(*c)) {
                break;
            }
            c = chars.next()?;
        }
        if !quoted
            && chars.peek() == Some(&'>')
            && !word.is_empty()
            && word.bytes().all(|b| b.is_ascii_digit())
        {
            if !matches!(word.as_str(), "0" | "1" | "2") {
                return None;
            }
            continue;
        }
        tokens.push(Token::Word(word, quoted));
    }
    Some(tokens)
}

fn shell_stages(tokens: Vec<Token>) -> Option<Vec<(Stage, Separator)>> {
    let mut stages = Vec::new();
    let mut stage = Stage::default();
    let mut redirect = false;
    let mut continuation = false;
    for token in tokens {
        match token {
            Token::Word(word, quoted) => {
                continuation = false;
                if redirect {
                    redirect = false;
                } else {
                    if quoted && assignment(&word).is_some() {
                        return None;
                    }
                    stage.words.push(word);
                }
            }
            Token::Redirect if !redirect => {
                continuation = false;
                redirect = true;
                stage.redirected = true;
            }
            Token::Separator(Separator::Then) if stage.words.is_empty() && !redirect => {}
            Token::Separator(separator) if !redirect && !stage.words.is_empty() => {
                stages.push((std::mem::take(&mut stage), separator));
                continuation = separator != Separator::Then;
            }
            _ => return None,
        }
    }
    if redirect || continuation {
        return None;
    }
    if !stage.words.is_empty() {
        stages.push((stage, Separator::Then));
    }
    Some(stages)
}

#[derive(Clone, Copy, Default)]
struct JobEnv {
    value: Option<u32>,
    exported: bool,
}

fn join_env(left: Option<JobEnv>, right: Option<JobEnv>) -> Option<JobEnv> {
    match (left, right) {
        (Some(left), Some(right)) => Some(JobEnv {
            value: left
                .value
                .zip(right.value)
                .map(|(left, right)| left.max(right)),
            exported: left.exported && right.exported,
        }),
        (left, right) => left.or(right),
    }
}

enum Command {
    Set(u32),
    Export(Option<u32>),
    Unset,
    Cargo(Option<u32>),
    Filter,
    Setup,
    Status(bool),
}

fn literal_bound(stages: &[(Stage, Separator)]) -> Option<u32> {
    let mut success = Some(JobEnv::default());
    let mut failure = None;
    let mut previous = Separator::Then;
    let mut widest = None;
    let mut at = 0;
    while at < stages.len() {
        let start = at;
        while stages[at].1 == Separator::Pipe {
            at += 1;
        }
        let (input, skip_success, skip_failure) = match previous {
            Separator::Then => (join_env(success, failure), None, None),
            Separator::And => (success, None, failure),
            Separator::Or => (failure, success, None),
            Separator::Pipe => return None,
        };
        let mut success_here = input;
        let mut failure_here = input;
        let mut saw_cargo = false;
        for (index, (stage, _)) in stages[start..=at].iter().enumerate() {
            match command_bound(stage)? {
                Command::Cargo(jobs) if index == 0 => {
                    saw_cargo = true;
                    if let Some(env) = input {
                        let inherited = env.value.filter(|_| env.exported);
                        widest = widest.max(Some(jobs.max(inherited)?));
                    }
                }
                Command::Filter if at == start || saw_cargo => {}
                Command::Setup if at == start => {}
                Command::Status(ok) if at == start => {
                    if ok && !stage.redirected {
                        failure_here = None;
                    } else if !ok {
                        success_here = None;
                    }
                }
                command @ (Command::Set(_) | Command::Export(_) | Command::Unset)
                    if at == start && !stage.redirected =>
                {
                    success_here = input.map(|mut env| {
                        match command {
                            Command::Set(jobs) => env.value = Some(jobs),
                            Command::Export(value) => {
                                env.value = value.or(env.value);
                                env.exported = true;
                            }
                            Command::Unset => env = JobEnv::default(),
                            _ => unreachable!(),
                        }
                        env
                    });
                    failure_here = None;
                }
                _ => return None,
            }
        }
        success = join_env(skip_success, success_here);
        failure = join_env(skip_failure, failure_here);
        previous = stages[at].1;
        at += 1;
    }
    widest
}

fn command_bound(stage: &Stage) -> Option<Command> {
    let words: Vec<_> = stage.words.iter().map(String::as_str).collect();
    match words.as_slice() {
        ["export", JOBS_ENV] => return Some(Command::Export(None)),
        ["export", value] if assignment(value).is_some_and(|(name, _)| name == JOBS_ENV) => {
            return Some(Command::Export(Some(literal_jobs(assignment(value)?.1)?)));
        }
        ["unset", JOBS_ENV] => return Some(Command::Unset),
        ["export", vars @ ..]
            if vars
                .iter()
                .all(|var| assignment(var).is_some_and(|(name, _)| ordinary_variable(name))) =>
        {
            return Some(Command::Setup);
        }
        ["set", flag] if passive_shell_flags(flag) => return Some(Command::Setup),
        ["set", flag, "pipefail" | "errexit" | "nounset"]
            if flag.strip_suffix('o').is_some_and(passive_shell_flags) =>
        {
            return Some(Command::Setup);
        }
        _ => {}
    }
    let mut rest = words.as_slice();
    let mut widest = None;
    let mut wrapped = false;
    for env_wrapper in [false, true] {
        if env_wrapper {
            if rest.first() != Some(&"env") {
                break;
            }
            rest = &rest[1..];
            wrapped = true;
        }
        while let Some((name, value)) = rest.first().and_then(|word| assignment(word)) {
            if name == JOBS_ENV {
                widest = widest.max(Some(literal_jobs(value)?));
            } else if rest[0].contains(JOBS_ENV) || !ordinary_variable(name) {
                return None;
            }
            rest = &rest[1..];
        }
    }
    if rest.is_empty() && words.len() == 1 && !wrapped {
        return Some(widest.map_or(Command::Setup, Command::Set));
    }
    let Some(program) = cargo_after_wrapper(rest) else {
        if rest.len() != words.len()
            || rest.iter().any(|word| word.contains(JOBS_ENV))
            || (!data_program(rest) && contains_cargo_word(rest))
        {
            return None;
        }
        return match rest.first().copied()? {
            "grep" | "cut" | "tail" | "head" | "tee" | "wc" => Some(Command::Filter),
            "true" | ":" => Some(Command::Status(true)),
            "false" => Some(Command::Status(false)),
            "sed" if print_only_sed(rest) => Some(Command::Filter),
            "awk" if print_only_awk(rest) => Some(Command::Filter),
            program if ordinary_command(program) => Some(Command::Setup),
            _ => None,
        };
    };
    let mut args = rest[program + 1..].iter().copied();
    let subcommand = args.clone().find(|arg| {
        !arg.starts_with('+')
            && !matches!(
                *arg,
                "-q" | "--quiet"
                    | "-v"
                    | "-vv"
                    | "--verbose"
                    | "--locked"
                    | "--offline"
                    | "--frozen"
            )
    })?;
    if matches!(
        subcommand,
        "fmt" | "tree" | "metadata" | "clean" | "-V" | "--version"
    ) && !args.clone().any(jobs_control)
    {
        return Some(Command::Setup);
    }
    if !matches!(
        subcommand,
        "build"
            | "b"
            | "check"
            | "c"
            | "test"
            | "t"
            | "run"
            | "r"
            | "install"
            | "nextest"
            | "llvm-cov"
            | "clippy"
            | "doc"
            | "bench"
            | "rustc"
            | "rustdoc"
    ) {
        return None;
    }
    while let Some(arg) = args.next() {
        if arg.contains(JOBS_ENV) {
            return None;
        }
        if arg == "--" {
            break;
        }
        let jobs = if matches!(arg, "-j" | "--jobs") {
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
    Some(Command::Cargo(widest))
}

fn ordinary_variable(name: &str) -> bool {
    !matches!(
        name,
        JOBS_ENV
            | "PATH"
            | "IFS"
            | "ENV"
            | "BASH_ENV"
            | "SHELLOPTS"
            | "BASHOPTS"
            | "CARGO_HOME"
            | "CARGO"
            | "RUSTUP_TOOLCHAIN"
    ) && !name.starts_with("CARGO_ALIAS_")
}

fn passive_shell_flags(flag: &str) -> bool {
    flag.strip_prefix('-')
        .is_some_and(|flags| flags.bytes().all(|flag| matches!(flag, b'e' | b'u')))
}

fn ordinary_command(program: &str) -> bool {
    !program.contains(['/', '\\', '.'])
        && !matches!(
            program,
            "eval"
                | "source"
                | "alias"
                | "unalias"
                | "set"
                | "unset"
                | "export"
                | "declare"
                | "typeset"
                | "local"
                | "readonly"
                | "trap"
                | "read"
                | "enable"
                | "builtin"
                | "exec"
                | "command"
                | "env"
                | "sh"
                | "bash"
                | "dash"
                | "zsh"
                | "fish"
                | "ksh"
                | "xargs"
                | "if"
                | "then"
                | "else"
                | "elif"
                | "fi"
                | "for"
                | "while"
                | "until"
                | "do"
                | "done"
                | "case"
                | "esac"
                | "in"
                | "function"
        )
}

fn print_only_sed(words: &[&str]) -> bool {
    let ["sed", "-n", range] = words else {
        return false;
    };
    range.strip_suffix('p').is_some_and(|range| {
        let (first, last) = range.split_once(',').unwrap_or((range, range));
        literal_jobs(first).is_some() && literal_jobs(last).is_some()
    })
}

fn print_only_awk(words: &[&str]) -> bool {
    let ["awk", program] = words else {
        return false;
    };
    program
        .strip_prefix('{')
        .and_then(|program| program.strip_suffix('}'))
        .is_some_and(|body| {
            let mut words = body.split_ascii_whitespace();
            words.next() == Some("print")
                && words.next().is_none_or(|field| {
                    field
                        .strip_prefix('$')
                        .is_some_and(|index| index.parse::<u32>().is_ok())
                })
                && words.next().is_none()
        })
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

fn jobs_control(arg: &str) -> bool {
    arg.starts_with('-') && (arg.starts_with("-j") || may_set_jobs(arg))
}

fn shell_controls_jobs(stages: &[(Stage, Separator)]) -> bool {
    let mut cargo_stages = 0;
    let mut piped_cargo_text = false;
    for (stage, separator) in stages {
        let words: Vec<_> = stage.words.iter().map(String::as_str).collect();
        if command_controls_jobs(&words, false)
            || (piped_cargo_text
                && !data_program(&words)
                && words.iter().any(|word| script_consumer(word)))
        {
            return true;
        }
        cargo_stages += usize::from(cargo_position(&words).is_some());
        if cargo_stages > 1 {
            return true;
        }
        if *separator == Separator::Pipe {
            piped_cargo_text |= contains_cargo_word(&words);
        } else {
            cargo_stages = 0;
            piped_cargo_text = false;
        }
    }
    false
}

fn cargo_position(words: &[&str]) -> Option<usize> {
    let prefix = words
        .iter()
        .take_while(|word| assignment(word).is_some())
        .count();
    let rest = words.get(prefix..)?;
    if let Some(at) = cargo_after_wrapper(rest) {
        return Some(prefix + at);
    }
    if matches!(
        rest.first(),
        Some(&("env" | "nice" | "time" | "command" | "exec" | "xargs"))
    ) {
        return rest
            .iter()
            .position(|word| is_cargo(word))
            .map(|at| prefix + at);
    }
    None
}

fn command_controls_jobs(words: &[&str], opaque: bool) -> bool {
    let prefix = words
        .iter()
        .take_while(|word| {
            matches!(
                **word,
                "if" | "then" | "elif" | "else" | "while" | "until" | "do" | "!"
            )
        })
        .count();
    let words = &words[prefix..];
    let assignments = words.iter().take_while(|word| assignment(word).is_some());
    if assignments.clone().any(|word| is_jobs_assignment(word)) {
        return true;
    }
    let rest = &words[assignments.count()..];
    match rest {
        ["export" | "unset" | "declare" | "typeset" | "readonly", args @ ..] => {
            return args
                .iter()
                .any(|arg| *arg == JOBS_ENV || is_jobs_assignment(arg));
        }
        ["env", args @ ..]
            if args
                .iter()
                .any(|arg| *arg == JOBS_ENV || is_jobs_assignment(arg)) =>
        {
            return cargo_position(words).is_some();
        }
        [program, args @ ..]
            if matches!(
                program.rsplit('/').next(),
                Some("sh" | "bash" | "zsh" | "dash" | "fish" | "ksh" | "eval")
            ) =>
        {
            return args
                .iter()
                .any(|arg| opaque_words(arg).iter().any(|word| is_cargo(word)))
        }
        _ => {}
    }
    let Some(at) = cargo_position(words) else {
        if data_program(rest) {
            return false;
        }
        return coarse_jobs_control(rest.iter().flat_map(|arg| opaque_words(arg)))
            || (opaque
                && rest.first().is_some_and(|program| program.starts_with('$'))
                && rest.iter().skip(1).any(|arg| jobs_control(arg)));
    };
    rest.first() == Some(&"xargs")
        || words[..at].iter().any(|arg| is_jobs_flag(arg))
        || words[at + 1..]
            .iter()
            .take_while(|arg| **arg != "--")
            .any(|arg| jobs_control(arg) || (opaque && arg.contains(['$', '\x60'])))
}

fn data_program(words: &[&str]) -> bool {
    matches!(
        words,
        [
            "echo" | "printf" | "grep" | "ls" | "cat" | "cut" | "head" | "tail" | "tee" | "wc",
            ..
        ] | [
            "git",
            "commit" | "status" | "diff" | "fetch" | "log" | "show",
            ..
        ]
    )
}

fn script_consumer(program: &str) -> bool {
    matches!(
        program.rsplit('/').next(),
        Some("sh" | "bash" | "zsh" | "dash" | "fish" | "ksh" | "eval" | "xargs")
    )
}

fn contains_cargo_word(words: &[&str]) -> bool {
    words
        .iter()
        .flat_map(|word| opaque_words(word))
        .any(|word| is_cargo(&word))
}

fn is_jobs_assignment(word: &str) -> bool {
    assignment(word).is_some_and(|(name, _)| name == JOBS_ENV)
}

fn coarse_jobs_control(words: impl IntoIterator<Item = impl AsRef<str>>) -> bool {
    let mut cargo = false;
    let mut control = false;
    for word in words {
        let word = word.as_ref();
        cargo |= is_cargo(word);
        control |= word == JOBS_ENV
            || is_jobs_assignment(word)
            || word.starts_with("-j")
            || word.starts_with("--jobs")
            || word.starts_with("--config")
            || word.starts_with("--build-jobs");
    }
    cargo && control
}

fn opaque_words(text: &str) -> Vec<String> {
    text.split(|c: char| c.is_ascii_whitespace() || ";|&()<>{}\x60".contains(c))
        .map(|word| word.replace(['\'', '"', '\\'], ""))
        .collect()
}

fn opaque_jobs_control(text: &str) -> bool {
    if coarse_jobs_control(opaque_words(text).iter().map(String::as_str)) {
        return true;
    }
    let bytes = text.as_bytes();
    let background = bytes.iter().enumerate().any(|(at, byte)| {
        *byte == b'&'
            && !matches!(
                bytes.get(at.wrapping_sub(1)),
                Some(b'&' | b'<' | b'>' | b'|')
            )
            && !matches!(bytes.get(at + 1), Some(b'&' | b'>'))
    });
    text.split([';', '|', '&', '\n', '(', ')', '{', '}', '<', '>'])
        .map(str::trim_start)
        .filter(|command| !command.starts_with('#'))
        .any(|command| {
            let words: Vec<_> = command
                .split_ascii_whitespace()
                .map(|word| word.replace(['\'', '"', '\\', '\x60'], ""))
                .collect();
            let words: Vec<_> = words.iter().map(String::as_str).collect();
            command_controls_jobs(&words, true)
                || (cargo_position(&words).is_some() && (background || command.contains('\x60')))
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
            ("echo ready && cargo build -j 2", 2),
            ("make -j64 && cargo build -j 2", 2),
            ("mkdir -p out && cargo check -j 4", 4),
            ("git fetch && cargo check -j 4", 4),
            ("git diff --stat; cargo check -j 4", 4),
            ("cargo check -j 4; cat log", 4),
            ("bun run build && CARGO_BUILD_JOBS=4 cargo check", 4),
            ("export RUST_LOG=debug && cargo test -j 4", 4),
            ("set -euo pipefail; cargo check -j 4", 4),
            ("set -e; cargo check -j 4", 4),
            ("cargo run -p x -j 4", 4),
            ("cargo t -j 4", 4),
            ("cargo install --path x -j 4", 4),
            ("cargo llvm-cov -j 4", 4),
            ("cargo -q check -j 4", 4),
            ("cargo clean && cargo check -j 4", 4),
            ("cargo --version && cargo check -j 4", 4),
            ("git status && cargo check -j 4", 4),
            ("ls && CARGO_BUILD_JOBS=4 cargo check", 4),
            ("export RUST_BACKTRACE=1 && cargo test -j 4", 4),
            ("cargo fmt && CARGO_BUILD_JOBS=4 cargo clippy", 4),
            ("set -o pipefail; export CARGO_BUILD_JOBS=4; cargo check | tail -5", 4),
            ("cargo test -j 2 -- --test-threads 99 -j 99", 2),
            ("cargo build -j 06", 6),
            ("export CARGO_BUILD_JOBS=4; cargo build", 4),
            ("CARGO_BUILD_JOBS=4\nexport CARGO_BUILD_JOBS && cargo check", 4),
            ("export CARGO_BUILD_JOBS='4' && cargo check && export CARGO_BUILD_JOBS=12 && cargo test", 12),
            ("export CARGO_BUILD_JOBS=4; cargo check || cargo test", 4),
            ("false || export CARGO_BUILD_JOBS=4; cargo check", 4),
            (
                "cd crate && export CARGO_BUILD_JOBS=4 || export CARGO_BUILD_JOBS=8; cargo check",
                8,
            ),
            ("cargo check -j4 | sed -n '1,20p' | awk '{print $1}'", 4),
            ("export CARGO_BUILD_JOBS=4; CARGO_BUILD_JOBS=12; cargo check", 12),
            ("CARGO_BUILD_JOBS=4 cargo nextest run -E 'test(foo) | test(bar)'", 4),
            ("cargo nextest run -j 4 -E \"test(foo) | test(bar)\"", 4),
            ("\"cargo\" test -j \"2\" >/dev/null", 2),
            ("'cargo' test -j2 >> log | tee copy", 2),
            ("cargo build -j 2 -p 'x' | tee log", 2),
        ] {
            assert_eq!(ShellJobs::of(text), ShellJobs::AtMost(jobs), "{text}");
        }
        let mixed = "CARGO_BUILD_JOBS=4 cargo build && cargo test -j 16";
        assert!(!shares(mixed, 14));
        assert!(shares(mixed, 16));
    }

    #[test]
    fn redirected_cargo_with_output_filters_shares_at_the_exported_width() {
        let text = r"cd src-tauri && export CARGO_BUILD_JOBS=4 && cargo check -p cairn-resources -p cairn-mcp -p cairn-pr -p cairn-workflow -p cairn-transport --lib --message-format short 2>&1 | grep -vE '^\s*(Compiling|Checking|Blocking|Downloaded|Downloading)' | cut -c1-300 | tail -90";
        assert_eq!(ShellJobs::of(text), ShellJobs::AtMost(4));
        assert_eq!(runs_alone(text, Some(8)), None);
        assert_eq!(
            runs_alone(text, Some(2)),
            Some(AloneReason::CommandSetsJobs)
        );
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
            "CARGO_BUILD_JOBS=4; cargo build",
            "env -i CARGO_BUILD_JOBS=4 cargo build",
            "CARGO_BUILD_JOBS=4 make release && cargo build",
            "env -- cargo test -j2",
            "time cargo build -j 2",
            "xargs cargo build -j 2",
            "nice -j2 cargo build",
            "nice -n x cargo build -j 2",
            "CARGO_BUILD_JOBS=2 cargo build -qj20",
            "CARGO_BUILD_JOBS=2 cargo build -vj 20",
            "CARGO_BUILD_JOBS=2 cargo build -j-1",
            "cargo build -j 2 -j-1",
            "CARGO_BUILD_JOBS=2 cargo build --config build.jobs=20",
            "CARGO_BUILD_JOBS=2 cargo build --config=fast.toml",
            "cargo build -j 2 --config profile.toml",
            "cargo build --config build.jobs=2 CARGO_BUILD_JOBS=2",
            "c\\argo test -j2",
            "(cargo test --jobs=2)",
            "{ cargo test -j 2; }",
            "cargo build -j 2 # quick",
            "cargo build -j 2 & cargo test -j 2",
            "cargo build -j 2 &",
            "cargo check -j-1",
            "cargo check $FLAGS",
            "timeout 600 cargo test -j 64",
            r#"timeout 600 bash -c "cargo test -j 64""#,
            "nohup sh -c 'cargo build -j 64'",
            "nice -n 10 bash -c 'cargo build -j 64'",
            "env RUST_LOG=x bash -c 'cargo build -j 64'",
            "time bash -c 'cargo build -j 64'",
            "timeout 600 bash -c 'export CARGO_BUILD_JOBS=64; cargo test'",
            "echo 'cargo test -j 64' | sh",
            "git bisect run cargo test -j 64",
            "timeout 600 bash -c 'cargo test -j 64' && cargo check -j 4",
            "timeout 600 env CARGO_BUILD_JOBS=64 cargo test",
            "nohup cargo build -j 64",
            "if cargo test -j 64; then echo ok; fi",
            "if true; then cargo test -j 64; fi",
            "for p in a b; do cargo test -j 64 -p $p; done",
            "! cargo test -j 64",
            r#"/bin/sh -c "cargo test -j 64""#,
            "declare -x CARGO_BUILD_JOBS=64; cargo build",
            "if true; then export CARGO_BUILD_JOBS=64; fi; cargo build",
            "cargo test \\\n-p x \\\n-j 64",
            r#"cargo nextest run -E 'test(foo)' -j 64; echo "exit $?""#,
            "cargo nextest run --build-jobs 64",
            "cargo custom-plugin -j 4",
            "export PATH=bin; cargo check -j4",
            "set -a; CARGO_BUILD_JOBS=32; cargo check",
            "cargo check $(options)",
            "cargo check &",
            "cargo check & cargo test",
            "cargo check | cargo test",
            "sh -c 'cargo check'",
            "cargo check --config build.jobs=16",
            "export CARGO_BUILD_JOBS=0",
            "export CARGO_BUILD_JOBS=$N",
            "export CARGO_BUILD_JOBS=$(nproc)",
            "export CARGO_BUILD_JOBS=4 && unset CARGO_BUILD_JOBS && cargo check",
            "export CARGO_BUILD_JOBS=4; CARGO_BUILD_JOBS=$N; cargo check",
            "cd crate && export CARGO_BUILD_JOBS=4; cargo check",
            "cargo check || export CARGO_BUILD_JOBS=4; cargo test",
            "cargo check -j4 | cargo test -j4",
            "cargo check -j4 | xargs cargo test",
            "cargo check -j4 | ./filter",
            "cargo check -j4 | sed -n '1e sh script'",
            "cargo check -j4 | awk 'BEGIN { system(\"sh script\") }'",
            "cargo check -j4 | grep CARGO_BUILD_JOBS",
            "CARGO_BUILD_JOBS=4 sh -c 'cargo check -j 32'",
            "eval 'cargo check -j 32'",
            "cargo check -j4 && ./script",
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
            r#"cargo test -p x; echo "exit $?""#,
            r#"cargo test -p x 2>&1 | grep -E "^error\[""#,
            "cargo check -p x &> log",
            "# check it\ncargo check -p x",
            "cargo test -p x | sort",
            "cargo tree | head",
            "cargo metadata --format-version 1 | jq .packages",
            "cargo fmt --check | head",
            "git commit -m 'run cargo test in CI'",
            "git commit -m 'cap cargo test -j 4'",
            "grep -rn 'cargo test' docs",
            "grep -rn CARGO_BUILD_JOBS src-tauri",
            "ls ~/.cargo/bin/cargo",
            "cat log | grep cargo",
            "cargo check | grep sh",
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
