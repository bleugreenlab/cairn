use cairn_core_base::services::TransportKind;
use std::sync::{LazyLock, Mutex};

// WHY: Transport errors can contain credentials, so user-facing causes come from a fixed vocabulary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgeUnreachable {
    pub host: String,
    pub cause: &'static str,
}

const OPENING: &str = "GitHub could not be reached from ";
const CLOSING: &str = "). Nothing was changed on GitHub.";

pub const CAUSES: [&str; 5] = [
    "could not connect",
    "the name did not resolve",
    "no route to the host",
    "timed out",
    "the connection was reset",
];

fn phrase(kind: TransportKind) -> Option<&'static str> {
    match kind {
        TransportKind::Connect => Some(CAUSES[0]),
        TransportKind::Resolve => Some(CAUSES[1]),
        TransportKind::NoRoute => Some(CAUSES[2]),
        TransportKind::Timeout => Some(CAUSES[3]),
        TransportKind::Reset => Some(CAUSES[4]),
        TransportKind::Other => None,
    }
}

impl ForgeUnreachable {
    pub fn from_kind(kind: TransportKind) -> Option<Self> {
        phrase(kind).map(|cause| Self {
            host: this_host(),
            cause,
        })
    }

    pub fn from_command_failure(output: &str) -> Option<Self> {
        Self::find_in(output).or_else(|| command_kind(output).and_then(Self::from_kind))
    }

    pub fn sentence(&self) -> String {
        format!("{OPENING}{} ({}{CLOSING}", self.host, self.cause)
    }

    pub fn find_in(text: &str) -> Option<Self> {
        let start = text.find(OPENING)? + OPENING.len();
        let rest = &text[start..];
        let open = rest.find(" (")?;
        let host = &rest[..open];
        let after = &rest[open + 2..];
        let close = after.find(CLOSING)?;
        let cause = CAUSES.into_iter().find(|cause| *cause == &after[..close])?;
        Some(Self {
            host: host.to_string(),
            cause,
        })
    }
}

impl std::fmt::Display for ForgeUnreachable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.sentence())
    }
}

fn this_host() -> String {
    hostname::get()
        .ok()
        .and_then(|name| name.into_string().ok())
        .filter(|name| !name.trim().is_empty())
        .unwrap_or_else(|| "this machine".to_string())
}

fn command_kind(output: &str) -> Option<TransportKind> {
    const TOOL_LINES: &[&str] = &[
        "fatal: unable to access '",
        "ssh: connect to host ",
        "ssh: could not resolve hostname ",
        "error connecting to ",
        "curl: (",
    ];
    output.lines().find_map(|line| {
        let lower = line.to_ascii_lowercase();
        if TOOL_LINES.iter().any(|prefix| lower.contains(prefix)) {
            line_kind(&lower)
        } else {
            None
        }
    })
}

fn line_kind(line: &str) -> Option<TransportKind> {
    let has = |needles: &[&str]| needles.iter().any(|needle| line.contains(needle));
    if has(&[
        "could not resolve host",
        "couldn't resolve host",
        "could not resolve hostname",
        "name or service not known",
        "nodename nor servname",
        "temporary failure in name resolution",
    ]) {
        Some(TransportKind::Resolve)
    } else if has(&["no route to host", "network is unreachable"]) {
        Some(TransportKind::NoRoute)
    } else if has(&["timed out"]) {
        Some(TransportKind::Timeout)
    } else if has(&["connection reset", "connection closed by remote"]) {
        Some(TransportKind::Reset)
    } else if has(&[
        "failed to connect",
        "couldn't connect",
        "connection refused",
        "error connecting to ",
    ]) {
        Some(TransportKind::Connect)
    } else {
        None
    }
}

#[derive(Default)]
struct Reach {
    unreachable_since_ms: Option<i64>,
    last_answered_ms: Option<i64>,
    // WHY: The first answer after restart must release work held by the previous process.
    owed: bool,
}

static REACH: LazyLock<Mutex<Reach>> = LazyLock::new(|| {
    Mutex::new(Reach {
        owed: true,
        ..Reach::default()
    })
});

static ANSWERED: LazyLock<tokio::sync::watch::Sender<u64>> =
    LazyLock::new(|| tokio::sync::watch::channel(0).0);

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub fn note_unreachable(unreachable: &ForgeUnreachable) {
    let mut reach = REACH
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if reach.unreachable_since_ms.is_none() {
        log::warn!("{}", unreachable.sentence());
        reach.unreachable_since_ms = Some(now_ms());
    }
    reach.owed = true;
}

pub fn note_answered() {
    let advance = {
        let mut reach = REACH
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let advance = reach.owed;
        if reach.unreachable_since_ms.take().is_some() {
            log::info!("GitHub answers again");
        }
        reach.owed = false;
        reach.last_answered_ms = Some(now_ms());
        advance
    };
    if advance {
        ANSWERED.send_modify(|generation| *generation += 1);
    }
}

pub fn last_answered_ms() -> Option<i64> {
    REACH
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .last_answered_ms
}

pub fn subscribe() -> tokio::sync::watch::Receiver<u64> {
    ANSWERED.subscribe()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_kind_renders_a_fixed_phrase_and_round_trips() {
        for (kind, cause) in [
            (TransportKind::Connect, "could not connect"),
            (TransportKind::Resolve, "the name did not resolve"),
            (TransportKind::NoRoute, "no route to the host"),
            (TransportKind::Timeout, "timed out"),
            (TransportKind::Reset, "the connection was reset"),
        ] {
            let unreachable = ForgeUnreachable::from_kind(kind).unwrap();
            assert_eq!(unreachable.cause, cause);
            assert!(unreachable
                .sentence()
                .ends_with(&format!("({cause}). Nothing was changed on GitHub.")));
            let wrapped = format!("Failed to fetch PR: {unreachable}\nRemedy: later");
            assert_eq!(ForgeUnreachable::find_in(&wrapped), Some(unreachable));
        }
        assert_eq!(ForgeUnreachable::from_kind(TransportKind::Other), None);
        assert_eq!(ForgeUnreachable::find_in("GitHub API error: 502"), None);
        assert_eq!(
            ForgeUnreachable::find_in(
                "GitHub could not be reached from h (https://u:p@x/?sig=1). Nothing was changed \
                 on GitHub."
            ),
            None,
            "only a fixed cause is ever read back"
        );
    }

    #[test]
    fn tool_failure_lines_are_classified_and_answers_are_not() {
        for (output, cause) in [
            (
                "fatal: unable to access 'https://github.com/o/r.git/': Failed to connect to \
                 github.com port 443 after 75003 ms: Couldn't connect to server",
                "could not connect",
            ),
            (
                "fatal: unable to access 'https://github.com/o/r.git/': Could not resolve host: \
                 github.com",
                "the name did not resolve",
            ),
            (
                "git push failed:\nssh: connect to host github.com port 22: Network is \
                 unreachable\nfatal: Could not read from remote repository.",
                "no route to the host",
            ),
            (
                "ssh: connect to host github.com port 22: Operation timed out",
                "timed out",
            ),
            (
                "fatal: unable to access 'https://github.com/o/r.git/': Failed to connect to \
                 github.com port 443: Timed out",
                "timed out",
            ),
            (
                "error connecting to api.github.com\ncheck your internet connection",
                "could not connect",
            ),
        ] {
            let classified = ForgeUnreachable::from_command_failure(output)
                .unwrap_or_else(|| panic!("unclassified: {output}"));
            assert_eq!(classified.cause, cause, "{output}");
        }
        for answer in [
            "! [rejected] feature -> feature (non-fast-forward)",
            "remote: Permission to o/r.git denied. fatal: Authentication failed",
            "GitHub API error: 502 - Bad Gateway",
            "Pull request is not mergeable",
            "timed out waiting for the store lock; connection reset by a lock holder",
            "fatal: unable to access 'https://github.com/o/r.git/': SSL certificate problem: \
             unable to get local issuer certificate",
            "Request failed: error sending request",
        ] {
            assert_eq!(
                ForgeUnreachable::from_command_failure(answer),
                None,
                "{answer}"
            );
        }
    }
}
