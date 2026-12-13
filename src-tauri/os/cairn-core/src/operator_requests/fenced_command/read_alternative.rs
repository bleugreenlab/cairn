//! Run requests a `cairn://` read answers or covers (cairn/9089).
//!
//! Agents file run requests to grep Cairn's own logs and to list this
//! repository's pull requests. [`read_alternative`] is the one place that
//! decides, from a command's text, whether a read answers it completely
//! (`Serves`), reaches what a read covers but cannot be reproduced by it
//! (`Covers`), or neither.
//!
//! Only a plain `gh pr list` of the project's own repository is served, from
//! Cairn's records at `cairn://p/PROJECT/pull-requests`. No log command is
//! served. The logs read greps rendered lines, while a grep of the file matches
//! raw JSON, including the `span` and `spans` objects the rendering drops
//! (about one orchestrator line in fifty carries them), so no pattern can be
//! shown to select the same lines; and an orchestrator day is larger than one
//! read's scan budget, so a whole-day read is not complete. A log command is
//! covered: filed as before, with the read named beside it.
//!
//! A covered read is a fact of the request: `readAlternative` in its card
//! facts, set by `fenced_command::facts`, so it is stored when the request is
//! filed, whichever route filed it, and the filing reply names it
//! ([`reply_line`]). A served command is answered by [`serve_filing`] before
//! anything is filed, and recorded as a `fenced_command_served_by_read`
//! runner event.

use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::{FencedCommandAct, OperatorRequest, RequestKind};
use cairn_common::shell_words::{command_for_classification, command_line, Element, Piece, Word};
use serde_json::{json, Value};
use std::path::Path;

use crate::orchestrator::Orchestrator;

/// The most pull requests the listing returns in one read; a `gh pr list`
/// asking for more is only covered.
const PULL_REQUESTS_MAX_LIMIT: usize = 1_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadAlternative {
    /// The read answers the command completely.
    Serves { uri: String },
    /// The command reads Cairn's logs or lists this repository's pull
    /// requests, but the read cannot reproduce it.
    Covers { uri: String },
}

impl ReadAlternative {
    pub fn uri(&self) -> &str {
        match self {
            Self::Serves { uri } | Self::Covers { uri } => uri,
        }
    }
}

/// What a command is judged against: the filing project, its GitHub
/// repository, and the runner's log directory.
pub struct ReadScope<'a> {
    pub project_key: &'a str,
    /// `owner/repo`, when the project's checkout has a GitHub remote.
    pub repository: Option<&'a str>,
    pub log_dir: &'a Path,
}

/// Whether a read serves or covers `command`. The caller has already
/// established that it would run on the orchestrator's own machine, whose
/// `~/.cairn/logs` the logs read serves.
pub fn read_alternative(command: &str, scope: &ReadScope<'_>) -> Option<ReadAlternative> {
    let command = command_for_classification(command);
    let Some(elements) = command_line(&command) else {
        return covers_by_text(&command, scope);
    };
    let mut pieces = Vec::new();
    let mut operators = 0usize;
    for element in elements {
        match element {
            Element::Piece(Piece::Command(words)) => pieces.push(words),
            Element::Piece(_) => return covers_by_text(&command, scope),
            Element::Operator(_) => operators += 1,
        }
    }
    if let ([words], 0) = (pieces.as_slice(), operators) {
        if let Some(served) = serve_pr_list(words, scope) {
            return Some(served);
        }
    }
    covers(&pieces, scope)
}

/// A Cairn log file named in a path: its `cairn://logs` process, and its day
/// when the name is one daily file.
#[derive(Debug, PartialEq, Eq)]
struct LogRef {
    process: &'static str,
    date: Option<String>,
}

fn log_prefixes(log_dir: &Path) -> [String; 4] {
    [
        "~/.cairn/logs/".to_string(),
        "$HOME/.cairn/logs/".to_string(),
        "${HOME}/.cairn/logs/".to_string(),
        format!("{}/", log_dir.display()),
    ]
}

/// A log file named anywhere in `text`: a path argument, or a path inside a
/// script's string.
fn log_mention(text: &str, scope: &ReadScope<'_>) -> Option<LogRef> {
    log_prefixes(scope.log_dir).iter().find_map(|prefix| {
        text.match_indices(prefix.as_str())
            .find_map(|(at, _)| log_name(&text[at + prefix.len()..]))
    })
}

/// `cairn-<process>.<YYYY-MM-DD>.jsonl`, or a pattern over one process's
/// files (`cairn-orch.*`). A file only written beside them, such as
/// `cairn-orch-sample.txt`, names no process.
fn log_name(rest: &str) -> Option<LogRef> {
    let name: String = rest
        .chars()
        .take_while(|c| !c.is_whitespace() && !matches!(c, '\'' | '"' | ')' | ';'))
        .collect();
    let after = name.strip_prefix("cairn-")?;
    let (word, tail) = after.split_once('.')?;
    let process = match word {
        "orch" => "orch",
        "exec" => "exec",
        "app" => "app",
        "cmd" | "mcp" => "mcp",
        "server" => "server",
        _ => return None,
    };
    let date = tail
        .strip_suffix(".jsonl")
        .filter(|date| chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").is_ok())
        .map(str::to_string);
    Some(LogRef { process, date })
}

fn logs_uri(found: &LogRef) -> String {
    match &found.date {
        Some(date) => format!("cairn://logs?process={}&date={date}", found.process),
        None => format!("cairn://logs?process={}", found.process),
    }
}

fn pull_requests_uri(scope: &ReadScope<'_>) -> String {
    format!("cairn://p/{}/pull-requests", scope.project_key)
}

/// A `gh pr list` of this project's repository, with its options as written;
/// `None` for any other command or another repository's listing.
fn pr_list_options<'w>(words: &'w [Word], scope: &ReadScope<'_>) -> Option<&'w [Word]> {
    let [gh, pr, list, options @ ..] = words else {
        return None;
    };
    if (gh.text.as_str(), pr.text.as_str(), list.text.as_str()) != ("gh", "pr", "list") {
        return None;
    }
    for (at, word) in options.iter().enumerate() {
        let repo = match word.text.as_str() {
            "-R" | "--repo" => options.get(at + 1).map(|next| next.text.as_str()),
            text => text.strip_prefix("--repo="),
        };
        if let Some(repo) = repo {
            let ours = scope.repository.is_some_and(|ours| {
                ours.eq_ignore_ascii_case(repo.trim_start_matches("https://github.com/"))
            });
            if !ours {
                return None;
            }
        }
    }
    Some(options)
}

fn serve_pr_list(words: &[Word], scope: &ReadScope<'_>) -> Option<ReadAlternative> {
    // A bare `gh pr list` lists whatever repository its checkout's remote
    // names; without that identity Cairn cannot say its records are that list.
    scope.repository?;
    let options = pr_list_options(words, scope)?;
    if words.iter().any(|word| !word.literal) {
        return None;
    }
    let (mut state, mut limit) = ("open", 30usize);
    let mut options = options.iter();
    while let Some(word) = options.next() {
        let (flag, attached) = match word.text.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => (flag, Some(value.to_string())),
            _ => (word.text.as_str(), None),
        };
        let mut value = || {
            attached
                .clone()
                .or_else(|| options.next().map(|next| next.text.clone()))
        };
        match flag {
            "-R" | "--repo" => {
                value()?;
            }
            "-s" | "--state" => {
                // gh's `closed` and Cairn's `closed` disagree about merged
                // pull requests, so only the states both spell alike map.
                state = match value()?.as_str() {
                    "open" => "open",
                    "merged" => "merged",
                    "all" => "all",
                    _ => return None,
                };
            }
            "-L" | "--limit" => limit = value()?.parse().ok().filter(|limit| *limit > 0)?,
            _ => return None,
        }
    }
    // One read returns at most this many; a larger listing is not complete.
    if limit > PULL_REQUESTS_MAX_LIMIT {
        return None;
    }
    Some(ReadAlternative::Serves {
        uri: format!("{}?state={state}&limit={limit}", pull_requests_uri(scope)),
    })
}

fn covers(pieces: &[Vec<Word>], scope: &ReadScope<'_>) -> Option<ReadAlternative> {
    if let Some(found) = pieces
        .iter()
        .flatten()
        .find_map(|word| log_mention(&word.text, scope))
    {
        return Some(ReadAlternative::Covers {
            uri: logs_uri(&found),
        });
    }
    pieces
        .iter()
        .any(|words| pr_list_options(words, scope).is_some())
        .then(|| ReadAlternative::Covers {
            uri: pull_requests_uri(scope),
        })
}

/// [`covers`] for a command the shell reader cannot split (a heredoc, a
/// process substitution, a subshell): its text is searched instead.
fn covers_by_text(command: &str, scope: &ReadScope<'_>) -> Option<ReadAlternative> {
    if let Some(found) = log_mention(command, scope) {
        return Some(ReadAlternative::Covers {
            uri: logs_uri(&found),
        });
    }
    let lists = command.contains("gh pr list");
    let elsewhere = (command.contains(" -R ") || command.contains("--repo"))
        && !scope.repository.is_some_and(|ours| command.contains(ours));
    (lists && !elsewhere).then(|| ReadAlternative::Covers {
        uri: pull_requests_uri(scope),
    })
}

/// The reply a filing a read answered carries in place of a request.
pub fn served_reply(uri: &str, content: &str) -> String {
    format!(
        "Nothing was filed: `{uri}` answers this from Cairn's own records, so the operator was not asked. They list the pull requests Cairn opened or bound for this project, with Cairn's state (merged where GitHub says closed). For a pull request Cairn has no record of, file the request again with --search or another option the listing lacks.\n\n{content}"
    )
}

/// The line a covered request's filing reply ends with.
pub fn covered_line(uri: &str, machine: &str) -> String {
    if uri.starts_with("cairn://logs") {
        format!(
            "Cairn's logs are a read: `{uri}` (with since=, until= and grep=) searches their rendered lines without a request; for raw lines or a whole day, a `run` with `executor:{{name:\"{machine}\"}}` reads ~/.cairn/logs directly."
        )
    } else {
        format!("This repository's pull requests are a read: `{uri}` (state=, since=, format=json), from Cairn's own records.")
    }
}

/// The covered-read line for a filed request, from its stored card facts.
pub fn reply_line(request: &OperatorRequest) -> Option<String> {
    if request.kind != RequestKind::FencedCommand {
        return None;
    }
    let document = &request.facts.as_ref()?.document;
    let uri = document.pointer("/readAlternative")?.as_str()?;
    let machine = document
        .pointer("/executor/name")
        .and_then(Value::as_str)
        .unwrap_or("the desktop");
    Some(covered_line(uri, machine))
}

/// The read a frozen act's command is served or covered by, for its card
/// facts. Only a raw command on the orchestrator's own machine qualifies:
/// that is the machine whose logs `cairn://logs` reads.
pub(crate) async fn for_act(orch: &Orchestrator, act: &FencedCommandAct) -> Option<String> {
    if act.declaration.is_some() || act.executor_id != crate::fleet::desktop_executor() {
        return None;
    }
    let (project_key, repository) = project_scope(orch, &act.project_id).await?;
    let log_dir = cairn_common::paths::cairn_log_dir();
    let scope = ReadScope {
        project_key: &project_key,
        repository: repository.as_deref(),
        log_dir: &log_dir,
    };
    read_alternative(&act.command, &scope).map(|found| found.uri().to_string())
}

/// A filing a read answers completely, answered.
pub struct Served {
    pub uri: String,
    pub content: String,
}

/// Answer a run request with a read when one serves it completely, before
/// anything is filed. The read runs as the filing run. A read that fails
/// leaves the filing to go ahead, where it is recorded as covered.
pub async fn serve_filing(
    orch: &Orchestrator,
    request: &CallbackRequest,
    payload: &Value,
) -> Option<Served> {
    let parsed = super::super::wait::split_filing(payload).ok()?;
    if parsed.input.kind != RequestKind::FencedCommand {
        return None;
    }
    let super::FilingTarget::Raw(target) =
        super::parse_target(parsed.input.target.as_ref()).ok()?
    else {
        return None;
    };
    let desktop = crate::fleet::desktop_executor();
    if let Some(reference) = target.executor.as_deref() {
        if crate::fleet::management::resolve_executor_reference(orch, reference).ok()? != desktop {
            return None;
        }
    }
    let resolution = crate::mcp::handlers::branch::resolve_current_for_read(orch, request)
        .await
        .ok()?;
    let (project_key, repository) = project_scope(orch, &resolution.project_id).await?;
    let log_dir = cairn_common::paths::cairn_log_dir();
    let scope = ReadScope {
        project_key: &project_key,
        repository: repository.as_deref(),
        log_dir: &log_dir,
    };
    let Some(ReadAlternative::Serves { uri }) = read_alternative(&target.command, &scope) else {
        return None;
    };
    let rendered = orch.resources().produce_resource(orch, request, &uri).await;
    if rendered.failed {
        return None;
    }
    let home = crate::mcp::handlers::run_context::lookup_home_uri_routed(&orch.db, request)
        .await
        .unwrap_or_default();
    use crate::fleet::runner_events::{RunnerEvent, RunnerEventKind};
    orch.fleet.runner_events().record(
        RunnerEvent::new(RunnerEventKind::FencedCommandServedByRead)
            .cause(format!("{home}: {uri}"))
            .detail(json!({"requester": home, "uri": uri})),
    );
    Some(Served {
        uri,
        content: rendered.content,
    })
}

/// The project's key and its GitHub `owner/repo`, read off its checkout's
/// remote on a blocking thread.
async fn project_scope(orch: &Orchestrator, project_id: &str) -> Option<(String, Option<String>)> {
    let (repo_path, project_key) =
        crate::projects::crud::resolve_local_repo_path_and_key(&orch.db, project_id)
            .await
            .ok()?;
    let repository = tokio::task::spawn_blocking(move || {
        let (owner, repo) =
            crate::github::credentials::get_owner_repo(repo_path.as_deref()?).ok()?;
        Some(format!("{owner}/{repo}"))
    })
    .await
    .ok()?;
    Some((project_key, repository))
}

#[cfg(test)]
#[path = "read_alternative_tests.rs"]
mod tests;
