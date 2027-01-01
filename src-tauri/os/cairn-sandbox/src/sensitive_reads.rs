use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use regex::Regex;
use serde_json::Value;

use HiddenWhen::{Always, HoldsSecret};

#[derive(Clone, Copy)]
pub(crate) enum HiddenWhen {
    Always,
    HoldsSecret(fn(&str) -> bool),
}

// WHY: Cairn's own ~/.cairn[-dev] is deliberately not denied: the workspace packages and the
// worktree live there, and the callback secret reaches every spawn regardless.
pub(crate) const SENSITIVE_HOME_READS: &[(&str, HiddenWhen)] = &[
    (".aws", Always),
    (".azure", Always),
    (".cache/huggingface/stored_tokens", Always),
    (HUGGING_FACE_TOKEN, Always),
    (".cloudflared", Always),
    (".config/gcloud", Always),
    (".config/op", Always),
    (".config/rclone", Always),
    (".gnupg", Always),
    (".huggingface", Always),
    (".kube", Always),
    (".mc", Always),
    (".netrc", Always),
    (".s3cfg", Always),
    (".ssh", Always),
    (".config/containers/auth.json", HoldsSecret(registry_logins)),
    (".docker/config.json", HoldsSecret(registry_logins)),
    (".npmrc", HoldsSecret(npmrc)),
    (".pypirc", HoldsSecret(pypirc)),
];

const HUGGING_FACE_TOKEN: &str = ".cache/huggingface/token";
const MAX_JUDGED_BYTES: u64 = 1024 * 1024;

pub fn default_deny_read() -> Vec<PathBuf> {
    match crate::home_dir() {
        Some(home) => default_deny_read_in(&home),
        None => Vec::new(),
    }
}

pub fn default_deny_read_in(home: &Path) -> Vec<PathBuf> {
    SENSITIVE_HOME_READS
        .iter()
        .map(|(relative, when)| (home.join(relative), when))
        .filter(|(path, when)| match when {
            Always => true,
            HoldsSecret(holds_secret) => may_hold_secret(path, *holds_secret),
        })
        .map(|(path, _)| path)
        .collect()
}

// WHY: a terminal or REPL carries the runner's list, which names the runner's home. An entry both
// machines know is refused in this account's home too, and a list the operator changed keeps its
// meaning. When the whole default list was sent, the judged files are judged here, because each
// account has its own.
pub fn deny_read_for_this_machine(sent: &[PathBuf]) -> Vec<PathBuf> {
    match crate::home_dir() {
        Some(home) => deny_read_in(&home, sent),
        None => sent.to_vec(),
    }
}

fn deny_read_in(home: &Path, sent: &[PathBuf]) -> Vec<PathBuf> {
    let named = |relative: &str| sent.iter().any(|path| path.ends_with(relative));
    let whole_default = SENSITIVE_HOME_READS
        .iter()
        .all(|(relative, when)| matches!(when, HoldsSecret(_)) || named(relative));
    let mut denied = sent.to_vec();
    for (relative, when) in SENSITIVE_HOME_READS {
        let path = home.join(relative);
        let hidden = match when {
            HoldsSecret(holds_secret) if whole_default => may_hold_secret(&path, *holds_secret),
            _ => named(relative),
        };
        if hidden && !denied.contains(&path) {
            denied.push(path);
        }
    }
    denied
}

#[cfg(target_os = "linux")]
pub(crate) fn judged_to_hold_a_secret(path: &Path) -> bool {
    SENSITIVE_HOME_READS
        .iter()
        .filter(|(relative, _)| path.ends_with(relative))
        .any(|(_, when)| match when {
            Always => true,
            HoldsSecret(holds_secret) => may_hold_secret(path, *holds_secret),
        })
}

fn may_hold_secret(path: &Path, holds_secret: fn(&str) -> bool) -> bool {
    match std::fs::metadata(path) {
        Err(error) => !matches!(
            error.kind(),
            std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
        ),
        Ok(found) if !found.is_file() => true,
        Ok(_) => read_judged(path).is_none_or(|text| holds_secret(&text)),
    }
}

fn read_judged(path: &Path) -> Option<String> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    // WHY: the path can become a named pipe after its type was checked, and a blocking open of
    // one would hang every fenced spawn.
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::custom_flags(&mut options, libc::O_NONBLOCK);
    let file = options.open(path).ok()?;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    let mut text = String::new();
    let read = file
        .take(MAX_JUDGED_BYTES + 1)
        .read_to_string(&mut text)
        .ok()?;
    (read as u64 <= MAX_JUDGED_BYTES).then_some(text)
}

fn pattern(source: &str) -> Regex {
    Regex::new(source).expect("valid credential pattern")
}

fn is_npm_env_reference(value: &str) -> bool {
    static REFERENCE: LazyLock<Regex> = LazyLock::new(|| pattern(r"^\$\{\w+\??\}$"));
    REFERENCE.is_match(value)
}

fn url_passwords(text: &str) -> impl Iterator<Item = &str> {
    static URL_PASSWORD: LazyLock<Regex> = LazyLock::new(|| pattern(r"://[^/\s:@]*:([^/\s@]+)@"));
    URL_PASSWORD
        .captures_iter(text)
        .filter_map(|found| found.get(1))
        .map(|password| password.as_str())
}

fn unquoted(text: &str) -> &str {
    text.trim().trim_matches(['"', '\'']).trim()
}

fn uncommented(line: &str) -> &str {
    line.trim_start_matches(|c: char| c.is_whitespace() || matches!(c, ';' | '#' | '\u{feff}'))
}

fn npmrc(text: &str) -> bool {
    static TOKEN: LazyLock<Regex> = LazyLock::new(|| pattern(r"\bnpm_[A-Za-z0-9]{36}"));
    let secret = |value: &str| !value.is_empty() && !is_npm_env_reference(value);
    TOKEN.is_match(text)
        || url_passwords(text).any(secret)
        || text.split(['\r', '\n']).any(|line| {
            let Some((key, value)) = uncommented(line).split_once('=') else {
                return false;
            };
            let key = unquoted(key);
            let name = key.rsplit(':').next().unwrap_or(key);
            let name = name.trim_end_matches("[]").trim();
            ["_authToken", "_auth", "_password", "key"]
                .iter()
                .any(|secret| name.eq_ignore_ascii_case(secret))
                && secret(unquoted(value))
        })
}

fn pypirc(text: &str) -> bool {
    static TOKEN: LazyLock<Regex> = LazyLock::new(|| pattern(r"\bpypi-[A-Za-z0-9_-]{32,}"));
    let lines: Vec<&str> = text
        .split(['\r', '\n'])
        .filter(|line| !line.trim().is_empty())
        .collect();
    TOKEN.is_match(text)
        || url_passwords(text).next().is_some()
        || lines.iter().enumerate().any(|(index, line)| {
            let Some((key, value)) = uncommented(line).split_once(['=', ':']) else {
                return false;
            };
            // WHY: Python's parser joins an indented next line onto the value above it.
            let continued = || {
                lines
                    .get(index + 1)
                    .is_some_and(|next| next.starts_with(char::is_whitespace))
            };
            key.trim().eq_ignore_ascii_case("password")
                && (!unquoted(value).is_empty() || continued())
        })
}

fn registry_logins(text: &str) -> bool {
    if text.trim().is_empty() {
        return false;
    }
    let Ok(parsed) = serde_json::from_str::<Value>(text) else {
        return true;
    };
    // WHY: parsing keeps only the last of a repeated key, while Docker merges repeated sections, so
    // a login in an earlier one would go unseen.
    if written_members(text) != parsed_members(&parsed) {
        return true;
    }
    let Value::Object(config) = parsed else {
        return true;
    };
    // WHY: Docker matches these keys in any letter case.
    let section = |name: &'static str| {
        config
            .iter()
            .filter(move |(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value)
    };
    section("auths").any(|logins| match logins {
        Value::Null => false,
        Value::Object(registries) => registries.values().any(|login| {
            has_value_under(login, |key| {
                ["auth", "password", "identitytoken", "registrytoken"]
                    .iter()
                    .any(|secret| key.eq_ignore_ascii_case(secret))
            })
        }),
        _ => true,
    }) || section("HttpHeaders").any(|headers| {
        has_value_under(headers, |key| {
            let key = key.to_ascii_lowercase();
            ["auth", "token", "cookie", "secret", "key"]
                .iter()
                .any(|secret| key.contains(secret))
        })
    }) || config.values().any(any_url_password)
}

fn written_members(json: &str) -> usize {
    let (mut members, mut in_string, mut escaped) = (0, false, false);
    for byte in json.bytes() {
        match byte {
            _ if escaped => escaped = false,
            b'\\' if in_string => escaped = true,
            b'"' => in_string = !in_string,
            b':' if !in_string => members += 1,
            _ => {}
        }
    }
    members
}

fn parsed_members(value: &Value) -> usize {
    match value {
        Value::Object(fields) => fields.len() + fields.values().map(parsed_members).sum::<usize>(),
        Value::Array(items) => items.iter().map(parsed_members).sum(),
        _ => 0,
    }
}

fn has_value_under(value: &Value, secret: impl Fn(&str) -> bool) -> bool {
    match value {
        Value::Null => false,
        Value::Object(fields) => fields.iter().any(|(key, value)| {
            secret(key) && !matches!(value, Value::Null) && value.as_str() != Some("")
        }),
        _ => true,
    }
}

fn any_url_password(value: &Value) -> bool {
    match value {
        Value::String(text) => url_passwords(text).next().is_some(),
        Value::Array(items) => items.iter().any(any_url_password),
        Value::Object(fields) => fields.values().any(any_url_password),
        _ => false,
    }
}

// WHY: huggingface_hub raises on a token file it may not read, even for a public model.
// HF_HUB_DISABLE_IMPLICIT_TOKEN would avoid that too, but it also ignores the run's own HF_TOKEN.
pub(crate) fn skip_hidden_hugging_face_token(
    command: &mut std::process::Command,
    policy: &crate::SandboxPolicy,
) {
    // WHY: where `deny_read` is not enforced the token stays readable, so pointing past it would
    // sign the run out and protect nothing.
    #[cfg(target_os = "linux")]
    let enforced = crate::linux::hides_credentials();
    #[cfg(not(target_os = "linux"))]
    let enforced = cfg!(target_os = "macos");
    if enforced && hugging_face_token_is_hidden(command, policy) {
        command.env(HF_TOKEN_PATH, NO_HUGGING_FACE_TOKEN);
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn skip_hugging_face_token_under(
    command: &mut std::process::Command,
    hidden: &[cairn_common::command_launcher::HiddenPath],
) {
    let Some(token) = implicit_hugging_face_token(command) else {
        return;
    };
    let covers = |path: &PathBuf| {
        path.canonicalize()
            .is_ok_and(|path| token.starts_with(path))
    };
    if hidden
        .iter()
        .any(|entry| covers(&entry.path) && !entry.reopened.iter().any(covers))
    {
        command.env(HF_TOKEN_PATH, NO_HUGGING_FACE_TOKEN);
    }
}

const HF_TOKEN_PATH: &str = "HF_TOKEN_PATH";
const NO_HUGGING_FACE_TOKEN: &str = "/nonexistent/hidden-by-cairn/token";

fn implicit_hugging_face_token(command: &std::process::Command) -> Option<PathBuf> {
    let env = |name: &str| {
        match command.get_envs().find(|(key, _)| *key == name) {
            Some((_, value)) => value.map(ToOwned::to_owned),
            None => std::env::var_os(name),
        }
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
    };
    if env(HF_TOKEN_PATH).is_some() {
        return None;
    }
    env("HF_HOME")
        .or_else(|| env("XDG_CACHE_HOME").map(|cache| cache.join("huggingface")))
        .map(|home| home.join("token"))
        .or_else(|| env("HOME").map(|home| home.join(HUGGING_FACE_TOKEN)))
        .and_then(|path| path.canonicalize().ok())
}

fn hugging_face_token_is_hidden(
    command: &std::process::Command,
    policy: &crate::SandboxPolicy,
) -> bool {
    if !matches!(policy.reach.reads, crate::ReadScope::Broad) {
        return false;
    }
    let Some(token) = implicit_hugging_face_token(command) else {
        return false;
    };
    let covers = |paths: &[PathBuf]| {
        paths.iter().any(|path| {
            path.canonicalize()
                .is_ok_and(|path| token.starts_with(path))
        })
    };
    covers(&policy.deny_read) && !covers(&policy.readable_paths())
}

#[cfg(test)]
#[path = "sensitive_reads_tests.rs"]
mod tests;
