use std::collections::{BTreeSet, HashMap};
use std::path::Path;

use crate::config::project_settings::CheckCommand;

#[derive(Clone, Copy)]
enum Placeholder {
    Targets,
    ChangedFiles,
}

const CHANGED_FILES: &str = "{changedFiles}";
const TARGETS: &str = "{targets}";

pub(crate) fn is_exempt_check_command(
    command: &str,
    checks: &HashMap<String, CheckCommand>,
    scripts: &BTreeSet<String>,
) -> bool {
    if checks.values().any(|check| {
        check.full_command.as_deref().is_some_and(|full| {
            command == full
                && crate::execution::selection::whole_suite_command(check)
                    .is_ok_and(|resolved| resolved == command)
        })
    }) {
        return true;
    }

    if has_shell_metachar(command) {
        return false;
    }

    let normalized = normalize(command);
    if normalized.is_empty() {
        return false;
    }

    matches_known_project_script(&normalized, scripts)
        || matches_declared_check(&normalized, checks)
}

#[doc(hidden)]
pub fn load_project_scripts(repo_root: &Path) -> BTreeSet<String> {
    let Ok(content) = std::fs::read_to_string(repo_root.join("package.json")) else {
        return BTreeSet::new();
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(&content) else {
        return BTreeSet::new();
    };
    value
        .get("scripts")
        .and_then(|s| s.as_object())
        .map(|obj| obj.keys().cloned().collect())
        .unwrap_or_default()
}

fn matches_known_project_script(normalized: &str, scripts: &BTreeSet<String>) -> bool {
    let Some(script) = normalized.strip_prefix("bun run ") else {
        return false;
    };
    if script.contains(' ') {
        return false;
    }
    let follows_convention = script == "test"
        || script == "check"
        || script.starts_with("test:")
        || script.starts_with("check:");
    follows_convention && scripts.contains(script)
}

fn matches_declared_check(normalized: &str, checks: &HashMap<String, CheckCommand>) -> bool {
    checks
        .values()
        .any(|check| check_command_matches(normalized, &check.command))
}

fn check_command_matches(command: &str, check_command: &str) -> bool {
    let Some((placeholder, head, after)) = split_placeholder(check_command) else {
        return command == normalize(check_command);
    };

    if !normalize(after).is_empty() {
        return false;
    }

    let head = normalize(head);
    if head.is_empty() {
        return false;
    }
    match command.strip_prefix(&head) {
        Some("") => true,
        Some(rest) => match rest.strip_prefix(' ') {
            Some(tail) => tail_is_valid_for(placeholder, tail),
            None => false,
        },
        None => false,
    }
}

fn split_placeholder(check_command: &str) -> Option<(Placeholder, &str, &str)> {
    if let Some(i) = check_command.find(CHANGED_FILES) {
        let after = &check_command[i + CHANGED_FILES.len()..];
        Some((Placeholder::ChangedFiles, &check_command[..i], after))
    } else if let Some(i) = check_command.find(TARGETS) {
        let after = &check_command[i + TARGETS.len()..];
        Some((Placeholder::Targets, &check_command[..i], after))
    } else {
        None
    }
}

fn tail_is_valid_for(placeholder: Placeholder, tail: &str) -> bool {
    let tokens: Vec<&str> = tail.split_whitespace().collect();
    if tokens.is_empty() {
        return true;
    }
    match placeholder {
        Placeholder::Targets => {
            let mut i = 0;
            while i < tokens.len() {
                if tokens[i] != "-p" {
                    return false;
                }
                match tokens.get(i + 1) {
                    Some(name) if is_safe_crate_name(name) => i += 2,
                    _ => return false,
                }
            }
            true
        }
        Placeholder::ChangedFiles => tokens.iter().all(|t| is_safe_relative_path(t)),
    }
}

fn is_safe_crate_name(s: &str) -> bool {
    !s.is_empty()
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn is_safe_relative_path(s: &str) -> bool {
    !s.is_empty()
        && !s.starts_with('-')
        && !s.starts_with('/')
        && !s.starts_with('~')
        && !s.split('/').any(|seg| seg == "..")
}

fn has_shell_metachar(command: &str) -> bool {
    command.contains("$(")
        || command
            .chars()
            .any(|c| matches!(c, ';' | '|' | '&' | '`' | '>' | '<' | '\n'))
}

fn normalize(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub fn is_exempt_check_command(
        command: &str,
        checks: &HashMap<String, CheckCommand>,
        scripts: &BTreeSet<String>,
    ) -> bool {
        super::is_exempt_check_command(command, checks, scripts)
    }
}
