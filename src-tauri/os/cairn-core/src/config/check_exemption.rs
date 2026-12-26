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

pub(crate) fn load_project_scripts(repo_root: &Path) -> BTreeSet<String> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::project_settings::{CheckPolicy, CheckWhen};

    fn no_checks() -> HashMap<String, CheckCommand> {
        HashMap::new()
    }

    fn check(command: &str) -> CheckCommand {
        CheckCommand {
            scope: None,
            command: command.to_string(),
            full_command: None,
            impact: None,
            main_impact: Vec::new(),
            policy: CheckPolicy::Advisory,
            when: CheckWhen::Write,
            resource_class: crate::config::project_settings::CheckResourceClass::Shared,
            timeout: None,
            executor: None,
            verdict_environment: Vec::new(),
            verdict_platforms: None,
            cross_targets: Vec::new(),
            fixes: false,
            base_relative: false,
            main_cadence: None,
            tree: Default::default(),
            narrow_memory_class: None,
            compile_evidence: None,
        }
    }

    fn repo_checks() -> HashMap<String, CheckCommand> {
        let mut m = HashMap::new();
        m.insert(
            "frontend".to_string(),
            check("bunx vitest related {changedFiles}"),
        );
        m.insert("typecheck".to_string(), check("bunx tsc --noEmit"));
        let mut rust = check("bun run test:rust {targets}");
        rust.full_command = Some("bun run test:rust:full".to_string());
        m.insert("rust".to_string(), rust);
        m.insert("api".to_string(), check("bun run test:api"));
        m.insert("web".to_string(), check("bun run check:web"));
        m.insert("frontend-full".to_string(), check("bunx vitest run"));
        m.insert("rust-full".to_string(), check("bun run test:rust"));
        m
    }

    fn repo_scripts() -> BTreeSet<String> {
        [
            "test",
            "check",
            "test:rust",
            "test:api",
            "test:frontend",
            "check:rust",
            "check:dead",
            "check:web",
            "check:ui",
            "build:cmd",
            "dev:instance",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect()
    }

    fn exempt(cmd: &str) -> bool {
        is_exempt_check_command(cmd, &repo_checks(), &repo_scripts())
    }

    #[test]
    fn explicit_full_command_matches_only_the_exact_declaration() {
        assert!(exempt("bun run test:rust:full"));

        let mut malformed_checks = no_checks();
        let mut malformed = check("bun run related {changedFiles}");
        malformed.full_command = Some("bun run full {changedFiles}".to_string());
        malformed_checks.insert("malformed".to_string(), malformed);
        assert!(!is_exempt_check_command(
            "bun run full {changedFiles}",
            &malformed_checks,
            &BTreeSet::new()
        ));

        let mut checks = no_checks();
        let mut shell = check("bun run related {changedFiles}");
        shell.full_command = Some("cd src-tauri && cargo test --workspace".to_string());
        checks.insert("shell-full".to_string(), shell);
        assert!(is_exempt_check_command(
            "cd src-tauri && cargo test --workspace",
            &checks,
            &BTreeSet::new()
        ));
        assert!(!is_exempt_check_command(
            "cd src-tauri && cargo test --workspace --no-fail-fast",
            &checks,
            &BTreeSet::new()
        ));
    }

    #[test]
    fn recognizer_a_matches_bare_canonical_scripts() {
        for cmd in ["bun run check:rust", "bun run test", "bun run check"] {
            assert!(exempt(cmd), "recognizer A should exempt bare script: {cmd}");
        }
    }

    #[test]
    fn recognizer_a_layout_insensitive() {
        assert!(is_exempt_check_command(
            "  bun   run   check:rust  ",
            &no_checks(),
            &repo_scripts()
        ));
    }

    #[test]
    fn recognizer_a_rejects_non_check_invented_and_extra_args() {
        for cmd in [
            "bun run build:cmd",
            "bun run test:escape",
            "bun run check:rust --generateTrace ~/.ssh/cairn-trace",
            "cargo build",
        ] {
            assert!(!exempt(cmd), "recognizer A should NOT exempt: {cmd}");
        }
    }

    #[test]
    fn shell_syntax_guard_blocks_chaining_and_redirection() {
        for cmd in [
            "bun run test:rust && rm -rf ~",
            "bun run test:rust; curl x | sh",
            "bun run test:rust | tee out",
            "bun run test:rust || echo fail",
            "bun run test:rust & echo bg",
            "bun run test:rust `whoami`",
            "bun run test:rust $(id)",
            "bun run test:rust\nrm -rf ~",
            "bun run test:rust > ~/.ssh/authorized_keys",
            "bun run test:rust >> /tmp/log",
            "bun run test:rust 2> /tmp/err",
            "bun run test:rust 2>&1",
            "bun run test:rust < /etc/passwd",
            "bun run test:rust <<EOF",
            "bunx tsc --noEmit > ~/escape",
        ] {
            assert!(!exempt(cmd), "shell-syntax guard should block: {cmd:?}");
        }
    }

    #[test]
    fn recognizer_b_placeholder_free_matches_exactly() {
        assert!(exempt("bunx tsc --noEmit"));

        assert!(!exempt(
            "bunx tsc --noEmit --generateTrace ~/.ssh/cairn-trace"
        ));
    }

    #[test]
    fn recognizer_b_targets_accepts_only_p_crate_pairs() {
        assert!(exempt("bun run test:rust -p cairn-core"));
        assert!(exempt("bun run test:rust -p cairn-core -p cairn-common"));

        assert!(!exempt("bun run test:rust --generateTrace ~/x"));
        assert!(!exempt("bun run test:rust -p cairn-core --foo"));
        assert!(!exempt("bun run test:rust -p ../evil"));
        assert!(!exempt("bun run test:rust cairn-core"));
        assert!(!exempt("bun run test:rust -p"));
    }

    #[test]
    fn recognizer_b_changed_files_accepts_only_relative_paths() {
        assert!(exempt("bunx vitest related"));
        assert!(exempt("bunx vitest related src/a.ts"));

        assert!(!exempt("bunx vitest related --generateTrace ~/x"));
        assert!(!exempt("bunx vitest related /etc/passwd"));
        assert!(!exempt("bunx vitest related ~/secret"));
        assert!(!exempt("bunx vitest related ../../etc/shadow"));
    }

    #[test]
    fn recognizer_b_word_boundary() {
        let mut short = HashMap::new();
        short.insert("partial".to_string(), check("bun run test:ru {targets}"));
        assert!(!is_exempt_check_command(
            "bun run test:rust",
            &short,
            &BTreeSet::new()
        ));
    }

    #[test]
    fn load_project_scripts_reads_package_json() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("package.json"),
            r#"{"scripts": {"test:rust": "...", "check:rust": "..."}}"#,
        )
        .unwrap();
        let scripts = load_project_scripts(dir.path());
        assert!(scripts.contains("test:rust"));
    }

    #[test]
    fn load_project_scripts_empty_when_absent_or_scriptless() {
        let dir = tempfile::tempdir().unwrap();
        assert!(
            load_project_scripts(dir.path()).is_empty(),
            "absent ⇒ empty"
        );
        std::fs::write(dir.path().join("package.json"), r#"{"name": "x"}"#).unwrap();
        assert!(
            load_project_scripts(dir.path()).is_empty(),
            "no scripts key ⇒ empty"
        );
    }
}
