use cairn_core::config::check_exemption::load_project_scripts;
use cairn_core::config::check_exemption::testing::is_exempt_check_command;
use cairn_core::config::project_settings::{
    CheckCommand, CheckPolicy, CheckResourceClass, CheckWhen,
};
use std::collections::{BTreeSet, HashMap};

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
        resource_class: CheckResourceClass::Shared,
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
