use super::*;

fn sole_selection(command: &str) -> Option<Selection> {
    let result = selection(command);
    (!result.unknown && result.compiles.len() == 1)
        .then(|| result.compiles.into_iter().next())
        .flatten()
}

fn packages(command: &str) -> Option<Vec<String>> {
    match sole_selection(command) {
        Some(Selection::Packages(set)) => Some(set.into_iter().collect()),
        _ => None,
    }
}

#[test]
fn only_a_plain_selecting_compile_names_its_packages() {
    for (command, selected) in [
        (
            "bun run test:rust -p cairn-config --test dependencies",
            &["cairn-config"][..],
        ),
        ("cargo test -p cairn-common", &["cairn-common"]),
        ("cd src-tauri && cargo test -p a", &["a"]),
        (
            "CARGO_BUILD_JOBS=4 bun run test:rust -p a -E 'test(foo)'",
            &["a"],
        ),
        (
            " cargo  test -p cairn-common --lib -- a::b --exact",
            &["cairn-common"],
        ),
        (
            "cargo check -p a --package b -pc --package=d",
            &["a", "b", "c", "d"],
        ),
        ("cargo clippy -p a --all-targets -- -D warnings", &["a"]),
        (
            "cargo test --manifest-path src-tauri/Cargo.toml -p a --features a/test-utils",
            &["a"],
        ),
        ("bun run test:rust suite -p a --lib managed::", &["a"]),
        (
            "bun run test:rust -p a -E 'test(foo)' --no-fail-fast",
            &["a"],
        ),
        ("cargo test -p a some_test_name -j8", &["a"]),
        ("cargo test -p a | tail", &["a"]),
        ("cargo nextest run -p a", &["a"]),
        (
            "cd src-tauri && cargo test -p a 2>&1 | grep -v Compiling | tail -40; exit ${PIPESTATUS[0]}",
            &["a"],
        ),
        (
            "bun run test:rust -p a > \"$TMPDIR/log\" 2>&1; code=$?; tail -40 \"$TMPDIR/log\"; exit $code",
            &["a"],
        ),
    ] {
        assert_eq!(
            packages(command).as_deref(),
            Some(&selected.iter().map(|s| s.to_string()).collect::<Vec<_>>()[..]),
            "{command}"
        );
    }
    for command in [
        "cargo test --workspace",
        "cargo test -p a --workspace",
        "cargo test --all -p a",
    ] {
        assert_eq!(
            sole_selection(command),
            Some(Selection::Workspace),
            "{command}"
        );
    }
    for command in [
        "cargo test",
        "cargo test --workspace --exclude x",
        "cargo test -p a --exclude b",
        "cargo test -p a --release",
        "cargo test -p a --profile release",
        "cargo +nightly test -p a",
        "cargo test -p a --config profile.dev.opt-level=3",
        "cargo test -p a -Zbuild-std",
        "cargo test -p 'cairn-*'",
        "cargo test -p a@1.0.0",
        "cargo test -p",
        "cargo test -p a --manifest-path elsewhere/Cargo.toml",
        "cargo build -p a --unknown-flag",
        "cargo +nightly build -p a",
        "cargo build -p a --manifest-path elsewhere/Cargo.toml",
        "cargo run -p a",
        "cargo bench -p a",
        "cargo nextest list -p a",
        "cargo test -p a | python3 report.py",
        "cargo test -p a & tail log",
        "cargo test -p a && cargo test -p cairn-core",
        "cargo test -p a -- x && cargo test -p cairn-core",
        "cargo test -p a; cargo test -p cairn-core",
        "cd elsewhere && cargo test -p a",
        "cd src-tauri && cargo test -p a && cargo test --workspace",
        "CARGO_BUILD_JOBS=$JOBS cargo test -p a",
        "CARGO_TARGET_DIR=/tmp/t cargo test -p a",
        "cargo test -p $CRATE",
        "bun run test:rust",
        "bun run test:rust src-tauri/os/cairn-common/src/lib.rs",
        "bun run check:rust -p a",
        "bun run test:rust -p a --unknown-flag",
    ] {
        assert_eq!(sole_selection(command), None, "{command}");
    }
}

fn item(command: &str) -> ProcessBatchItem {
    ProcessBatchItem {
        verdict_target: None,
        files: Vec::new(),
        stop_grace_ms: None,
        stated_admission: None,
        header: "item".into(),
        stream_id: "s:0".into(),
        execution: ProcessBatchExecution::NativeShell,
        program: String::new(),
        args: vec![command.into()],
        env: Vec::new(),
        stdin: None,
        timeout_ms: 0,
        silence_bound_ms: 0,
        command_resource_identity: None,
        verdict_environment_names: Vec::new(),
        sandbox_mode: None,
        environment: Default::default(),
    }
}

fn declaration() -> NarrowMemoryClass {
    NarrowMemoryClass {
        excludes_crates: vec!["cairn-core".into(), "cairn".into()],
        excludes_selected: vec!["cairn-sandbox".into(), "cairn-vcs".into()],
    }
}

#[test]
fn an_ad_hoc_compile_is_narrow_only_when_its_selection_avoids_the_heavy_crates() {
    let fixture = cairn_core::execution::inputs::fixtures::real_workspace();
    let entries = fixture.entries();
    let snapshot = TreeSnapshot::new(Some(&entries), &fixture);
    let class_of = |command: &str| classify(&[item(command)], &declaration(), &snapshot).remove(0);
    for narrow in [
        "bun run test:rust -p cairn-config --lib",
        "cargo test -p cairn-common",
        "cargo check -p cairn-common -p cairn-uri",
        "cargo build -p cairn-common",
        r#"printf '%s' 'compiling; && ||' > "$CAIRN_BATCH_PROGRESS"; cargo test -p cairn-common"#,
        "cargo check -p cairn-common\ncargo test -p cairn-common",
        "cargo nextest run -p cairn-common 2>&1 | tail -80; exit ${PIPESTATUS[0]}",
    ] {
        assert_eq!(class_of(narrow), CompileClosure::Narrow, "{narrow}");
    }
    for heavy in [
        "cargo test -p cairn-core --lib",
        "bun run test:rust -p cairn-resources --lib",
        "cargo test -p cairn-common -p cairn-core",
        "cargo test --workspace",
        "cargo test -p cairn-core 2>&1 | tail -80",
        "cargo test -p cairn-common || cargo nextest run -p cairn-core",
        "cargo build -p cairn-core",
        "cargo build -p cairn-common -p cairn-core",
        r#"printf '%s\n' compiling > "$CAIRN_BATCH_PROGRESS"; cargo test -p cairn-core"#,
        r#"cargo test -p cairn-core > "$TMPDIR/out.log" 2>&1; code=$?; grep failure "$TMPDIR/out.log"; exit "$code""#,
        r#"bun run check:rust > "$TMPDIR/out.log""#,
        "CAIRN_CHECK_RAW=1 bun run check:rust",
        "cargo clippy -p cairn-common && cargo clippy -p cairn-core",
        "cargo test -p no-such-crate || cargo test -p cairn-core",
        "bun run fmt:check && bun run test:rust -p cairn-core",
    ] {
        assert_eq!(
            class_of(heavy),
            CompileClosure::Reaches("cairn-core".into()),
            "{heavy}"
        );
    }
    for unknown in [
        "cargo test -p cairn-vcs",
        "cargo test -p cairn-workspace-hack",
        "cargo test -p no-such-crate",
        "cargo test -p cairn-common || cargo nextest run",
        "cargo test -p cairn-common | python3 report.py",
        "printf '%s' \"$(cargo test -p cairn-core)\"; cargo test -p cairn-common",
        "cargo test -p cairn-common > \"$(cargo test -p cairn-core)\"",
        "cargo build -p cairn-common --release",
        "cargo build -p cairn-common --profile custom",
        "cargo build -p cairn-common && bun run build",
    ] {
        assert_eq!(class_of(unknown), CompileClosure::Unprovable, "{unknown}");
    }

    let configured = ProcessBatchItem {
        stop_grace_ms: None,
        command_resource_identity: Some(cairn_common::executor_protocol::CommandResourceIdentity {
            version: 1,
            key: "rust-tests".into(),
            suite: Some("rust-tests".into()),
        }),
        ..item("cargo test -p cairn-common")
    };
    let positional = ProcessBatchItem {
        stop_grace_ms: None,
        args: vec![
            "cargo test -p cairn-common".into(),
            "-p".into(),
            "cairn-core".into(),
        ],
        ..item("")
    };
    assert_eq!(
        classify(
            &[configured, positional, item("cargo test -p cairn-common")],
            &declaration(),
            &snapshot
        ),
        [
            CompileClosure::Unprovable,
            CompileClosure::Unprovable,
            CompileClosure::Narrow
        ]
    );

    let treeless = TreeSnapshot::empty();
    assert_eq!(
        classify(
            &[item("cargo test -p cairn-common")],
            &declaration(),
            &treeless
        ),
        [CompileClosure::Unprovable]
    );
}
