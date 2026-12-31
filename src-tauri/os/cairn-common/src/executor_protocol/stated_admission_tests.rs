use super::*;
use serde_json::json;

#[test]
fn the_grammar_names_exactly_the_statable_classes() {
    assert_eq!(
        crate::run_admission::STATABLE_CLASS_NAMES.to_vec(),
        CellCommandClass::STATABLE
            .iter()
            .map(|class| class.as_str())
            .collect::<Vec<_>>()
    );
    for name in crate::run_admission::STATABLE_CLASS_NAMES {
        assert!(CellCommandClass::from_wire_name(name).is_some(), "{name}");
    }
}

#[test]
fn rank_orders_by_admission_weight_and_raises_only() {
    use CellCommandClass::*;
    let order = [
        ReleaseBuild,
        CargoClippy,
        CargoTest,
        CargoCheck,
        Build,
        Typecheck,
        Vitest,
        Other,
    ];
    for pair in order.windows(2) {
        assert!(pair[0].rank() > pair[1].rank(), "{pair:?}");
    }
    assert_eq!(CargoTest.heavier(CargoCheck), CargoTest);
    assert_eq!(Other.heavier(ReleaseBuild), ReleaseBuild);
    assert!(!Vitest.is_compile_class() && !Typecheck.is_compile_class());
    assert!(Build.is_compile_class() && !Build.compiles_rust());
    assert_eq!(
        CellCommandClass::classify("cargo test && cargo clippy"),
        CargoClippy
    );
}

#[test]
fn command_class_ignores_data_but_reads_the_next_invocation() {
    use CellCommandClass::*;
    let body = "\"cargo check\"\n\"cargo test\"\n\"cargo clippy\"\n\"vitest\"\n\"tsc \"\n\"vite build\"\ncargo clippy";
    for (command, delimiter) in [
        ("uv run python - <<'PY'", "PY"),
        ("python3 - <<EOF", "EOF"),
        ("cat <<'EOF'", "EOF"),
        ("node <<\"JS\"", "JS"),
    ] {
        let script = format!("{command}\n{body}\n{delimiter}");
        assert_eq!(CellCommandClass::classify(&script), Other, "{script}");
        assert_eq!(
            CellCommandClass::classify(&format!("{script}\ncargo check")),
            CargoCheck,
            "{script}"
        );
    }
    for (command, expected) in [
        ("cat <<-EOF\n\tcargo clippy\n\tEOF\ncargo check", CargoCheck),
        (
            "bash -eu <<'SH'\ncd src-tauri\ncargo test -p cairn-common\nSH",
            CargoTest,
        ),
        (
            "timeout 900 env FOO=1 /bin/sh <<-SH\n\tcargo check\n\tSH",
            CargoCheck,
        ),
        ("bash -c 'true' <<SH\ncargo clippy\nSH", Other),
        ("bash filename <<SH\ncargo clippy\nSH", Other),
        ("bash 3<<SH\ncargo clippy\nSH", Other),
        ("bash <<A <<B\ncargo clippy\nA\ncargo check\nB", CargoCheck),
        (
            "cat <<A <<'B' # comment\ncargo test\nA\ncargo clippy\nB",
            Other,
        ),
        ("cat <<EOF\ncargo test", Other),
        ("echo \"cargo test\"", Other),
        ("printf '%s' 'cargo check'", Other),
        ("python3 -c 'print(\"cargo clippy\")'", Other),
        ("# cargo test", Other),
        ("echo word#value; cargo check # cargo clippy", CargoCheck),
        ("cd src-tauri && cargo test --lib", CargoTest),
        ("set -eu\ncargo test", CargoTest),
        ("env FOO=1 cargo clippy", CargoClippy),
        (
            "cd src-tauri && timeout 3000 cargo test -p cairn-core",
            CargoTest,
        ),
        (
            "timeout --foreground -s TERM -k 10s 900 bun run test:rust",
            CargoTest,
        ),
        ("timeout 900 echo cargo test", Other),
        ("bun run --cwd src-tauri test:rust", CargoTest),
        ("bun run build:rust:all", Build),
        ("bun run typecheck:web", Typecheck),
        ("nice -n 10 cargo clippy", CargoClippy),
        ("caffeinate -i nohup stdbuf -oL cargo test", CargoTest),
        ("/usr/bin/time -f 'cargo clippy' cargo check", CargoCheck),
        ("command -v cargo test", Other),
        ("exec -a cargo echo cargo test", Other),
        ("bash -ec 'cargo check'", CargoCheck),
        ("bash -euo pipefail -c 'cargo test'", CargoTest),
        ("bash -lc \"cd $DIR && cargo test\"", CargoTest),
        ("sh -e -c 'cargo check'", CargoCheck),
        ("true; bash -c 'cargo check'", CargoCheck),
        ("bash -c 'echo \"cargo clippy\"'", Other),
        ("bun ./node_modules/.bin/vitest", Vitest),
        ("bun ./node_modules/.bin/tsc --noEmit", Typecheck),
        ("bun ./node_modules/.bin/vite build", Build),
        ("bun run scripts/publish-leg.ts build", ReleaseBuild),
    ] {
        assert_eq!(CellCommandClass::classify(command), expected, "{command}");
    }

    assert_eq!(
        CellCommandClass::classify_direct("python3", &["-c".into(), "pass; cargo clippy".into()]),
        Other
    );
    assert_eq!(
        CellCommandClass::classify_direct("bash", &["-c".into(), "true; cargo test".into()]),
        CargoTest
    );
}

#[test]
fn cargo_compile_admission_uses_each_invocations_own_arguments() {
    use CellCommandClass::*;
    for subcommand in ["build", "run", "bench"] {
        for (flags, expected) in [
            ("", CargoTest),
            ("--release", ReleaseBuild),
            ("--profile release", ReleaseBuild),
            ("--profile=release", ReleaseBuild),
            ("--profile=Release", CargoTest),
            ("--profile release-like", CargoTest),
            ("-- --release", CargoTest),
        ] {
            let command = format!("cargo {subcommand} {flags}");
            let class = CellCommandClass::classify(&command);
            assert_eq!(class, expected, "{command}");
            assert!(
                class.is_compile_class() && class.compiles_rust(),
                "{command}"
            );
        }
    }
    for (command, expected) in [
        ("cargo build -r", ReleaseBuild),
        ("cargo run -r", ReleaseBuild),
        ("cargo run -- -r", CargoTest),
        ("cargo build && bun run ship -r", CargoTest),
        ("cargo nextest run -p x", CargoTest),
        ("cargo build && bun run build", CargoTest),
        ("bun run build && cargo build", CargoTest),
        ("cargo clippy && cargo build --release", ReleaseBuild),
        ("cargo build && bun run ship --release", CargoTest),
        (
            "RUSTFLAGS=\"$FLAGS\" CARGO_INCREMENTAL=0 cargo +stable build",
            CargoTest,
        ),
        ("bash -lc 'cargo build --profile release'", ReleaseBuild),
        ("echo 'cargo build --release'", Other),
        ("printf '%s' cargo build --release", Other),
        ("'FOO=1' cargo build --release", Other),
        ("A=(foo) && cargo build --release", Other),
        ("A=(foo) && cargo test", Other),
        ("cargo check", CargoCheck),
        ("cargo test", CargoTest),
        ("cargo clippy", CargoClippy),
        ("bun run check:rust", CargoClippy),
        ("bun run test:rust:full", CargoTest),
        ("bun run test:frontend", Vitest),
        ("bun run typecheck", Typecheck),
        ("bun run publish:leg build", ReleaseBuild),
        ("bun run build", Build),
    ] {
        assert_eq!(CellCommandClass::classify(command), expected, "{command}");
    }
}

#[test]
fn an_inline_body_names_no_class() {
    use crate::executor_protocol::{direct_command_text, ProcessBatch, ProcessBatchItem};
    let text = |program: &str, args: &[&str]| {
        direct_command_text(
            program,
            &args.iter().map(|arg| arg.to_string()).collect::<Vec<_>>(),
        )
    };
    for (program, args) in [
        ("python3", vec!["-c", "import os; os.system('cargo test')"]),
        ("bun", vec!["-e", "await $`cargo test`"]),
        ("uv", vec!["run", "-"]),
    ] {
        assert_eq!(
            CellCommandClass::classify(&text(program, &args)),
            CellCommandClass::Other,
            "{program}"
        );
    }
    assert_eq!(
        CellCommandClass::classify(&text("cargo", &["test"])),
        CellCommandClass::CargoTest
    );
    let item = |stated: Option<crate::executor_protocol::StatedAdmission>| {
        let mut item: ProcessBatchItem = serde_json::from_value(json!({
            "header": "h", "streamId": "s", "program": "uv", "args": ["run", "-"],
            "stdin": "subprocess.run(['cargo','build','--release','-j4'])",
            "timeoutMs": 0, "execution": "direct"
        }))
        .unwrap();
        item.stated_admission = stated;
        item
    };
    assert_eq!(item(None).command_class(), CellCommandClass::Other);
    let release = crate::executor_protocol::StatedAdmission {
        class: Some(CellCommandClass::ReleaseBuild),
        memory_bytes: Some(18 << 30),
        exclusive: true,
    };
    assert_eq!(
        item(Some(release)).command_class(),
        CellCommandClass::ReleaseBuild
    );
    let batch = |items: Vec<ProcessBatchItem>| ProcessBatch {
        bucket_projection: None,
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: false,
        sandbox_mode: crate::executor_protocol::ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items,
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };
    let floor_only = crate::executor_protocol::StatedAdmission {
        exclusive: false,
        ..release
    };
    let two = batch(vec![item(Some(floor_only)), item(Some(floor_only))]);
    assert_eq!(two.stated_admission().unwrap().memory_bytes, Some(18 << 30));
    let mut parallel = two.clone();
    parallel.sequential = false;
    assert_eq!(
        parallel.stated_admission().unwrap().memory_bytes,
        Some(36 << 30)
    );
}

#[test]
fn a_call_statement_combines_with_its_items_and_travels_on_them() {
    use crate::executor_protocol::StatedAdmission;
    const GIB: u64 = 1 << 30;
    let stated = |class: Option<CellCommandClass>, gib: Option<u64>, exclusive: bool| {
        Some(StatedAdmission {
            class,
            memory_bytes: gib.map(|gib| gib * GIB),
            exclusive,
        })
    };
    assert_eq!(StatedAdmission::with_call(None, None), None);
    let call = stated(Some(CellCommandClass::CargoTest), Some(8), false);
    assert_eq!(StatedAdmission::with_call(None, call), call);
    assert_eq!(StatedAdmission::with_call(call, None), call);
    assert_eq!(
        StatedAdmission::with_call(
            stated(Some(CellCommandClass::ReleaseBuild), Some(4), false),
            stated(Some(CellCommandClass::CargoCheck), Some(8), true),
        ),
        stated(Some(CellCommandClass::ReleaseBuild), Some(8), true),
        "the floor is the larger, never the sum"
    );

    let call_statements = [
        None,
        stated(None, Some(8), false),
        stated(Some(CellCommandClass::Build), Some(3), true),
        stated(Some(CellCommandClass::ReleaseBuild), None, false),
    ];
    let item_sets: [Vec<Option<StatedAdmission>>; 5] = [
        vec![],
        vec![None, None],
        vec![stated(None, Some(2), false), stated(None, Some(3), false)],
        vec![
            None,
            stated(Some(CellCommandClass::CargoTest), Some(12), false),
        ],
        vec![stated(Some(CellCommandClass::Vitest), None, true)],
    ];
    for call in call_statements {
        for items in &item_sets {
            for sequential in [false, true] {
                let expected = StatedAdmission::with_call(
                    StatedAdmission::of_batch(items.iter().flatten().copied(), sequential),
                    call,
                );
                let mut carried = items.clone();
                StatedAdmission::carry_call(call, carried.iter_mut(), sequential);
                let combined =
                    StatedAdmission::of_batch(carried.iter().flatten().copied(), sequential);
                if items.is_empty() {
                    assert_eq!(combined, None);
                } else {
                    assert_eq!(
                        combined, expected,
                        "call {call:?} over {items:?}, sequential {sequential}"
                    );
                }
            }
        }
    }
}

#[test]
fn older_optional_admission_fields_do_not_change_caller_exclusivity() {
    let json = serde_json::json!({
        "floorBytes": 1024,
        "exclusive": true,
        "companionGroup": 7,
    });
    let stated: StatedReservation = serde_json::from_value(json).unwrap();
    assert!(stated.exclusive);
    assert_eq!(stated.floor_bytes, Some(1024));
    assert_eq!(
        serde_json::to_value(stated).unwrap(),
        serde_json::json!({"floorBytes": 1024, "exclusive": true})
    );

    let hold: AloneHold = serde_json::from_value(serde_json::json!({
        "requestId": "r1",
        "reason": {"kind": "callerStated"},
        "group": 7,
    }))
    .unwrap();
    assert_eq!(hold.reason, AloneReason::CallerStated);
    assert_eq!(
        serde_json::to_value(hold).unwrap(),
        serde_json::json!({"requestId": "r1", "reason": {"kind": "callerStated"}})
    );
}

#[test]
fn a_caller_stated_hold_says_what_it_holds() {
    use crate::executor_protocol::{AloneHold, AloneReason};
    assert_eq!(
        AloneHold {
            request_id: "r1".into(),
            reason: AloneReason::CallerStated,
        }
        .describe(),
        "request r1 runs alone: its caller requested exclusive admission; compile-class, unclassified, and exclusive work wait until it ends"
    );
}
