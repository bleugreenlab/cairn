use super::*;
use std::collections::BTreeMap;

fn check(command: &str, when: &str, platforms: &[&str]) -> CheckCommand {
    serde_json::from_value(serde_json::json!({
        "command": command,
        "when": when,
        "verdictPlatforms": platforms,
    }))
    .unwrap()
}

fn contract() -> HashMap<String, CheckCommand> {
    [
        (
            "macos-tests",
            check(
                "bun run test:rust suite -p a --lib --os-gated macos:c",
                "main",
                &["macos"],
            ),
        ),
        (
            "macos-compile",
            check("cargo check -p c -p w", "main", &["macos"]),
        ),
        (
            "rust-lint-macos",
            check("bun run check:rust", "main", &["macos"]),
        ),
        (
            "rust-tests",
            check("bun run test:rust {changedFiles}", "review", &["linux"]),
        ),
        ("win-check", check("cargo check -p w", "main", &["windows"])),
        // The shape of the real `windows-tests`: lib tests, by name filter.
        (
            "windows-tests",
            check(
                "bun run test:rust suite -p w --lib --no-fail-fast -- platform::windows:: service::windows_task::",
                "main",
                &["windows"],
            ),
        ),
    ]
    .into_iter()
    .map(|(name, check)| (name.to_string(), check))
    .collect()
}

/// Every macOS lane applies to both crates; the Windows lane only to `w`, as
/// an impact gate keyed on one crate would.
fn applicable(files: &[String]) -> HashSet<String> {
    let mut names: HashSet<String> = [
        "macos-tests",
        "macos-compile",
        "rust-lint-macos",
        "rust-tests",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    if files.iter().any(|file| file.starts_with("w/")) {
        names.insert("win-check".to_string());
        names.insert("windows-tests".to_string());
    }
    names
}

const C_LIB: &str = r#"mod neutral;
#[cfg(target_os = "macos")]
mod consumer;

pub fn everywhere() {
    work();
}

#[cfg(target_os = "macos")]
fn metal() {
    work();
}

#[cfg(windows)]
fn console() {
    work();
}
"#;

const W_LIB: &str = r#"#[cfg(windows)]
pub fn w() {
    work();
}

#[cfg(target_os = "macos")]
#[test]
fn mac_only_test() {
    work();
}

pub mod service {
    #[cfg(windows)]
    pub mod windows_task {
        #[test]
        fn t() {}
    }
}
"#;

const MAC_TEST: &str = r#"#[cfg(target_os = "macos")]
#[test]
fn mac_target_test() {
    work();
}
"#;

fn tree() -> BTreeMap<String, String> {
    [
        ("c/Cargo.toml", "[package]\nname = \"c\"\n"),
        ("c/src/lib.rs", C_LIB),
        ("c/src/neutral.rs", "pub fn n() {}\n"),
        (
            "c/src/consumer.rs",
            "pub fn c() {}\n#[test]\nfn consumed() {}\n",
        ),
        (
            "c/tests/it.rs",
            "#[cfg(windows)]\n#[path = \"fixtures/win.rs\"]\nmod fixture;\n",
        ),
        ("c/tests/fixtures/win.rs", "pub fn f() {}\n"),
        ("c/tests/mac.rs", MAC_TEST),
        ("c/src/bin/tool.rs", MAC_TEST),
        ("w/Cargo.toml", "[package]\nname = \"w\"\n"),
        ("w/src/lib.rs", W_LIB),
    ]
    .into_iter()
    .map(|(path, source)| (path.to_string(), source.to_string()))
    .collect()
}

/// A one-line change at `line` of `file`.
fn patch(file: &str, line: u32) -> String {
    format!(
        "diff --git a/{file} b/{file}\n--- a/{file}\n+++ b/{file}\n@@ -{line},1 +{line},1 @@\n-    old();\n+    work();\n"
    )
}

fn gaps_of(patch: &str) -> Vec<PlatformGap> {
    let files = tree();
    let read = |path: &str| files.get(path).cloned();
    let list = |dir: &str| -> Vec<String> {
        let prefix = format!("{dir}/");
        files
            .keys()
            .filter(|path| {
                path.strip_prefix(&prefix)
                    .is_some_and(|name| name.ends_with(".rs") && !name.contains('/'))
            })
            .cloned()
            .collect()
    };
    let tree = HeadTree {
        read: &read,
        list: &list,
    };
    platform_gaps(patch, &tree, &contract(), &applicable)
}

fn strings(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
}

#[test]
fn a_change_inside_a_gated_fn_is_answered_by_the_lanes_that_compile_it() {
    let gaps = gaps_of(&patch("c/src/lib.rs", 11));
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].os, "macos");
    let file = &gaps[0].files[0];
    assert_eq!(
        (file.file.as_str(), file.module.as_str(), file.tests),
        ("c/src/lib.rs", "metal", false)
    );
    assert_eq!(
        file.lanes,
        strings(&["macos-compile", "macos-tests", "rust-lint-macos"])
    );
    assert!(file.runners.is_empty());
    assert_eq!(
        file.recommended,
        strings(&["macos-compile", "rust-lint-macos"])
    );
}

#[test]
fn a_change_to_ungated_code_in_the_same_file_is_no_gap() {
    assert_eq!(gaps_of(&patch("c/src/lib.rs", 6)), []);
    assert_eq!(gaps_of(&patch("c/src/neutral.rs", 1)), []);
}

#[test]
fn a_gated_test_the_lane_selects_is_answered_only_by_the_lane_that_runs_it() {
    let mut gaps = gaps_of(&patch("c/src/consumer.rs", 1));
    let file = &gaps[0].files[0];
    assert_eq!(file.module, "consumer");
    assert!(file.tests);
    assert_eq!(file.runners, ["macos-tests"]);
    assert_eq!(file.recommended, ["macos-tests"]);
    // A compile lane's pass does not run the test.
    gaps[0].answer(&|lane| lane == "macos-compile");
    assert!(!gaps[0].answered);
    gaps[0].answer(&|lane| lane == "macos-tests");
    assert!(gaps[0].answered);
    assert_eq!(gaps[0].answered_by(), ["macos-tests"]);
}

#[test]
fn a_gated_test_outside_every_lanes_selection_is_said_to_run_nowhere() {
    let gaps = gaps_of(&patch("w/src/lib.rs", 9));
    assert_eq!(gaps.len(), 1);
    let file = &gaps[0].files[0];
    assert!(file.tests);
    // `macos-tests` runs crate `c`'s gated tests, not `w`'s.
    assert!(file.runners.is_empty());
    assert_eq!(
        file.recommended,
        strings(&["macos-compile", "rust-lint-macos"])
    );
    let lines = notice_lines(&gaps[0], &|_| None);
    assert!(
        lines[0].contains("w/src/lib.rs (mac_only_test), including tests no lane is known to run."),
        "{lines:?}"
    );
}

#[test]
fn one_lane_answering_part_of_a_gap_leaves_the_files_it_does_not_cover_named() {
    let both = format!("{}{}", patch("c/src/lib.rs", 16), patch("w/src/lib.rs", 3));
    let gaps = gaps_of(&both);
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].os, "windows");
    let lanes: Vec<(&str, &[String])> = gaps[0]
        .files
        .iter()
        .map(|file| (file.file.as_str(), file.lanes.as_slice()))
        .collect();
    assert_eq!(
        lanes,
        [
            ("c/src/lib.rs", &[][..]),
            (
                "w/src/lib.rs",
                &strings(&["win-check", "windows-tests"])[..]
            )
        ]
    );
    let passed = |lane: &str| {
        (lane == "win-check").then(|| LaneVerdict {
            state: "passed".into(),
            citation: String::new(),
        })
    };
    assert_eq!(
        notice_lines(&gaps[0], &passed),
        [
            "- Windows-only code changed, compiled by no lane on any cadence: \
          c/src/lib.rs (console). Nothing will verify it before or after merge."
        ]
    );
    let mut recorded = gaps[0].clone();
    recorded.answer(&|lane| passed(lane).is_some());
    assert!(!recorded.answered);
    assert_eq!(
        merge_lines(&recorded),
        [
            "- Windows-only code merged with no Windows verdict on this head: \
          lib.rs (console); no lane on any cadence compiles it."
        ]
    );
}

/// `macos-tests` is `--lib --os-gated macos:c`: its filterset comes from the
/// lib root, so it neither runs nor builds a gated test in an integration
/// test or a binary of the same crate, and its pass answers neither.
#[test]
fn a_lib_only_test_lane_answers_a_lib_test_but_not_an_integration_or_bin_test() {
    let lib = gaps_of(&patch("c/src/consumer.rs", 1));
    assert_eq!(lib[0].files[0].runners, ["macos-tests"]);
    for target in ["c/tests/mac.rs", "c/src/bin/tool.rs"] {
        let mut gaps = gaps_of(&patch(target, 4));
        assert_eq!(gaps.len(), 1, "{target}");
        let file = &gaps[0].files[0];
        assert_eq!(file.module, "mac_target_test", "{target}");
        assert!(file.tests, "{target}");
        assert!(file.runners.is_empty(), "{target}: {:?}", file.runners);
        assert!(
            !file.lanes.contains(&"macos-tests".to_string()),
            "{target}: {:?}",
            file.lanes
        );
        gaps[0].answer(&|lane| lane == "macos-tests");
        assert!(!gaps[0].answered, "{target}");
    }
}

/// `windows-tests` runs named modules through `--` filters; a gated test
/// module it names is run by it, and a compile-only pass does not answer it.
#[test]
fn a_name_filtered_test_lane_runs_the_modules_it_names() {
    let mut gaps = gaps_of(&patch("w/src/lib.rs", 16));
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].os, "windows");
    let file = &gaps[0].files[0];
    assert_eq!(file.module, "service::windows_task");
    assert!(file.tests);
    assert_eq!(file.runners, ["windows-tests"]);
    assert_eq!(file.recommended, ["windows-tests"]);
    gaps[0].answer(&|lane| lane == "win-check");
    assert!(!gaps[0].answered);
    gaps[0].answer(&|lane| lane == "windows-tests");
    assert!(gaps[0].answered);
}

#[test]
fn a_test_selection_reads_the_targets_and_names_a_lane_runs() {
    let lane = |command: &str| check(command, "main", &["macos"]);
    let gated = TestSelection::of(
        &lane("bun run test:rust suite -p a --os-gated macos:c"),
        "c",
        "macos",
    )
    .unwrap();
    assert!(gated.runs(RootKind::Lib, "rebuilds::consumer::"));
    assert!(!gated.compiles(RootKind::Test) && !gated.compiles(RootKind::Bin));
    let whole = TestSelection::of(&lane("bun run test:rust suite -p c"), "c", "macos").unwrap();
    assert!(whole.runs(RootKind::Test, "t") && whole.runs(RootKind::Bin, "t"));
    assert!(!whole.compiles(RootKind::Other));
    let named = TestSelection::of(
        &lane("bun run test:rust suite -p c --lib -- a:: --nocapture"),
        "c",
        "macos",
    )
    .unwrap();
    assert_eq!(named.filters, ["a::"]);
    assert!(named.runs(RootKind::Lib, "x::a::t"));
    assert!(!named.runs(RootKind::Lib, "b::t"));
    assert_eq!(
        TestSelection::of(&lane("cargo check -p c"), "c", "macos"),
        None
    );
    assert_eq!(
        TestSelection::of(&lane("bun run test:rust suite -p other"), "c", "macos"),
        None
    );
}

/// A crate whose lib and bin both declare `#[cfg(target_os = "macos")] mod
/// native;` compiles `src/native.rs` twice. A `--lib` lane builds and runs
/// only the lib's copy, so its pass leaves the bin's copy open, and the
/// reader still sees the file named once.
#[test]
fn a_module_file_shared_by_lib_and_bin_is_answered_per_target() {
    let declare = "#[cfg(target_os = \"macos\")]\nmod native;\n";
    let files: BTreeMap<String, String> = [
        ("s/Cargo.toml", "[package]\nname = \"s\"\n"),
        ("s/src/lib.rs", declare),
        ("s/src/main.rs", declare),
        ("s/src/native.rs", "pub fn n() {}\n#[test]\nfn t() {}\n"),
    ]
    .into_iter()
    .map(|(path, source)| (path.to_string(), source.to_string()))
    .collect();
    let read = |path: &str| files.get(path).cloned();
    let list = |_: &str| Vec::new();
    let tree = HeadTree {
        read: &read,
        list: &list,
    };
    let checks: HashMap<String, CheckCommand> = [
        (
            "s-lib-tests",
            check("bun run test:rust suite -p s --lib", "main", &["macos"]),
        ),
        (
            "s-compile",
            check("cargo check -p s --all-targets", "main", &["macos"]),
        ),
    ]
    .into_iter()
    .map(|(name, check)| (name.to_string(), check))
    .collect();
    let all = |_: &[String]| -> HashSet<String> {
        ["s-lib-tests", "s-compile"]
            .into_iter()
            .map(str::to_string)
            .collect()
    };
    let mut gaps = platform_gaps(&patch("s/src/native.rs", 1), &tree, &checks, &all);
    assert_eq!(gaps.len(), 1);
    let targets: Vec<(&str, &[String])> = gaps[0]
        .files
        .iter()
        .map(|file| (file.target.as_str(), file.runners.as_slice()))
        .collect();
    assert_eq!(
        targets,
        [("lib", &strings(&["s-lib-tests"])[..]), ("bin", &[][..])]
    );
    let lines = notice_lines(&gaps[0], &|_| None);
    assert_eq!(
        lines[0].matches("s/src/native.rs (native)").count(),
        1,
        "{lines:?}"
    );
    gaps[0].answer(&|lane| lane == "s-lib-tests");
    assert!(!gaps[0].answered);
    let open = gaps[0].unanswered().unwrap();
    assert_eq!(open.files.len(), 1);
    assert_eq!(open.files[0].target, "bin");
    assert_eq!(
        merge_lines(&gaps[0]),
        [
            "- macOS-only code merged with no macOS verdict on this head: \
          native.rs (native); main's s-compile is its first."
        ]
    );
}

#[test]
fn a_module_of_an_integration_test_is_walked_from_its_root() {
    let gaps = gaps_of(&patch("c/tests/fixtures/win.rs", 1));
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].os, "windows");
    assert_eq!(gaps[0].files[0].module, "fixture");
}

#[test]
fn an_unreadable_tree_has_no_gaps() {
    let read = |_: &str| None;
    let list = |_: &str| Vec::new();
    let tree = HeadTree {
        read: &read,
        list: &list,
    };
    let gaps = platform_gaps(&patch("c/src/lib.rs", 11), &tree, &contract(), &applicable);
    assert_eq!(gaps, []);
}

#[test]
fn crate_roots_are_the_nearest_crates_roots_and_every_root_beside_a_changed_test() {
    let exists =
        |path: &str| ["Cargo.toml", "src/lib.rs", "x/Cargo.toml", "x/src/main.rs"].contains(&path);
    let list = |dir: &str| match dir {
        "x/tests" => strings(&["x/tests/a.rs", "x/tests/b.rs"]),
        _ => Vec::new(),
    };
    let roots = crate_roots(
        &["x/src/deep/a.rs", "x/tests/common/mod.rs", "src/b.rs"],
        &exists,
        &list,
    );
    let roots: Vec<(&str, RootKind)> = roots
        .iter()
        .map(|(root, kind)| (root.as_str(), *kind))
        .collect();
    assert_eq!(
        roots,
        [
            ("x/src/main.rs", RootKind::Bin),
            ("x/tests/a.rs", RootKind::Test),
            ("x/tests/b.rs", RootKind::Test),
            ("src/lib.rs", RootKind::Lib)
        ]
    );
}

fn file(path: &str, module: &str, lanes: &[&str], runners: &[&str]) -> GapFile {
    GapFile {
        file: path.to_string(),
        module: module.to_string(),
        target: "lib".to_string(),
        tests: !runners.is_empty(),
        lanes: strings(lanes),
        runners: strings(runners),
        recommended: if runners.is_empty() {
            strings(lanes)
        } else {
            strings(runners)
        },
        answered_by: None,
    }
}

#[test]
fn the_notice_names_files_lanes_and_the_request_or_the_answer() {
    let mac = PlatformGap {
        os: "macos".into(),
        files: vec![file(
            "src-tauri/os/cairn-core/src/rebuilds.rs",
            "rebuilds::consumer",
            &["macos-compile", "macos-tests", "rust-lint-macos"],
            &["macos-tests"],
        )],
        answered: false,
    };
    assert_eq!(
        notice_lines(&mac, &|_| None),
        ["- macOS-only code changed, compiled by no branch lane: \
          src-tauri/os/cairn-core/src/rebuilds.rs (rebuilds::consumer), including tests. \
          First verdict: main's macos-compile, macos-tests, rust-lint-macos after merge. \
          To answer it on this head now: append {suite:\"macos-tests\"} to cairn:~/checks, \
          then waitFor the request URI."]
    );
    let tests_passed = |lane: &str| {
        (lane == "macos-tests").then(|| LaneVerdict {
            state: "passed".into(),
            citation: " [macos-tests@abc](cairn://p/cairn/check-observations/1)".into(),
        })
    };
    assert_eq!(
        notice_lines(&mac, &tests_passed),
        ["- macOS-only code changed: macos-tests passed \
          [macos-tests@abc](cairn://p/cairn/check-observations/1) on this head."]
    );
    let many = PlatformGap {
        os: "windows".into(),
        files: ["a.rs", "b.rs", "c.rs", "d.rs", "e.rs"]
            .iter()
            .map(|path| file(path, "", &[], &[]))
            .collect(),
        answered: false,
    };
    assert_eq!(
        notice_lines(&many, &|_| None),
        [
            "- Windows-only code changed, compiled by no lane on any cadence: \
          a.rs, b.rs, c.rs, and 2 more. Nothing will verify it before or after merge."
        ]
    );
}

#[test]
fn the_merge_line_names_the_first_verdict_and_an_answered_gap_says_nothing() {
    let mut mac = PlatformGap {
        os: "macos".into(),
        files: vec![file(
            "src-tauri/os/cairn-core/src/rebuilds.rs",
            "rebuilds::consumer",
            &["macos-tests"],
            &["macos-tests"],
        )],
        answered: false,
    };
    assert_eq!(
        merge_lines(&mac),
        [
            "- macOS-only code merged with no macOS verdict on this head: \
          rebuilds.rs (rebuilds::consumer); main's macos-tests is its first."
        ]
    );
    mac.answer(&|lane| lane == "macos-tests");
    assert!(merge_lines(&mac).is_empty());
}

#[test]
fn a_jobs_range_is_the_one_its_lanes_were_planned_or_projected_for() {
    let range = |head: &str, base: &str| Some((head.to_string(), base.to_string()));
    // A plan recorded at the merged head wins.
    assert_eq!(
        job_range(Some("h"), range("h", "b"), range("h", "x")),
        range("h", "b")
    );
    // A landing without a wave: the projected range answers only if it is
    // the merged head's; nothing is resolved again from the live branch.
    assert_eq!(job_range(Some("h"), None, range("h", "b")), range("h", "b"));
    assert_eq!(job_range(Some("h"), None, range("landed", "b")), None);
    assert_eq!(job_range(Some("h"), None, None), None);
    // A head its base already contains has no change to read.
    assert_eq!(job_range(None, None, range("h", "h")), None);
    assert_eq!(
        job_range(None, range("r", "b"), range("h", "b")),
        range("r", "b")
    );
}

#[test]
fn a_stored_gap_round_trips_and_an_older_shape_reads() {
    let mut gap = PlatformGap {
        os: "macos".into(),
        files: vec![file("a.rs", "m", &["macos-compile"], &[])],
        answered: false,
    };
    gap.answer(&|lane| lane == "macos-compile");
    let stored = serde_json::to_string(&gap).unwrap();
    assert!(stored.contains("\"answered\":true"), "{stored}");
    assert!(
        stored.contains("\"answeredBy\":\"macos-compile\""),
        "{stored}"
    );
    assert_eq!(serde_json::from_str::<PlatformGap>(&stored).unwrap(), gap);
    let older: PlatformGap =
        serde_json::from_str(r#"{"os":"windows","files":[{"file":"x.rs"}]}"#).unwrap();
    assert!(!older.answered && older.files[0].lanes.is_empty());
}
