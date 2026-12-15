use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};

fn core_source(relative: &str) -> String {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(root.join("src").join(relative))
        .unwrap_or_else(|error| panic!("failed to read core source {relative}: {error}"))
}

fn callback_source(relative: &str) -> String {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../cairn-mcp/src");
    std::fs::read_to_string(root.join(relative))
        .unwrap_or_else(|error| panic!("failed to read cairn-mcp source {relative}: {error}"))
}

/// The whole Rust workspace, minus build output.
fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("the workspace root resolves from the crate manifest")
}

fn walk_source_files(root: &std::path::Path, found: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if path.is_dir() {
            if matches!(name.as_ref(), "target" | "node_modules") {
                continue;
            }
            walk_source_files(&path, found);
        } else if matches!(path.extension().and_then(|ext| ext.to_str()), Some("rs")) {
            found.push(path);
        }
    }
}

/// The `bump_version` request kind is gone; a version bump is a declared
/// approved command on `fenced_command`. Only the migrations that created and
/// then dropped it may still name it, and they are SQL, outside this walk.
/// Test code is scanned too: a fixture of the kind cannot exist either. The
/// one exception is the dropping migration's own test, which must seed a row
/// of the kind and names it once, as `RETIRED_KIND`.
#[test]
fn the_bump_version_request_kind_is_named_nowhere() {
    fn names_it(line: &str) -> bool {
        ["bump_version", "BumpVersion"].iter().any(|needle| {
            line.match_indices(needle).any(|(at, _)| {
                let before = line[..at].chars().next_back();
                !before.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_')
            })
        })
    }
    assert!(names_it("RequestKind::BumpVersion") && names_it("\"bump_version\""));
    assert!(!names_it("fn pin_bump_versions_order()"));
    let offenders: Vec<_> = workspace_rust_files()
        .iter()
        .filter(|(path, source)| {
            !path.ends_with("tests/main/source_structure.rs")
                && (source.contains("bump_version") || source.contains("BumpVersion"))
        })
        .flat_map(|(path, source)| {
            source
                .lines()
                .enumerate()
                .filter(|(_, line)| {
                    names_it(line)
                        && !(path.ends_with("cairn-db/src/storage/requests.rs")
                            && line.trim_start().starts_with("const RETIRED_KIND: &str"))
                })
                .map(move |(index, _)| format!("{}:{}", path.display(), index + 1))
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "bump_version is still named: {offenders:?}"
    );
}

/// The functions a hand-rolled runtime bridge may still live in, with why:
/// `(path under src-tauri, function, reason)`. Every entry must still have the
/// shape, so converting or deleting one fails the test until its entry goes.
const RUNTIME_BRIDGES_ALLOWED: &[(&str, &str, &str)] = &[(
    "os/cairn-db/src/storage/blocking.rs",
    "on_a_scoped_thread",
    "the one sanctioned bridge's last resort: only a current-thread runtime or a process with \
         no bridge runtime installed reaches it, never a multi-thread worker (cairn/5788, \
         cairn/6044)",
)];

/// The name a line declares a function by, if it does.
fn declared_fn(line: &str) -> Option<&str> {
    let mut rest = line.trim_start();
    if let Some(after) = rest.strip_prefix("pub") {
        rest = after.trim_start();
        if rest.starts_with('(') {
            rest = rest.split_once(')')?.1.trim_start();
        }
    }
    for qualifier in ["const ", "async ", "unsafe "] {
        rest = rest.strip_prefix(qualifier).unwrap_or(rest).trim_start();
    }
    if let Some(after) = rest.strip_prefix("extern ") {
        rest = after.trim_start();
        if rest.starts_with('"') {
            rest = rest[1..].split_once('"')?.1.trim_start();
        }
    }
    let rest = rest.strip_prefix("fn ")?;
    let end = rest
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(rest.len());
    (end > 0).then(|| &rest[..end])
}

/// Every production function, as `(path under src-tauri, function)`, that
/// spawns a thread, builds a tokio runtime, `block_on`s a future on it, and
/// joins the thread.
fn hand_rolled_runtime_bridges(files: &[(PathBuf, String)]) -> Vec<(String, String)> {
    const SPAWN: &[&str] = &["thread::spawn(", "thread::scope(", "thread::Builder::new("];
    const RUNTIME: &[&str] = &[
        "new_current_thread()",
        "new_multi_thread()",
        "Runtime::new()",
    ];
    let test_only = test_only_module_files(files);
    let mut found = Vec::new();
    for (path, source) in files {
        let display = path.to_string_lossy().replace('\\', "/");
        let Some((_, relative)) = display.split_once("src-tauri/") else {
            continue;
        };
        if !relative.contains("src/") || relative.contains("/tests/") || test_only.contains(path) {
            continue;
        }
        // (function, compiled only for tests, [spawns, builds a runtime,
        // blocks on it, joins])
        let mut functions: Vec<(String, bool, [bool; 4])> = Vec::new();
        // A `#[cfg(test)]` on the function itself, which the module-level
        // test filter does not see.
        let mut gated = false;
        for (_, line) in non_test_lines(source) {
            let trimmed = line.trim_start();
            if let Some(name) = declared_fn(line) {
                functions.push((name.to_string(), gated, [false; 4]));
                gated = false;
            } else if trimmed.starts_with("#[") {
                gated |= trimmed.contains("cfg(test)");
            } else if !trimmed.is_empty() && !trimmed.starts_with("//") {
                gated = false;
            }
            let Some((_, _, shape)) = functions.last_mut() else {
                continue;
            };
            shape[0] |= SPAWN.iter().any(|needle| line.contains(needle));
            shape[1] |= RUNTIME.iter().any(|needle| line.contains(needle));
            shape[2] |= line.contains(".block_on(");
            shape[3] |= line.contains(".join()");
        }
        found.extend(
            functions
                .into_iter()
                .filter(|(_, test_only, shape)| !test_only && shape.iter().all(|part| *part))
                .map(|(name, _, _)| (relative.to_string(), name)),
        );
    }
    found
}

/// cairn/5844. A function that spawns a thread, builds a tokio runtime on it,
/// `block_on`s a future there and joins the thread parks its caller until the
/// future finishes. Called on a runtime worker, the worker does nothing else
/// meanwhile, and the runtime's abort cannot interrupt a join. When the future
/// waits on something only the caller's runtime can finish (a lock one of its
/// tasks holds), the worker never comes back: `run_recipe_db` was that bridge
/// on the launch path, and it parked every worker of the 0.13.7 runner behind
/// the execution queue's admission lock. `cairn_db::storage::run_db_blocking`
/// is the one sanctioned bridge (cairn/5788).
///
/// Sites are classified by their shape, never by whether they look for an
/// ambient runtime first: that check is how cairn/5788's sweep missed nine of
/// them (cairn/5858). The allowlist is checked for staleness, so it only
/// shrinks.
#[test]
fn no_production_code_hand_rolls_a_runtime_bridge() {
    let files = workspace_rust_files();
    let found = hand_rolled_runtime_bridges(&files);
    assert!(
        found
            .iter()
            .any(|(path, name)| path.ends_with("storage/blocking.rs")
                && name == "on_a_scoped_thread"),
        "the detector no longer recognizes the sanctioned bridge itself, so it proves nothing: \
         {found:?}"
    );
    let unexpected: Vec<String> = found
        .iter()
        .filter(|(path, name)| {
            !RUNTIME_BRIDGES_ALLOWED
                .iter()
                .any(|(allowed, function, _)| path == allowed && name == function)
        })
        .map(|(path, name)| format!("{path}: fn {name}"))
        .collect();
    assert!(
        unexpected.is_empty(),
        "a hand-rolled spawn + runtime + block_on + join bridge parks its caller; bridge \
         through cairn_db::storage::run_db_blocking, or make the caller async:\n{}",
        unexpected.join("\n")
    );
    let stale: Vec<String> = RUNTIME_BRIDGES_ALLOWED
        .iter()
        .filter(|(allowed, function, _)| {
            !found
                .iter()
                .any(|(path, name)| path == allowed && name == function)
        })
        .map(|(path, function, reason)| format!("{path}: fn {function} ({reason})"))
        .collect();
    assert!(
        stale.is_empty(),
        "these allowlisted bridges no longer have the shape; delete their entries:\n{}",
        stale.join("\n")
    );
}

/// cairn/6211. `block_in_place` hands the calling worker's core to a
/// replacement, and the caller ends up idle in the blocking pool, where no
/// worker park hook fires: its running clock never stops, and every stall line
/// after that read it as a worker unparked for a quarter of an hour.
/// `cairn_platform::runtime_regions::hand_off_and_block` stops the clock
/// first, so it is the only place the call may appear. Comments and string
/// literals may name it; a call or an import, test code included, may not.
#[test]
fn block_in_place_is_reached_only_through_the_handoff_wrapper() {
    const SHAPES: &[&str] = &[
        "block_in_place(",
        "::block_in_place",
        "block_in_place,",
        "block_in_place}",
    ];
    let offenders: Vec<String> = workspace_rust_files()
        .iter()
        .filter(|(path, source)| {
            let display = path.to_string_lossy().replace('\\', "/");
            source.contains("block_in_place")
                && !display.ends_with("cairn-platform/src/runtime_regions.rs")
                && !display.ends_with("tests/main/source_structure.rs")
        })
        .flat_map(|(path, source)| {
            source
                .lines()
                .enumerate()
                .filter(|(_, line)| {
                    let code = line.split("//").next().unwrap_or_default();
                    SHAPES.iter().any(|shape| code.contains(shape))
                })
                .map(move |(index, _)| format!("{}:{}", path.display(), index + 1))
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "call cairn_platform::runtime_regions::hand_off_and_block instead of \
         tokio::task::block_in_place, so the stall watchdog stops counting the \
         thread as a worker:\n{}",
        offenders.join("\n")
    );
}

#[test]
fn the_runtime_bridge_detector_sees_through_qualifiers_and_ignores_types() {
    assert_eq!(
        declared_fn("pub(crate) async fn run_db<T>("),
        Some("run_db")
    );
    assert_eq!(
        declared_fn("    fn block_on<T, Fut>(future: Fut)"),
        Some("block_on")
    );
    assert_eq!(declared_fn("pub const unsafe fn x()"), Some("x"));
    assert_eq!(declared_fn("    let f: fn(i32) -> i32 = g;"), None);
    assert_eq!(declared_fn("    // fn commented()"), None);
}

/// Every Rust file in the workspace, paired with its source.
fn workspace_rust_files() -> Vec<(PathBuf, String)> {
    let mut paths = Vec::new();
    walk_source_files(&workspace_root(), &mut paths);
    paths
        .into_iter()
        .filter_map(|path| {
            let source = std::fs::read_to_string(&path).ok()?;
            Some((path, source))
        })
        .collect()
}

/// Assert a needle appears nowhere in workspace Rust outside an allowlist of
/// files, ignoring test code.
///
/// This file is always exempt: a ban has to be able to spell what it bans.
fn assert_only_in(needles: &[&str], allowed: &[&str], why: &str) {
    let offenders = offenders_outside(&workspace_rust_files(), needles, allowed);
    assert!(offenders.is_empty(), "{why}: {offenders:?}");
}

/// Every `path:line (needle)` in `files` outside the allowlist, skipping
/// inline test modules and whole files compiled only for tests.
fn offenders_outside(
    files: &[(PathBuf, String)],
    needles: &[&str],
    allowed: &[&str],
) -> Vec<String> {
    Scan::new(files).offenders_outside(needles, allowed)
}

/// `files` for one or more needle scans, with the set of test-only files among
/// them worked out at most once, and only when a scan meets a file it has to
/// rule on: that set costs a pass over every declaring file, while most bans
/// match no file outside their allowlist at all.
struct Scan<'a> {
    files: &'a [(PathBuf, String)],
    test_only: std::cell::OnceCell<HashSet<PathBuf>>,
}

impl<'a> Scan<'a> {
    fn new(files: &'a [(PathBuf, String)]) -> Self {
        Self {
            files,
            test_only: std::cell::OnceCell::new(),
        }
    }

    /// [`offenders_outside`] over this scan's files.
    fn offenders_outside(&self, needles: &[&str], allowed: &[&str]) -> Vec<String> {
        let mut offenders = Vec::new();
        for (path, source) in self.files {
            // No line can hold a needle the whole file does not.
            if !needles.iter().any(|needle| source.contains(needle)) {
                continue;
            }
            let display = path.to_string_lossy().into_owned();
            if display.ends_with("tests/main/source_structure.rs")
                || allowed.iter().any(|allow| display.ends_with(allow))
                || self
                    .test_only
                    .get_or_init(|| test_only_module_files(self.files))
                    .contains(path)
            {
                continue;
            }
            for (line_number, line) in non_test_lines(source) {
                for needle in needles {
                    if line.contains(needle) {
                        offenders.push(format!("{display}:{line_number} ({needle})"));
                    }
                }
            }
        }
        offenders
    }

    /// [`sites_of`] over this scan's files.
    fn sites_of(&self, needle: &str) -> Vec<String> {
        self.offenders_outside(&[needle], &[])
    }
}

/// Files the compiler builds only under `cfg(test)`, which the bans skip whole
/// the way [`non_test_lines`] skips an inline test module.
///
/// A file is test-only when every declaration of it is: `#[cfg(test)] mod
/// launch_coverage_tests;` (with or without `#[path]`), a declaration inside an
/// inline test module, or any declaration made by a file that is itself
/// test-only. Following the gate rather than a naming convention means a file
/// named `*_tests.rs` that is compiled into production is still scanned.
///
/// Only declarations at a file's top level are resolved. One nested in an
/// inline module block resolves to a path that does not exist, which leaves
/// its file scanned — the safe direction.
fn test_only_module_files(files: &[(PathBuf, String)]) -> HashSet<PathBuf> {
    let known: HashSet<&Path> = files.iter().map(|(path, _)| path.as_path()).collect();
    // Each declared file, with every (declaring file, gated) that names it.
    let mut declarations: HashMap<PathBuf, Vec<(&Path, bool)>> = HashMap::new();
    for (path, source) in files {
        // Most files declare no out-of-line module, and the live lines are a
        // pass over the whole file, so both wait for a declaration.
        if !source.contains("mod ") {
            continue;
        }
        let mut live: Option<HashSet<usize>> = None;
        let lines: Vec<&str> = source.lines().collect();
        for (index, line) in lines.iter().enumerate() {
            let Some(name) = declared_module(line) else {
                continue;
            };
            let live = live.get_or_insert_with(|| {
                non_test_lines(source)
                    .into_iter()
                    .map(|(number, _)| number)
                    .collect()
            });
            let mut gated = !live.contains(&(index + 1));
            let mut path_attribute = None;
            for attribute in lines[..index]
                .iter()
                .rev()
                .map(|line| line.trim_start())
                .take_while(|line| line.starts_with("#[") || line.starts_with("//"))
            {
                gated |= gates_on_test(attribute);
                if let Some(rest) = attribute.strip_prefix("#[path") {
                    path_attribute = rest.split('"').nth(1);
                }
            }
            if let Some(file) = resolve_module_file(path, name, path_attribute, &known) {
                declarations.entry(file).or_default().push((path, gated));
            }
        }
    }
    let mut test_only: HashSet<PathBuf> = HashSet::new();
    loop {
        let grown: Vec<PathBuf> = declarations
            .iter()
            .filter(|(file, _)| !test_only.contains(*file))
            .filter(|(_, by)| {
                by.iter()
                    .all(|(declarer, gated)| *gated || test_only.contains(*declarer))
            })
            .map(|(file, _)| file.clone())
            .collect();
        if grown.is_empty() {
            return test_only;
        }
        test_only.extend(grown);
    }
}

/// The module a `mod name;` line declares out of line, through any visibility.
fn declared_module(line: &str) -> Option<&str> {
    let mut rest = line.trim();
    if let Some(after) = rest.strip_prefix("pub") {
        rest = after.trim_start();
        if rest.starts_with('(') {
            rest = rest.split_once(')')?.1.trim_start();
        }
    }
    let name = rest.strip_prefix("mod ")?.strip_suffix(';')?.trim();
    (!name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
        .then_some(name)
}

/// The file `mod name;` in `declaring` loads, by Rust's module-path rules: a
/// `#[path]` is relative to the declaring file's directory; otherwise a
/// `mod.rs`/`lib.rs`/`main.rs` looks beside itself and any other file looks
/// in the directory named for it.
fn resolve_module_file(
    declaring: &Path,
    name: &str,
    path_attribute: Option<&str>,
    known: &HashSet<&Path>,
) -> Option<PathBuf> {
    let dir = declaring.parent()?;
    let candidates = match path_attribute {
        Some(relative) => vec![lexically_normal(&dir.join(relative))],
        None => {
            let base = if matches!(
                declaring.file_name()?.to_str()?,
                "mod.rs" | "lib.rs" | "main.rs"
            ) {
                dir.to_path_buf()
            } else {
                dir.join(declaring.file_stem()?)
            };
            vec![
                base.join(format!("{name}.rs")),
                base.join(name).join("mod.rs"),
            ]
        }
    };
    candidates
        .into_iter()
        .find(|candidate| known.contains(candidate.as_path()))
}

fn lexically_normal(path: &Path) -> PathBuf {
    let mut normal = PathBuf::new();
    for component in path.components() {
        match component {
            Component::ParentDir => {
                normal.pop();
            }
            Component::CurDir => {}
            other => normal.push(other),
        }
    }
    normal
}

/// The bans skip a file the compiler builds only for tests, and nothing else:
/// the gate on the file's declaration decides, not its name. A test-only file
/// whose exposure went unrecognised is what turned the brokered-plaintext ban
/// red on main with nothing wrong in production.
#[test]
fn whole_test_files_are_skipped_by_the_gate_on_their_declaration() {
    let root = PathBuf::from("/ws/crate/src");
    let file = |relative: &str, source: &str| (root.join(relative), source.to_string());
    let exposure = "fn run(login: &Secret<Value>) { send(login.expose()); }\n";
    let files = vec![
        file(
            "lib.rs",
            "#[cfg(test)]\npub(crate) mod launch_coverage_tests;\nmod live;\nmod ordering_tests;\nmod routes;\n",
        ),
        file("launch_coverage_tests.rs", &format!("mod helpers;\n{exposure}")),
        file("launch_coverage_tests/helpers.rs", exposure),
        file("live.rs", exposure),
        file("ordering_tests.rs", exposure),
        file("routes/mod.rs", "mod worker;\n"),
        file(
            "routes/worker.rs",
            "/// Posts.\n#[cfg(test)]\n#[path = \"worker_posts_tests.rs\"]\nmod posts_tests;\n",
        ),
        file("routes/worker_posts_tests.rs", exposure),
    ];
    let offenders = offenders_outside(&files, &[".expose()"], &[]);
    let expected: Vec<String> = ["live.rs", "ordering_tests.rs"]
        .iter()
        .map(|name| format!("{}:1 (.expose())", root.join(name).display()))
        .collect();
    assert_eq!(
        offenders, expected,
        "a gated test file (and what it declares) is skipped; its live sibling, and \
         an ungated file merely named *_tests.rs, are caught"
    );
}

/// The operator reaches core as a request filer only through the invoke
/// authority, which the orchestrator hands out once, to the transport state as
/// it is built (`cairn-transport/src/state.rs`). Nothing else takes it, so no
/// other code can mint an `OperatorOrigin`.
#[test]
fn only_the_transport_state_takes_the_invoke_authority() {
    assert_only_in(
        &["take_invoke_authority("],
        &[
            "cairn-core/src/orchestrator/mod.rs",
            "cairn-transport/src/state.rs",
        ],
        "the invoke authority is taken only by the transport state's construction",
    );
}

/// An `OperatorOrigin` is minted in one place: the transport's slot, called
/// only from `identity::operator_origin` after the invoke's credentials carried
/// operator authority. Nothing else mints one, whatever it holds.
#[test]
fn only_the_credential_checked_invoke_mints_an_operator_origin() {
    assert_only_in(
        &[".operator_origin("],
        &["cairn-transport/src/state.rs"],
        "only the transport's invoke authority slot mints an operator origin",
    );
    assert_only_in(
        &["mint_operator_origin("],
        &[
            "cairn-transport/src/state.rs",
            "cairn-transport/src/routes/invoke/sync_commands/identity.rs",
        ],
        "only the credential-checked invoke helper mints an operator origin",
    );
}

/// The storage door that writes an operator's runless `adopt` takes no
/// capability (cairn-db cannot name `OperatorOrigin`), so its one caller is
/// pinned: core's `file_inner`, reached only with a minted origin.
#[test]
fn only_core_filing_opens_the_operator_adopt_door() {
    assert_only_in(
        &["file_operator_adopt("],
        &[
            "cairn-db/src/storage/requests.rs",
            "cairn-core/src/operator_requests/mod.rs",
        ],
        "only core's operator filing calls the operator adopt storage door",
    );
}

/// The appearance an operator filed a request under is attribution, never
/// authority: acceptance verifies its own operator. Its field and column are
/// both spelled `filer_appearance`, a name nothing else carries, so any reader
/// names it whatever its binding is called. The request store pins its own
/// readers function by function; everywhere else only two spellings stand:
/// a contribution built with none, and core's filing building it from the
/// filer's origin.
#[test]
fn a_request_filers_appearance_is_read_only_by_the_request_store() {
    const NEEDLE: &str = "filer_appearance";
    let files = workspace_rust_files();
    let test_only = test_only_module_files(&files);
    let stands = |path: &str, line: &str| {
        let line = line.trim();
        line == "filer_appearance: None,"
            || (path.ends_with("cairn-core/src/operator_requests/mod.rs")
                && line == "filer_appearance: appearance,")
    };
    let mut offenders = Vec::new();
    for (path, source) in &files {
        let display = path.to_string_lossy();
        if !source.contains(NEEDLE)
            || test_only.contains(path)
            || display.ends_with("tests/main/source_structure.rs")
            || display.ends_with("cairn-common/src/requests.rs")
            || display.ends_with("cairn-db/src/storage/requests.rs")
        {
            continue;
        }
        for (number, line) in non_test_lines(source) {
            if line.contains(NEEDLE) && !stands(&display, line) {
                offenders.push(format!("{display}:{number}: {}", line.trim()));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "a contribution's appearance decides nothing outside filing: {offenders:?}"
    );
}

#[test]
fn credential_stores_are_reached_only_through_the_broker() {
    assert_only_in(
        &[
            "secrets::get_secret(",
            "store::get_valid_access_token(",
            "credentials::app_signing_key(",
        ],
        &["security/broker.rs"],
        "credential stores must be read only by the broker, which registers what it resolves",
    );
}

/// `gh` without a repository picks one itself, and in a fork's checkout that
/// is the `upstream` remote (its rank, or a `gh-resolved = base` marker), so a
/// pull request would open on the repository the fork was made from. Every
/// `gh` Cairn runs for a project is therefore built by `OriginRepo` in
/// `github/cli.rs`, which carries origin's repository as `GH_REPO`.
///
/// `github/cli.rs` also holds `UpstreamRepo`, the deliberate read-only
/// exception: a fork project's upstream PR is read by number with
/// `gh api repos/<upstream>/pulls/<n>`, the repository written into the path,
/// on the host's gh login (the GitHub App has no installation upstream). It
/// builds no other command, so nothing can write toward upstream through it.
///
/// The one other constructor, `projects/subprocess.rs`, serves the add-project
/// flow before a project exists: it runs in the temporary directory, never a
/// checkout, and every request names its repository in its arguments.
#[test]
fn project_gh_calls_are_built_only_pinned_to_origin() {
    assert_only_in(
        &["env::gh()", "command(\"gh\")", "Command::new(\"gh\")"],
        &[
            "cairn-core/src/github/cli.rs",
            "cairn-core/src/projects/subprocess.rs",
            "cairn-platform/src/env.rs",
        ],
        "a project's `gh` must be built by `github::cli::OriginRepo`, which pins origin's \
         repository; unpinned, gh resolves a fork's checkout to its upstream",
    );
}

/// A child thread parses as `CairnResource::Thread { home: parent, path:
/// [child, ..] }`, so a raw pattern on the variant reads the parent's home as
/// the thread and the child's name as a sub-path: the child is refused or
/// silently becomes its parent (cairn/8796). Outside the grammar crate a thread
/// address is read only through `cairn_uri::thread_root`, `thread_home_path`
/// or `owning_thread_home`, which split the child. Construction goes through
/// `cairn_uri::build_thread_uri` or the parser, so nothing outside cairn-uri
/// names the variant's fields at all.
const RAW_THREAD_MATCH: &str = "CairnResource::Thread {";
/// The one form allowed: it binds no field, so it cannot misread a child, and
/// an exhaustive match over every variant (read dispatch) has to name it.
const FIELDLESS_THREAD_MATCH: &str = "CairnResource::Thread { .. }";

fn raw_thread_matches(files: &[(PathBuf, String)]) -> Vec<String> {
    let test_only = test_only_module_files(files);
    let mut found = Vec::new();
    for (path, source) in files {
        if !source.contains(RAW_THREAD_MATCH)
            || test_only.contains(path)
            || path.ends_with("tests/main/source_structure.rs")
            || path
                .components()
                .any(|part| part.as_os_str() == "cairn-uri")
        {
            continue;
        }
        for (number, line) in non_test_lines(source) {
            if line
                .replace(FIELDLESS_THREAD_MATCH, "")
                .contains(RAW_THREAD_MATCH)
            {
                found.push(format!("{}:{number}", path.display()));
            }
        }
    }
    found
}

#[test]
fn thread_addresses_are_read_only_through_the_grammars_child_split() {
    let offenders = raw_thread_matches(&workspace_rust_files());
    assert!(
        offenders.is_empty(),
        "a raw `{RAW_THREAD_MATCH}` pattern misreads a child thread's address as its \
         parent's: read it through cairn_uri::thread_root (the thread itself), \
         cairn_uri::thread_home_path (its home and the path beneath it) or \
         cairn_uri::owning_thread_home instead (`{FIELDLESS_THREAD_MATCH}`, which \
         binds no field, is allowed): {offenders:?}"
    );
}

/// The ban above must see a live raw match outside cairn-uri and pass over the
/// grammar crate, test modules and the field-less form, or it passes by
/// matching nothing.
#[test]
fn the_raw_thread_match_detector_sees_live_code_outside_the_grammar() {
    let live =
        "fn f(r: CairnResource) {\n    if let CairnResource::Thread { path, .. } = r {}\n    \
                let _ = matches!(r, CairnResource::Thread { .. });\n}\n";
    let gated = format!("#[cfg(test)]\nmod tests {{\n{live}}}\n");
    let files = vec![
        (
            PathBuf::from("/w/os/cairn-core/src/live.rs"),
            live.to_string(),
        ),
        (PathBuf::from("/w/os/cairn-core/src/gated.rs"), gated),
        (
            PathBuf::from("/w/os/cairn-uri/src/thread.rs"),
            live.to_string(),
        ),
    ];
    assert_eq!(
        raw_thread_matches(&files),
        vec!["/w/os/cairn-core/src/live.rs:2".to_string()]
    );
}

/// Every pattern that binds a field is caught, whatever surrounds it, and
/// only the field-less form passes.
#[test]
fn the_raw_thread_match_detector_refuses_every_field_binding_shape() {
    let scan = |body: &str| {
        raw_thread_matches(&[(
            PathBuf::from("/w/os/cairn-core/src/site.rs"),
            format!("fn f(r: &CairnResource) {{\n{body}\n}}\n"),
        )])
    };
    for binding in [
        "    if let CairnResource::Thread { home, .. } = r {}",
        "    if let CairnResource::Thread { path: p, .. } = r {}",
        "    let _ = matches!(r, CairnResource::Thread { path, .. } if path.is_empty());",
        "    match r {\n        CairnResource::Thread {\n            project,\n            home,\n            path,\n        } => {}\n        _ => {}\n    }",
        "    let _ = matches!(r, CairnResource::Thread { .. } | CairnResource::Thread { home, .. });",
    ] {
        assert_eq!(scan(binding).len(), 1, "must be caught: {binding}");
    }
    for fieldless in [
        "    let _ = matches!(r, CairnResource::Thread { .. });",
        "    if let thread @ CairnResource::Thread { .. } = r { let _ = cairn_uri::thread_root(thread); }",
    ] {
        assert!(scan(fieldless).is_empty(), "binds no field: {fieldless}");
    }
}

/// The one file that may look a thread up by its name: the resolver, which
/// also follows a former address (tenet 1517). A lookup anywhere else misses a
/// renamed thread's alias and, for a child, can match a same-named thread
/// under another parent.
const THREAD_RESOLVER: &str = "cairn-db/src/lineage.rs";

/// Whether `sql` holds a `name =` predicate on a whole-word `name` column
/// (`name`, `t.name`), not one that merely ends in it (`owner_name`).
fn has_name_predicate(sql: &str) -> bool {
    sql.match_indices("name").any(|(at, _)| {
        let before = sql[..at].chars().last();
        let rest = sql[at + "name".len()..].trim_start();
        !before.is_some_and(|c| c.is_alphanumeric() || c == '_')
            && rest.starts_with('=')
            && !rest.starts_with("==")
    })
}

/// Every non-test `path:line` outside the resolver whose SQL reads or updates
/// `threads` with a `name =` predicate, scanning each statement from
/// `FROM threads`, `JOIN threads` or `UPDATE threads` to the end of its string
/// literal. An `UPDATE threads ... WHERE name = ?` finds its row by bare name
/// exactly as a SELECT would.
fn bare_thread_name_lookups(files: &[(PathBuf, String)]) -> Vec<String> {
    const SOURCES: [&str; 3] = ["FROM threads", "JOIN threads", "UPDATE threads"];
    let test_only = test_only_module_files(files);
    let mut found = Vec::new();
    for (path, source) in files {
        if !SOURCES.iter().any(|keyword| source.contains(keyword))
            || test_only.contains(path)
            || path.ends_with("tests/main/source_structure.rs")
            || path.to_string_lossy().ends_with(THREAD_RESOLVER)
        {
            continue;
        }
        let lines = non_test_lines(source);
        for (index, (number, line)) in lines.iter().enumerate() {
            for keyword in SOURCES {
                for (at, _) in line.match_indices(keyword) {
                    let after = &line[at + keyword.len()..];
                    if after.starts_with(|c: char| c.is_alphanumeric() || c == '_') {
                        continue;
                    }
                    let mut statement = after.to_string();
                    if !statement.contains('"') {
                        for (_, next) in lines.iter().skip(index + 1).take(16) {
                            statement.push('\n');
                            statement.push_str(next);
                            if next.contains('"') {
                                break;
                            }
                        }
                    }
                    let statement = statement.split('"').next().unwrap_or_default();
                    // An UPDATE's `SET name = ?` assigns; only its WHERE finds a row.
                    let predicates = if keyword == "UPDATE threads" {
                        statement.split_once("WHERE").map_or("", |(_, rest)| rest)
                    } else {
                        statement
                    };
                    if has_name_predicate(predicates) {
                        found.push(format!("{}:{number}", path.display()));
                    }
                }
            }
        }
    }
    found.dedup();
    found
}

#[test]
fn a_thread_is_looked_up_by_name_only_through_the_one_resolver() {
    let offenders = bare_thread_name_lookups(&workspace_rust_files());
    assert!(
        offenders.is_empty(),
        "a `FROM threads ... name =` lookup outside {THREAD_RESOLVER} misses a renamed \
         thread's former address and can match a same-named child under another parent: \
         resolve the home through cairn_db::lineage::resolve_thread_home_conn (or \
         crate::threads::thread_id_by_home / active_thread_by_home) instead: {offenders:?}"
    );
}

/// The ban above must see a live lookup, across the lines of one statement,
/// and pass over the resolver, test modules and columns that only end in
/// `name`, or it passes by matching nothing.
#[test]
fn the_bare_thread_name_detector_sees_live_lookups_and_nothing_else() {
    let live = "fn f() {\n    q(\"SELECT id FROM threads t\n      WHERE t.project_id = ?1 AND t.name = ?2\");\n    q(\"SELECT 1 FROM threads WHERE id = ?1\");\n    q(\"SELECT m.id FROM metrics m JOIN threads t ON t.id = m.owner_thread_id WHERE m.owner_name = ?1\");\n    q(\"UPDATE threads SET status = 'closed' WHERE name = ?1\");\n    q(\"UPDATE threads SET name = ?1 WHERE id = ?2\");\n}\n";
    let gated = format!("#[cfg(test)]\nmod tests {{\n{live}}}\n");
    let files = vec![
        (
            PathBuf::from("/w/os/cairn-core/src/live.rs"),
            live.to_string(),
        ),
        (PathBuf::from("/w/os/cairn-core/src/gated.rs"), gated),
        (
            PathBuf::from("/w/os/cairn-db/src/lineage.rs"),
            live.to_string(),
        ),
    ];
    assert_eq!(
        bare_thread_name_lookups(&files),
        vec![
            "/w/os/cairn-core/src/live.rs:2".to_string(),
            "/w/os/cairn-core/src/live.rs:6".to_string()
        ]
    );
}

/// Every non-test `path:line` in workspace Rust whose line contains `needle`.
fn sites_of(files: &[(PathBuf, String)], needle: &str) -> Vec<String> {
    Scan::new(files).sites_of(needle)
}

/// A stored secret becomes plaintext in one place: the broker, which registers
/// what it unseals before returning it.
///
/// The secret store's only plaintext read demands a `BrokerKey`, so the ban is
/// on making one and on calling `unseal`: exactly one construction, and every
/// call, inside `security/broker.rs`. A `use` that names `unseal_slot` elsewhere is
/// caught too, so an imported free-standing call cannot slip past the `.`
/// form. `BrokeredSecret::registered` is the carrier's constructor, and a
/// carrier made outside the broker would look brokered without having been
/// registered. Each needle must also be found where it belongs, so the test
/// cannot pass by matching nothing.
#[test]
fn secrets_are_unsealed_only_by_the_broker() {
    let files = workspace_rust_files();
    let scan = Scan::new(&files);
    let in_broker = |sites: &[String]| {
        sites
            .iter()
            .filter(|site| site.contains("cairn-core/src/security/broker.rs:"))
            .count()
    };
    for needle in [
        "BrokerKey::new",
        ".unseal_slot(",
        "BrokeredSecret::registered(",
    ] {
        let sites = scan.sites_of(needle);
        let outside: Vec<_> = sites
            .iter()
            .filter(|site| !site.contains("cairn-core/src/security/broker.rs:"))
            .collect();
        assert!(
            outside.is_empty(),
            "{needle} belongs only in the broker, which registers what it unseals: {outside:?}"
        );
        assert!(
            in_broker(&sites) > 0,
            "{needle} no longer appears in the broker"
        );
    }
    assert_eq!(
        in_broker(&scan.sites_of("BrokerKey::new")),
        1,
        "the broker holds exactly one BrokerKey"
    );
    let imports: Vec<String> = scan
        .sites_of("unseal_slot")
        .into_iter()
        .filter(|site| {
            let Some((path, number)) = site
                .rsplit_once(" (")
                .and_then(|(location, _)| location.rsplit_once(':'))
            else {
                return false;
            };
            let Ok(number) = number.parse::<usize>() else {
                return false;
            };
            files
                .iter()
                .find(|(file, _)| file.to_string_lossy() == path)
                .and_then(|(_, source)| source.lines().nth(number - 1))
                .is_some_and(|line| {
                    let line = line.trim_start();
                    line.starts_with("use ") || line.starts_with("pub use ")
                })
        })
        .collect();
    assert!(
        imports.is_empty(),
        "unseal_slot is called by its method path, never imported: {imports:?}"
    );
}

/// One secret store, one AEAD. The store's sealing and its data key's holder
/// each have a single home, so a second at-rest secret scheme cannot be born
/// beside them unnoticed. (The legacy stores this replaces are retired family
/// by family; their needles join this test as each one goes.)
#[test]
fn one_secret_store() {
    assert_only_in(
        &["XChaCha20Poly1305"],
        &["cairn-secret-store/src/seal.rs"],
        "secret store values are sealed in one place",
    );
    assert_only_in(
        &["computer.cairn.secret-store"],
        &["cairn-secret-store/src/custody/mod.rs"],
        "the data key's keychain name has one home",
    );
    let files = workspace_rust_files();
    for (home, needle) in [
        ("cairn-secret-store/src/seal.rs", "XChaCha20Poly1305"),
        (
            "cairn-secret-store/src/custody/mod.rs",
            "computer.cairn.secret-store",
        ),
    ] {
        assert!(
            files
                .iter()
                .any(|(path, source)| path.ends_with(home) && source.contains(needle)),
            "{needle} no longer appears in {home}"
        );
    }
}

/// The secret store is written from desktop mutation routes, Cairn's own
/// minting and refresh code, and the migrator, never from an agent's tool
/// call: `put` records whatever provenance its caller passes, so the origin
/// restriction is structural.
#[test]
fn the_secret_store_is_never_written_from_tool_dispatch() {
    let files: Vec<_> = workspace_rust_files()
        .into_iter()
        .filter(|(path, _)| {
            let path = path.to_string_lossy();
            path.contains("cairn-mcp/src/handlers/") || path.contains("dispatch_tool")
        })
        .collect();
    assert!(
        !files.is_empty(),
        "the tool dispatch handlers moved; update this test"
    );
    for needle in ["store::put(", "store::delete(", "secret_store::backend("] {
        let sites = sites_of(&files, needle);
        assert!(
            sites.is_empty(),
            "tool dispatch must not write the secret store ({needle}): {sites:?}"
        );
    }
}

/// The secret store's escrow and restore acts are the desktop operator's.
///
/// Issuing a recovery code, restoring, resetting after a lost key and copying
/// the store's bytes are named only by the store's crate, the core module that
/// journals them, and the runner module that gates them on the desktop
/// operator credential. Nothing an agent's tool call, a resource mutation or a
/// signed-in admin's invoke reaches can name them.
#[test]
fn secret_store_escrow_is_reached_only_from_the_desktop_operator_path() {
    const HOMES: &[&str] = &[
        "cairn-secret-store/src/",
        "cairn-core/src/security/secret_store.rs",
        "cairn-core/src/security/secret_store_escrow.rs",
        "cairn-transport/src/routes/invoke/sync_commands/secret_store.rs",
        // The desktop's Touch ID half, which forwards to the runner's.
        "src-tauri/src/commands/secret_store.rs",
    ];
    let files = workspace_rust_files();
    for needle in [
        "issue_recovery_code(",
        "dismiss_recovery_code(",
        "snapshot_bytes(",
        "reset_after_key_loss(",
        "open_backup(",
        "escrow::restore(",
        "escrow::reset(",
    ] {
        let sites = sites_of(&files, needle);
        let outside: Vec<_> = sites
            .iter()
            .filter(|site| !HOMES.iter().any(|home| site.contains(home)))
            .collect();
        assert!(
            outside.is_empty(),
            "{needle} is a desktop operator act, named only in its homes: {outside:?}"
        );
        assert!(
            !sites.is_empty(),
            "{needle} no longer appears; update this test"
        );
    }

    let gate = files
        .iter()
        .find(|(path, _)| {
            path.to_string_lossy()
                .ends_with("cairn-transport/src/routes/invoke/sync_commands/secret_store.rs")
        })
        .map(|(_, source)| source.clone())
        .expect("the runner's secret store commands moved; update this test");
    let body = gate
        .split("pub(super) async fn handle(")
        .nth(1)
        .and_then(|rest| rest.split("#[cfg(test)]").next())
        .expect("the handler is where it was");
    let arms: Vec<&str> = body.split("\n        \"secret_store_").skip(1).collect();
    let mut names: Vec<&str> = arms
        .iter()
        .map(|arm| arm.split('"').next().unwrap_or_default())
        .collect();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "issue_recovery_code",
            "issue_recovery_code_key_prepare",
            "recovery_code_dismissed",
            "reset",
            "reset_key_prepare",
            "restore",
            "restore_key_prepare",
            "status_detail",
        ],
        "one arm per command"
    );
    for arm in arms {
        let name = arm.split('"').next().unwrap_or_default();
        let first_act = arm
            .lines()
            .skip(1)
            .find(|line| !line.trim().starts_with("const "))
            .unwrap_or_default();
        assert!(
            first_act.contains("desktop_operator(identity"),
            "secret_store_{name} must refuse all but the desktop operator before anything else"
        );
    }
}

/// The GitHub App's private key is signed with in exactly one place.
///
/// This is the structural half of "provider operations are broker-performed".
/// The key authenticates Cairn *as the application*: one signature mints a
/// token for any repository the app is installed on, it never expires, and
/// rotating it means generating a new key on the app. It used to be passed by
/// reference through the GitHub API client, and model-callable handlers were
/// among the callers.
///
/// A second signing site would be a second place the key becomes a live `&str`,
/// which is precisely the shape that made the old arrangement unsafe — so the
/// ban names the RSA constructor rather than trusting review to notice.
#[test]
fn the_github_app_key_is_signed_with_only_in_the_broker() {
    assert_only_in(
        &["EncodingKey::from_rsa_pem"],
        &["security/broker.rs"],
        "the GitHub App private key must be signed with only inside the broker",
    );
}

/// S3 signing credentials are built and used only inside the broker's slot
/// signer, beside storage's signing module that defines them and its contract
/// test. The scan asserts it reaches the storage crate, so the ban cannot pass
/// by not looking.
#[test]
fn s3_credentials_are_signed_with_only_in_the_broker() {
    let files = workspace_rust_files();
    assert!(
        files.iter().any(|(path, _)| path
            .to_string_lossy()
            .replace('\\', "/")
            .ends_with("cairn-storage/src/signing.rs")),
        "the source scan must include cairn-storage"
    );
    let offenders = offenders_outside(
        &files,
        &[
            "SigningCredentials::new",
            "sign_request_with(",
            "presign_url_with(",
        ],
        &[
            "security/broker.rs",
            "security/broker/slot/storage_use.rs",
            "cairn-storage/src/signing.rs",
            "cairn-storage/tests/signing_contract.rs",
        ],
    );
    assert!(
        offenders.is_empty(),
        "S3 signing credentials must be built and used only inside broker::slot: {offenders:?}"
    );
}

/// The slot binding signs nothing itself: only a storage session, opened for a
/// purpose and a cause, signs, so no request is signed without the operation
/// it is journaled under.
#[test]
fn the_slot_binding_is_not_a_signer() {
    let offenders = offenders_outside(
        &workspace_rust_files(),
        &["S3RequestSigner for SlotS3Binding"],
        &["tests/main/source_structure.rs"],
    );
    assert!(
        offenders.is_empty(),
        "SlotS3Binding must not implement S3RequestSigner: {offenders:?}"
    );
}

/// The key-owning `StaticCredentialsSigner` exists only under cairn-storage's
/// `test-utils`, so no manifest may enable that feature outside a
/// dev-dependency or a test-only feature (`test-utils`, and the generated
/// workspace-hack's `ws-*` forwarders for scoped test builds).
#[test]
fn no_production_build_enables_the_key_owning_s3_signer() {
    fn manifests(dir: &Path, found: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name();
            if path.is_dir() {
                if !matches!(name.to_string_lossy().as_ref(), "target" | "node_modules") {
                    manifests(&path, found);
                }
            } else if name == "Cargo.toml" {
                found.push(path);
            }
        }
    }
    let mut found = Vec::new();
    manifests(&workspace_root(), &mut found);
    assert!(found
        .iter()
        .any(|path| path.ends_with("cairn-storage/Cargo.toml")));
    let mut offenders = Vec::new();
    for path in found {
        let source = std::fs::read_to_string(&path).unwrap();
        let mut section = String::new();
        for (index, line) in source.lines().enumerate() {
            let line = line.trim();
            if line.starts_with('[') {
                section = line.to_string();
                continue;
            }
            let enables = line.contains("cairn-storage/test-utils")
                || (line.starts_with("cairn-storage") && line.contains("\"test-utils\""));
            let test_only = section.contains("dev-dependencies")
                || (section == "[features]"
                    && (line.starts_with("test-utils") || line.starts_with("ws-")));
            if enables && !test_only {
                offenders.push(format!("{}:{}", path.display(), index + 1));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "cairn-storage/test-utils compiles a signer that owns keys: {offenders:?}"
    );
}

/// Credential plaintext is unwrapped only where it is injected.
///
/// `BrokeredSecret::expose` and `Presented::expose` are the ways brokered
/// plaintext becomes a `&str`, and `cairn-models`' `Secret::expose` is how a
/// credential the caller handed a session leaves it. Everything else in the
/// subsystem — the carriers,
/// the leases, the receipts — exists so that this list stays short and so that
/// every entry on it is a *transport boundary*: an HTTP header, a request body,
/// a child process's environment, a file only the operator can read.
///
/// The list is the reveal surface, and it is the checkable form of "model
/// principals have no reveal API": no tool handler that answers a
/// model-originated call appears on it. `search/web.rs` and
/// `fetch_web.rs` are reached *from* such a call, but what they expose is the
/// provider key going out on the wire in Cairn's own request — the credential
/// never enters the result the model reads.
#[test]
fn brokered_plaintext_is_unwrapped_only_where_it_is_injected() {
    assert_only_in(
        &[".expose()"],
        &[
            // The broker itself, and the lease it hands out.
            "security/broker.rs",
            "security/lease.rs",
            // Cairn's own outbound requests.
            "cairn-mcp/src/mcp_gateway.rs",
            "search/web.rs",
            "cairn-mcp/src/handlers/fetch_web.rs",
            // A provider's credential-sourced choices (Cloudflare's accounts),
            // listed with that credential through the web providers' gated send.
            "web_providers/choices.rs",
            "account/team_token_minter.rs",
            // Channel provider clients inject credentials into their SDK
            // transports, and the channel host hands them to those clients.
            "channels/mod.rs",
            "cairn-mcp/src/channels/host.rs",
            // The runner's own callback credential, which predates the broker
            // and is minted rather than resolved from a store.
            "callback/auth.rs",
            "cairn-common/src/auth.rs",
            // A run's MCP bearer: injected into the environment of the agent
            // or project service that carries it to the runner (and into a
            // service call's frame on the service's stdin), and compared in
            // constant time where `/mcp` receives it. The service supervisor
            // holds bearers as leases and takes their value from here.
            "callback/run_bearer.rs",
            // A Codex subscription login: the `account/login/start` params,
            // written onto the stdin of the session's app-server, of the
            // short-lived app-server that discovers the account's models, and
            // of the probe app-server that reads the account's rate limits.
            "cairn-models/src/session/codex/server.rs",
            "cairn-models/src/session/codex/models.rs",
            // The usage probe's login is the injection models designed for it:
            // the subscription's access token or an API key, never the refresh
            // token, which `the_usage_probe_never_hands_codex_a_refresh_token`
            // pins beside it.
            "cairn-models-subscriptions/src/usage/codex.rs",
            // An inference deployment's key: put in the engine's environment
            // when the executor launches it, sent as the bearer on Cairn's
            // embed and chat requests to the deployment, and held in the
            // keychain (and registered for redaction) by the key registry.
            "cairn-exec/src/deployment.rs",
            // A peer weight grant's bearer: hashed by the holder's blob server
            // to check the requests that present it.
            "cairn-exec/src/blob_server.rs",
            // The object-grant signing seed and its rotation record, read from
            // the sealed store only to build the signer that never lends them.
            "orchestrator/object_plane/grant_signer.rs",
            // A mirror object grant's bearer: sent in the `Authorization`
            // header of the requester's pinned-TLS fetch, beside the
            // proof-of-possession header that binds it to the requester's key.
            "cairn-exec/src/object_proof.rs",
            // The mirror boundary test's requester presenting a grant.
            "cairn-orch/tests/object_mirror.rs",
            "backends/inference/adapter.rs",
            "orchestrator/inference_keys.rs",
        ],
        "brokered plaintext must be unwrapped only at a transport boundary",
    );
}

/// A lease is presented only where its audience is a real destination.
///
/// `present` is the audience check, so every call site is a place that had to
/// name where the credential was going. Keeping the list short is what makes
/// that claim reviewable: an audience named far from the send is an audience
/// nobody verified.
#[test]
fn a_lease_is_presented_only_at_a_destination() {
    assert_only_in(
        &[".present(&"],
        &[
            "security/broker.rs",
            "security/lease.rs",
            "account/team_token_minter.rs",
            // A run's MCP bearer is presented into the environment of the agent
            // that carries it to `/mcp`, and into the environment or call frame
            // of the project service that carries it to the callback.
            "callback/run_bearer.rs",
        ],
        "a lease must be presented only where the credential is actually sent",
    );
}

/// An expanded MCP configuration is unwrapped only where it is injected.
///
/// `BrokeredMcpConfig` has no `Debug`, `serde`, or `Clone`, so the carrier
/// cannot be logged or persisted. `resolved_for_connect()` is the one call that
/// gets the plaintext-bearing `McpServerConfig` back out, which makes it the one
/// place that could put it somewhere durable — exactly what a persisted
/// continuation row used to do. It belongs at the transport's connect boundary
/// and nowhere else. The name is deliberately distinctive so this textual ban
/// names one thing and cannot be tripped by an unrelated `resolved()`.
#[test]
fn a_brokered_config_is_unwrapped_only_at_the_connect_boundary() {
    assert_only_in(
        &[".resolved_for_connect()"],
        &["security/broker.rs", "cairn-mcp/src/mcp_gateway.rs"],
        "an expanded MCP config must be unwrapped only where it is handed to a transport",
    );
}

/// The persisted MCP continuation row expands its credentials per call.
///
/// The row survives between protocol rounds, so passing `state.config` straight
/// to the gateway is what put resolved credentials in the database in the first
/// place. Every gateway call goes through `state.brokered(...)`, which expands
/// the authored reference for that call and nothing longer. Named structurally
/// because the type system cannot see through the field: `config` is the
/// authored form and is legitimately `Serialize`.
#[test]
fn the_mcp_continuation_row_expands_its_credentials_per_call() {
    assert_absent("runs/mcp_continuation.rs", &["&state.config"]);
    let source = core_source("runs/mcp_continuation.rs");
    assert!(
        source.contains("fn brokered("),
        "the continuation state must expand its config through the broker"
    );
}

fn assert_absent(relative: &str, forbidden: &[&str]) {
    let source = core_source(relative);
    for needle in forbidden {
        assert!(
            !source.contains(needle),
            "production agent path {relative} must not contain obsolete edge {needle:?}"
        );
    }
}

// ── CAIRN-3822: the typed secret crossings stay closed ───────────────────────────
//
// For dispatch the wrapper IS the guarantee: handlers are reachable only through
// `CheckedInvocation`, and the final-response guard is the return type, so the
// signatures do not admit a bare request or a bare `DispatchOutput`.
//
// For the transcript it is not. `TranscriptEvent` still derives `Serialize`, so
// a bare `serde_json::to_string` of one compiles anywhere; `to_event_json` being
// wrapper-only makes the guarded path convenient, not mandatory. Until that
// becomes a type-level fact (a private `Serialize`, or a serialization newtype),
// the check below over what feeds `EventInsert { data }` is the whole backstop —
// which is why it checks the invariant rather than a set of spellings.

/// The canon invariant (tenet 1246), pinned where it is decided. A read-shaped
/// run item is served as a read: *below* head resolution, so it reads the same
/// coordinate a read reads, and *above* both lease acquisition and slot
/// placement, so no served read can admit a cell. Ordering in that function is
/// the entire mechanism, and type checking cannot see it.
#[test]
fn read_equivalent_dispatch_sits_below_head_resolution_and_above_admission() {
    let source = callback_source("handlers/run/mod.rs");
    let at = |needle: &str| {
        source
            .find(needle)
            .unwrap_or_else(|| panic!("run dispatch no longer mentions {needle:?}"))
    };
    let head = at("resolve_current_for_read");
    let interception = at("read_equivalent::try_serve_batch");
    let lease = at("acquire_job_residency");
    let placement = at("submit_run_batch");

    assert!(
        head < interception,
        "a served read must read the resolved head coordinate, so the dispatch belongs below head resolution"
    );
    assert!(
        interception < lease && interception < placement,
        "a served read must not be able to take a lease or admit a cell, so the dispatch belongs above both"
    );
}

/// Every Rust source file in cairn-core, excluding tests.
/// A stream scrubber that is never flushed truncates its stream.
///
/// This is the failure mode that hides: the scrubber withholds a suffix long
/// enough to catch a credential split across a chunk boundary, so a finalize
/// path that drops it without an end-of-stream flush silently loses the last
/// bytes of the output. That reads as a rendering glitch — a missing final line,
/// a truncated exit message — rather than as a bug, so nobody goes looking for
/// a scrubber.
///
/// Scope is the enclosing block, not the file. A file-wide check passes as soon
/// as *any* reader in it flushes, which is worthless in a file that drains
/// several pipes: deleting one flush leaves the others to satisfy the rule. That
/// version of this test was written first and did not fail when a flush was
/// removed, which is the difference between a test and a decoration.
///
/// A scrubber whose owner deliberately spans functions — handed to a long-lived
/// registry that drains it elsewhere — is built through `Default`
/// (`or_default()`, `StreamingScrubber::default()`) or a constructor reference
/// rather than a `new()` call, next to a comment naming the drain, and is
/// covered by that registry's own tests instead.
#[test]
fn every_stream_scrubber_is_flushed_in_the_block_that_builds_it() {
    let mut offenders = Vec::new();
    for (path, source) in workspace_rust_sources() {
        let lines = non_test_lines(&source);
        for (index, (number, line)) in lines.iter().enumerate() {
            if !line.contains("StreamingScrubber::new()") {
                continue;
            }
            if !block_from(&lines, index).any(|line| line.contains(".flush()")) {
                offenders.push(format!("{}:{number}", path.to_string_lossy()));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "a StreamingScrubber is built here and never flushed, so this stream is \
         truncated at its tail rather than scrubbed at it: {offenders:?}"
    );
}

/// The rest of the block enclosing `start`, by brace depth.
fn block_from<'a>(
    lines: &'a [(usize, &'a str)],
    start: usize,
) -> impl Iterator<Item = &'a str> + 'a {
    let mut depth: i32 = 0;
    let mut closed = false;
    lines[start..].iter().map_while(move |(_, line)| {
        if closed {
            return None;
        }
        depth += line.matches('{').count() as i32;
        depth -= line.matches('}').count() as i32;
        if depth < 0 {
            closed = true;
        }
        Some(*line)
    })
}

/// Every Rust source file in the workspace, for checks that span crates.
fn workspace_rust_sources() -> Vec<(PathBuf, String)> {
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../..")
        .canonicalize()
        .expect("repository root resolves from the crate manifest");
    let mut paths = Vec::new();
    walk_source_files(&repo.join("src-tauri"), &mut paths);
    paths
        .into_iter()
        .filter_map(|path| {
            let source = std::fs::read_to_string(&path).ok()?;
            Some((path, source))
        })
        .collect()
}

/// Runtime source for payload guards. Cargo integration tests and out-of-line
/// `tests.rs` modules contain deliberately raw fixtures; inline test modules
/// are removed by `non_test_lines` below.
fn workspace_runtime_sources() -> Vec<(PathBuf, String)> {
    workspace_rust_sources()
        .into_iter()
        .filter(|(path, _)| {
            !path.components().any(|part| part.as_os_str() == "tests")
                && path.file_name().is_none_or(|name| name != "tests.rs")
        })
        .collect()
}

/// Whether an attribute line gates its item on `test`.
///
/// Covers `#[cfg(test)]` and compound forms like
/// `#[cfg(all(test, feature = "test-utils"))]`, without matching a feature that
/// merely has "test" in its name: the delimiter after `test` distinguishes the
/// cfg predicate from `"latest"` or `"test-utils"`.
fn gates_on_test(line: &str) -> bool {
    let line = line.trim_start();
    line.starts_with("#[cfg(") && (line.contains("test)") || line.contains("test,"))
}

/// Lines of `source` outside any test-gated module, paired with 1-based line
/// numbers.
///
/// Brace-depth tracking rather than a parser: a test module is closed at the
/// depth it opened. Test modules are excluded because a fixture that serializes
/// a type directly cannot leak anything at runtime.
fn non_test_lines(source: &str) -> Vec<(usize, &str)> {
    let mut out = Vec::new();
    let mut depth: i32 = 0;
    let mut test_module_depth: Option<i32> = None;
    let mut pending_cfg_test = false;
    for (index, line) in source.lines().enumerate() {
        let opens = line.matches('{').count() as i32;
        let closes = line.matches('}').count() as i32;
        if test_module_depth.is_none() {
            let trimmed = line.trim_start();
            if (pending_cfg_test || gates_on_test(line))
                && line.contains("mod ")
                && line.contains('{')
            {
                test_module_depth = Some(depth);
                pending_cfg_test = false;
            } else {
                // A gate binds the next item only: attributes and comments
                // may sit between them, but any other line is that item, so
                // `#[cfg(test)] mod fixtures;` must not arm the gate for a
                // live module further down.
                if gates_on_test(line) {
                    pending_cfg_test = true;
                } else if !(trimmed.is_empty()
                    || trimmed.starts_with("#[")
                    || trimmed.starts_with("//"))
                {
                    pending_cfg_test = false;
                }
                out.push((index + 1, line));
            }
        }
        depth += opens - closes;
        if let Some(entry_depth) = test_module_depth {
            if depth <= entry_depth {
                test_module_depth = None;
            }
        }
    }
    out
}

/// The detector must actually exclude a test module, or every ban built on it
/// silently passes. An earlier version matched only the literal `#[cfg(test)]`
/// and let a whole `#[cfg(all(test, feature = ...))]` module through.
#[test]
fn the_test_module_detector_excludes_compound_cfg_gates() {
    let source = "fn live() {}\n#[cfg(all(test, feature = \"test-utils\"))]\nmod tests {\n    fn hidden() {}\n}\nfn also_live() {}\n";
    let kept: Vec<&str> = non_test_lines(source)
        .into_iter()
        .map(|(_, line)| line)
        .collect();
    assert!(kept.iter().any(|line| line.contains("fn live")));
    assert!(kept.iter().any(|line| line.contains("fn also_live")));
    assert!(
        !kept.iter().any(|line| line.contains("fn hidden")),
        "a compound test cfg must still exclude the module"
    );
    // A feature merely named for testing is not a test gate.
    assert!(!gates_on_test("#[cfg(feature = \"test-utils\")]"));

    // A gate spent on an out-of-line module or a test-only item does not carry
    // over to a live module further down.
    let source = "#[cfg(test)]\nmod fixtures;\n#[cfg(test)]\nfn helper() {}\npub mod live {\n    fn still_live() {}\n}\n";
    assert!(
        non_test_lines(source)
            .iter()
            .any(|(_, line)| line.contains("fn still_live")),
        "a spent test gate must not hide a later live module"
    );
}

/// Every durable transcript row's `data` comes from the sanitized wrapper.
///
/// This checks the invariant rather than a spelling. An earlier version of this
/// test grepped for three literal serializer spellings, and the Codex backend
/// slipped past it by calling `serde_json::to_string(event)` on a parameter that
/// happened to be named `event` — a whole backend's transcript path unguarded
/// while the test stayed green. `TranscriptEvent` still derives `Serialize`, so
/// the compiler cannot close this on its own yet; until the type-level move
/// lands, the check is over what feeds `EventInsert { data }`.
#[test]
fn every_event_insert_takes_its_data_from_the_sanitized_wrapper() {
    let mut offenders = Vec::new();
    for (path, source) in workspace_runtime_sources() {
        let display = path.to_string_lossy().into_owned();
        let lines: Vec<(usize, &str)> = non_test_lines(&source);
        for (index, (line_number, line)) in lines.iter().enumerate() {
            // `data: <expr>` inside an EventInsert literal. The value must be a
            // local bound from `to_event_json`, or that call inline.
            let Some(value) = line.trim().strip_prefix("data: ") else {
                continue;
            };
            if !is_inside_event_insert(&lines, index) {
                continue;
            }
            let value = value.trim_end_matches(',').trim();
            let binding = value.trim_end_matches(".clone()");
            let sourced_from_guard = value.contains("to_event_json")
                || lines.iter().any(|(_, candidate)| {
                    let candidate = candidate.trim();
                    (candidate.starts_with(&format!("let {binding} "))
                        || candidate.starts_with(&format!("let {binding} =")))
                        && candidate.contains("to_event_json")
                })
                // A row rebuilt from an already-persisted event carries data
                // that crossed the guard when it was first written.
                || lines.iter().any(|(_, candidate)| {
                    let candidate = candidate.trim();
                    candidate.starts_with(&format!("let {binding} "))
                        && (candidate.contains("event.data") || candidate.contains("row"))
                });
            if !sourced_from_guard {
                offenders.push(format!("{display}:{line_number} -> {value}"));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "every EventInsert.data must come from ObservedSafe::to_event_json: {offenders:?}"
    );
}

/// Whether the `data:` field at `index` sits inside an `EventInsert` literal,
/// found by scanning back a bounded window for the opening of the literal.
fn is_inside_event_insert(lines: &[(usize, &str)], index: usize) -> bool {
    lines[index.saturating_sub(12)..=index]
        .iter()
        .any(|(_, line)| line.contains("EventInsert {"))
}

/// Only the crossing module and the two modules that own a guarded payload may
/// teach a type how to call itself sanitized.
///
/// A no-op `Sanitize` implementation elsewhere would make `ObservedSafe` accept a
/// type it never actually scrubbed, which is the one way to defeat the wrapper
/// without touching it.
#[test]
fn sanitize_is_implemented_only_where_a_guarded_payload_lives() {
    const ALLOWED: &[&str] = &[
        "os/cairn-common/src/security/crossing.rs",
        "os/cairn-core/src/callback/dispatch_types.rs",
        "os/cairn-session/src/agent_process/stream.rs",
    ];
    let mut offenders = Vec::new();
    for (path, source) in workspace_runtime_sources() {
        let display = path.to_string_lossy().into_owned();
        if ALLOWED.iter().any(|allowed| display.ends_with(allowed)) {
            continue;
        }
        for (line_number, line) in non_test_lines(&source) {
            if line.contains("impl") && line.contains("Sanitize for") {
                offenders.push(format!("{display}:{line_number}"));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "Sanitize implementations must stay with the guarded payload types: {offenders:?}"
    );
}

/// The inbound guard has exactly one constructor and no way to opt out of it.
///
/// A second origin is legitimate once the broker exists, but it must arrive as
/// its own constructor: a boolean parameter would let any caller skip the check
/// by passing `false`, which is the whole failure mode this gate exists to make
/// impossible.
#[test]
fn the_inbound_guard_cannot_be_told_to_skip_its_check() {
    let source = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../cairn-common/src/security/crossing.rs"),
    )
    .expect("shared crossing source exists");
    let start = source
        .find("impl<'a, T: ModelInvocation> CheckedInvocation<'a, T> {")
        .expect("crossing.rs has the CheckedInvocation impl");
    let end = start
        + source[start..]
            .find("\n}\n")
            .expect("the CheckedInvocation impl is closed");
    let constructors = source[start..end].matches("pub fn from_").count();
    assert_eq!(
        constructors, 1,
        "CheckedInvocation must expose exactly one constructor"
    );
    for flag in ["bool", "skip", "bypass", "unchecked"] {
        let start = source
            .find("pub fn from_model(")
            .expect("crossing.rs defines from_model");
        let signature: String = source[start..].chars().take(200).collect();
        assert!(
            !signature.contains(flag),
            "from_model must not take a {flag} parameter"
        );
    }
}

/// Every layer of the shared logging subscriber writes through the scrubbing
/// writer.
///
/// The log sink is the one crossing with no type to hold it: a `tracing` layer
/// takes any `MakeWriter`, so a new layer — or a revert of one — opts out of
/// redaction just by naming the raw writer, and nothing fails to compile. The
/// rotated JSONL files and the runner service's `orch.err.log` are both
/// durable, so an unscrubbed layer is a durable plaintext sink.
///
/// Scope is every *layer construction*, not every `with_writer` call. Checking
/// only the `with_writer` lines misses the case that actually needs catching: a
/// `fmt::layer()` that never calls `with_writer` logs to stderr through the
/// default writer, so a check that inspects only `with_writer` lines stays green
/// while the calls already present satisfy any non-vacuity assertion beside it.
#[test]
fn every_log_layer_writes_through_the_scrubbing_writer() {
    let (path, source) = workspace_rust_sources()
        .into_iter()
        .find(|(path, _)| path.ends_with("cairn-common/src/logging.rs"))
        .expect("the shared logging module is part of the workspace");
    let lines = non_test_lines(&source);

    let mut offenders = Vec::new();
    for (index, (number, line)) in lines.iter().enumerate() {
        if !line.contains("fmt::layer()") {
            continue;
        }
        if !statement_from(&lines, index).any(|line| line.contains("ScrubbedWriter::")) {
            offenders.push(format!("{}:{number}", path.to_string_lossy()));
        }
    }
    assert!(
        offenders.is_empty(),
        "a logging layer is built without naming the scrubbing writer, so records reach its sink without passing the redaction seam: {offenders:?}"
    );

    // Entry points that install a subscriber carrying a writer of their own,
    // bypassing the layers checked above entirely.
    for banned in ["tracing_subscriber::fmt()", "fmt::init(", "FmtSubscriber"] {
        assert!(
            !lines.iter().any(|(_, line)| line.contains(banned)),
            "`{banned}` installs a logging sink that never passes the redaction seam"
        );
    }

    assert!(
        lines.iter().any(|(_, line)| line.contains("fmt::layer()")),
        "this check is worthless if the module builds no layers at all"
    );
}

/// The rest of the statement beginning at `start`, by `;` termination. A layer
/// is built as one chained expression, so this is the span in which it must name
/// its writer.
fn statement_from<'a>(
    lines: &'a [(usize, &'a str)],
    start: usize,
) -> impl Iterator<Item = &'a str> + 'a {
    let mut done = false;
    lines[start..].iter().map_while(move |(_, line)| {
        if done {
            return None;
        }
        if line.trim_end().ends_with(';') {
            done = true;
        }
        Some(*line)
    })
}

/// Async tasks on orchestrator runtimes must retain a spawn-site counter.
/// JoinSet keeps its own abort-on-drop ownership: executor_listener handshakes
/// and checks_turn_end_lifecycle_tests are intentional exceptions, not detached
/// tasks. cairn-orch remote_executor_manager also retains its cutover and
/// retirement JoinSets for the same ownership reason.
/// Blocking-pool jobs, scoped OS threads and process launches are not
/// async Tokio spawns and are outside this boundary.
#[test]
fn orchestrator_async_spawns_use_counted_task_wrappers() {
    let root = workspace_root();
    let direct =
        regex::Regex::new(r"\btokio\s*::\s*(?:task\s*::\s*)?spawn(?:_local)?\s*\(").unwrap();
    // Refuse importing Tokio spawn APIs (including aliases and grouped imports),
    // so shortening a call does not evade the direct-path check.
    let imports = regex::Regex::new(r"(?s)\buse\s+tokio\b[^;]*\bspawn(?:_local)?\b[^;]*;").unwrap();
    let handles =
        regex::Regex::new(r"\b(?:[A-Za-z_]*runtime|handle)\s*\.\s*spawn(?:_local|_on)?\s*\(")
            .unwrap();
    for example in [
        "tokio::spawn(async {})",
        "tokio :: task :: spawn_local(async {})",
    ] {
        assert!(direct.is_match(example), "missed direct spawn: {example}");
    }
    assert!(imports.is_match("use tokio::{task::{spawn as launch}};"));
    assert!(handles.is_match("self.core_runtime.spawn(future)"));
    assert!(!direct.is_match("tokio::task::spawn_blocking(work)"));
    let mut violations = Vec::new();
    for relative in [
        "os/cairn-core",
        "os/cairn-mcp",
        "os/cairn-pr",
        "cairn-transport",
        "os/cairn-session",
        "cairn-orch",
    ] {
        let crate_root = root.join(relative);
        assert!(crate_root.is_dir(), "missing crate {relative}");
        let mut files = Vec::new();
        walk_source_files(&crate_root, &mut files);
        for path in files {
            // This file contains the forbidden examples as scan patterns.
            if path.ends_with("tests/main/source_structure.rs") {
                continue;
            }
            let source = std::fs::read_to_string(&path).unwrap();
            let code = source
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n");
            for pattern in [&direct, &imports, &handles] {
                for found in pattern.find_iter(&code) {
                    violations.push(format!("{}: {}", path.display(), found.as_str()));
                }
            }
        }
    }
    assert!(
        violations.is_empty(),
        "use cairn_common::task counted spawn wrappers:\n{}",
        violations.join("\n")
    );
}

/// An execution's gate standing is written only by its setters, which write
/// it on change and announce the issue list (cairn/7687). A second writer
/// would be a second definition of when an execution is held.
#[test]
fn only_the_stored_status_setters_write_gate_standing() {
    assert_only_in(
        &["SET gate_standing", "gate_reason_json ="],
        &["stored_status/executions.rs"],
        "executions.gate_standing and gate_reason_json are written only by \
         cairn_db::stored_status::executions",
    );
}

/// The operator's notification center and the per-job input counters are
/// written only by their setters (cairn/7687): a second writer would be a
/// second definition of when an entry is open, and a counter moved outside
/// the setter that flips its row could drift from the rows it counts.
#[test]
fn only_the_stored_status_setters_write_operator_notifications_and_job_input_counters() {
    assert_only_in(
        &[
            "INTO operator_notifications",
            "UPDATE operator_notifications",
            "DELETE FROM operator_notifications",
            "SET open_questions",
            "SET open_permissions",
            "open_questions = open_questions",
            "open_permissions = open_permissions",
        ],
        &["stored_status/notifications.rs"],
        "operator_notifications, jobs.open_questions and jobs.open_permissions are written \
         only by cairn_db::stored_status::notifications",
    );
}

/// A wake owed to a child thread's parent is written only by its setters: the
/// notification setter that routes a cause to the parent owes it, and the
/// delivery pass records what became of it. A second writer could owe a cause
/// twice or drop one owed.
#[test]
fn only_the_stored_status_setters_write_parent_wakes() {
    assert_only_in(
        &[
            "INTO parent_wakes",
            "UPDATE parent_wakes",
            "DELETE FROM parent_wakes",
        ],
        &["stored_status/parent_wakes.rs"],
        "parent_wakes is written only by cairn_db::stored_status::parent_wakes",
    );
}

/// The inputs a notification entry stands on, by the statement that writes
/// them.
const NOTIFICATION_INPUT_WRITES: &[&str] = &[
    "INSERT INTO prompts",
    "INSERT INTO permission_requests",
    "INSERT INTO tenets",
    "INSERT INTO merge_requests",
    "INSERT INTO artifacts",
    "UPDATE prompts",
    "UPDATE permission_requests",
    "SET current_turn_id",
    "current_turn_id=?1",
    "current_turn_id = ?1",
    "UPDATE turns",
    "UPDATE jobs SET status",
    "status = 'cancelled', completed_at",
];

/// Production functions that write a notification input but reach no setter,
/// each with why it owes the center nothing. Shrink-only: a new writer calls
/// its setter rather than joining this list.
const NOTIFICATION_INPUT_EXCEPTIONS: &[(&str, &str, &str)] = &[
    (
        "execution/pacing.rs",
        "stamp",
        "writes a turn's paced_grant_id origin only; no state change",
    ),
    (
        "execution/pacing.rs",
        "fence",
        "clears an undelivered turn's paced_grant_id origin only; no state change",
    ),
    (
        "execution/delegation/runtime/resume.rs",
        "release_unlaunched_dependency_unblock",
        "stamps end_reason on a complete marker; no state change",
    ),
    (
        "execution/jobs/lifecycle.rs",
        "adopt_successor_turn",
        "moves a pending turn's session and sequence only",
    ),
    (
        "execution/jobs/stale_plan.rs",
        "record_pending_notice",
        "writes plan_notice_base_commit only",
    ),
    (
        "execution/jobs/turns.rs",
        "start_prepared_turn",
        "rebinds run_id on a running retry",
    ),
    (
        "execution/jobs/turns.rs",
        "start_turn",
        "starts a turn: running",
    ),
    (
        "execution/jobs/turns.rs",
        "supersede_pending_retry_conn",
        "rewrites start_reason only",
    ),
    (
        "execution/jobs/turns.rs",
        "transition_job_to_running",
        "running: the job stays or becomes live, which its caller's turn admission records",
    ),
    (
        "runs/host_wait_successor.rs",
        "record_resume_error",
        "writes resume_error only",
    ),
    (
        "runs/host_wait_successor.rs",
        "start_turn_for_run",
        "starts a turn: running",
    ),
    (
        "authorization/prompts.rs",
        "check_forward_conn",
        "rewrites a source question's source_prompt_id to itself, so a forward conflicts with an answer of it; no state change",
    ),
    (
        "authorization/handoff.rs",
        "yield_turn_for_host",
        "yields a running turn for the host: neither cancelled nor failed",
    ),
    (
        "orchestrator/wakes/provider_limits.rs",
        "arm_job_hold",
        "pending from pending or running: the job stays live",
    ),
    (
        "cairn-workflow/src/advancement/actions.rs",
        "record_job_failure_conn",
        "writes failure_reason; the state is force_fail_job_turn_conn's, which records it",
    ),
    (
        "cairn-workflow/src/advancement/status.rs",
        "transition_job_to_running_conn",
        "pending to running: live either way",
    ),
    (
        "cairn-workflow/src/transitions/turn.rs",
        "start_turn",
        "pending to running",
    ),
    (
        "cairn-workflow/src/transitions/turn.rs",
        "yield_running_turn_conn",
        "running to yielded",
    ),
    (
        "cairn-db/src/stored_status/jobs.rs",
        "set_head_turn_at",
        "matches current_turn_id to find the turn's job and writes only its stored head",
    ),
];

/// Every production function that writes what a notification entry stands on
/// (a prompt, a permission request, a tenet, a merge request, an artifact
/// version, a job's head, a turn's state, a job's status) reaches a
/// `stored_status::notifications` setter in its body, or through a function of
/// its own file that does, or is a listed exception (cairn/7687).
#[test]
fn every_notification_input_writer_reaches_its_setter() {
    const SETTER: [&str; 2] = ["stored_status::notifications", "notifications as stored"];
    let files = workspace_runtime_sources();
    let test_only = test_only_module_files(&files);
    let mut offenders = Vec::new();
    let mut excused = HashSet::new();
    for (path, source) in &files {
        let display = path.to_string_lossy().into_owned();
        if test_only.contains(path)
            || display.contains("/examples/")
            || display.ends_with("_tests.rs")
            || display.ends_with("test_support.rs")
        {
            continue;
        }
        let mut bodies: Vec<(String, bool, Vec<&str>)> = Vec::new();
        let mut test_attr = false;
        for (_, line) in non_test_lines(source) {
            let trimmed = line.trim_start();
            if let Some(name) = declared_fn(line) {
                bodies.push((name.to_string(), test_attr, Vec::new()));
                test_attr = false;
            } else if trimmed.starts_with("#[") && trimmed.contains("test") {
                test_attr = true;
            }
            if let Some((_, _, lines)) = bodies.last_mut() {
                lines.push(line);
            }
        }
        let reaches: HashSet<&str> = bodies
            .iter()
            .filter(|(_, _, lines)| {
                lines
                    .iter()
                    .any(|line| SETTER.iter().any(|s| line.contains(s)))
            })
            .map(|(name, _, _)| name.as_str())
            .collect();
        for (name, is_test, lines) in &bodies {
            if *is_test || reaches.contains(name.as_str()) {
                continue;
            }
            let writes = lines
                .iter()
                .any(|line| NOTIFICATION_INPUT_WRITES.iter().any(|w| line.contains(w)));
            if !writes {
                continue;
            }
            let via_helper = lines.iter().any(|line| {
                reaches
                    .iter()
                    .any(|helper| line.contains(&format!("{helper}(")))
            });
            if via_helper {
                continue;
            }
            match NOTIFICATION_INPUT_EXCEPTIONS
                .iter()
                .find(|(file, function, _)| display.ends_with(file) && function == name)
            {
                Some(exception) => {
                    excused.insert((exception.0, exception.1));
                }
                None => offenders.push(format!("{display} {name}")),
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "these functions write a notification input but call no \
         cairn_db::stored_status::notifications setter: {offenders:#?}"
    );
    let stale: Vec<_> = NOTIFICATION_INPUT_EXCEPTIONS
        .iter()
        .filter(|(file, function, _)| !excused.contains(&(*file, *function)))
        .collect();
    assert!(
        stale.is_empty(),
        "these exceptions no longer apply; remove them: {stale:#?}"
    );
}

/// The inputs of each per-job stored fact (`cairn_db::stored_status::jobs`), as
/// `(table, columns an UPDATE may set, whether an INSERT or DELETE of a row
/// writes one, the setters that store it)`. A statement writing an input must
/// sit in a function that calls one of its setters (or a local helper named
/// here that calls one). `jobs.status` is no input: the partial index re-reads
/// it from the row.
const STORED_STATUS_INPUTS: &[(&str, &[&str], bool, &[&str])] = &[
    (
        "jobs",
        &["current_turn_id"],
        false,
        &["set_head_turn", "set_no_turn_running"],
    ),
    (
        "turns",
        &["state", "start_reason", "run_id", "end_reason"],
        false,
        &["set_head_turn", "set_no_turn_running"],
    ),
    (
        "jobs",
        &["turn_end_check_attempt_id"],
        false,
        &["set_turn_end_attempt_state"],
    ),
    (
        "turn_end_check_attempts",
        &["state"],
        false,
        &["set_turn_end_attempt_state"],
    ),
    // An execution's `awaiting_artifacts` counts its chains whose head is
    // unconfirmed (cairn/7687): a version's insert, its confirmation and a
    // job's artifacts' removal each move it.
    (
        "artifacts",
        &["confirmed"],
        true,
        &[
            "artifact_version_written",
            "artifact_version_inserted",
            "artifact_confirmed",
            "job_artifacts_removing",
            "artifact_chain_removing",
            "job_deleted",
        ],
    ),
    (
        "agent_waits",
        &["state", "kind"],
        true,
        &[
            "add_open_cairn_waits",
            "moved_wait",
            "moved_if_changed",
            "moved_returned",
        ],
    ),
    (
        "provider_limit_holds",
        &[
            "state",
            "boundary_source",
            "retry_not_before",
            "resume_gate",
        ],
        true,
        &[
            "set_hold_standing",
            "store_active_standing",
            "store_no_hold",
            "store_returned_standing",
        ],
    ),
    // An open-to-open update changes nothing; leaving the open set always
    // releases the request's `open_key`.
    (
        "check_requests",
        &["open_key"],
        true,
        &["add_open_check_requests"],
    ),
    // Cascade parents: deleting one silently deletes waits, holds or check
    // requests a count may hold. No setter can see that, so every such delete
    // is allowlisted with the reason its job's counts stay right.
    ("runs", &[], true, &[]),
    ("sessions", &[], true, &[]),
    ("turns", &[], true, &[]),
    ("check_result_observations", &[], true, &[]),
];

/// Production items that write a stored fact's input without its setter, with
/// why: `(path under src-tauri, function or const, reason)`. Checked for
/// staleness, so it only shrinks.
const STORED_STATUS_UNSET: &[(&str, &str, &str)] = &[
    (
        "os/cairn-core/src/runs/durable_suspend.rs",
        "INSERT_WAIT_SQL",
        "executed only by insert_as, which adds the wait to its job's count",
    ),
    (
        "os/cairn-core/src/runs/durable_suspend.rs",
        "STORE_CONDITION_SQL",
        "executed only by store_columns_conn, which moves its job's count by the kind change",
    ),
    (
        "os/cairn-core/src/jobs/cleanup.rs",
        "delete_owned_jobs",
        "deletes the jobs whose runs, sessions, turns and holds it deletes; their facts go with their rows",
    ),
    (
        "os/cairn-core/src/projects/migrate.rs",
        "sweep_project_rows",
        "deletes the project's jobs with everything under them; their facts go with their rows",
    ),
    (
        "os/cairn-core/src/execution/jobs/ordinary_admission.rs",
        "enqueue_or_start",
        "binds a run to a pending turn; a pending head is running whatever its run",
    ),
    (
        "os/cairn-core/src/execution/jobs/ordinary_admission.rs",
        "start_stateless_now",
        "binds a run to a pending turn; a pending head is running whatever its run",
    ),
    (
        "os/cairn-core/src/execution/jobs/turns.rs",
        "supersede_pending_retry_conn",
        "renames only a pending turn's start reason; a pending head is running whatever its reason",
    ),
    (
        "os/cairn-core/src/execution/jobs/turns.rs",
        "start_prepared_turn",
        "rebinds a running retry turn's run; a running head is running whatever its run",
    ),
    (
        "os/cairn-core/src/sessions/queries.rs",
        "rotate_session_conn",
        "deletes only the successor session this transaction minted, before anything could hang off it",
    ),
];

/// Whether `text` assigns `column` (`column =`, `column=`), as a whole word.
fn assigns(text: &str, column: &str) -> bool {
    text.match_indices(column).any(|(at, _)| {
        let before = text[..at].chars().next_back();
        let after = text[at + column.len()..].trim_start();
        !before.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
            && after.starts_with('=')
            && !after.starts_with("==")
    })
}

/// The input-writing SQL in `body`, each with the setters that store it: each
/// statement runs from its verb to the end of the string literal that holds
/// it.
fn fact_writes(body: &str) -> Vec<(String, &'static [&'static str])> {
    let upper = body.to_ascii_uppercase();
    let mut found = Vec::new();
    for (table, columns, rows, setters) in STORED_STATUS_INPUTS {
        let table_upper = table.to_ascii_uppercase();
        for verb in [
            "UPDATE ",
            "INSERT INTO ",
            "INSERT OR IGNORE INTO ",
            "DELETE FROM ",
        ] {
            let needle = format!("{verb}{table_upper}");
            for (at, _) in upper.match_indices(&needle) {
                let next = upper[at + needle.len()..].chars().next();
                if next.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_') {
                    continue;
                }
                let statement = &body[at..];
                let statement = &statement[..statement.find('"').unwrap_or(statement.len())];
                let writes = if verb == "UPDATE " {
                    let set = statement
                        .to_ascii_uppercase()
                        .find(" SET ")
                        .map(|start| &statement[start..])
                        .unwrap_or_default();
                    let set = &set[..set
                        .to_ascii_uppercase()
                        .find(" WHERE ")
                        .unwrap_or(set.len())];
                    columns.iter().any(|column| assigns(set, column))
                } else if setters.is_empty() {
                    // A cascade parent writes a fact only by being deleted.
                    *rows && verb == "DELETE FROM "
                } else {
                    *rows
                };
                if writes {
                    found.push((format!("{verb}{table}"), *setters));
                }
            }
        }
    }
    found
}

/// Every production item, as `(path under src-tauri, function or const,
/// statements)`, whose SQL writes a stored fact's input without calling one of
/// that fact's setters.
fn unrefreshed_fact_writers(files: &[(PathBuf, String)]) -> Vec<(String, String, Vec<String>)> {
    let test_only = test_only_module_files(files);
    let mut found = Vec::new();
    for (path, source) in files {
        let display = path.to_string_lossy().replace('\\', "/");
        let Some((_, relative)) = display.split_once("src-tauri/") else {
            continue;
        };
        if !relative.contains("src/")
            || relative.contains("/tests/")
            || relative.ends_with("_tests.rs")
            || test_only.contains(path)
            || relative.ends_with("cairn-db/src/stored_status/jobs.rs")
        {
            continue;
        }
        // (item, compiled only for tests, body) in source order. A top-level
        // const or static is an item of its own, so SQL held in one is not
        // charged to the function above it.
        let mut items: Vec<(String, bool, String)> = Vec::new();
        for line in production_lines(source) {
            if let Some(name) = declared_fn(line.text) {
                items.push((name.to_string(), line.gated, String::new()));
            } else if let Some(rest) = line
                .text
                .strip_prefix("const ")
                .or_else(|| line.text.strip_prefix("pub(crate) const "))
                .or_else(|| line.text.strip_prefix("pub const "))
                .or_else(|| line.text.strip_prefix("static "))
            {
                let name = rest
                    .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .next();
                items.push((
                    name.unwrap_or_default().to_string(),
                    line.gated,
                    String::new(),
                ));
            }
            if let Some((_, _, body)) = items.last_mut() {
                body.push_str(line.text);
                body.push('\n');
            }
        }
        for (name, _, body) in items.into_iter().filter(|(_, gated, _)| !gated) {
            let unset: Vec<String> = fact_writes(&body)
                .into_iter()
                .filter(|(_, setters)| !setters.iter().any(|setter| body.contains(setter)))
                .map(|(write, _)| write)
                .collect();
            if !unset.is_empty() {
                found.push((relative.to_string(), name, unset));
            }
        }
    }
    found
}

/// A line outside every top-level test module, and whether the item it
/// belongs to is gated on tests by its own attributes.
struct ProductionLine<'a> {
    text: &'a str,
    gated: bool,
}

/// The lines of `source` outside its top-level `#[cfg(test)] mod … { … }`
/// blocks, by rustfmt's layout: such a block opens at column 0 and closes at
/// the next column-0 `}`. Brace counting is not used, because SQL and format
/// strings carry braces of their own. An item whose attributes include
/// `#[test]`, `#[tokio::test]` or `#[cfg(test)]` is marked gated.
fn production_lines(source: &str) -> Vec<ProductionLine<'_>> {
    let mut out = Vec::new();
    let mut in_test_module = false;
    let mut attribute_gates = false;
    let mut gated = false;
    for line in source.lines() {
        if in_test_module {
            if line == "}" {
                in_test_module = false;
            }
            continue;
        }
        let trimmed = line.trim_start();
        if trimmed.starts_with("#[") {
            attribute_gates |= trimmed.starts_with("#[test]")
                || trimmed.starts_with("#[tokio::test")
                || gates_on_test(trimmed);
            continue;
        }
        if trimmed.is_empty() || trimmed.starts_with("//") {
            continue;
        }
        let item = line
            .strip_prefix("pub")
            .map(|rest| {
                rest.strip_prefix('(')
                    .and_then(|scoped| scoped.split_once(") ").map(|(_, rest)| rest))
                    .unwrap_or(rest.trim_start())
            })
            .unwrap_or(line);
        if attribute_gates && item.starts_with("mod ") && line.trim_end().ends_with('{') {
            in_test_module = true;
            attribute_gates = false;
            continue;
        }
        if declared_fn(line).is_some() || !line.starts_with(' ') {
            gated = attribute_gates;
        }
        attribute_gates = false;
        out.push(ProductionLine { text: line, gated });
    }
    out
}

/// cairn/7675. Each job's facts (`cairn_db::stored_status::jobs`) are explicit
/// values its acting sites write, and the run queue trusts them, so every
/// write to a fact's input must call that fact's setter in the same function
/// and transaction, with the value it caused. A writer that forgets leaves a
/// seat held by finished work, or running work unseated, until the job next
/// changes; nothing reconciles it.
#[test]
fn stored_status_inputs_are_written_with_their_setters() {
    let found = unrefreshed_fact_writers(&workspace_rust_files());
    let unexpected: Vec<String> = found
        .iter()
        .filter(|(path, name, _)| {
            !STORED_STATUS_UNSET
                .iter()
                .any(|(allowed, item, _)| path == allowed && name == item)
        })
        .map(|(path, name, writes)| format!("{path}: {name} ({})", writes.join(", ")))
        .collect();
    assert!(
        unexpected.is_empty(),
        "these write an input of a stored job fact without its setter; call the fact's \
         cairn_db::stored_status::jobs setter with the value this write caused, in the same \
         transaction:\n{}",
        unexpected.join("\n")
    );
    let stale: Vec<String> = STORED_STATUS_UNSET
        .iter()
        .filter(|(allowed, item, _)| {
            !found
                .iter()
                .any(|(path, name, _)| path == allowed && name == item)
        })
        .map(|(path, item, reason)| format!("{path}: {item} ({reason})"))
        .collect();
    assert!(
        stale.is_empty(),
        "these allowlisted writers no longer write a fact unrefreshed; delete their entries:\n{}",
        stale.join("\n")
    );
}

/// The stored job facts have one writer each, all in one module.
#[test]
fn only_stored_status_writes_the_job_facts() {
    let mut needles = Vec::new();
    for column in [
        "head_turn",
        "activity_at",
        "turn_end_attempt_state",
        "open_cairn_waits",
        "hold_standing",
        "open_check_requests",
    ] {
        needles.push(format!("SET {column}"));
        needles.push(format!(", {column} ="));
        needles.push(format!(",{column}="));
    }
    let needles: Vec<&str> = needles.iter().map(String::as_str).collect();
    assert_only_in(
        &needles,
        &["cairn-db/src/stored_status/jobs.rs"],
        "the per-job stored facts are written only by their cairn_db::stored_status::jobs setters",
    );
}

/// What an issue's sidebar row shows of its canonical execution has one
/// writer module (cairn/7687).
#[test]
fn only_stored_status_writes_the_executions_sidebar_facts() {
    let mut needles = Vec::new();
    for column in ["current_pr_id", "awaiting_artifacts"] {
        needles.push(format!("SET {column}"));
        needles.push(format!(", {column} ="));
        needles.push(format!(",{column}="));
    }
    let needles: Vec<&str> = needles.iter().map(String::as_str).collect();
    assert_only_in(
        &needles,
        &["cairn-db/src/stored_status/executions.rs"],
        "executions.current_pr_id and awaiting_artifacts are written only by their \
         cairn_db::stored_status::executions setters",
    );
}

#[test]
fn the_fact_writer_detector_reads_set_clauses_and_row_writes() {
    let writes = |sql: &str| -> Vec<String> {
        fact_writes(sql)
            .into_iter()
            .map(|(write, _)| write)
            .collect()
    };
    assert_eq!(
        writes("\"UPDATE jobs SET current_turn_id = ?1, updated_at = ?2 WHERE id = ?3\""),
        ["UPDATE jobs"]
    );
    assert!(writes("\"UPDATE jobs SET status = 'running' WHERE id = ?1\"").is_empty());
    assert!(writes("\"UPDATE jobs SET model = NULL WHERE status = 'pending'\"").is_empty());
    assert_eq!(
        writes("\"UPDATE turns SET run_id = ?1 WHERE state = 'pending'\""),
        ["UPDATE turns"]
    );
    assert!(writes("\"UPDATE jobs_view SET current_turn_id = 1\"").is_empty());
    assert_eq!(
        writes("\"UPDATE agent_waits SET hold=NULL,state='resolved' WHERE id=?1\""),
        ["UPDATE agent_waits"]
    );
    assert!(writes("\"UPDATE agent_waits SET resume_state='x' WHERE id=?1\"").is_empty());
    assert_eq!(
        writes("\"DELETE FROM provider_limit_holds WHERE job_id = ?1\""),
        ["DELETE FROM provider_limit_holds"]
    );
    assert_eq!(
        writes("\"DELETE FROM turns WHERE job_id = ?1\""),
        ["DELETE FROM turns"]
    );
    assert!(writes("\"INSERT INTO turns (id) VALUES (?1)\"").is_empty());
}
