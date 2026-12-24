use std::path::Path;

use cairn_codec::objects::ObjectStore;
use cairn_codec::testutil::{commit_all, git, init_repo, write_file};

use super::*;

struct Repo(tempfile::TempDir);

type Step = (&'static str, Box<dyn Fn(&Repo)>);

impl Repo {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        init_repo(dir.path());
        Self(dir)
    }

    fn path(&self) -> &Path {
        self.0.path()
    }

    fn write(&self, path: &str, text: &str) -> &Self {
        write_file(self.path(), path, text.as_bytes());
        self
    }

    fn remove(&self, path: &str) -> &Self {
        std::fs::remove_file(self.path().join(path)).unwrap();
        self
    }

    fn commit(&self, message: &str) -> String {
        commit_all(self.path(), message)
    }
}

fn polyglot() -> Repo {
    let repo = Repo::new();
    repo.write("Cargo.toml", "[workspace]\nmembers = [\"a\", \"b\"]\n")
        .write("a/Cargo.toml", "[package]\nname = \"a-core\"\n")
        .write("a/src/lib.rs", "pub mod engine;\npub mod util;\n")
        .write(
            "a/src/engine.rs",
            "use crate::util::help;\npub fn run() { help() }\n",
        )
        .write("a/src/util.rs", "pub fn help() {}\n")
        .write(
            "b/Cargo.toml",
            "[package]\nname = \"b\"\n[dependencies]\na-core = { path = \"../a\" }\n",
        )
        .write(
            "b/src/main.rs",
            "use a_core::engine::run;\nfn main() { run() }\n",
        )
        .write(
            "web/math.ts",
            "export function add(a: number, b: number) { return a + b; }\n",
        )
        .write(
            "web/app.ts",
            "import { add } from \"./math\";\nexport const two = add(1, 1);\n",
        )
        .write("web/ui/index.ts", "export const button = 1;\n")
        .write(
            "web/page.ts",
            "import { button } from \"./ui\";\nexport const page = button;\n",
        )
        .write("py/pkg/__init__.py", "")
        .write("py/pkg/base.py", "class Base: pass\n")
        .write(
            "py/pkg/child.py",
            "from .base import Base\nfrom . import extra\n",
        )
        .write("go.mod", "module example.com/m\n")
        .write(
            "cmd/main.go",
            "package main\nimport \"example.com/m/store\"\n",
        )
        .write("store/store.go", "package store\nfunc Open() {}\n")
        .write("native/api.hpp", "void api();\n")
        .write(
            "native/main.cpp",
            "#include \"api.hpp\"\nint main() { api(); }\n",
        )
        .write("README.md", "# hi\n");
    repo.commit("start");
    repo.write("a/src/util.rs", "pub fn help() { let _ = 1; }\n")
        .write(
            "web/math.ts",
            "export function add(a: number, b: number) { return b + a; }\n",
        )
        .commit("touch util and math");
    repo
}

fn head(repo: &Repo) -> String {
    git(repo.path(), &["rev-parse", "HEAD"]).trim().to_string()
}

fn store(repo: &Repo) -> ObjectStore {
    ObjectStore::new(repo.path(), None).unwrap()
}

fn everything(_: &str) -> bool {
    true
}

fn rank(graph: &ImpactGraph, seeds: &[&str], branch: Option<BranchChange<'_>>) -> Impact {
    let seeds: Vec<String> = seeds.iter().map(ToString::to_string).collect();
    graph
        .query(&ImpactRequest {
            seeds: &seeds,
            branch,
            limit: 100,
            visible: &everything,
        })
        .unwrap()
}

fn paths(impact: &Impact) -> Vec<&str> {
    impact.files.iter().map(|file| file.path.as_str()).collect()
}

fn assert_same_ranking(left: &Impact, right: &Impact, what: &str) {
    assert_eq!(paths(left), paths(right), "{what}");
    for (a, b) in left.files.iter().zip(&right.files) {
        assert!((a.score - b.score).abs() < 1e-9, "{what}: {a:?} {b:?}");
        assert_eq!(a.reasons, b.reasons, "{what}: {}", a.path);
    }
}

fn assert_equivalent(updated: &ImpactGraph, repo: &Repo, what: &str) {
    let fresh = ImpactGraph::build(repo.path(), updated.commit()).unwrap();
    assert_eq!(updated.stored.files, fresh.stored.files, "{what}");
    assert_eq!(updated.stored.manifests, fresh.stored.manifests, "{what}");
    for seed in fresh.stored.files.keys() {
        assert_same_ranking(
            &rank(updated, &[seed], None),
            &rank(&fresh, &[seed], None),
            &format!("{what}, seeded by {seed}"),
        );
    }
}

#[test]
fn updating_across_every_kind_of_change_equals_a_fresh_build() {
    let repo = polyglot();
    let mut graph = ImpactGraph::build(repo.path(), &head(&repo)).unwrap();
    let steps: Vec<Step> = vec![
        (
            "modify",
            Box::new(|r| {
                r.write("a/src/engine.rs", "pub fn run() {}\npub fn stop() {}\n");
            }),
        ),
        (
            "split an inline module into its own file",
            Box::new(|r| {
                r.write(
                    "a/src/util.rs",
                    "pub mod deep { pub fn x() {} }\npub fn help() {}\n",
                )
                .write(
                    "b/src/main.rs",
                    "use a_core::util::deep::x;\nfn main() { x() }\n",
                );
            }),
        ),
        (
            "add the split file",
            Box::new(|r| {
                r.write("a/src/util/deep.rs", "pub fn x() {}\n");
            }),
        ),
        (
            "replace a module file with a directory",
            Box::new(|r| {
                r.remove("web/math.ts").write(
                    "web/math/index.ts",
                    "export const add = (a: number, b: number) => a + b;\n",
                );
            }),
        ),
        (
            "add python siblings",
            Box::new(|r| {
                r.write("py/pkg/extra.py", "X = 1\n")
                    .write("py/pkg.py", "Y = 1\n");
            }),
        ),
        (
            "remove a package init",
            Box::new(|r| {
                r.remove("py/pkg/__init__.py");
            }),
        ),
        (
            "add a go package file",
            Box::new(|r| {
                r.write("store/index.go", "package store\nfunc Index() {}\n");
            }),
        ),
        (
            "move the go module",
            Box::new(|r| {
                r.write("go.mod", "module example.com/other\n");
            }),
        ),
        (
            "add a shadowing header",
            Box::new(|r| {
                r.write("include/api.hpp", "void api();\n");
            }),
        ),
        (
            "rename a crate",
            Box::new(|r| {
                r.write("a/Cargo.toml", "[package]\nname = \"renamed\"\n")
                    .write(
                        "b/src/main.rs",
                        "use renamed::engine::run;\nfn main() { run() }\n",
                    );
            }),
        ),
        (
            "rename a crate that nothing else was edited for",
            Box::new(|r| {
                r.write("a/Cargo.toml", "[package]\nname = \"a-core\"\n");
            }),
        ),
        (
            "rename it back",
            Box::new(|r| {
                r.write("a/Cargo.toml", "[package]\nname = \"renamed\"\n");
            }),
        ),
        (
            "rename a file",
            Box::new(|r| {
                git(r.path(), &["mv", "a/src/engine.rs", "a/src/motor.rs"]);
                r.write("a/src/lib.rs", "pub mod motor;\npub mod util;\n");
            }),
        ),
        (
            "remove the crate root",
            Box::new(|r| {
                r.remove("a/src/lib.rs");
            }),
        ),
        (
            "break a manifest",
            Box::new(|r| {
                r.write("b/Cargo.toml", "[package\n");
            }),
        ),
        (
            "docs only",
            Box::new(|r| {
                r.write("docs/guide.md", "guide\n");
            }),
        ),
    ];
    for (what, change) in steps {
        change(&repo);
        let commit = repo.commit(what);
        graph = graph.update(repo.path(), &commit).unwrap();
        assert_equivalent(&graph, &repo, what);
    }
}

#[test]
fn updating_to_a_rewritten_history_equals_a_fresh_build() {
    let repo = polyglot();
    let first = git(repo.path(), &["rev-parse", "HEAD~1"])
        .trim()
        .to_string();
    let graph = ImpactGraph::build(repo.path(), &head(&repo)).unwrap();
    git(repo.path(), &["reset", "-q", "--hard", &first]);
    repo.write("web/app.ts", "export const alone = 1;\n");
    let rewritten = repo.commit("another history");
    assert_equivalent(
        &graph.update(repo.path(), &rewritten).unwrap(),
        &repo,
        "rewritten",
    );
}

#[test]
fn a_stored_graph_loads_to_the_same_answers_and_a_damaged_one_is_refused() {
    let repo = polyglot();
    let graph = ImpactGraph::build(repo.path(), &head(&repo)).unwrap();
    let file = repo.path().join("out/graph.json.zst");
    graph.save(&file).unwrap();
    let loaded = ImpactGraph::load(&file).unwrap();
    assert_eq!(loaded.commit(), graph.commit());
    assert_same_ranking(
        &rank(&loaded, &["a/src/util.rs"], None),
        &rank(&graph, &["a/src/util.rs"], None),
        "loaded",
    );
    repo.write(
        "web/later.ts",
        "import { add } from \"./math\";\nexport const l = add(1, 2);\n",
    );
    let later = repo.commit("after the restart");
    assert_equivalent(
        &loaded.update(repo.path(), &later).unwrap(),
        &repo,
        "updated from a loaded graph",
    );
    std::fs::write(&file, b"not a graph").unwrap();
    assert!(ImpactGraph::load(&file).is_err());
    let other = zstd::encode_all(&br#"{"format":0,"history_days":365}"#[..], 1).unwrap();
    std::fs::write(&file, other).unwrap();
    assert!(ImpactGraph::load(&file).err().unwrap().contains("format 0"));
}

#[test]
fn an_overlay_ranks_the_branch_and_leaves_the_graph_alone() {
    let repo = polyglot();
    let main = head(&repo);
    let graph = ImpactGraph::build(repo.path(), &main).unwrap();
    let untouched = rank(&graph, &["a/src/util.rs"], None);

    git(repo.path(), &["checkout", "-q", "-b", "work"]);
    repo.write(
        "web/fresh.ts",
        "import { button } from \"./ui\";\nexport const f = button;\n",
    )
    .write("a/src/engine.rs", "pub fn run() {}\n")
    .write("a/src/util/deep.rs", "pub fn x() {}\n")
    .remove("web/math.ts")
    .remove("README.md");
    let tip = repo.commit("branch work");
    let store = store(&repo);
    let branch = BranchChange {
        store: &store,
        fork: &main,
        tip: &tip,
    };

    let fresh = rank(&graph, &["web/fresh.ts"], Some(branch));
    assert!(fresh.missing.is_empty());
    let ui = fresh
        .files
        .iter()
        .find(|file| file.path == "web/ui/index.ts")
        .expect("the added file's import ranks");
    assert_eq!(ui.reasons[0].kind, ReasonKind::Import);
    assert!(!paths(&fresh).contains(&"README.md"));

    let removed = rank(&graph, &["web/math.ts"], Some(branch));
    assert!(
        paths(&removed).contains(&"web/app.ts"),
        "a deleted seed still ranks its importers: {removed:?}"
    );
    assert!(!paths(&rank(&graph, &["web/app.ts"], Some(branch))).contains(&"web/math.ts"));

    assert_same_ranking(
        &rank(&graph, &["a/src/util.rs"], None),
        &untouched,
        "after overlay queries",
    );
}

#[test]
fn an_overlay_matches_a_graph_built_from_the_branch_tree() {
    let repo = polyglot();
    let main = head(&repo);
    let graph = ImpactGraph::build(repo.path(), &main).unwrap();
    repo.write("a/src/util/deep.rs", "pub fn x() {}\n")
        .write(
            "a/src/engine.rs",
            "use crate::util::deep::x;\npub fn run() { x() }\n",
        )
        .write(
            "web/math.ts",
            "export function sub(a: number, b: number) { return a - b; }\n",
        )
        .write("b/Cargo.toml", "[package]\nname = \"b\"\n")
        .write("store/index.go", "package store\nfunc Index() {}\n")
        .remove("README.md");
    let tip = repo.commit("branch work");
    let stored = ImpactGraph::build(repo.path(), &tip).unwrap().stored;
    let rebuilt = ImpactGraph::assemble(stored, graph.history.replay().unwrap()).unwrap();
    let store = store(&repo);
    let branch = BranchChange {
        store: &store,
        fork: &main,
        tip: &tip,
    };
    for seed in rebuilt.stored.files.keys() {
        assert_same_ranking(
            &rank(&graph, &[seed], Some(branch)),
            &rank(&rebuilt, &[seed], None),
            seed,
        );
    }
}

#[test]
fn unknown_seeds_are_named_and_hidden_paths_never_appear() {
    let repo = polyglot();
    let graph = ImpactGraph::build(repo.path(), &head(&repo)).unwrap();
    let seeds = ["no/such.rs".to_string(), "a/src/util.rs".to_string()];
    let visible = |path: &str| path != "a/src/engine.rs";
    let request = |limit| ImpactRequest {
        seeds: &seeds,
        branch: None,
        limit,
        visible: &visible,
    };
    let impact = graph.query(&request(100)).unwrap();
    assert_eq!(impact.missing, ["no/such.rs"]);
    assert!(!impact.files.is_empty());
    let text = serde_json::to_string(&impact).unwrap();
    assert!(!text.contains("engine.rs"), "{text}");
    assert_eq!(graph.query(&request(1)).unwrap().files.len(), 1);
}

#[test]
fn preflight_reports_a_removed_export_that_is_still_imported() {
    let repo = polyglot();
    let base = head(&repo);
    let graph = ImpactGraph::build(repo.path(), &base).unwrap();
    repo.write(
        "web/math.ts",
        "export function sub(a: number, b: number) { return a - b; }\n",
    );
    let tip = repo.commit("remove add");
    let Preflight::Checked { findings, .. } = preflight(&graph, &store(&repo), &base, &tip) else {
        panic!("a TypeScript change is checked");
    };
    assert_eq!(findings.len(), 1, "{findings:?}");
    assert_eq!(findings[0].check_id, "deleted_export");
    assert_eq!(findings[0].file, "web/app.ts");
    assert_eq!(findings[0].symbol, "add");
}

#[test]
fn preflight_does_not_report_a_module_replaced_by_one_it_cannot_judge() {
    let repo = polyglot();
    let base = head(&repo);
    let graph = ImpactGraph::build(repo.path(), &base).unwrap();
    repo.remove("web/math.ts").write(
        "web/math.js",
        "export function add(a, b) { return a + b; }\n",
    );
    let tip = repo.commit("port to js");
    let Preflight::Checked { findings, .. } = preflight(&graph, &store(&repo), &base, &tip) else {
        panic!("a TypeScript change is checked");
    };
    assert_eq!(findings, []);
}

#[test]
fn preflight_does_not_apply_to_other_languages() {
    let repo = polyglot();
    let base = head(&repo);
    let graph = ImpactGraph::build(repo.path(), &base).unwrap();
    repo.write("py/pkg/base.py", "class Other: pass\n");
    let tip = repo.commit("python");
    assert_eq!(
        preflight(&graph, &store(&repo), &base, &tip),
        Preflight::NotApplicable
    );
}

#[test]
fn history_reads_splits_and_renames() {
    let repo = Repo::new();
    let body = (0..40).map(|n| format!("line {n}\n")).collect::<String>();
    repo.write("one.txt", &body)
        .write("peer.txt", "p\n")
        .commit("start");
    repo.write("one.txt", &format!("{body}more\n"))
        .write("peer.txt", "q\n")
        .commit("together");
    repo.remove("one.txt")
        .write("two.txt", &format!("{body}more\n"))
        .write("three.txt", &format!("{body}more\n"));
    let tip = repo.commit("split");
    let graph = ImpactGraph::build(repo.path(), &tip).unwrap();
    let impact = rank(&graph, &["peer.txt"], None);
    assert!(
        paths(&impact)
            .iter()
            .any(|path| ["two.txt", "three.txt"].contains(path)),
        "history follows the rename: {impact:?}"
    );
}

#[test]
fn a_hidden_file_is_absent_from_every_answer_that_passed_through_it() {
    let repo = polyglot();
    let graph = ImpactGraph::build(repo.path(), &head(&repo)).unwrap();
    let files: Vec<String> = graph.stored.files.keys().cloned().collect();
    let (mut as_seed, mut as_step) = (0, 0);
    for hidden in &files {
        for other in files.iter().filter(|file| *file != hidden) {
            let seeds = [hidden.clone(), other.clone()];
            let ask = |visible: &dyn Fn(&str) -> bool| {
                graph
                    .query(&ImpactRequest {
                        seeds: &seeds,
                        branch: None,
                        limit: 100,
                        visible,
                    })
                    .unwrap()
            };
            for reason in ask(&everything).files.iter().flat_map(|file| &file.reasons) {
                as_seed += usize::from(&reason.from == hidden);
            }
            let text = serde_json::to_string(&ask(&|path| path != hidden)).unwrap();
            assert!(!text.contains(&format!("\"{hidden}\"")), "{hidden}: {text}");

            let seeds = [other.clone()];
            let ask = |visible: &dyn Fn(&str) -> bool| {
                graph
                    .query(&ImpactRequest {
                        seeds: &seeds,
                        branch: None,
                        limit: 100,
                        visible,
                    })
                    .unwrap()
            };
            for reason in ask(&everything).files.iter().flat_map(|file| &file.reasons) {
                as_step += usize::from(reason.via.as_ref() == Some(hidden));
            }
            let text = serde_json::to_string(&ask(&|path| path != hidden)).unwrap();
            assert!(!text.contains(&format!("\"{hidden}\"")), "{hidden}: {text}");
        }
    }
    assert!(as_seed > 0 && as_step > 0, "the fixture exercises both");
}

fn findings(graph: &ImpactGraph, repo: &Repo, base: &str, tip: &str) -> Vec<Finding> {
    match preflight(graph, &store(repo), base, tip) {
        Preflight::Checked { findings, .. } => findings,
        other => panic!("a TypeScript change is checked: {other:?}"),
    }
}

#[test]
fn preflight_sees_importers_the_graph_has_not_met() {
    let repo = polyglot();
    let main = head(&repo);
    let graph = ImpactGraph::build(repo.path(), &main).unwrap();
    repo.write(
        "web/parent.ts",
        "import { button } from \"./ui\";\nexport const p = button;\n",
    );
    let parent = repo.commit("the parent branch adds an importer");
    repo.write("web/ui/index.ts", "export const link = 1;\n");
    let child = repo.commit("the child removes the export");
    let found = findings(&graph, &repo, &parent, &child);
    let files: Vec<_> = found.iter().map(|finding| finding.file.as_str()).collect();
    assert_eq!(files, ["web/page.ts", "web/parent.ts"]);
}

#[test]
fn preflight_sees_importers_the_graph_has_moved_past() {
    let repo = polyglot();
    let old = head(&repo);
    repo.write("web/app.ts", "export const two = 2;\n");
    let newer = repo.commit("main stops importing add");
    let graph = ImpactGraph::build(repo.path(), &newer).unwrap();
    git(repo.path(), &["checkout", "-q", "-b", "work", &old]);
    repo.write("web/math.ts", "export const none = 0;\n");
    let tip = repo.commit("an older branch removes add");
    let found = findings(&graph, &repo, &old, &tip);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].file, "web/app.ts");
}

#[test]
fn a_deleted_seed_ranks_its_former_importers_but_resolves_nothing() {
    let repo = polyglot();
    repo.write("a/src/util/deep.rs", "pub fn x() {}\n").write(
        "a/src/engine.rs",
        "use crate::util::deep::x;\npub fn run() { x() }\n",
    );
    let main = repo.commit("import the deeper module");
    let graph = ImpactGraph::build(repo.path(), &main).unwrap();
    assert_eq!(
        graph.importers_of("a/src/util/deep.rs"),
        ["a/src/engine.rs"]
    );
    repo.remove("a/src/util/deep.rs");
    let tip = repo.commit("delete it");
    let store = store(&repo);
    let branch = BranchChange {
        store: &store,
        fork: &main,
        tip: &tip,
    };
    let deleted = "a/src/util/deep.rs";
    let overlay = graph.overlay(branch, &[deleted].into()).unwrap();
    let targets: Vec<_> = overlay.links["a/src/engine.rs"]
        .iter()
        .map(|link| link.to.as_str())
        .collect();
    assert_eq!(targets, ["a/src/util.rs"], "the import falls back");

    let impact = rank(&graph, &[deleted], Some(branch));
    assert!(!paths(&impact).contains(&deleted));
    let importer = impact
        .files
        .iter()
        .find(|file| file.path == "a/src/engine.rs")
        .expect("the former importer ranks");
    let reason = Reason {
        kind: ReasonKind::Import,
        from: deleted.to_string(),
        via: None,
    };
    assert!(importer.reasons.contains(&reason), "{importer:?}");
}

#[test]
fn shadow_mount_keeps_bloom_neighbors_and_prioritizes_latest_touched_chunks() {
    use std::time::{Duration, Instant};

    let repo = Repo::new();
    let mut large = String::from("import { dep } from './dep';\n");
    for i in 0..2400 {
        use std::fmt::Write as _;
        writeln!(large, "export const value_{i} = dep + {i};").unwrap();
    }
    large.push_str("export function focal() {\n    const local = dep;\n    return local;\n}\n");
    let base = repo
        .write("large.ts", &large)
        .write("dep.ts", "export const dep = 1;\n")
        .write("aaa.ts", "export const old = 1;\n")
        .commit("base");
    repo.write("aaa.ts", "export const old = 2;\n")
        .commit("older edit");
    let tip = repo
        .write(
            "large.ts",
            &large.replace("return local;", "return local + 1;"),
        )
        .commit("latest edit");
    let graph = ImpactGraph::build(repo.path(), &base).unwrap();
    let store = store(&repo);
    let change = BranchChange {
        store: &store,
        fork: &base,
        tip: &tip,
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    let context = shadow_context(&graph, change, &base, &|_| true, deadline).unwrap();
    assert_eq!(context.edited, ["aaa.ts".into(), "large.ts".into()].into());
    assert_eq!(context.commit_edited, ["large.ts".into()].into());
    assert!(
        context
            .segments
            .iter()
            .filter(|segment| segment.path == "large.ts")
            .count()
            > 12
    );
    let first_edited = context
        .segments
        .iter()
        .find(|segment| segment.path == "large.ts")
        .unwrap();
    assert!(first_edited
        .content
        .contains("export function focal() {\n    const local = dep;\n    return local + 1;\n}"));
    assert_eq!(context.segments[0].path, "dep.ts");
    let prompt = shadow_unit(change, "large.ts", deadline).unwrap();
    assert!(prompt.starts_with("SUBJECT: focal (compile-fails/1)\nDIFF (large.ts:"));
    assert!(prompt.contains("-    return local;\n+    return local + 1;"));
    assert_eq!(prompt.matches("const local = dep;").count(), 1);
}
