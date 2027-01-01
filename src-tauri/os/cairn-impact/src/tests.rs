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
            changed_symbols: &[],
            symbols: &[],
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

fn relevant(graph: &ImpactGraph, text: &str, anchors: &[&str], seen: &[&str]) -> Relevant {
    graph
        .relevant(&RelevantRequest {
            weights: Weights::default(),
            sibling_reads: &[],
            texts: &[QueryText {
                text: text.into(),
                emphasis: Emphasis::FirstLine,
            }],
            anchors: &anchors.iter().map(ToString::to_string).collect::<Vec<_>>(),
            symbols: &[],
            changed_symbols: &[],
            seen: &seen.iter().map(ToString::to_string).collect(),
            limit: 20,
            visible: &|path| path != "web/page.ts",
        })
        .unwrap()
}

#[test]
fn relevance_joins_words_and_graph_and_leaves_out_what_was_read() {
    let repo = polyglot();
    repo.write("docs/engine.md", "How the engine runs.\n")
        .commit("docs");
    let graph = ImpactGraph::build(repo.path(), &head(&repo)).unwrap();
    let kinds = |file: &ImpactedFile| file.reasons.iter().map(|r| r.kind).collect::<Vec<_>>();
    let find =
        |found: &Relevant, path: &str| found.files.iter().find(|file| file.path == path).cloned();

    let found = relevant(&graph, "engine start is slow", &[], &[]);
    assert_eq!(found.files[0].path, "a/src/engine.rs");
    assert_eq!(kinds(&found.files[0])[0], ReasonKind::Words);
    assert_eq!(found.documents[0].path, "docs/engine.md");
    let neighbour = find(&found, "b/src/main.rs").unwrap();
    assert!(neighbour.score < found.files[0].score);

    let read = relevant(&graph, "", &["web/math.ts"], &["web/math.ts"]);
    assert!(find(&read, "web/math.ts").is_none());
    assert!(kinds(&find(&read, "web/app.ts").unwrap()).contains(&ReasonKind::Import));
    assert_eq!(read.context[0], "web/math.ts");

    let hidden = relevant(&graph, "page button in web/page.ts", &[], &[]);
    assert!(find(&hidden, "web/page.ts").is_none());
    let none = relevant(&graph, "", &[], &[]);
    assert!(none.files.is_empty() && none.documents.is_empty());
}

#[test]
fn relevance_asks_who_may_see_a_path_only_near_the_top() {
    let repo = Repo::new();
    for index in 0..400 {
        repo.write(
            &format!("src/part{index}.rs"),
            &format!("pub fn part{index}() {{ /* slow engine */ }}\n"),
        )
        .write(&format!("docs/part{index}.md"), "A slow engine.\n");
    }
    repo.commit("many matches");
    let graph = ImpactGraph::build(repo.path(), &head(&repo)).unwrap();
    let asked = std::cell::Cell::new(0);
    let found = graph
        .relevant(&RelevantRequest {
            weights: Weights::default(),
            sibling_reads: &[],
            texts: &[QueryText {
                text: "slow engine".into(),
                emphasis: Emphasis::FirstLine,
            }],
            anchors: &[],
            symbols: &[],
            changed_symbols: &[],
            seen: &Default::default(),
            limit: 20,
            visible: &|path| {
                asked.set(asked.get() + 1);
                path != "src/part0.rs" && path != "docs/part0.md"
            },
        })
        .unwrap();
    assert_eq!((found.files.len(), found.documents.len()), (20, 20));
    for file in found.files.iter().chain(&found.documents) {
        assert!(!file.path.ends_with("/part0.rs") && !file.path.ends_with("/part0.md"));
    }
    assert!(asked.get() <= 60, "asked {} times", asked.get());
}

#[test]
fn check_keeps_history_for_unparsed_source_and_configuration() {
    let repo = Repo::new();
    repo.write("schema.sql", "CREATE TABLE sample (id INTEGER);\n")
        .write("client.swift", "let sample = 1\n")
        .write("package.json", "{}\n")
        .write("docs/guide.md", "Example\n")
        .commit("source, configuration, and prose");
    let graph = ImpactGraph::build(repo.path(), &head(&repo)).unwrap();
    let answer = rank(&graph, &["schema.sql"], None);
    let files = paths(&answer);
    assert!(
        files.contains(&"client.swift") && files.contains(&"package.json"),
        "{files:?}"
    );
    assert!(!files.contains(&"docs/guide.md"));
}

#[test]
fn check_cannot_walk_prose_and_document_evidence_follows_the_snapshot() {
    let repo = Repo::new();
    repo.write("src/start.rs", "pub fn start_process() {}\n")
        .write("docs/guide.md", "First draft.\n")
        .commit("initial");
    repo.write("src/unlinked.rs", "pub fn unrelated_item() {}\n")
        .commit("unlinked source");
    repo.write("src/start.rs", "pub fn start_process() { let _ = 1; }\n")
        .write("docs/guide.md", "Use `src/start.rs`.\n")
        .commit("start and guide");
    repo.write(
        "src/unlinked.rs",
        "pub fn unrelated_item() { let _ = 2; }\n",
    )
    .write(
        "docs/guide.md",
        "Use `src/start.rs` and see unrelated_item.\n",
    )
    .commit("guide and unrelated");
    let graph = ImpactGraph::build(repo.path(), &head(&repo)).unwrap();
    assert!(rank(&graph, &["src/start.rs"], None).files.is_empty());
    let context = graph.context_terms(&["src/start.rs".into()], &[]);
    assert_eq!(
        graph.linked_documents(&context, &everything)[0].0,
        "docs/guide.md"
    );
    assert!(graph.linked_documents(&context, &|_| false).is_empty());

    repo.write("docs/guide.md", "Use unrelated_item.\n")
        .commit("unlink from start");
    let updated = graph.update(repo.path(), &head(&repo)).unwrap();
    assert!(updated.linked_documents(&context, &everything).is_empty());
    assert_equivalent(&updated, &repo, "document edited");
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
    assert_eq!(updated.stored.documents, fresh.stored.documents, "{what}");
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
        changed_symbols: &[],
        symbols: &[],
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
    repo.write("one.rs", &body)
        .write("peer.rs", "p\n")
        .commit("start");
    repo.write("one.rs", &format!("{body}more\n"))
        .write("peer.rs", "q\n")
        .commit("together");
    repo.remove("one.rs")
        .write("two.rs", &format!("{body}more\n"))
        .write("three.rs", &format!("{body}more\n"));
    let tip = repo.commit("split");
    let graph = ImpactGraph::build(repo.path(), &tip).unwrap();
    let impact = rank(&graph, &["peer.rs"], None);
    assert!(
        paths(&impact)
            .iter()
            .any(|path| ["two.rs", "three.rs"].contains(path)),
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
                        changed_symbols: &[],
                        symbols: &[],
                        seeds: &seeds,
                        branch: None,
                        limit: 100,
                        visible,
                    })
                    .unwrap()
            };
            for reason in ask(&everything).files.iter().flat_map(|file| &file.reasons) {
                as_seed += usize::from(reason.from.as_deref() == Some(hidden.as_str()));
            }
            let text = serde_json::to_string(&ask(&|path| path != hidden)).unwrap();
            assert!(!text.contains(&format!("\"{hidden}\"")), "{hidden}: {text}");

            let seeds = [other.clone()];
            let ask = |visible: &dyn Fn(&str) -> bool| {
                graph
                    .query(&ImpactRequest {
                        changed_symbols: &[],
                        symbols: &[],
                        seeds: &seeds,
                        branch: None,
                        limit: 100,
                        visible,
                    })
                    .unwrap()
            };
            for reason in ask(&everything).files.iter().flat_map(|file| &file.reasons) {
                as_step += usize::from(reason.via.as_deref() == Some(hidden.as_str()));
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
        from: Some(deleted.to_string()),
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
    let mounted = |path: &str| {
        context
            .segments
            .iter()
            .filter(|segment| segment.path == path)
            .count()
    };
    assert_eq!(
        (mounted("dep.ts"), mounted("aaa.ts"), mounted("large.ts")),
        (1, 1, 22)
    );
    assert_eq!(context.segments.len(), 24);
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

fn changed_symbol_rank(
    graph: &ImpactGraph,
    seeds: &[String],
    symbols: &[ChangedSymbol],
    branch: Option<BranchChange<'_>>,
    visible: &dyn Fn(&str) -> bool,
) -> Impact {
    graph
        .query(&ImpactRequest {
            seeds,
            symbols: &[],
            changed_symbols: symbols,
            branch,
            limit: 40,
            visible,
        })
        .unwrap()
}

fn symbol_rank(
    graph: &ImpactGraph,
    paths: &[String],
    symbols: &[String],
    branch: Option<BranchChange<'_>>,
    visible: &dyn Fn(&str) -> bool,
) -> Impact {
    graph
        .query(&ImpactRequest {
            changed_symbols: &[],
            seeds: paths,
            symbols,
            branch,
            limit: 40,
            visible,
        })
        .unwrap()
}

#[test]
fn variant_edit_ranks_two_exact_callers_above_hub_neighbors_and_mounts_them() {
    let repo = Repo::new();
    repo.write("src/lib.rs", "pub mod decision;\n").write(
        "src/decision.rs",
        "pub enum DecisionAnswer {\n    Choice(u32),\n    Other,\n}\n",
    );
    for i in 0..24 {
        let use_case = if i >= 22 {
            "DecisionAnswer::Choice(7)"
        } else {
            "DecisionAnswer::Other"
        };
        repo.write(
            &format!("src/neighbor{i:02}.rs"),
            &format!("use crate::decision::DecisionAnswer;\nfn neighbor() -> DecisionAnswer {{ {use_case} }}\n"),
        );
    }
    repo.commit("hub and importers");
    repo.write("src/decision.rs", "pub enum DecisionAnswer {\n    Choice(u32),\n    Other,\n}\n// hub\n")
        .write("src/neighbor00.rs", "use crate::decision::DecisionAnswer;\nfn neighbor() -> DecisionAnswer { DecisionAnswer::Other }\n// cochange\n");
    let base = repo.commit("co-change with a non-caller");
    let graph = ImpactGraph::build(repo.path(), &base).unwrap();
    let tip = repo
        .write(
            "src/decision.rs",
            "pub enum DecisionAnswer {\n    Choice(u64),\n    Other,\n}\n// hub\n",
        )
        .commit("change Choice");
    let objects = store(&repo);
    let branch = BranchChange {
        store: &objects,
        fork: &base,
        tip: &tip,
    };
    let edited = ["src/decision.rs".into()];
    let limits = crate::facts::limits();
    let changes = objects.name_status(&base, &tip, &limits).unwrap();
    let symbols = changed_symbols(
        &objects,
        changes
            .into_iter()
            .filter(|edit| edited.contains(&edit.path)),
        &limits,
    );
    assert!(
        symbols.iter().any(|name| name.name == "Choice"),
        "{symbols:?}"
    );
    assert!(
        !symbols.iter().any(|name| name.name == "Other"),
        "{symbols:?}"
    );
    let ordinary = rank(&graph, &["src/decision.rs"], Some(branch));
    assert!(ordinary.files.len() >= 24);
    let ranked = changed_symbol_rank(&graph, &edited, &symbols, Some(branch), &everything);
    assert_eq!(
        paths(&ranked)[..2],
        ["src/neighbor22.rs", "src/neighbor23.rs"]
    );
    for file in &ranked.files[..2] {
        assert!(file
            .reasons
            .iter()
            .any(|reason| reason.kind == ReasonKind::SymbolRef
                && reason.via.as_deref() == Some("Choice")));
    }
    let mounted = shadow_context(
        &graph,
        branch,
        &base,
        &everything,
        std::time::Instant::now() + std::time::Duration::from_secs(5),
    )
    .unwrap();
    assert_eq!(mounted.segments[0].path, "src/neighbor22.rs");
    assert!(mounted
        .segments
        .iter()
        .any(|segment| segment.path == "src/neighbor23.rs"));
}

#[test]
fn symbol_postings_follow_overlay_main_and_cache() {
    let repo = Repo::new();
    let caller = "export const answer = lookupWidget();\n";
    let base = repo
        .write("old.ts", caller)
        .write("gone.ts", caller)
        .commit("old callers");
    let graph = ImpactGraph::build(repo.path(), &base).unwrap();
    let symbols = ["lookupWidget".into()];
    let rank = |graph: &ImpactGraph, branch| symbol_rank(graph, &[], &symbols, branch, &everything);
    assert_eq!(paths(&rank(&graph, None)), ["gone.ts", "old.ts"]);
    let tip = repo
        .remove("gone.ts")
        .write("old.ts", "export const answer = 1;\n")
        .write("added.ts", caller)
        .commit("move callers");
    let objects = store(&repo);
    let branch = BranchChange {
        store: &objects,
        fork: &base,
        tip: &tip,
    };
    assert_eq!(paths(&rank(&graph, Some(branch))), ["added.ts"]);
    assert_eq!(paths(&rank(&graph, None)), ["gone.ts", "old.ts"]);
    let advanced = graph.update(repo.path(), &tip).unwrap();
    assert_eq!(paths(&rank(&advanced, None)), ["added.ts"]);
    let fresh = ImpactGraph::build(repo.path(), &tip).unwrap();
    assert_same_ranking(
        &rank(&advanced, None),
        &rank(&fresh, None),
        "incremental postings",
    );
    let cache = repo.path().join("impact.zst");
    advanced.save(&cache).unwrap();
    assert_eq!(
        paths(&rank(&ImpactGraph::load(&cache).unwrap(), None)),
        ["added.ts"]
    );
    std::fs::write(
        &cache,
        zstd::encode_all(&b"{\"format\":2,\"history_days\":365}\n"[..], 1).unwrap(),
    )
    .unwrap();
    assert!(ImpactGraph::load(&cache)
        .err()
        .unwrap()
        .contains("has format 2"));
}

#[test]
fn hunk_calls_find_definitions_behind_barrels_and_ignore_hidden_paths() {
    let repo = Repo::new();
    let base = repo
        .write(
            "lib/lookup.ts",
            "export function lookupWidget() { return 1; }\n",
        )
        .write("lib/index.ts", "export { lookupWidget } from './lookup';\n")
        .write(
            "app.ts",
            "import { lookupWidget } from './lib';\nexport const answer = 1;\n",
        )
        .write("hidden.ts", "export const hidden = 0;\n")
        .commit("barrel");
    let graph = ImpactGraph::build(repo.path(), &base).unwrap();
    let tip = repo
        .write(
            "app.ts",
            "import { lookupWidget } from './lib';\nexport const answer = lookupWidget();\n",
        )
        .write("hidden.ts", "export const hidden = sensitiveLookup();\n")
        .commit("invoke");
    let objects = store(&repo);
    let branch = BranchChange {
        store: &objects,
        fork: &base,
        tip: &tip,
    };
    let edited = ["app.ts".into()];
    let limits = crate::facts::limits();
    let changes = objects.name_status(&base, &tip, &limits).unwrap();
    let symbols = changed_symbols(
        &objects,
        changes
            .into_iter()
            .filter(|edit| edited.contains(&edit.path)),
        &limits,
    );
    assert!(symbols.iter().any(|name| name.name == "lookupWidget"));
    assert!(!symbols.iter().any(|name| name.name == "sensitiveLookup"));
    let impact = changed_symbol_rank(&graph, &edited, &symbols, Some(branch), &|path| {
        path != "lib/index.ts"
    });
    assert_eq!(paths(&impact).first(), Some(&"lib/lookup.ts"));
    let with_barrel = changed_symbol_rank(&graph, &edited, &symbols, Some(branch), &everything);
    assert_eq!(paths(&with_barrel).first(), Some(&"lib/lookup.ts"));
    assert_eq!(
        impact.files[0].reasons[0].via.as_deref(),
        Some("lookupWidget")
    );
}

#[test]
fn noisy_identifiers_and_comments_do_not_seed_results() {
    let repo = Repo::new();
    for i in 0..70 {
        repo.write(
            &format!("{i}.ts"),
            "export const value = new Factory(id, widespreadLookup);\n// commentOnly\n",
        );
    }
    let base = repo.commit("common vocabulary");
    let graph = ImpactGraph::build(repo.path(), &base).unwrap();
    for name in ["value", "new", "id", "widespreadLookup", "commentOnly"] {
        assert!(
            symbol_rank(&graph, &[], &[name.into()], None, &everything)
                .files
                .is_empty(),
            "{name}"
        );
    }
    let mut body = (0..1000)
        .map(|i| format!("lookup{i};\n"))
        .collect::<String>();
    body.push_str("lookupWidget();\n");
    let names = crate::identifiers::source_names("s.ts", body.as_bytes());
    assert!(names.references.iter().any(|name| name == "lookupWidget"));
    assert_eq!(names.references.len(), crate::identifiers::MAX_REFERENCES);
}

#[test]
fn a_large_edit_leaves_symbol_seed_budget_for_later_files() {
    let repo = Repo::new();
    let base = repo
        .write("a.ts", "")
        .write("z.ts", "function targetLookup() {\n    return 1;\n}\n")
        .commit("base");
    let calls = (0..40)
        .map(|i| format!("lookup{i}();\n"))
        .collect::<String>();
    let tip = repo
        .write("a.ts", &calls)
        .write(
            "z.ts",
            "function targetLookup() {\n    return collect(normalize(parseInput()));\n}\n",
        )
        .commit("change both files");
    let objects = store(&repo);
    let limits = crate::facts::limits();
    let changes = objects.name_status(&base, &tip, &limits).unwrap();
    let symbols = changed_symbols(&objects, changes, &limits);
    assert_eq!(symbols.len(), crate::MAX_SEED_SYMBOLS);
    assert!(symbols.iter().any(|name| name.name == "targetLookup"));
}

#[test]
fn inferred_locals_cannot_displace_file_neighbors() {
    let repo = Repo::new();
    repo.write(
        "hub.ts",
        "export function pickWidget() {\n    return 1;\n}\n",
    );
    for index in 0..8 {
        repo.write(
            &format!("decoy{index}.ts"),
            "export function readValue(input: string) { return input.trimStart(); }\n",
        );
        repo.write(
            &format!("caller{index}.ts"),
            "import { pickWidget } from './hub';\npickWidget();\n",
        );
    }
    let base = repo.commit("hub, callers and unrelated text parsing");
    let graph = ImpactGraph::build(repo.path(), &base).unwrap();
    let tip = repo.write("hub.ts", "export function pickWidget() {\n    const input = getText();\n    return input.trimStart();\n}\n").commit("change widget picker body");
    let store = store(&repo);
    let limits = crate::facts::limits();
    let edits = store.name_status(&base, &tip, &limits).unwrap();
    let symbols = changed_symbols(&store, edits, &limits);
    assert_eq!(symbols[0].name, "pickWidget");
    let impact = graph
        .query(&ImpactRequest {
            seeds: &["hub.ts".into()],
            symbols: &[],
            changed_symbols: &symbols,
            branch: Some(BranchChange {
                store: &store,
                fork: &base,
                tip: &tip,
            }),
            limit: 4,
            visible: &everything,
        })
        .unwrap();
    assert_eq!(impact.files.len(), 4);
    assert!(impact
        .files
        .iter()
        .all(|file| file.path.starts_with("caller")));
    assert_eq!(
        impact.files[0].reasons[0].via.as_deref(),
        Some("pickWidget")
    );
    assert_eq!(impact.files[0].reasons[0].from.as_deref(), Some("hub.ts"));
    assert!(impact.files[2..].iter().all(|file| file
        .reasons
        .iter()
        .any(|reason| reason.kind == ReasonKind::Import)));
}
