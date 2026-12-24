use super::language::{changed_declarations, structural_edges};
use super::preflight::{preflight, preflight_with_importers};
use super::snapshot::validate;
use super::{declarations, parse_diff, Snapshot};
use std::collections::BTreeSet;

fn snapshot(files: &[(&str, &str)]) -> Snapshot {
    files
        .iter()
        .map(|(p, s)| (p.to_string(), s.as_bytes().to_vec()))
        .collect()
}

#[test]
fn quoted_rename_and_missing_newline_are_byte_validated() {
    let before = snapshot(&[("old café.ts", "old")]);
    let after = snapshot(&[("new café.ts", "new")]);
    let patch = r#"diff --git "a/old caf\303\251.ts" "b/new caf\303\251.ts"
similarity index 50%
rename from "old caf\303\251.ts"
rename to "new caf\303\251.ts"
--- "a/old caf\303\251.ts"
+++ "b/new caf\303\251.ts"
@@ -1 +1 @@
-old
\ No newline at end of file
+new
\ No newline at end of file
"#;
    let parsed = parse_diff(patch).unwrap();
    assert_eq!((parsed[0].added, parsed[0].deleted), (1, 1));
    validate(&parsed, &before, &after).unwrap();
    assert!(validate(&parsed, &after, &before).is_err());
    assert!(validate(&[], &before, &after).is_err());
    assert!(parse_diff("diff --git a/../outside b/../outside\n").is_err());
}

#[test]
fn typescript_fixed_arity_proof_requires_a_direct_unshadowed_call() {
    let old = "export function f(x: number) {}\n";
    let new = "export function f(x: number, y: number) {}\n";
    let patch = format!(
        "diff --git a/api.ts b/api.ts\n--- a/api.ts\n+++ b/api.ts\n@@ -1 +1 @@\n-{old}+{new}"
    );
    let files = parse_diff(&patch).unwrap();
    for (importer, fired) in [
        ("import { f } from './api';\nf(1);\n", true),
        (
            "import { f } from './api';\nfunction g(f: any) { f(1); }\n",
            false,
        ),
        ("import { f } from './api';\nf(...xs);\n", false),
    ] {
        let before = snapshot(&[("api.ts", old), ("use.tsx", importer)]);
        let after = snapshot(&[("api.ts", new), ("use.tsx", importer)]);
        let result = preflight(&files, &before, &after).unwrap();
        assert_eq!(result.fired(), fired, "{importer}");
        let changed = changed_declarations(&files[0], &before, &after);
        assert_eq!(changed.before[0].name, "f");
        assert_eq!(changed.after[0].name, "f");
    }
}

#[test]
fn rust_export_removal_needs_an_unchanged_explicit_import() {
    let root = "mod api;\nuse crate::api::f;\n";
    let old = "pub fn f() {}\n";
    let new = "pub fn g() {}\n";
    let before = snapshot(&[("pkg/src/lib.rs", root), ("pkg/src/api.rs", old)]);
    let after = snapshot(&[("pkg/src/lib.rs", root), ("pkg/src/api.rs", new)]);
    let patch=format!("diff --git a/pkg/src/api.rs b/pkg/src/api.rs\n--- a/pkg/src/api.rs\n+++ b/pkg/src/api.rs\n@@ -1 +1 @@\n-{old}+{new}");
    let result = preflight(&parse_diff(&patch).unwrap(), &before, &after).unwrap();
    assert!(result.fired());
    assert_eq!(result.findings()[0].check_id, "deleted_export");
}

#[test]
fn deleted_typescript_module_needs_no_other_resolution_candidate() {
    let old = "export function f() {}\n";
    let importer = "import { f } from './api';\n";
    let before = snapshot(&[("index.ts", importer), ("api.ts", old)]);
    let after = snapshot(&[("index.ts", importer)]);
    let patch=format!("diff --git a/api.ts b/api.ts\ndeleted file mode 100644\n--- a/api.ts\n+++ /dev/null\n@@ -1 +0,0 @@\n-{old}");
    let result = preflight(&parse_diff(&patch).unwrap(), &before, &after).unwrap();
    assert_eq!(result.findings()[0].check_id, "broken_relative_module");
    let mut before = before;
    let mut after = after;
    before.insert("api/index.ts".into(), old.as_bytes().to_vec());
    after.insert("api/index.ts".into(), old.as_bytes().to_vec());
    let ambiguous = preflight(&parse_diff(&patch).unwrap(), &before, &after).unwrap();
    assert!(!ambiguous.fired());
    assert!(!ambiguous.coverage().is_empty());
}

#[test]
fn typescript_receiver_annotations_do_not_count_as_arguments() {
    let importer = "import { f } from './api';\nf(1);\n";
    for (old, new, fired) in [
        ("x: number", "this: void, x: number", false),
        ("this: void, x: number", "x: number, y: number", true),
    ] {
        let old = format!("export function f({old}) {{}}\n");
        let new = format!("export function f({new}) {{}}\n");
        let patch = format!(
            "diff --git a/api.ts b/api.ts\n--- a/api.ts\n+++ b/api.ts\n@@ -1 +1 @@\n-{old}+{new}"
        );
        let before = snapshot(&[("api.ts", &old), ("use.ts", importer)]);
        let after = snapshot(&[("api.ts", &new), ("use.ts", importer)]);
        let result = preflight(&parse_diff(&patch).unwrap(), &before, &after).unwrap();
        assert_eq!(result.fired(), fired, "{result:?}");
        assert!(result.coverage().is_empty(), "{result:?}");
    }
}

#[test]
fn scoped_preflight_matches_full_findings_for_all_importers() {
    let unrelated = ("unrelated.ts", "export const = ;\n");
    let ts_old = "export function f(x: number) {}\n";
    let ts_new = "export function f(x: number, y: number) {}\n";
    let ts_use = "import { f } from './api';\nf(1);\n";
    let rust_root = "mod api;\nmod user;\nuse crate::api::f;\n";
    let rust_use = "use crate::api::f;\n";
    for (api, old, new, importers, check) in [
        (
            "api.ts",
            ts_old,
            Some(ts_new),
            [("one.ts", ts_use), ("two.tsx", ts_use)],
            "fixed_arity_mismatch",
        ),
        (
            "api.ts",
            ts_old,
            None,
            [("one.ts", ts_use), ("two.tsx", ts_use)],
            "broken_relative_module",
        ),
        (
            "src/api.rs",
            "pub fn f() {}\n",
            Some("pub fn g() {}\n"),
            [("src/lib.rs", rust_root), ("src/user.rs", rust_use)],
            "deleted_export",
        ),
    ] {
        let mut before = snapshot(&importers);
        before.extend(snapshot(&[unrelated]));
        let mut after = before.clone();
        before.insert(api.into(), old.into());
        let patch = match new {
            Some(new) => {
                after.insert(api.into(), new.into());
                format!("diff --git a/{api} b/{api}\n--- a/{api}\n+++ b/{api}\n@@ -1 +1 @@\n-{old}+{new}")
            }
            None => format!("diff --git a/{api} b/{api}\ndeleted file mode 100644\n--- a/{api}\n+++ /dev/null\n@@ -1 +0,0 @@\n-{old}"),
        };
        let files = parse_diff(&patch).unwrap();
        let full = preflight(&files, &before, &after).unwrap();
        assert_eq!(full.findings().len(), 2, "{full:?}");
        assert!(full.findings().iter().all(|f| f.check_id == check));
        assert!(full.coverage().iter().any(|c| c.file == unrelated.0));

        let mut everything: BTreeSet<_> = before.keys().cloned().collect();
        everything.insert("absent.ts".into());
        let all = preflight_with_importers(&files, &before, &after, &everything).unwrap();
        assert_eq!(all, full);

        let reverse: BTreeSet<_> = structural_edges(&before)
            .into_iter()
            .filter(|edge| edge.to == api)
            .map(|edge| edge.from)
            .collect();
        let scoped = preflight_with_importers(&files, &before, &after, &reverse).unwrap();
        assert_eq!(scoped.findings(), full.findings());
        assert!(scoped.coverage().is_empty(), "{scoped:?}");

        let one = BTreeSet::from([importers[1].0.to_owned()]);
        let one = preflight_with_importers(&files, &before, &after, &one).unwrap();
        assert_eq!(one.findings().len(), 1, "{one:?}");
        assert_eq!(one.findings()[0].file, importers[1].0);
    }
}

#[test]
fn scoped_preflight_still_validates_and_inspects_changed_files() {
    let old = "export function f() {}\n";
    let new = "export function f(\n";
    let patch = format!(
        "diff --git a/api.ts b/api.ts\n--- a/api.ts\n+++ b/api.ts\n@@ -1 +1 @@\n-{old}+{new}"
    );
    let files = parse_diff(&patch).unwrap();
    let before = snapshot(&[("api.ts", old), ("other.ts", "")]);
    let mut after = snapshot(&[("api.ts", new), ("other.ts", "")]);
    let none = BTreeSet::new();
    let result = preflight_with_importers(&files, &before, &after, &none).unwrap();
    assert!(!result.fired());
    assert_eq!(result.coverage().len(), 1, "{result:?}");
    assert_eq!(result.coverage()[0].file, "api.ts");
    assert_eq!(result.coverage()[0].reason, "parse_recovery");

    after.insert("other.ts".into(), b"undeclared".to_vec());
    assert!(preflight_with_importers(&files, &before, &after, &none).is_err());
}

#[test]
fn preflight_distinguishes_source_coverage_reasons() {
    let old = "export function f() {}\n";
    let importer = "import { f } from './api';\nf();\n";
    for (new, reason) in [
        ("export function f(\n", "parse_recovery"),
        ("/* @generated */ export const g = 1;\n", "generated_source"),
        ("export { g } from './other';\n", "unsupported_binding"),
    ] {
        let patch = format!(
            "diff --git a/api.ts b/api.ts\n--- a/api.ts\n+++ b/api.ts\n@@ -1 +1 @@\n-{old}+{new}"
        );
        let before = snapshot(&[("api.ts", old), ("use.ts", importer)]);
        let after = snapshot(&[("api.ts", new), ("use.ts", importer)]);
        let result = preflight(&parse_diff(&patch).unwrap(), &before, &after).unwrap();
        assert!(!result.fired(), "{result:?}");
        assert_eq!(result.coverage().len(), 1, "{result:?}");
        assert_eq!(result.coverage()[0].file, "api.ts");
        assert_eq!(result.coverage()[0].reason, reason);
    }
}

#[test]
fn preflight_never_reads_ranking_only_languages() {
    for (api, old, importer, source) in [
        (
            "api.py",
            "def f(x):\n",
            "use.py",
            "from api import f\nf(1)\n",
        ),
        (
            "api.pyi",
            "def f(x): ...\n",
            "use.py",
            "from api import f\n",
        ),
        ("api.h", "int f(int x);\n", "use.c", "#include \"api.h\"\n"),
        (
            "api.hpp",
            "int f(int x);\n",
            "use.cpp",
            "#include \"api.hpp\"\n",
        ),
        ("api.go", "package p\n", "use.go", "package p\n"),
    ] {
        let patch = format!(
            "diff --git a/{api} b/{api}\ndeleted file mode 100644\n--- a/{api}\n+++ /dev/null\n@@ -1 +0,0 @@\n-{old}"
        );
        let before = snapshot(&[(api, old), (importer, source)]);
        let after = snapshot(&[(importer, source)]);
        let result = preflight(&parse_diff(&patch).unwrap(), &before, &after).unwrap();
        assert!(!result.fired(), "{result:?}");
        assert_eq!(result.coverage().len(), 1, "{result:?}");
        assert_eq!(result.coverage()[0].file, api);
        assert_eq!(result.coverage()[0].reason, "unsupported_language");
    }
}

#[test]
fn declarations_cover_python_cpp_and_go() {
    for (path, source, expected) in [
        (
            "a.py",
            "LIMIT = 3\n@cached\ndef load(x):\n    def inner():\n        pass\nclass Box:\n    def _hide(self):\n        self.x = 1\n",
            &[
                ("LIMIT", 1, 1, true),
                ("load", 2, 5, true),
                ("inner", 4, 5, false),
                ("Box", 6, 8, true),
                ("_hide", 7, 8, false),
            ][..],
        ),
        (
            "a.hpp",
            "namespace n {\ntemplate <class T>\nclass Box {\n  T& get(int i);\n};\nstatic int local(int x) { int y(x); return y; }\nusing Id = int;\n}\nint n::Box::size() const { return 0; }\nstruct Fwd;\nnamespace { int hidden(); }\n",
            &[
                ("Box", 2, 5, true),
                ("get", 4, 4, true),
                ("local", 6, 6, false),
                ("Id", 7, 7, true),
                ("size", 9, 9, true),
                ("hidden", 11, 11, false),
            ],
        ),
        (
            "a.go",
            "package p\ntype Store struct{}\nfunc (s *Store) load() { const inner = 1 }\nfunc New() *Store { return nil }\nconst (\n\tA, b = 1, 2\n)\nvar Total int\n",
            &[
                ("Store", 2, 2, true),
                ("load", 3, 3, false),
                ("New", 4, 4, true),
                ("A", 6, 6, true),
                ("b", 6, 6, false),
                ("Total", 8, 8, true),
            ],
        ),
    ] {
        let declarations = declarations(path, source.as_bytes());
        let actual: Vec<_> = declarations
            .iter()
            .map(|d| (d.name.as_str(), d.start_line, d.end_line, d.exported))
            .collect();
        assert_eq!(actual, expected, "{path}");
    }
}

#[test]
fn structural_edges_cover_python_cpp_and_go() {
    let files = snapshot(&[
        ("pkg/__init__.py", ""),
        (
            "pkg/a.py",
            "from . import b\nfrom .sub.c import d as e\nimport pkg.sub.c as c\n",
        ),
        ("pkg/b.py", ""),
        ("pkg/sub/c.py", ""),
        ("include/api.hpp", ""),
        ("src/peer.h", ""),
        (
            "src/a.cpp",
            "#include <api.hpp>\n#include \"peer.h\"\n#include <vector>\n",
        ),
        ("svc/go.mod", "module example.com/svc\n"),
        (
            "svc/main.go",
            "package main\nimport (\n\t\"fmt\"\n\tx \"example.com/svc/store\"\n)\n",
        ),
        ("svc/store/store.go", "package store\n"),
        ("svc/store/store_test.go", "package store\n"),
        ("svc/store/deep/deep.go", "package deep\n"),
    ]);
    let edges = structural_edges(&files);
    let edges: Vec<_> = edges
        .iter()
        .map(|e| (e.from.as_str(), e.to.as_str()))
        .collect();
    assert_eq!(
        edges,
        [
            ("pkg/a.py", "pkg/__init__.py"),
            ("pkg/a.py", "pkg/b.py"),
            ("pkg/a.py", "pkg/sub/c.py"),
            ("src/a.cpp", "include/api.hpp"),
            ("src/a.cpp", "src/peer.h"),
            ("svc/main.go", "svc/store/store.go"),
        ]
    );
}
