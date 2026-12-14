use std::collections::{BTreeMap, BTreeSet};

use super::rep_s::extract_compact_enclosing;
use super::*;
use crate::symbols::dependency::import_edges_from_sources;

fn simple_cargo(name: &str, deps: &[&str], dev_deps: &[&str]) -> String {
    let mut s = format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\n\n[dependencies]\n");
    for d in deps {
        s.push_str(&format!("{d} = {{ path = \"../{d}\" }}\n"));
    }
    s.push_str("\n[dev-dependencies]\n");
    for d in dev_deps {
        s.push_str(&format!("{d} = {{ path = \"../{d}\" }}\n"));
    }
    s
}

#[test]
fn scrub_redacts_secrets_and_preserves_rust_syntax() {
    let pem = "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcw\nline2\n-----END PRIVATE KEY-----";
    let input = format!(
        "/// Doc comment with lifetime `'a` and path \"crates/alpha/src/lib.rs\"\n\
         #[cfg(test)]\n\
         fn demo<'a>(s: &'a str) {{\n\
             let k = \"{pem}\";\n\
             let t1 = \"sk-proj-abcdefghijklmnopqrstuvwxyz012345\";\n\
             let t2 = \"ghp_1234567890abcdefghijklmnopqrstuvwxyz\";\n\
             let t3 = \"github_pat_1234567890abcdefghijklmnopqrstuvwxyz\";\n\
             let t4 = \"xoxb-123456789012-abcdefghij\";\n\
             let secret = \"aB3dE6gH9jK2mN5pQ8rS1tU4vW7xY0zA2bC4dE6fG8h=\";\n\
             let path = \"some/very/long/normal/filesystem/path/without/padding/here\";\n\
             let normal = \"hello world normal sentence with spaces\";\n\
         }}\n"
    );
    let out = scrub(&input);
    // PEM newlines preserved (3 newlines inside PEM -> 3 newlines after [REDACTED KEY])
    assert!(out.contains("[REDACTED KEY]\n\n\n"));
    assert!(!out.contains("MIIEvQIBADAN"));
    // All 4 token shapes redacted
    assert!(!out.contains("sk-proj-"));
    assert!(!out.contains("ghp_123456"));
    assert!(!out.contains("github_pat_123456"));
    assert!(!out.contains("xoxb-123456"));
    assert_eq!(out.matches("[REDACTED TOKEN]").count(), 4);
    // High-entropy quoted secret redacted, keeping quotes
    assert!(out.contains("\"[REDACTED SECRET]\""));
    assert!(!out.contains("aB3dE6gH9jK2"));
    // Preserved Rust constructs
    assert!(out.contains("fn demo<'a>(s: &'a str)"));
    assert!(out.contains("#[cfg(test)]"));
    assert!(out.contains("/// Doc comment with lifetime `'a`"));
    assert!(out.contains("crates/alpha/src/lib.rs"));
    assert!(out.contains("some/very/long/normal/filesystem/path/without/padding/here"));
    assert!(out.contains("hello world normal sentence with spaces"));
}

#[test]
fn leaf_enclosing_and_prefix_stability() {
    let mut big_fn_body = String::from("pub fn huge_fn() {\n");
    for i in 0..320 {
        big_fn_body.push_str(&format!(
            "    let line_{i:03} = \"padding_content_for_windowing_{i:03}\";\n"
        ));
    }
    big_fn_body.push_str("}\n");
    let src = format!(
        "mod outer {{\n\
         impl Widget {{\n\
             /// Doc for untouched\n\
             pub fn untouched_method(&self) {{ let x = 1; }}\n\
             /// Doc for changed\n\
             pub fn changed_method(&self) -> usize {{ 42 }}\n\
             {big_fn_body}\n\
         }}\n\
         }}\n"
    );
    let pf = parse_rust_file(&src);
    let changed_line = src
        .lines()
        .position(|l| l.contains("changed_method"))
        .unwrap()
        + 1;
    let huge_changed_line = src.lines().position(|l| l.contains("line_180")).unwrap() + 1;
    let changed: BTreeSet<usize> = [changed_line, huge_changed_line].into_iter().collect();
    let enclosing = extract_compact_enclosing(&src, &pf, &changed, 16_000);
    // Must chain headers and omit untouched_method
    assert!(enclosing.contains("mod outer { > impl Widget {"));
    assert!(enclosing.contains("/// Doc for changed"));
    assert!(enclosing.contains("changed_method"));
    assert!(!enclosing.contains("untouched_method"));
    // Huge span > 6KB must be windowed
    assert!(enclosing.contains("// ... ("));
    assert!(enclosing.contains("line_000"));
    assert!(enclosing.contains("line_180"));
    assert!(!enclosing.contains("line_310"));

    // Byte-identical crate prefix across two PRs sharing (crate, base_tree_oid)
    let mut manifests = BTreeMap::new();
    manifests.insert(
        "Cargo.toml".to_string(),
        "[workspace]\n[workspace.lints.clippy]\nall = \"warn\"\n".to_string(),
    );
    manifests.insert(
        "crates/alpha/Cargo.toml".to_string(),
        simple_cargo("alpha", &[], &[]),
    );
    let layout =
        WorkspaceLayout::from_manifests(manifests.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    let mut base_srcs = BTreeMap::new();
    base_srcs.insert(
        "crates/alpha/src/lib.rs".to_string(),
        "pub struct Alpha { pub id: u64 }\npub fn greet(x: u32) -> u32 { x }\n".to_string(),
    );
    let (k1, p1) = build_crate_prefix(
        "alpha",
        "abcdef0123456789ffff",
        &layout,
        Some(&base_srcs),
        7500,
    );
    let (k2, p2) = build_crate_prefix(
        "alpha",
        "abcdef0123456789ffff",
        &layout,
        Some(&base_srcs),
        7500,
    );
    assert_eq!(k1, k2);
    assert_eq!(p1, p2);
    assert!(p1.contains("pub struct Alpha { id }"));
}

#[test]
fn arm0_detects_all_omission_and_ledger_finding_classes() {
    let mut manifests = BTreeMap::new();
    manifests.insert(
        "crates/core_pkg/Cargo.toml".to_string(),
        simple_cargo("core-pkg", &[], &["dev-only-pkg"]),
    );
    manifests.insert(
        "crates/dev_only_pkg/Cargo.toml".to_string(),
        simple_cargo("dev-only-pkg", &[], &[]),
    );
    manifests.insert(
        "crates/missing_pkg/Cargo.toml".to_string(),
        simple_cargo("missing-pkg", &[], &[]),
    );

    let base_types = r#"
pub struct Job {
    pub id: u64,
    pub old_field: String,
}
pub enum Status {
    Pending,
    Done,
    Legacy,
}
pub fn compute_score(a: u32) -> u32 { a }
"#;
    let head_types = r#"
pub struct Job {
    pub id: u64,
    pub added_field: bool,
}
pub enum Status {
    Pending,
    Done,
    Failed,
}
pub fn compute_score(a: u32, b: u32) -> u32 { a + b }
"#;
    let types_diff = "\
@@ -1,12 +1,12 @@
 pub struct Job {
     pub id: u64,
-    pub old_field: String,
+    pub added_field: bool,
 }
 pub enum Status {
     Pending,
     Done,
-    Legacy,
+    Failed,
 }
-pub fn compute_score(a: u32) -> u32 { a }
+pub fn compute_score(a: u32, b: u32) -> u32 { a + b }
";

    let head_caller = r#"use dev_only_pkg::Helper;
use missing_pkg::Thing;
use crate::types::NonExistentItem;
use crate::types::UnusedType;

pub fn check_omissions(j: Job, s: Status) -> usize {
    let _x = Job { id: 1, old_field: String::new() };
    let Job { id: _, old_field: _ } = j;
    let _n = match s {
        Status::Pending => 1,
        Status::Done => 2,
    };
    let _c = compute_score(1);
    let _old = Status::Legacy;
    if 4 % 2 == 0 {
        return;
    }
    let _b = format!("{}", format!("nested"));
    let _s = concat!("solo");
    let _e = Err::<(), _>("x").err().expect("boom");
    let _p = std::path::Path::new("a").join(&"b");
    let _ch = [1u8, 2, 3, 4].chunks_exact(2);
    local_helper(1, 2)
}

fn local_helper(x: usize) -> usize { x }

fn unused_private_fn() {}

pub fn too_many(a: i32, b: i32, c: i32, d: i32, e: i32, f: i32, g: i32, h: i32) -> i32 {
    a + b + c + d + e + f + g + h
}

type DeepComplex = Option<Result<Vec<std::collections::HashMap<String, (Vec<Option<u64>>, Result<String, Vec<u8>>)>>, String>>;

pub enum BadNames {
    ErrorOne,
    ErrorTwo,
    ErrorThree,
}

#[cfg(test)]
mod tests {
    use dev_only_pkg::Helper;
    #[test]
    fn ok_dev_dep_in_test() { let _ = Helper; }
}

pub fn after_test_mod() {}
"#;
    let caller_diff: String = {
        let mut d = format!("@@ -0,0 +1,{} @@\n", head_caller.lines().count());
        for l in head_caller.lines() {
            d.push('+');
            d.push_str(l);
            d.push('\n');
        }
        d
    };

    let mut head_modules = BTreeMap::new();
    head_modules.insert(
        "crates/core_pkg/src/lib.rs".to_string(),
        "pub mod types;\npub mod caller;\n".to_string(),
    );
    head_modules.insert(
        "crates/core_pkg/src/types.rs".to_string(),
        head_types.to_string(),
    );
    head_modules.insert(
        "crates/core_pkg/src/caller.rs".to_string(),
        head_caller.to_string(),
    );

    let input = Arm0Input {
        base_commit_sha: "base111".to_string(),
        head_sha: "head222".to_string(),
        base_cargo_manifests: manifests.clone(),
        head_cargo_manifests: manifests,
        crate_base_tree_oids: BTreeMap::new(),
        crate_base_api_sources: BTreeMap::new(),
        edited_files: vec![
            EditedFileInput {
                path: "crates/core_pkg/src/types.rs".to_string(),
                base_source: Some(base_types.to_string()),
                head_source: Some(head_types.to_string()),
                unified_diff: types_diff.to_string(),
            },
            EditedFileInput {
                path: "crates/core_pkg/src/caller.rs".to_string(),
                base_source: None,
                head_source: Some(head_caller.to_string()),
                unified_diff: caller_diff,
            },
        ],
        edited_manifest_paths: Vec::new(),
        head_module_sources: head_modules,
        untouched_candidate_paths: Vec::new(),
        reverse_importer_edges: Vec::new(),
        config: Arm0Config::default(),
    };

    let out = prepare_patch(&input);
    let codes: BTreeSet<&str> = out.findings.iter().map(|f| f.code.as_str()).collect();
    let details: Vec<&str> = out.findings.iter().map(|f| f.detail.as_str()).collect();

    assert!(
        codes.contains("omission_struct_init"),
        "missing omission_struct_init: {details:?}"
    );
    assert!(details.iter().any(|d| d.contains("E0063")), "missing E0063");
    assert!(details.iter().any(|d| d.contains("E0560")), "missing E0560");
    assert!(
        codes.contains("omission_struct_pattern"),
        "missing omission_struct_pattern"
    );
    assert!(details.iter().any(|d| d.contains("E0027")), "missing E0027");
    assert!(details.iter().any(|d| d.contains("E0026")), "missing E0026");
    assert!(
        codes.contains("omission_enum_match"),
        "missing omission_enum_match (E0004)"
    );
    assert!(
        codes.contains("omission_call_arity"),
        "missing omission_call_arity (E0061)"
    );
    assert!(
        codes.contains("removed_symbol_ref"),
        "missing removed_symbol_ref (E0599)"
    );
    assert!(
        codes.contains("unresolved_crate_dep"),
        "missing unresolved_crate_dep"
    );
    // dev_only_pkg inside #[cfg(test)] mod tests must NOT be flagged, only top-level line 1
    assert_eq!(
        out.findings
            .iter()
            .filter(|f| f.code == "unresolved_crate_dep" && f.detail.contains("dev_only_pkg"))
            .count(),
        1
    );
    assert!(
        codes.contains("unresolved_import_leaf"),
        "missing unresolved_import_leaf"
    );
    assert!(
        codes.contains("return_unit_mismatch"),
        "missing return_unit_mismatch (E0069)"
    );
    assert!(
        codes.contains("lint_manual_is_multiple_of"),
        "missing lint_manual_is_multiple_of"
    );
    assert!(codes.contains("lint_dead_code"), "missing lint_dead_code");
    assert!(
        codes.contains("lint_too_many_arguments"),
        "missing lint_too_many_arguments"
    );
    assert!(
        codes.contains("lint_type_complexity"),
        "missing lint_type_complexity"
    );
    assert!(
        codes.contains("lint_enum_variant_names"),
        "missing lint_enum_variant_names"
    );
    assert!(
        codes.contains("lint_unused_import"),
        "missing lint_unused_import"
    );
    assert!(
        codes.contains("lint_items_after_test_module"),
        "missing lint_items_after_test_module"
    );
    assert!(
        codes.contains("lint_clippy_idiom"),
        "missing lint_clippy_idiom"
    );
    assert!(
        codes.contains("lint_needless_borrow"),
        "missing lint_needless_borrow"
    );
}

/// Fix #1 (cairn/9302): 14 untouched reverse-importer files -> top 12 retained.
#[test]
fn fix1_untouched_reverse_importer_cap_is_12() {
    let mut manifests = BTreeMap::new();
    manifests.insert(
        "crates/lib_a/Cargo.toml".to_string(),
        simple_cargo("lib-a", &[], &[]),
    );

    let base_a = "pub struct Item { pub a: u32 }\n";
    let head_a = "pub struct Item { pub a: u32, pub b: u32 }\n";
    let diff_a = "@@ -1 +1 @@\n-pub struct Item { pub a: u32 }\n+pub struct Item { pub a: u32, pub b: u32 }\n";

    let mut head_modules = BTreeMap::new();
    head_modules.insert("crates/lib_a/src/lib.rs".to_string(), head_a.to_string());
    let mut candidates = Vec::new();
    for i in 0..14 {
        let p = format!("crates/lib_a/src/caller_{i:02}.rs");
        head_modules.insert(
            p.clone(),
            format!("use crate::Item;\npub fn make_{i}() -> Item {{ Item {{ a: {i} }} }}\n"),
        );
        candidates.push(p);
    }

    let input = Arm0Input {
        base_commit_sha: "b1".to_string(),
        head_sha: "h1".to_string(),
        base_cargo_manifests: manifests.clone(),
        head_cargo_manifests: manifests,
        edited_files: vec![EditedFileInput {
            path: "crates/lib_a/src/lib.rs".to_string(),
            base_source: Some(base_a.to_string()),
            head_source: Some(head_a.to_string()),
            unified_diff: diff_a.to_string(),
        }],
        head_module_sources: head_modules,
        untouched_candidate_paths: candidates,
        ..Arm0Input::default()
    };

    let out = prepare_patch(&input);
    assert_eq!(out.untouched_flagged_files, 12);
    let untouched_units: Vec<_> = out
        .units
        .iter()
        .filter(|u| u.role == RepSRole::UntouchedReverseImporter)
        .collect();
    assert_eq!(untouched_units.len(), 12);
    assert!(
        out.findings
            .iter()
            .filter(|f| f.is_unedited_reverse_importer)
            .count()
            >= 12
    );
}

/// Fix #2 (cairn/9302): visibility check in `unresolved_import_leaf` (`E0603`).
#[test]
fn fix2_unresolved_import_leaf_checks_visibility() {
    let mut manifests = BTreeMap::new();
    manifests.insert(
        "crates/pkg_a/Cargo.toml".to_string(),
        simple_cargo("pkg-a", &[], &[]),
    );
    manifests.insert(
        "crates/pkg_b/Cargo.toml".to_string(),
        simple_cargo("pkg-b", &["pkg-a"], &[]),
    );

    let target_src = r#"
enum SecretCause { Timeout }
pub(crate) enum CrateCause { Internal }
pub enum PublicCause { Ok }
pub use crate::other::*;
"#;
    let same_crate_importer = r#"use crate::target::SecretCause;
use crate::target::CrateCause;
use crate::target::PublicCause;
pub fn f() {}
#[cfg(test)]
mod tests {
    use super::local_private_helper;
    #[test]
    fn t() { local_private_helper(); }
}
fn local_private_helper() {}
"#;
    let cross_crate_importer = r#"use pkg_a::target::CrateCause;
use pkg_a::target::PublicCause;
pub fn g() {}
"#;

    let mut head_modules = BTreeMap::new();
    head_modules.insert(
        "crates/pkg_a/src/lib.rs".to_string(),
        "pub mod target;\npub mod imp;\n".to_string(),
    );
    head_modules.insert(
        "crates/pkg_a/src/target.rs".to_string(),
        target_src.to_string(),
    );
    head_modules.insert(
        "crates/pkg_a/src/imp.rs".to_string(),
        same_crate_importer.to_string(),
    );
    head_modules.insert(
        "crates/pkg_b/src/lib.rs".to_string(),
        cross_crate_importer.to_string(),
    );

    let diff_imp = "@@ -0,0 +1,11 @@\n+use crate::target::SecretCause;\n+use crate::target::CrateCause;\n+use crate::target::PublicCause;\n+pub fn f() {}\n+#[cfg(test)]\n+mod tests {\n+    use super::local_private_helper;\n+    #[test]\n+    fn t() { local_private_helper(); }\n+}\n+fn local_private_helper() {}\n";
    let diff_b = "@@ -0,0 +1,3 @@\n+use pkg_a::target::CrateCause;\n+use pkg_a::target::PublicCause;\n+pub fn g() {}\n";

    let input = Arm0Input {
        base_commit_sha: "b".to_string(),
        head_sha: "h".to_string(),
        base_cargo_manifests: manifests.clone(),
        head_cargo_manifests: manifests,
        edited_files: vec![
            EditedFileInput {
                path: "crates/pkg_a/src/imp.rs".to_string(),
                base_source: None,
                head_source: Some(same_crate_importer.to_string()),
                unified_diff: diff_imp.to_string(),
            },
            EditedFileInput {
                path: "crates/pkg_b/src/lib.rs".to_string(),
                base_source: None,
                head_source: Some(cross_crate_importer.to_string()),
                unified_diff: diff_b.to_string(),
            },
        ],
        head_module_sources: head_modules,
        ..Arm0Input::default()
    };

    let out = prepare_patch(&input);
    let vis_findings: Vec<&Arm0Finding> = out
        .findings
        .iter()
        .filter(|f| f.code == "unresolved_import_leaf")
        .collect();

    // SecretCause from sibling module MUST be flagged as E0603 despite `pub use crate::other::*;`
    assert!(
        vis_findings
            .iter()
            .any(|f| f.path == "crates/pkg_a/src/imp.rs"
                && f.detail.contains("E0603")
                && f.detail.contains("SecretCause")),
        "expected E0603 for SecretCause, got {vis_findings:?}"
    );
    // Same-crate CrateCause, PublicCause, and inline mod tests `use super::local_private_helper` MUST pass cleanly
    assert!(!vis_findings
        .iter()
        .any(|f| f.path == "crates/pkg_a/src/imp.rs" && f.detail.contains("CrateCause")));
    assert!(!vis_findings
        .iter()
        .any(|f| f.detail.contains("PublicCause")));
    assert!(!vis_findings
        .iter()
        .any(|f| f.detail.contains("local_private_helper")));
    // Cross-crate pub(crate) CrateCause MUST be flagged as E0603
    assert!(
        vis_findings
            .iter()
            .any(|f| f.path == "crates/pkg_b/src/lib.rs"
                && f.detail.contains("E0603")
                && f.detail.contains("CrateCause")),
        "expected E0603 for cross-crate CrateCause, got {vis_findings:?}"
    );
}

/// Fix #3 (cairn/9302): function-scoped `use Enum as Alias;` (and grouped `{Enum as Alias, Other}`)
/// in `or_pattern` match arms.
#[test]
fn fix3_function_scoped_enum_alias_in_or_pattern() {
    let mut manifests = BTreeMap::new();
    manifests.insert(
        "crates/ev/Cargo.toml".to_string(),
        simple_cargo("ev", &[], &[]),
    );

    let base_ev = "pub enum EventKind { A, B }\npub struct Other;\n";
    let head_ev = "pub enum EventKind { A, B, C }\npub struct Other;\n";
    let diff_ev = "@@ -1 +1 @@\n-pub enum EventKind { A, B }\n+pub enum EventKind { A, B, C }\n";

    let untouched_simple = r#"
pub fn classify(ev: crate::EventKind) -> u8 {
    use super::EventKind as K;
    match ev {
        K::A | K::B => 1,
    }
}
"#;
    let untouched_grouped = r#"
pub fn classify_grouped(ev: crate::EventKind) -> u8 {
    use crate::{EventKind as EK, Other};
    let _ = Other;
    match ev {
        EK::A | EK::B => 2,
    }
}
"#;

    let mut head_modules = BTreeMap::new();
    head_modules.insert("crates/ev/src/lib.rs".to_string(), head_ev.to_string());
    head_modules.insert(
        "crates/ev/src/consumer1.rs".to_string(),
        untouched_simple.to_string(),
    );
    head_modules.insert(
        "crates/ev/src/consumer2.rs".to_string(),
        untouched_grouped.to_string(),
    );

    let input = Arm0Input {
        base_commit_sha: "b".to_string(),
        head_sha: "h".to_string(),
        base_cargo_manifests: manifests.clone(),
        head_cargo_manifests: manifests,
        edited_files: vec![EditedFileInput {
            path: "crates/ev/src/lib.rs".to_string(),
            base_source: Some(base_ev.to_string()),
            head_source: Some(head_ev.to_string()),
            unified_diff: diff_ev.to_string(),
        }],
        head_module_sources: head_modules,
        untouched_candidate_paths: vec![
            "crates/ev/src/consumer1.rs".to_string(),
            "crates/ev/src/consumer2.rs".to_string(),
        ],
        ..Arm0Input::default()
    };

    let out = prepare_patch(&input);
    assert!(
        out.findings
            .iter()
            .any(|f| f.path == "crates/ev/src/consumer1.rs"
                && f.code == "omission_enum_match"
                && f.detail.contains("C")),
        "expected E0004 in consumer1.rs, got {:?}",
        out.findings
    );
    assert!(
        out.findings
            .iter()
            .any(|f| f.path == "crates/ev/src/consumer2.rs"
                && f.code == "omission_enum_match"
                && f.detail.contains("C")),
        "expected E0004 in consumer2.rs, got {:?}",
        out.findings
    );
}

/// Fix #4 (cairn/9302): transitive 3-crate `E0063` AND unmodified cross-crate struct literals
/// (both direct and inside `vec![RemoteStruct { ... }]`).
#[test]
fn fix4_cross_crate_transitive_and_unmodified_struct_e0063() {
    let mut manifests = BTreeMap::new();
    manifests.insert(
        "crates/crate_a/Cargo.toml".to_string(),
        simple_cargo("crate-a", &[], &[]),
    );
    manifests.insert(
        "crates/crate_b/Cargo.toml".to_string(),
        simple_cargo("crate-b", &["crate-a"], &[]),
    );
    manifests.insert(
        "crates/crate_c/Cargo.toml".to_string(),
        simple_cargo("crate-c", &["crate-b"], &[]),
    );

    let base_a = r#"
pub struct TransitiveStruct { pub x: i32 }
pub struct RemoteStruct { pub alpha: i32, pub beta: i32 }
"#;
    let head_a = r#"
pub struct TransitiveStruct { pub x: i32, pub y: i32 }
pub struct RemoteStruct { pub alpha: i32, pub beta: i32 }
"#;
    let diff_a = "@@ -2 +2 @@\n-pub struct TransitiveStruct { pub x: i32 }\n+pub struct TransitiveStruct { pub x: i32, pub y: i32 }\n";

    let head_b = "pub use crate_a::{TransitiveStruct, RemoteStruct};\n";
    let head_c_untouched = r#"
use crate_b::TransitiveStruct;
pub fn build_trans() -> TransitiveStruct {
    TransitiveStruct { x: 1 }
}
"#;
    let head_c_edited = r#"use crate_b::RemoteStruct;
pub fn make_direct() -> RemoteStruct {
    RemoteStruct { alpha: 1 }
}
pub fn make_in_vec() -> Vec<RemoteStruct> {
    vec![RemoteStruct { alpha: 2 }]
}
"#;
    let diff_c_edited = "@@ -0,0 +1,7 @@\n+use crate_b::RemoteStruct;\n+pub fn make_direct() -> RemoteStruct {\n+    RemoteStruct { alpha: 1 }\n+}\n+pub fn make_in_vec() -> Vec<RemoteStruct> {\n+    vec![RemoteStruct { alpha: 2 }]\n+}\n";

    let mut head_modules = BTreeMap::new();
    head_modules.insert("crates/crate_a/src/lib.rs".to_string(), head_a.to_string());
    head_modules.insert("crates/crate_b/src/lib.rs".to_string(), head_b.to_string());
    head_modules.insert(
        "crates/crate_c/src/untouched.rs".to_string(),
        head_c_untouched.to_string(),
    );
    head_modules.insert(
        "crates/crate_c/src/edited.rs".to_string(),
        head_c_edited.to_string(),
    );
    head_modules.insert(
        "crates/crate_c/src/lib.rs".to_string(),
        "pub mod untouched;\npub mod edited;\n".to_string(),
    );

    let input = Arm0Input {
        base_commit_sha: "b".to_string(),
        head_sha: "h".to_string(),
        base_cargo_manifests: manifests.clone(),
        head_cargo_manifests: manifests,
        edited_files: vec![
            EditedFileInput {
                path: "crates/crate_a/src/lib.rs".to_string(),
                base_source: Some(base_a.to_string()),
                head_source: Some(head_a.to_string()),
                unified_diff: diff_a.to_string(),
            },
            EditedFileInput {
                path: "crates/crate_c/src/edited.rs".to_string(),
                base_source: None,
                head_source: Some(head_c_edited.to_string()),
                unified_diff: diff_c_edited.to_string(),
            },
        ],
        head_module_sources: head_modules,
        untouched_candidate_paths: vec!["crates/crate_c/src/untouched.rs".to_string()],
        ..Arm0Input::default()
    };

    let out = prepare_patch(&input);
    // Transitive 3-crate E0063 on untouched crate_c/src/untouched.rs
    assert!(
        out.findings.iter().any(|f| {
            f.path == "crates/crate_c/src/untouched.rs"
                && f.code == "omission_struct_init"
                && f.detail.contains("TransitiveStruct")
                && f.is_unedited_reverse_importer
        }),
        "expected transitive E0063 in crate_c/src/untouched.rs, got {:?}",
        out.findings
    );
    // Unmodified cross-crate RemoteStruct E0063 both direct and inside vec![]
    let remote_hits: Vec<_> = out
        .findings
        .iter()
        .filter(|f| {
            f.path == "crates/crate_c/src/edited.rs"
                && f.code == "omission_struct_init"
                && f.detail.contains("RemoteStruct")
                && f.detail.contains("beta")
        })
        .collect();
    assert_eq!(
        remote_hits.len(),
        2,
        "expected direct + vec! RemoteStruct E0063 hits, got {remote_hits:?}"
    );
}

#[test]
fn test_site_and_reverse_importer_tagging_and_in_memory_edges() {
    let mut manifests = BTreeMap::new();
    manifests.insert(
        "crates/alpha/Cargo.toml".to_string(),
        simple_cargo("alpha", &[], &[]),
    );

    let base_lib = "pub struct Foo { pub a: u8 }\n";
    let head_lib = "pub struct Foo { pub a: u8, pub b: u8 }\n";
    let diff_lib =
        "@@ -1 +1 @@\n-pub struct Foo { pub a: u8 }\n+pub struct Foo { pub a: u8, pub b: u8 }\n";
    let integ_test = "use alpha::Foo;\n#[test]\nfn check_it() { let _ = Foo { a: 1 }; }\n";
    let cfg_test_file = "use crate::Foo;\n#[cfg(test)]\nmod tests {\n    use super::Foo;\n    #[test]\n    fn t() { let _ = Foo { a: 1 }; }\n}\n";

    let mut head_modules = BTreeMap::new();
    head_modules.insert("crates/alpha/src/lib.rs".to_string(), head_lib.to_string());
    head_modules.insert(
        "crates/alpha/tests/integration.rs".to_string(),
        integ_test.to_string(),
    );
    head_modules.insert(
        "crates/alpha/src/helper.rs".to_string(),
        cfg_test_file.to_string(),
    );

    let edges = import_edges_from_sources(
        &[(
            "crates/alpha/Cargo.toml",
            manifests.get("crates/alpha/Cargo.toml").unwrap(),
        )],
        &[
            ("crates/alpha/src/lib.rs", head_lib),
            ("crates/alpha/src/helper.rs", cfg_test_file),
        ],
    );
    assert!(
        edges.contains(&(
            "crates/alpha/src/helper.rs".to_string(),
            "crates/alpha/src/lib.rs".to_string()
        )),
        "expected in-memory edge helper.rs -> lib.rs, got {edges:?}"
    );

    let input = Arm0Input {
        base_commit_sha: "b".to_string(),
        head_sha: "h".to_string(),
        base_cargo_manifests: manifests.clone(),
        head_cargo_manifests: manifests,
        edited_files: vec![EditedFileInput {
            path: "crates/alpha/src/lib.rs".to_string(),
            base_source: Some(base_lib.to_string()),
            head_source: Some(head_lib.to_string()),
            unified_diff: diff_lib.to_string(),
        }],
        head_module_sources: head_modules,
        untouched_candidate_paths: vec![
            "crates/alpha/tests/integration.rs".to_string(),
            "crates/alpha/src/helper.rs".to_string(),
        ],
        reverse_importer_edges: edges,
        ..Arm0Input::default()
    };

    let out = prepare_patch(&input);
    for f in &out.findings {
        assert!(f.in_test_code, "expected in_test_code=true for {f:?}");
        assert!(
            f.is_unedited_reverse_importer,
            "expected is_unedited_reverse_importer=true for {f:?}"
        );
    }
    assert!(out
        .symbol_delta
        .reverse_importer_files
        .contains(&"crates/alpha/src/helper.rs".to_string()));
}

#[test]
fn untouched_provenance_does_not_bleed_on_substring_or_duplicate_symbol_names() {
    let mut manifests = BTreeMap::new();
    manifests.insert(
        "crates/crate_a/Cargo.toml".to_string(),
        simple_cargo("crate-a", &[], &[]),
    );
    manifests.insert(
        "crates/crate_x/Cargo.toml".to_string(),
        simple_cargo("crate-x", &[], &[]),
    );
    manifests.insert(
        "crates/crate_b/Cargo.toml".to_string(),
        simple_cargo("crate-b", &["crate-a", "crate-x"], &[]),
    );

    // Substring collision (`RemoteConfig` vs `Config`) + exact duplicate name (`Shared`).
    let base_a = "pub struct RemoteConfig { pub a: u32 }\npub struct Shared { pub s: u32 }\n";
    let head_a = "pub struct RemoteConfig { pub a: u32, pub b: u32 }\npub struct Shared { pub s: u32, pub t: u32 }\n";
    let diff_a = "@@ -1,2 +1,2 @@\n-pub struct RemoteConfig { pub a: u32 }\n-pub struct Shared { pub s: u32 }\n+pub struct RemoteConfig { pub a: u32, pub b: u32 }\n+pub struct Shared { pub s: u32, pub t: u32 }\n";

    let base_x = "pub struct Config { pub x: u32 }\npub struct Shared { pub s: u32 }\n";
    let head_x = "pub struct Config { pub x: u32, pub y: u32 }\npub struct Shared { pub s: u32, pub z: u32 }\n";
    let diff_x = "@@ -1,2 +1,2 @@\n-pub struct Config { pub x: u32 }\n-pub struct Shared { pub s: u32 }\n+pub struct Config { pub x: u32, pub y: u32 }\n+pub struct Shared { pub s: u32, pub z: u32 }\n";

    // Untouched consumer imports ONLY crate_a's RemoteConfig and crate_a's Shared.
    let consumer_b = "use crate_a::{RemoteConfig, Shared};\npub fn make() -> (RemoteConfig, Shared) {\n    (RemoteConfig { a: 1 }, Shared { s: 2 })\n}\n";

    let mut head_modules = BTreeMap::new();
    head_modules.insert("crates/crate_a/src/lib.rs".to_string(), head_a.to_string());
    head_modules.insert("crates/crate_x/src/lib.rs".to_string(), head_x.to_string());
    head_modules.insert(
        "crates/crate_b/src/consumer.rs".to_string(),
        consumer_b.to_string(),
    );

    let input = Arm0Input {
        base_commit_sha: "b".to_string(),
        head_sha: "h".to_string(),
        base_cargo_manifests: manifests.clone(),
        head_cargo_manifests: manifests,
        edited_files: vec![
            EditedFileInput {
                path: "crates/crate_a/src/lib.rs".to_string(),
                base_source: Some(base_a.to_string()),
                head_source: Some(head_a.to_string()),
                unified_diff: diff_a.to_string(),
            },
            EditedFileInput {
                path: "crates/crate_x/src/lib.rs".to_string(),
                base_source: Some(base_x.to_string()),
                head_source: Some(head_x.to_string()),
                unified_diff: diff_x.to_string(),
            },
        ],
        head_module_sources: head_modules,
        untouched_candidate_paths: vec!["crates/crate_b/src/consumer.rs".to_string()],
        ..Arm0Input::default()
    };

    let out = prepare_patch(&input);
    // Qualified maps must attribute consumer.rs ONLY to crate_a (never crate_x).
    assert_eq!(
        out.symbol_delta
            .reverse_importers_by_crate
            .get("crate_a")
            .cloned()
            .unwrap_or_default(),
        vec!["crates/crate_b/src/consumer.rs".to_string()]
    );
    assert!(
        !out.symbol_delta
            .reverse_importers_by_crate
            .contains_key("crate_x"),
        "crate_x must not receive fabricated importer evidence: {:?}",
        out.symbol_delta.reverse_importers_by_crate
    );
    assert!(
        !out.symbol_delta
            .reverse_importers_by_source_file
            .contains_key("crates/crate_x/src/lib.rs"),
        "crate_x/src/lib.rs must not receive fabricated importer evidence: {:?}",
        out.symbol_delta.reverse_importers_by_source_file
    );
}

#[test]
fn unverified_method_call_heuristic_stays_out_of_directional_importer_maps() {
    let mut manifests = BTreeMap::new();
    manifests.insert(
        "crates/crate_x/Cargo.toml".to_string(),
        "[package]\nname = \"crate-x\"\nversion = \"0.1.0\"\n".to_string(),
    );
    manifests.insert(
        "crates/crate_b/Cargo.toml".to_string(),
        "[package]\nname = \"crate-b\"\nversion = \"0.1.0\"\n\n[dependencies]\ncrate-x = { path = \"../crate_x\" }\n"
            .to_string(),
    );

    let base_x = "pub struct Client;\nimpl Client { pub fn rebalance_queue(&self) {} }\n";
    let head_x =
        "pub struct Client;\nimpl Client { pub fn rebalance_queue(&self, _force: bool) {} }\n";
    let diff_x = "@@ -1,2 +1,2 @@\n pub struct Client;\n-impl Client { pub fn rebalance_queue(&self) {} }\n+impl Client { pub fn rebalance_queue(&self, _force: bool) {} }\n";

    // crate_b depends on crate_x in Cargo.toml, has NO `use crate_x::...`,
    // and calls `.rebalance_queue()` on its own local type.
    let consumer_b = "struct Local;\nimpl Local { fn rebalance_queue(&self) {} }\npub fn run() { let l = Local; l.rebalance_queue(); }\n";

    let mut head_modules = BTreeMap::new();
    head_modules.insert("crates/crate_x/src/lib.rs".to_string(), head_x.to_string());
    head_modules.insert(
        "crates/crate_b/src/lib.rs".to_string(),
        consumer_b.to_string(),
    );

    let input = Arm0Input {
        base_commit_sha: "b".to_string(),
        head_sha: "h".to_string(),
        base_cargo_manifests: manifests.clone(),
        head_cargo_manifests: manifests,
        edited_files: vec![EditedFileInput {
            path: "crates/crate_x/src/lib.rs".to_string(),
            base_source: Some(base_x.to_string()),
            head_source: Some(head_x.to_string()),
            unified_diff: diff_x.to_string(),
        }],
        head_module_sources: head_modules,
        untouched_candidate_paths: vec!["crates/crate_b/src/lib.rs".to_string()],
        ..Arm0Input::default()
    };

    let out = prepare_patch(&input);
    // Heuristic omission candidate is preserved for Arm-0 scoring, with no verified origin.
    let method_findings: Vec<_> = out
        .findings
        .iter()
        .filter(|f| f.path == "crates/crate_b/src/lib.rs" && f.code == "omission_call_arity")
        .collect();
    assert_eq!(method_findings.len(), 1);
    assert!(method_findings[0].origin_source_path.is_none());
    assert!(method_findings[0].origin_crate_name.is_none());

    // Unverified method call must NOT enter reverse_importer_files or qualified maps.
    assert!(out.symbol_delta.reverse_importer_files.is_empty());
    assert!(out.symbol_delta.reverse_importers_by_source_file.is_empty());
    assert!(out.symbol_delta.reverse_importers_by_crate.is_empty());
}
