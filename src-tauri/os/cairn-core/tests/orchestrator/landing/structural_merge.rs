use cairn_core::internal::orchestrator::landing::structural_merge::*;

mod tests {
    use super::*;

    fn parses(text: &str) -> bool {
        cairn_vcs::parse_gate::parse_failure("merged.rs", text).is_none()
    }

    const PIN_BASE: &str = "\
#[test]
fn private_migrations_apply_in_order() {
    assert_eq!(
        applied_names(),
        &[
            \"command_outcome_history\",
            \"pr_publish_attempts\",
            \"index_sibling_job_lookup\",
        ]
    );
}
";
    const PIN_OURS: &str = "\
#[test]
fn private_migrations_apply_in_order() {
    assert_eq!(
        applied_names(),
        &[
            \"command_outcome_history\",
            \"pr_publish_attempts\",
            \"index_sibling_job_lookup\",
            // cairn/5113: tenets become yes/no statements.
            \"tenet_statements\",
        ]
    );
}
";
    const PIN_THEIRS: &str = "\
#[test]
fn private_migrations_apply_in_order() {
    assert_eq!(
        applied_names(),
        &[
            \"command_outcome_history\",
            \"pr_publish_attempts\",
            \"index_sibling_job_lookup\",
            \"inference_records\",
            \"object_store_maintenance\",
            \"ingress_events\",
        ],
    );
}
";

    #[test]
    fn the_5192_pin_merges_into_one_parseable_array() {
        assert!(diffy::merge(PIN_BASE, PIN_OURS, PIN_THEIRS).is_err());
        let merged = ordered_set_merge(PIN_BASE, PIN_OURS, PIN_THEIRS).expect("the pin settles");
        assert_eq!(
            merged,
            "\
#[test]
fn private_migrations_apply_in_order() {
    assert_eq!(
        applied_names(),
        &[
            \"command_outcome_history\",
            \"pr_publish_attempts\",
            \"index_sibling_job_lookup\",
            \"inference_records\",
            \"object_store_maintenance\",
            \"ingress_events\",
            // cairn/5113: tenets become yes/no statements.
            \"tenet_statements\",
        ],
    );
}
"
        );
        assert!(parses(&merged));
        assert_eq!(merged.matches("],").count(), 1);
    }

    const LIST_BASE: &str = "const NAMES: &[&str] = &[\n    \"a\",\n    \"b\",\n];\n";

    #[test]
    fn different_insertions_at_one_place_are_both_kept_theirs_first() {
        let ours = "const NAMES: &[&str] = &[\n    \"a\",\n    \"b\",\n    \"ours\",\n];\n";
        let theirs = "const NAMES: &[&str] = &[\n    \"a\",\n    \"b\",\n    \"theirs\",\n];\n";
        assert_eq!(
            ordered_set_merge(LIST_BASE, ours, theirs).unwrap(),
            "const NAMES: &[&str] = &[\n    \"a\",\n    \"b\",\n    \"theirs\",\n    \"ours\",\n];\n"
        );
    }

    #[test]
    fn an_identical_insertion_on_both_sides_appears_once() {
        let ours =
            "const NAMES: &[&str] = &[\n    \"a\",\n    \"b\",\n    \"same\",\n    \"ours\",\n];\n";
        let theirs = "const NAMES: &[&str] = &[\n    \"a\",\n    \"b\",\n    \"same\",\n    \"theirs\",\n];\n";
        assert_eq!(
            ordered_set_merge(LIST_BASE, ours, theirs).unwrap(),
            "const NAMES: &[&str] = &[\n    \"a\",\n    \"b\",\n    \"same\",\n    \"theirs\",\n    \"ours\",\n];\n"
        );
    }

    #[test]
    fn a_base_duplicate_each_side_deleted_once_leaves_one_copy() {
        let base = "pin!(\n    a!(),\n    dup!(),\n    dup!(),\n    b!(),\n);\n";
        let ours = "pin!(\n    a!(),\n    dup!(),\n    b!(),\n    ours!(),\n);\n";
        let theirs = "pin!(\n    a!(),\n    dup!(),\n    b!(),\n    theirs!(),\n);\n";
        assert_eq!(
            ordered_set_merge(base, ours, theirs).unwrap(),
            "pin!(\n    a!(),\n    dup!(),\n    b!(),\n    theirs!(),\n    ours!(),\n);\n"
        );
    }

    #[test]
    fn a_list_on_its_own_conflicted_line_stays_textual() {
        let base = "use a::{b, c};\n";
        let ours = "use a::{b, c, ours};\n";
        let theirs = "use a::{b, c, theirs};\n";
        assert_eq!(ordered_set_merge(base, ours, theirs), None);
    }

    #[test]
    fn a_multi_line_use_list_merges() {
        let base = "use a::{\n    b,\n    c,\n};\n";
        let ours = "use a::{\n    b,\n    c,\n    ours,\n};\n";
        let theirs = "use a::{\n    b,\n    c,\n    theirs,\n};\n";
        assert_eq!(
            ordered_set_merge(base, ours, theirs).unwrap(),
            "use a::{\n    b,\n    c,\n    theirs,\n    ours,\n};\n"
        );
    }

    #[test]
    fn module_declarations_appended_together_are_both_kept() {
        let base = "//! crate\n\npub mod a;\npub mod b;\n";
        let ours = "//! crate\n\npub mod a;\npub mod b;\npub mod ours;\n";
        let theirs = "//! crate\n\npub mod a;\npub mod b;\n#[cfg(test)]\nmod theirs;\n";
        assert_eq!(
            ordered_set_merge(base, ours, theirs).unwrap(),
            "//! crate\n\npub mod a;\npub mod b;\n#[cfg(test)]\nmod theirs;\npub mod ours;\n"
        );
    }

    #[test]
    fn two_same_named_functions_appended_stay_textual() {
        let base = "pub mod a;\n\nfn existing() {}\n";
        let ours = "pub mod a;\n\nfn existing() {}\n\npub fn helper() -> u8 {\n    1\n}\n";
        let theirs = "pub mod a;\n\nfn existing() {}\n\npub fn helper() -> u8 {\n    2\n}\n";
        assert_eq!(ordered_set_merge(base, ours, theirs), None);
    }

    #[test]
    fn two_methods_added_to_one_impl_stay_textual() {
        let base = "impl S {\n    fn a() {}\n}\n";
        let ours = "impl S {\n    fn a() {}\n    fn b() -> u8 { 1 }\n}\n";
        let theirs = "impl S {\n    fn a() {}\n    fn b() -> u8 { 2 }\n}\n";
        assert_eq!(ordered_set_merge(base, ours, theirs), None);
    }

    #[test]
    fn an_attribute_edit_against_an_edit_of_its_item_stays_textual() {
        let base = "#[derive(Debug)]\npub struct S;\n";
        let ours = "#[derive(Debug, Clone)]\npub struct S;\n";
        let theirs = "#[derive(Debug)]\npub struct S(u8);\n";
        assert_eq!(ordered_set_merge(base, ours, theirs), None);
    }

    #[test]
    fn an_entry_commented_on_one_side_and_renamed_on_the_other_stays_textual() {
        let ours = "const NAMES: &[&str] = &[\n    \"a\",\n    // why b\n    \"b\",\n];\n";
        let theirs = "const NAMES: &[&str] = &[\n    \"a\",\n    \"b2\",\n];\n";
        assert_eq!(ordered_set_merge(LIST_BASE, ours, theirs), None);
    }

    #[test]
    fn an_entry_commented_on_one_side_and_deleted_on_the_other_stays_textual() {
        let ours = "const NAMES: &[&str] = &[\n    \"a\",\n    // why b\n    \"b\",\n];\n";
        let theirs = "const NAMES: &[&str] = &[\n    \"a\",\n];\n";
        assert_eq!(ordered_set_merge(LIST_BASE, ours, theirs), None);
        assert_eq!(ordered_set_merge(LIST_BASE, theirs, ours), None);
    }

    #[test]
    fn a_conflict_inside_a_function_body_stays_textual() {
        let base = "fn f() -> u32 {\n    let x = 1;\n    x\n}\n";
        let ours = "fn f() -> u32 {\n    let x = 2;\n    x\n}\n";
        let theirs = "fn f() -> u32 {\n    let x = 3;\n    x\n}\n";
        assert_eq!(ordered_set_merge(base, ours, theirs), None);
    }

    #[test]
    fn the_same_element_edited_two_ways_stays_textual() {
        let ours = "const NAMES: &[&str] = &[\n    \"a\",\n    \"b-ours\",\n];\n";
        let theirs = "const NAMES: &[&str] = &[\n    \"a\",\n    \"b-theirs\",\n];\n";
        assert_eq!(ordered_set_merge(LIST_BASE, ours, theirs), None);
    }

    #[test]
    fn one_entry_with_two_different_comments_stays_textual() {
        let ours = "const NAMES: &[&str] = &[\n    \"a\",\n    \"b\",\n    // why, per ours\n    \"c\",\n];\n";
        let theirs = "const NAMES: &[&str] = &[\n    \"a\",\n    \"b\",\n    // why, per theirs\n    \"c\",\n];\n";
        assert_eq!(ordered_set_merge(LIST_BASE, ours, theirs), None);
    }

    const PROTOCOL_BASE: &str = "\
//! protocol

/// Version 156 adds the directive.
///
/// cairn/5288 does not move the number.
pub const EXECUTOR_PROTOCOL_VERSION: u32 = derived::EXECUTOR_PROTOCOL_VERSION;

pub enum Frame {}
";

    #[test]
    fn two_appended_version_paragraphs_are_both_kept_the_landed_one_first() {
        let ours = PROTOCOL_BASE.replace(
            "/// cairn/5288 does not move the number.\n",
            "/// cairn/5288 does not move the number.\n///\n/// Version NEXT (cairn/5324) adds ours.\n",
        );
        let theirs = PROTOCOL_BASE
            .replace(
                "/// cairn/5288 does not move the number.\n",
                "/// cairn/5288 does not move the number.\n///\n/// Version 157 (cairn/5116) adds theirs,\n/// over two lines.\n",
            )
            .replace("pub enum Frame {}", "pub enum Frame { Theirs }");
        assert!(diffy::merge(PROTOCOL_BASE, &ours, &theirs).is_err());
        let merged =
            version_paragraphs_merge(PROTOCOL_BASE, &ours, &theirs, "EXECUTOR_PROTOCOL_VERSION")
                .expect("two appended paragraphs settle");
        assert_eq!(
            merged,
            "\
//! protocol

/// Version 156 adds the directive.
///
/// cairn/5288 does not move the number.
///
/// Version 157 (cairn/5116) adds theirs,
/// over two lines.
///
/// Version NEXT (cairn/5324) adds ours.
pub const EXECUTOR_PROTOCOL_VERSION: u32 = derived::EXECUTOR_PROTOCOL_VERSION;

pub enum Frame { Theirs }
"
        );
        assert_eq!(
            cairn_common::executor_protocol_ledger::derive_version(
                &merged,
                "EXECUTOR_PROTOCOL_VERSION"
            ),
            Ok(158)
        );
    }

    #[test]
    fn a_paragraph_rewritten_on_one_side_and_removed_on_the_other_stays_textual() {
        let ours =
            PROTOCOL_BASE.replace("does not move the number.", "does not move it, reworded.");
        let theirs = PROTOCOL_BASE.replace("///\n/// cairn/5288 does not move the number.\n", "");
        assert_eq!(
            version_paragraphs_merge(PROTOCOL_BASE, &ours, &theirs, "EXECUTOR_PROTOCOL_VERSION"),
            None
        );
    }

    #[test]
    fn a_conflict_outside_the_block_stays_textual() {
        let ours = PROTOCOL_BASE
            .replace("pub enum Frame {}", "pub enum Frame { Ours }")
            .replace(
                "/// cairn/5288 does not move the number.\n",
                "/// cairn/5288 does not move the number.\n///\n/// Version NEXT a.\n",
            );
        let theirs = PROTOCOL_BASE
            .replace("pub enum Frame {}", "pub enum Frame { Theirs }")
            .replace(
                "/// cairn/5288 does not move the number.\n",
                "/// cairn/5288 does not move the number.\n///\n/// Version 157 b.\n",
            );
        assert_eq!(
            version_paragraphs_merge(PROTOCOL_BASE, &ours, &theirs, "EXECUTOR_PROTOCOL_VERSION"),
            None
        );
    }

    #[test]
    fn a_clean_line_merge_is_returned_as_is() {
        let ours = "const NAMES: &[&str] = &[\n    \"ours\",\n    \"a\",\n    \"b\",\n];\n";
        let theirs = "const NAMES: &[&str] = &[\n    \"a\",\n    \"b\",\n    \"theirs\",\n];\n";
        assert_eq!(
            ordered_set_merge(LIST_BASE, ours, theirs).unwrap(),
            "const NAMES: &[&str] = &[\n    \"ours\",\n    \"a\",\n    \"b\",\n    \"theirs\",\n];\n"
        );
    }
}
