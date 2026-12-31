use super::wording::format_withheld_fixes;

#[test]
fn a_withheld_fix_names_its_fixer_files_and_the_pending_conflict() {
    assert_eq!(format_withheld_fixes(&[]), None);
    let line = format_withheld_fixes(&[(
        "third-party-notices".into(),
        vec!["web/src/pages/docs/third-party-inventory.json".into()],
    )])
    .unwrap();
    assert!(
        line.starts_with(
            "third-party-notices: fix skipped for \
             `web/src/pages/docs/third-party-inventory.json`: in a pending rebase conflict"
        ),
        "{line}"
    );
    assert!(line.contains("runs again once the replay lands"), "{line}");
}
